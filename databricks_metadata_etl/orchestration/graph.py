"""Load groups and their pipeline dependency graph.

A load group is a named set of pipelines started together by one trigger.
Dependencies are the union of explicit ``pipeline.dependencies`` and edges
inferred from declared lineage: a pipeline depends on the group member whose
target it reads (``source.object`` or a Gold ``sql_model`` input).
"""

from __future__ import annotations

import heapq
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from databricks_metadata_etl.metadata.errors import MetadataError
from databricks_metadata_etl.metadata.loader import MetadataLoader
from databricks_metadata_etl.metadata.models import PipelineDefinition

_GROUP_ID = re.compile(r"^[a-z][a-z0-9_]*$")
_THREE_PART_NAME = re.compile(
    r"(?<![\w.`])`?[A-Za-z_]\w*`?\.`?[A-Za-z_]\w*`?\.`?[A-Za-z_]\w*`?(?![\w.`])"
)
_SQL_NOISE = re.compile(r"--[^\n]*|/\*.*?\*/|'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"", re.DOTALL)


class LoadGroupError(MetadataError):
    """A load group is invalid or cannot be executed as a dependency graph."""


@dataclass(frozen=True)
class LoadGroup:
    group_id: str
    description: str
    pipeline_ids: tuple[str, ...]


@dataclass(frozen=True)
class PipelineTask:
    """One pipeline in topological order with its resolved upstream tasks."""

    pipeline_id: str
    definition_path: Path
    definition: PipelineDefinition
    depends_on: tuple[str, ...]
    inferred_dependencies: tuple[str, ...]
    external_inputs: tuple[str, ...]


def load_group(path: Path) -> LoadGroup:
    document = MetadataLoader().load_file(path)
    if set(document) - {"id", "description", "pipelines"}:
        raise LoadGroupError(f"{path.name}: allowed keys are id, description, pipelines")
    group_id = document.get("id")
    description = document.get("description", "")
    pipelines = document.get("pipelines")
    if not isinstance(group_id, str) or not _GROUP_ID.fullmatch(group_id):
        raise LoadGroupError(f"{path.name}: id must be lowercase letters, digits, or '_'")
    if not isinstance(description, str):
        raise LoadGroupError(f"{path.name}: description must be a string")
    if (
        not isinstance(pipelines, list)
        or not pipelines
        or not all(isinstance(item, str) for item in pipelines)
        or len(set(pipelines)) != len(pipelines)
    ):
        raise LoadGroupError(f"{path.name}: pipelines must be a non-empty list of unique IDs")
    return LoadGroup(group_id, description, tuple(pipelines))


def logical_target(definition: PipelineDefinition) -> str:
    return (
        f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
    )


def logical_inputs(definition: PipelineDefinition) -> tuple[str, ...]:
    """Tables a definition declares it reads, in declaration order."""
    inputs: list[str] = []
    source = definition.document["source"]
    if (
        isinstance(source, Mapping)
        and source.get("type") == "delta"
        and isinstance(source.get("object"), str)
    ):
        inputs.append(str(source["object"]))
    transformations = definition.document["transformations"]
    for operation in transformations if isinstance(transformations, Sequence) else ():
        if not isinstance(operation, Mapping) or operation.get("operation") != "sql_model":
            continue
        parameters = operation.get("parameters")
        model_inputs = parameters.get("inputs") if isinstance(parameters, Mapping) else None
        if isinstance(model_inputs, Mapping):
            inputs.extend(str(table) for table in model_inputs.values())
    return tuple(dict.fromkeys(inputs))


def runnable_issue(definition: PipelineDefinition) -> str | None:
    """Explain why a definition cannot run unattended in a load group."""
    if not definition.enabled:
        return "is disabled"
    rules = bool(definition.document["quality_rules"])
    if definition.target_layer == "bronze":
        if definition.ingestion_mode == "autoloader" or definition.load_mode == "full":
            return None
        return (
            "is an ordered-batch Bronze load that needs caller-supplied batches; "
            "use Auto Loader ingestion in load groups"
        )
    if definition.target_layer == "silver":
        load = definition.document["load"]
        if rules and isinstance(load, Mapping) and load.get("change_detection") is not None:
            return "uses a Silver change-detection strategy that does not run quality rules yet"
    return None


def build_graph(
    group: LoadGroup,
    definitions: Mapping[str, tuple[Path, PipelineDefinition]],
) -> tuple[PipelineTask, ...]:
    """Resolve, validate, and topologically order a group's pipelines."""
    missing = [pid for pid in group.pipeline_ids if pid not in definitions]
    if missing:
        raise LoadGroupError(f"load group {group.group_id!r} references unknown pipelines: "
                             + ", ".join(missing))
    members = {pid: definitions[pid] for pid in group.pipeline_ids}
    problems = [
        f"{pid} {issue}"
        for pid, (_, definition) in members.items()
        if (issue := runnable_issue(definition)) is not None
    ]
    if problems:
        raise LoadGroupError(f"load group {group.group_id!r}: " + "; ".join(problems))

    producers: dict[str, str] = {}
    for pid, (_, definition) in members.items():
        target = logical_target(definition).casefold()
        if target in producers:
            raise LoadGroupError(
                f"load group {group.group_id!r}: {producers[target]} and {pid} both write "
                f"{logical_target(definition)}; a table must have one writer"
            )
        producers[target] = pid

    upstream: dict[str, tuple[str, ...]] = {}
    inferred: dict[str, tuple[str, ...]] = {}
    external: dict[str, tuple[str, ...]] = {}
    for pid, (_, definition) in members.items():
        outside = [dep for dep in definition.dependencies if dep not in members]
        if outside:
            raise LoadGroupError(
                f"{pid} depends on {', '.join(outside)}, which is not in load group "
                f"{group.group_id!r}; add it or start the group from that table's update"
            )
        reads = logical_inputs(definition)
        inferred[pid] = tuple(
            producers[table.casefold()]
            for table in reads
            if table.casefold() in producers and producers[table.casefold()] != pid
        )
        external[pid] = tuple(table for table in reads if table.casefold() not in producers)
        upstream[pid] = tuple(sorted(set(definition.dependencies) | set(inferred[pid])))

    order = _topological_order(group.group_id, upstream)
    return tuple(
        PipelineTask(
            pid, members[pid][0], members[pid][1], upstream[pid],
            tuple(sorted(set(inferred[pid]))), external[pid],
        )
        for pid in order
    )


def undeclared_table_references(sql: str) -> tuple[str, ...]:
    """Return three-part names in SQL text, which bypass declared inputs.

    Gold models should read only registered input aliases so that lineage, and
    therefore the dependency graph, is complete. Struct field access such as
    ``alias.struct.field`` can also match; review reported names.
    """
    stripped = _SQL_NOISE.sub(" ", sql)
    return tuple(dict.fromkeys(match.group(0) for match in _THREE_PART_NAME.finditer(stripped)))


def _topological_order(group_id: str, upstream: Mapping[str, tuple[str, ...]]) -> list[str]:
    remaining = {pid: len(deps) for pid, deps in upstream.items()}
    downstream: dict[str, list[str]] = {pid: [] for pid in upstream}
    for pid, deps in upstream.items():
        for dep in deps:
            downstream[dep].append(pid)
    ready = [pid for pid, count in remaining.items() if count == 0]
    heapq.heapify(ready)
    order: list[str] = []
    while ready:
        pid = heapq.heappop(ready)
        order.append(pid)
        for child in downstream[pid]:
            remaining[child] -= 1
            if remaining[child] == 0:
                heapq.heappush(ready, child)
    if len(order) != len(upstream):
        cyclic = sorted(pid for pid, count in remaining.items() if count > 0)
        raise LoadGroupError(
            f"load group {group_id!r} has a dependency cycle among: {', '.join(cyclic)}"
        )
    return order
