"""Create and refresh metadata-defined standalone materialized views."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Protocol

from databricks_metadata_etl.metadata import GoldProcessingError, PipelineDefinition

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LEADING_COMMENT = re.compile(
    r"^\s*(?:(?:--[^\n]*(?:\n|$))|(?:/\*.*?\*/))*\s*",
    re.DOTALL,
)
_SQL_NOISE = re.compile(
    r"--[^\n]*|/\*.*?\*/|'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"",
    re.DOTALL,
)
_THREE_PART_NAME = re.compile(
    r"(?<![\w.`])`?[A-Za-z_]\w*`?\.`?[A-Za-z_]\w*`?\.`?[A-Za-z_]\w*`?(?![\w.`])"
)


class MaterializedViewSparkSession(Protocol):
    @property
    def catalog(self): ...

    def sql(
        self, sqlQuery: str, args: dict[str, object] | None = None
    ) -> object: ...


class MaterializedViewSink:
    """Execute Databricks' managed materialized-view lifecycle."""

    def write(
        self,
        spark: MaterializedViewSparkSession,
        definition: PipelineDefinition,
        model_sql: str,
        table_inputs: Mapping[str, str],
        arguments: Mapping[str, object],
    ) -> str:
        target = (
            f"{definition.target_catalog}.{definition.target_schema}."
            f"{definition.target_table}"
        )
        existed = spark.catalog.tableExists(target)
        refresh = definition.document["target"]
        if not isinstance(refresh, Mapping):
            raise GoldProcessingError("Gold target metadata is invalid")
        refresh = refresh.get("refresh")
        if not isinstance(refresh, Mapping):
            raise GoldProcessingError("materialized view refresh metadata is missing")
        policy = refresh.get("policy", "auto")
        if policy not in {"auto", "incremental"}:
            raise GoldProcessingError("materialized view refresh policy is invalid")
        statement = materialized_view_statement(
            target, model_sql, table_inputs, str(policy)
        )
        spark.sql(statement, dict(arguments))
        return (
            "materialized_view_refreshed"
            if existed
            else "materialized_view_created"
        )


def materialized_view_statement(
    target: str,
    model_sql: str,
    table_inputs: Mapping[str, str],
    policy: str,
) -> str:
    """Build a safe persistent MV query from declared SQL aliases and tables."""
    if policy not in {"auto", "incremental"}:
        raise GoldProcessingError("materialized view refresh policy is invalid")
    target_name = _qualified_name(target, "materialized view target")
    inputs = tuple(table_inputs.items())
    if not inputs:
        raise GoldProcessingError("materialized views require at least one declared input")
    ctes: list[str] = []
    for alias, table in inputs:
        if not _IDENTIFIER.fullmatch(alias):
            raise GoldProcessingError("materialized view input aliases are invalid")
        ctes.append(f"{_q(alias)} AS (SELECT * FROM {_qualified_name(table, 'input')})")

    body = _LEADING_COMMENT.sub("", model_sql).strip()
    if not body:
        raise GoldProcessingError("SQL model is empty")
    visible = _SQL_NOISE.sub(" ", body)
    direct_references = tuple(
        dict.fromkeys(
            match.group(0) for match in _THREE_PART_NAME.finditer(visible)
        )
    )
    if direct_references:
        raise GoldProcessingError(
            "SQL model references physical table names directly; "
            "declare model inputs in metadata instead"
        )
    for alias, _ in inputs:
        if re.search(
            rf"(?:\bWITH\b|,)\s*`?{re.escape(alias)}`?\s*"
            rf"(?:\([^)]*\)\s*)?AS\b",
            visible,
            re.IGNORECASE,
        ):
            raise GoldProcessingError(
                f"SQL model defines CTE {alias!r}, which shadows a declared input alias"
            )
    if re.match(r"^WITH\b", body, re.IGNORECASE):
        model_query = "WITH " + ",\n".join(ctes) + ",\n" + body[4:].lstrip()
    else:
        model_query = "WITH " + ",\n".join(ctes) + "\n" + body
    policy_clause = (
        "REFRESH POLICY INCREMENTAL\n" if policy == "incremental" else ""
    )
    return (
        f"CREATE OR REFRESH MATERIALIZED VIEW {target_name}\n"
        f"{policy_clause}AS\n{model_query}"
    )


def _qualified_name(value: str, label: str) -> str:
    parts = value.split(".")
    if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
        raise GoldProcessingError(f"{label} must be a safe three-part table name")
    return ".".join(_q(part) for part in parts)


def _q(identifier: str) -> str:
    return f"`{identifier}`"
