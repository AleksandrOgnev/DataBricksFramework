"""JSON Schema and cross-field validation for pipeline definitions."""

import heapq
import json
import re
from collections.abc import Collection, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from databricks_metadata_etl.metadata.errors import (
    MetadataSchemaError,
    ValidationIssue,
)

_SQL_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SENSITIVE_KEY = re.compile(
    r"(?:password|secret|token|credential|private[_-]?key|"
    r"access[_-]?key|api[_-]?key|connection[_-]?string)",
    re.IGNORECASE,
)


def _json_pointer(parts: Sequence[object]) -> str:
    if not parts:
        return "/"
    escaped = (str(part).replace("~", "~0").replace("/", "~1") for part in parts)
    return "/" + "/".join(escaped)


def _mapping(value: object) -> Mapping[str, object] | None:
    if isinstance(value, Mapping) and all(isinstance(key, str) for key in value):
        return value
    return None


_WATERMARK_COLUMN_TYPES = {"timestamp": {"timestamp"}, "integer": {"integer", "long"}}


def _refresh_issues(
    target: Mapping[str, object], document: Mapping[str, object]
) -> list[ValidationIssue]:
    """Check a Gold refresh against its target and quality contracts."""
    refresh = cast(Mapping[str, object], target["refresh"])
    issues: list[ValidationIssue] = []

    def issue(code: str, message: str) -> None:
        issues.append(ValidationIssue("/target/refresh", code, message))

    strategy = refresh.get("strategy")
    if strategy == "window_replace":
        if target["layer"] != "gold" or target["write_mode"] != "overwrite":
            issue(
                "refresh_contract",
                "window_replace requires a Gold target with write_mode overwrite",
            )
        output_schema = _mapping(target.get("output_schema"))
        columns = output_schema.get("columns") if output_schema else None
        declared = {
            str(column["name"]): str(column["type"])
            for column in (columns if isinstance(columns, Sequence) else ())
            if isinstance(column, Mapping)
        }
        if declared.get(str(refresh["column"])) not in {"date", "timestamp"}:
            issue(
                "refresh_column_invalid",
                "the window column must be a date or timestamp column "
                "in target.output_schema",
            )
    elif strategy == "materialized_view":
        if target["layer"] != "gold" or target["write_mode"] != "managed":
            issue(
                "refresh_contract",
                "materialized_view requires a Gold target with write_mode managed",
            )
        if _mapping(target.get("output_schema")) is None:
            issue(
                "materialized_view_schema_required",
                "materialized_view processing requires target.output_schema",
            )
        if target.get("partition_by") or target.get("cluster_by"):
            issue(
                "materialized_view_layout_unsupported",
                "materialized_view targets cannot declare partition_by or cluster_by",
            )
        if target.get("key_validation") is not None:
            issue(
                "materialized_view_key_validation_unsupported",
                "materialized_view targets cannot declare merge key validation",
            )
        if target["schema_evolution"] != "strict":
            issue(
                "materialized_view_schema_evolution",
                "materialized_view targets require strict schema_evolution",
            )
        load = _mapping(document.get("load"))
        primary_key = load.get("primary_key") if load else None
        if isinstance(primary_key, Sequence) and len(primary_key) != 0:
            issue(
                "materialized_view_primary_key_unsupported",
                "materialized_view targets must declare an empty load.primary_key",
            )
    if target.get("history") is not None:
        issue(
            "refresh_history_unsupported",
            "Gold refresh strategies cannot be combined with SCD2 history",
        )
    rules = document.get("quality_rules")
    if isinstance(rules, Sequence) and any(
        isinstance(rule, Mapping) and rule.get("action") == "quarantine" for rule in rules
    ):
        issue(
            "refresh_quarantine_unsupported",
            "quarantine would remove rows from a replaced window; use fail or warn",
        )
    return issues


def _physical_layout_issues(target: Mapping[str, object]) -> list[ValidationIssue]:
    """Check clustering and key-validation settings against the target contract."""
    issues: list[ValidationIssue] = []
    cluster_by = target.get("cluster_by")
    if isinstance(cluster_by, Sequence) and cluster_by:
        if target.get("partition_by"):
            issues.append(ValidationIssue(
                "/target/cluster_by", "cluster_by_with_partition_by",
                "liquid clustering and partitioning cannot be combined",
            ))
        output_schema = _mapping(target.get("output_schema"))
        raw_columns = output_schema.get("columns") if output_schema else None
        if isinstance(raw_columns, Sequence):
            declared = {
                str(column["name"]) for column in raw_columns if isinstance(column, Mapping)
            }
            missing = [str(name) for name in cluster_by if name not in declared]
            if missing:
                issues.append(ValidationIssue(
                    "/target/cluster_by", "cluster_by_unknown_column",
                    "clustering columns must be declared in target.output_schema: "
                    + ", ".join(missing),
                ))
    if target.get("key_validation") == "matched" and target.get("history") is not None:
        issues.append(ValidationIssue(
            "/target/key_validation", "key_validation_history_unsupported",
            "matched key validation is not supported for SCD2 history targets yet",
        ))
    return issues


def _source_column_issues(
    source: Mapping[str, object], load: Mapping[str, object], ingestion: object
) -> list[ValidationIssue]:
    """Check declared file-source column types against the load contract."""
    raw = source.get("columns")
    if not isinstance(raw, Sequence):
        return []
    columns = [column for column in raw if isinstance(column, Mapping)]
    if ingestion != "autoloader":
        return [ValidationIssue(
            "/source/columns", "source_columns_unsupported",
            "declared source column types are currently supported only for Auto Loader",
        )]
    issues: list[ValidationIssue] = []
    names = [str(column["name"]) for column in columns]
    if len({name.casefold() for name in names}) != len(names):
        issues.append(ValidationIssue(
            "/source/columns", "duplicate_source_column",
            "declared source column names must be unique (case-insensitive)",
        ))
    if any(name.casefold() == "_rescued_data" or name.startswith("_ingest_") for name in names):
        issues.append(ValidationIssue(
            "/source/columns", "reserved_source_column",
            "declared source columns must not use framework or Auto Loader reserved names",
        ))
    declared = {str(column["name"]): str(column["type"]) for column in columns}
    watermark = _mapping(load.get("watermark"))
    if watermark is not None and str(watermark["column"]) in declared:
        allowed = _WATERMARK_COLUMN_TYPES.get(str(watermark["type"]), set())
        if declared[str(watermark["column"])] not in allowed:
            issues.append(ValidationIssue(
                "/source/columns", "watermark_column_type_mismatch",
                "the watermark column's declared type must match load.watermark.type",
            ))
    return issues


def _safe_schema_message(error: Any) -> str:
    keyword = error.validator
    if keyword == "required":
        instance = error.instance
        missing = [
            name for name in error.validator_value if name not in instance
        ] if isinstance(instance, Mapping) else []
        return "missing required properties: " + ", ".join(sorted(missing))
    if keyword == "additionalProperties":
        return "contains properties not defined by the schema"
    if keyword == "type":
        expected = error.validator_value
        if isinstance(expected, list):
            expected = " or ".join(str(item) for item in expected)
        return f"must be of type {expected}"
    if keyword == "enum":
        return "must be one of the configured allowed values"
    if keyword == "const":
        return f"must equal the configured constant {error.validator_value!r}"
    if keyword == "pattern":
        return "does not match the required format"
    if keyword in {"minimum", "maximum", "minItems", "maxItems", "minLength"}:
        return f"violates the {keyword} constraint"
    if keyword == "uniqueItems":
        return "must not contain duplicate values"
    return f"violates the {keyword} constraint"


class MetadataValidator:
    """Validate metadata structure and pipeline-level semantic invariants."""

    def __init__(
        self,
        schema_path: Path,
        *,
        allowed_catalogs: Collection[str] | None = None,
        allowed_code_refs: Collection[str] = (),
    ) -> None:
        self._allowed_catalogs = (
            frozenset(allowed_catalogs) if allowed_catalogs is not None else None
        )
        self._allowed_code_refs = frozenset(allowed_code_refs)
        try:
            schema = json.loads(schema_path.read_text(encoding="utf-8"))
            Draft202012Validator.check_schema(schema)
        except (OSError, UnicodeError, ValueError, SchemaError) as exc:
            raise MetadataSchemaError(
                f"unable to load valid JSON Schema from {schema_path}"
            ) from exc
        self._schema_validator = Draft202012Validator(schema)

    def validate_document(self, document: object) -> tuple[ValidationIssue, ...]:
        """Return structural and semantic issues without exposing field values."""
        errors = sorted(
            self._schema_validator.iter_errors(document),
            key=lambda error: (tuple(map(str, error.absolute_path)), error.validator),
        )
        if errors:
            return tuple(
                ValidationIssue(
                    path=_json_pointer(tuple(error.absolute_path)),
                    code=f"schema_{error.validator}",
                    message=_safe_schema_message(error),
                )
                for error in errors
            )

        root = _mapping(document)
        if root is None:
            return (ValidationIssue("/", "schema_type", "must be a JSON object"),)
        return tuple(self._semantic_issues(root))

    def validate_collection(
        self,
        documents: Sequence[Mapping[str, object]],
    ) -> tuple[ValidationIssue, ...]:
        """Validate definitions together, including dependency references/cycles."""
        issues: list[ValidationIssue] = []
        by_id: dict[str, Mapping[str, object]] = {}
        duplicate_ids: set[str] = set()

        for index, document in enumerate(documents):
            document_issues = self.validate_document(document)
            if document_issues:
                issues.extend(
                    ValidationIssue(
                        path=f"/documents/{index}{issue.path.removeprefix('/')}",
                        code=issue.code,
                        message=issue.message,
                    )
                    for issue in document_issues
                )
                continue
            pipeline = _mapping(document["pipeline"])
            if pipeline is None:
                continue
            pipeline_id = str(pipeline["id"])
            if pipeline_id in by_id:
                duplicate_ids.add(pipeline_id)
                issues.append(
                    ValidationIssue(
                        f"/documents/{index}/pipeline/id",
                        "duplicate_pipeline_id",
                        "pipeline IDs must be unique in a metadata collection",
                    )
                )
            else:
                by_id[pipeline_id] = document

        for pipeline_id, document in by_id.items():
            pipeline = _mapping(document["pipeline"])
            if pipeline is None:
                continue
            for dependency in cast(Sequence[object], pipeline["dependencies"]):
                if dependency not in by_id and dependency not in duplicate_ids:
                    issues.append(
                        ValidationIssue(
                            f"/pipelines/{pipeline_id}/dependencies",
                            "unknown_dependency",
                            "references a pipeline ID not present in the collection",
                        )
                    )

        issues.extend(self._dependency_cycle_issues(by_id))
        return tuple(
            sorted(issues, key=lambda issue: (issue.path, issue.code, issue.message))
        )

    def order_by_dependencies(
        self,
        documents: Sequence[Mapping[str, object]],
    ) -> tuple[Mapping[str, object], ...]:
        """Return definitions in deterministic dependency-first order."""
        by_id: dict[str, Mapping[str, object]] = {}
        for document in documents:
            pipeline = _mapping(document["pipeline"])
            if pipeline is not None:
                by_id[str(pipeline["id"])] = document

        indegree: dict[str, int] = {}
        dependents: dict[str, list[str]] = {pipeline_id: [] for pipeline_id in by_id}
        for pipeline_id, document in by_id.items():
            pipeline = cast(Mapping[str, object], _mapping(document["pipeline"]))
            indegree[pipeline_id] = sum(
                1
                for dependency in cast(list[str], pipeline["dependencies"])
                if dependency in by_id
            )
            for dependency in cast(list[str], pipeline["dependencies"]):
                if dependency in dependents:
                    dependents[dependency].append(pipeline_id)

        ready = [pipeline_id for pipeline_id, count in indegree.items() if count == 0]
        heapq.heapify(ready)
        ordered_ids: list[str] = []
        while ready:
            pipeline_id = heapq.heappop(ready)
            ordered_ids.append(pipeline_id)
            for dependent in sorted(dependents[pipeline_id]):
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    heapq.heappush(ready, dependent)
        return tuple(by_id[pipeline_id] for pipeline_id in ordered_ids)

    def _semantic_issues(
        self,
        document: Mapping[str, object],
    ) -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []
        source = _mapping(document["source"])
        target = _mapping(document["target"])
        load = _mapping(document["load"])
        if source is None or target is None or load is None:
            return issues

        source_type = source["type"]
        ingestion = load.get("ingestion", "batch")
        issues.extend(_source_column_issues(source, load, ingestion))
        issues.extend(_physical_layout_issues(target))
        if ingestion == "autoloader":
            if source_type not in {"csv", "json", "parquet"}:
                issues.append(
                    ValidationIssue(
                        "/load/ingestion",
                        "autoloader_source_type_unsupported",
                        "Auto Loader ingestion requires a CSV, JSON, or Parquet source",
                    )
                )
            if target["layer"] != "bronze":
                issues.append(
                    ValidationIssue(
                        "/load/ingestion",
                        "autoloader_layer_unsupported",
                        "Auto Loader ingestion currently supports Bronze targets only",
                    )
                )
            if load["mode"] != "incremental" or target["write_mode"] != "merge":
                issues.append(
                    ValidationIssue(
                        "/load/ingestion",
                        "autoloader_load_contract",
                        "Auto Loader ingestion requires an incremental merge load",
                    )
                )
            if not load["primary_key"] or load.get("watermark") is None:
                issues.append(
                    ValidationIssue(
                        "/load/ingestion",
                        "autoloader_ordering_required",
                        "Auto Loader ingestion requires primary keys and a source watermark",
                    )
                )
            if target["schema_evolution"] != "strict":
                issues.append(
                    ValidationIssue(
                        "/target/schema_evolution",
                        "autoloader_schema_contract",
                        "Auto Loader ingestion requires strict target schema evolution",
                    )
                )
            if load.get("change_detection") is not None:
                issues.append(
                    ValidationIssue(
                        "/load/change_detection",
                        "autoloader_change_detection_unsupported",
                        "Bronze Auto Loader ingestion does not use Silver change detection",
                    )
                )
            if document["transformations"]:
                issues.append(
                    ValidationIssue(
                        "/load/ingestion",
                        "autoloader_operations_unsupported",
                        "Auto Loader Bronze ingestion does not execute transformations",
                    )
                )
            if any(
                isinstance(rule, Mapping) and rule.get("action") == "quarantine"
                for rule in cast(Sequence[object], document["quality_rules"])
            ):
                issues.append(
                    ValidationIssue(
                        "/quality_rules",
                        "autoloader_quarantine_unsupported",
                        "Auto Loader quality does not support quarantine across "
                        "checkpointed micro-batches; use fail or warn",
                    )
                )
        change_detection = _mapping(load.get("change_detection"))
        if (
            change_detection is not None
            and change_detection.get("strategy") == "delta_cdf"
            and source_type != "delta"
        ):
            issues.append(
                ValidationIssue(
                    "/load/change_detection/strategy",
                    "change_detection_source_mismatch",
                    "Delta CDF change detection requires a Delta source",
                )
            )
        if change_detection is not None and change_detection.get("strategy") == "watermark":
            watermark = _mapping(load.get("watermark"))
            if watermark is None:
                issues.append(
                    ValidationIssue(
                        "/load/watermark",
                        "watermark_required",
                        "watermark change detection requires load.watermark",
                    )
                )
            elif watermark["type"] == "integer" and "lookback_minutes" in watermark:
                issues.append(
                    ValidationIssue(
                        "/load/watermark/lookback_minutes",
                        "watermark_lookback_unsupported",
                        "lookback_minutes applies only to timestamp watermarks",
                    )
                )
            elif watermark["type"] == "timestamp" and "lookback_value" in watermark:
                issues.append(
                    ValidationIssue(
                        "/load/watermark/lookback_value",
                        "watermark_lookback_unsupported",
                        "lookback_value applies only to integer watermarks",
                    )
                )
            if source_type != "delta":
                issues.append(
                    ValidationIssue(
                        "/load/change_detection/strategy",
                        "change_detection_source_mismatch",
                        "watermark change detection in Silver requires a Delta source",
                    )
                )
        if change_detection is not None and change_detection.get("strategy") in {
            "batch_sequence", "hash", "full_snapshot"
        }:
            strategy = change_detection["strategy"]
            if source_type != "delta":
                issues.append(
                    ValidationIssue(
                        "/load/change_detection/strategy",
                        "change_detection_source_mismatch",
                        f"{strategy} change detection requires a Delta source",
                    )
                )
            if "watermark" in load:
                issues.append(
                    ValidationIssue(
                        "/load/watermark",
                        "watermark_unsupported",
                        f"{strategy} change detection does not use load.watermark",
                    )
                )
        if change_detection is not None and "sequence_column" in change_detection and (
            change_detection.get("strategy") != "batch_sequence"
        ):
            issues.append(
                ValidationIssue(
                    "/load/change_detection/sequence_column",
                    "sequence_column_unsupported",
                    "sequence_column applies only to batch_sequence change detection",
                )
            )
        if change_detection is not None and "delete_policy" in change_detection and (
            change_detection.get("strategy") not in {"delta_cdf", "hash", "full_snapshot"}
        ):
            issues.append(
                ValidationIssue(
                    "/load/change_detection/delete_policy",
                    "delete_policy_unsupported",
                    "delete_policy applies only to delta_cdf, hash, and full_snapshot "
                    "change detection",
                )
            )
        if source_type in {"csv", "json", "parquet"} and not source.get("path"):
            issues.append(
                ValidationIssue(
                    "/source/path",
                    "source_path_required",
                    "file-based sources require a path",
                )
            )
        elif source_type == "jdbc" and not source.get("object"):
            issues.append(
                ValidationIssue(
                    "/source/object",
                    "source_object_required",
                    "JDBC sources require a source object",
                )
            )
        elif source_type in {"delta", "api"} and not (
            source.get("path") or source.get("object")
        ):
            issues.append(
                ValidationIssue(
                    "/source",
                    "source_locator_required",
                    "Delta and API sources require a path or source object",
                )
            )
        source_object = source.get("object")
        if source_object and not all(
            _SQL_IDENTIFIER.fullmatch(part) for part in str(source_object).split(".")
        ):
            issues.append(
                ValidationIssue(
                    "/source/object",
                    "unsafe_source_object",
                    "source object must be a dot-separated SQL identifier, not a query or expression",
                )
            )

        primary_key = cast(Sequence[str], load["primary_key"])
        if target["write_mode"] == "merge" and not primary_key:
            issues.append(
                ValidationIssue(
                    "/load/primary_key",
                    "merge_key_required",
                    "merge writes require at least one primary key column",
                )
            )
        refresh = _mapping(target.get("refresh"))
        if target["write_mode"] == "overwrite" and refresh is None:
            issues.append(
                ValidationIssue(
                    "/target/write_mode",
                    "overwrite_not_supported",
                    "overwrite requires an explicit replacement scope (target.refresh)",
                )
            )
        if target["write_mode"] == "managed" and (
            refresh is None or refresh.get("strategy") != "materialized_view"
        ):
            issues.append(
                ValidationIssue(
                    "/target/write_mode",
                    "managed_write_requires_materialized_view",
                    "managed writes require target.refresh.strategy materialized_view",
                )
            )
        if refresh is not None:
            issues.extend(_refresh_issues(target, document))

        catalog = target["catalog"]
        if (
            not _SQL_IDENTIFIER.fullmatch(str(catalog))
            or not _SQL_IDENTIFIER.fullmatch(str(target["target_schema"]))
            or not _SQL_IDENTIFIER.fullmatch(str(target["table"]))
        ):
            issues.append(
                ValidationIssue(
                    "/target",
                    "unsafe_target_identifier",
                    "catalog, schema, and table must use letters, digits, or underscores and start with a letter or underscore",
                )
            )
        if (
            self._allowed_catalogs is not None
            and catalog not in self._allowed_catalogs
        ):
            issues.append(
                ValidationIssue(
                    "/target/catalog",
                    "catalog_not_allowed",
                    "catalog is not in the configured allowlist",
                )
            )

        target_layer = target["layer"]
        output_schema = _mapping(target.get("output_schema"))
        if output_schema is not None:
            columns = cast(Sequence[Mapping[str, object]], output_schema["columns"])
            names = [str(column["name"]) for column in columns]
            if len({name.casefold() for name in names}) != len(names):
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "duplicate_schema_column",
                        "output schema columns must be unique",
                    )
                )
            roles: dict[str, list[str]] = {}
            for column in columns:
                roles.setdefault(str(column["role"]), []).append(str(column["name"]))
            primary_columns = roles.get("primary_key", [])
            business_columns = roles.get("business_key", [])
            declared_keys = primary_columns or business_columns
            if declared_keys and set(declared_keys) != set(primary_key):
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "schema_primary_key_mismatch",
                        "load.primary_key must match primary_key roles, or business_key roles when no primary key roles are declared",
                    )
                )
            missing_columns = sorted(set(primary_key) - set(names))
            if missing_columns:
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "schema_merge_key_missing",
                        "load.primary_key columns must exist in the output schema",
                    )
                )
            if target["write_mode"] != "merge" and (
                business_columns or roles.get("scd1") or roles.get("scd2")
            ):
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "column_roles_require_merge",
                        "business key and SCD roles require target write_mode merge",
                    )
                )
            if target["write_mode"] == "managed" and any(
                role != "operational" for role in roles
            ):
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "materialized_view_column_roles_unsupported",
                        "materialized_view schemas support only operational column roles",
                    )
                )
            if target["write_mode"] == "managed" and any(
                column.get("source", True) is False for column in columns
            ):
                issues.append(
                    ValidationIssue(
                        "/target/output_schema/columns",
                        "materialized_view_generated_column_unsupported",
                        "materialized_view output columns must be supplied by the SQL model",
                    )
                )
        history = _mapping(target.get("history"))
        if (
            output_schema is not None
            and roles.get("scd2")
            and history is None
        ):
            issues.append(
                ValidationIssue(
                    "/target/history",
                    "history_required",
                    "SCD2 column roles require target.history metadata",
                )
            )
        if history is not None:
            if (
                history.get("input_scope", "full") == "changed_keys"
                and history.get("delete_policy") != "ignore"
            ):
                issues.append(
                    ValidationIssue(
                        "/target/history/delete_policy",
                        "changed_keys_delete_policy_unsupported",
                        "changed_keys history requires delete_policy ignore; "
                        "missing source keys are outside the recompute scope",
                    )
                )
            if output_schema is None:
                issues.append(
                    ValidationIssue(
                        "/target/history",
                        "history_schema_required",
                        "history processing requires target.output_schema",
                    )
                )
            else:
                output_columns = cast(Sequence[Mapping[str, object]], output_schema["columns"])
                columns_by_name = {str(column["name"]): column for column in output_columns}
                system_names = {
                    str(history["effective_from_column"]),
                    str(history["effective_to_column"]),
                    str(history["current_flag_column"]),
                    str(history["surrogate_key_column"]),
                }
                missing_system = system_names - set(columns_by_name)
                if missing_system:
                    issues.append(
                        ValidationIssue(
                            "/target/history",
                            "history_column_missing",
                            "history columns must exist in target.output_schema",
                        )
                    )
                else:
                    surrogate = columns_by_name[str(history["surrogate_key_column"])]
                    if surrogate.get("role") != "primary_key" or surrogate.get("source", True):
                        issues.append(
                            ValidationIssue(
                                "/target/history/surrogate_key_column",
                                "invalid_surrogate_contract",
                                "SCD2 surrogate key must be a generated primary_key column with source false",
                            )
                        )
                    for field in (
                        "effective_from_column",
                        "effective_to_column",
                        "current_flag_column",
                    ):
                        column = columns_by_name[str(history[field])]
                        if column.get("role") != "operational" or column.get("source", True):
                            issues.append(
                                ValidationIssue(
                                    f"/target/history/{field}",
                                    "invalid_history_column_role",
                                    "history columns must be generated operational columns with source false",
                                )
                            )
                if not roles.get("business_key"):
                    issues.append(
                        ValidationIssue(
                            "/target/output_schema/columns",
                            "business_key_required",
                            "SCD2 requires at least one business_key column",
                        )
                    )
                if not roles.get("scd2"):
                    issues.append(
                        ValidationIssue(
                            "/target/output_schema/columns",
                            "scd2_attribute_required",
                            "SCD2 requires at least one scd2 column",
                        )
                    )

        transformations = cast(Sequence[object], document["transformations"])
        for index, transformation in enumerate(transformations):
            operation = _mapping(transformation)
            if operation is None:
                continue
            if operation["stage"] != target_layer:
                issues.append(
                    ValidationIssue(
                        f"/transformations/{index}/stage",
                        "stage_target_mismatch",
                        "each pipeline definition writes to one medallion layer; transformation stage must match its target layer",
                    )
                )
            if operation["operation"] in {"registered_transform", "sql_model"}:
                code_ref = operation.get("code_ref")
                if not isinstance(code_ref, str) or not code_ref:
                    issues.append(
                        ValidationIssue(
                            f"/transformations/{index}/code_ref",
                            "code_ref_required",
                            "registered transforms and SQL models require an allowlisted code reference",
                        )
                    )
                elif code_ref not in self._allowed_code_refs:
                    issues.append(
                        ValidationIssue(
                            f"/transformations/{index}/code_ref",
                            "code_ref_not_allowed",
                            "code reference is not in the configured allowlist",
                        )
                    )
            if operation["operation"] == "sql_model" and target_layer != "gold":
                issues.append(
                    ValidationIssue(
                        f"/transformations/{index}/operation",
                        "sql_model_stage_unsupported",
                        "SQL models are currently supported only for Gold pipelines",
                    )
                )

        quality_rules = cast(Sequence[object], document["quality_rules"])
        reference_aliases: set[str] = set()
        source_id = source.get("id")
        if isinstance(source_id, str):
            reference_aliases.add(source_id)
        for transformation in transformations:
            operation = _mapping(transformation)
            if operation is None or operation.get("operation") != "sql_model":
                continue
            parameters = _mapping(operation.get("parameters"))
            inputs = _mapping(parameters.get("inputs")) if parameters else None
            if inputs is not None:
                reference_aliases.update(
                    alias for alias in inputs if isinstance(alias, str)
                )
        for index, rule in enumerate(quality_rules):
            quality_rule = _mapping(rule)
            if quality_rule is not None and quality_rule["stage"] != target_layer:
                issues.append(
                    ValidationIssue(
                        f"/quality_rules/{index}/stage",
                        "stage_target_mismatch",
                        "quality rule stage must match this pipeline's target layer",
                    )
                )
            if quality_rule is None or quality_rule.get("type") != "referential_integrity":
                continue
            rule_columns = quality_rule.get("columns")
            parameters = _mapping(quality_rule.get("parameters"))
            reference_input = parameters.get("input") if parameters else None
            reference_column = parameters.get("column") if parameters else None
            path = f"/quality_rules/{index}"
            if target_layer != "gold":
                issues.append(
                    ValidationIssue(
                        path,
                        "referential_integrity_stage_unsupported",
                        "referential_integrity is currently supported only for "
                        "Gold SQL models with declared inputs",
                    )
                )
            if (
                not isinstance(rule_columns, Sequence)
                or isinstance(rule_columns, str)
                or len(rule_columns) != 1
                or parameters is None
                or set(parameters) != {"input", "column"}
                or not isinstance(reference_input, str)
                or not isinstance(reference_column, str)
                or not _SQL_IDENTIFIER.fullmatch(reference_input)
                or not _SQL_IDENTIFIER.fullmatch(reference_column)
            ):
                issues.append(
                    ValidationIssue(
                        f"{path}/parameters",
                        "referential_integrity_contract",
                        "referential_integrity requires one output column and "
                        "identifier parameters input and column",
                    )
                )
            elif reference_input not in reference_aliases:
                issues.append(
                    ValidationIssue(
                        f"{path}/parameters/input",
                        "referential_integrity_input_unknown",
                        "referential_integrity input must name the source ID or "
                        "a declared Gold SQL model input alias",
                    )
                )

        issues.extend(self._sensitive_key_issues(document))
        return issues

    def _sensitive_key_issues(self, value: object, path: str = "") -> list[ValidationIssue]:
        issues: list[ValidationIssue] = []
        if isinstance(value, Mapping):
            for key, child in value.items():
                child_path = f"{path}/{str(key).replace('~', '~0').replace('/', '~1')}"
                if (
                    isinstance(key, str)
                    and key != "connection_ref"
                    and _SENSITIVE_KEY.search(key)
                ):
                    issues.append(
                        ValidationIssue(
                            child_path,
                            "sensitive_field_not_allowed",
                            "metadata must contain references, not credentials or secrets",
                        )
                    )
                issues.extend(self._sensitive_key_issues(child, child_path))
        elif isinstance(value, list):
            for index, child in enumerate(value):
                issues.extend(self._sensitive_key_issues(child, f"{path}/{index}"))
        return issues

    @staticmethod
    def _dependency_cycle_issues(
        documents: Mapping[str, Mapping[str, object]],
    ) -> list[ValidationIssue]:
        graph: dict[str, tuple[str, ...]] = {}
        for pipeline_id, document in documents.items():
            pipeline = cast(Mapping[str, object], _mapping(document["pipeline"]))
            graph[pipeline_id] = tuple(
                dependency
                for dependency in cast(list[str], pipeline["dependencies"])
                if dependency in documents
            )

        state: dict[str, int] = {}
        active: list[str] = []
        active_positions: dict[str, int] = {}
        cycles: set[frozenset[str]] = set()
        issues: list[ValidationIssue] = []

        for start in sorted(graph):
            if state.get(start, 0) != 0:
                continue
            state[start] = 1
            active_positions[start] = len(active)
            active.append(start)
            stack: list[tuple[str, Iterator[str]]] = [(start, iter(graph[start]))]
            while stack:
                node, dependencies = stack[-1]
                try:
                    dependency = next(dependencies)
                except StopIteration:
                    stack.pop()
                    active.pop()
                    active_positions.pop(node, None)
                    state[node] = 2
                    continue

                dependency_state = state.get(dependency, 0)
                if dependency_state == 1:
                    cycle = active[active_positions[dependency] :] + [dependency]
                    cycle_members = frozenset(cycle[:-1])
                    if cycle_members not in cycles:
                        cycles.add(cycle_members)
                        issues.append(
                            ValidationIssue(
                                f"/pipelines/{dependency}/dependencies",
                                "dependency_cycle",
                                "dependency cycle detected: " + " -> ".join(cycle),
                            )
                        )
                elif dependency_state == 0:
                    state[dependency] = 1
                    active_positions[dependency] = len(active)
                    active.append(dependency)
                    stack.append((dependency, iter(graph[dependency])))

        return issues
