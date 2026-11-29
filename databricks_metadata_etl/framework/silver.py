"""Metadata-driven transformations of a pinned Delta source snapshot."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol, cast

from databricks_metadata_etl.framework.bronze import (
    BATCH_SEQUENCE_COLUMN as _BATCH_SEQUENCE_COLUMN,
)
from databricks_metadata_etl.framework.bronze import (
    DeltaMergeSink,
    _quote_identifier,
)
from databricks_metadata_etl.framework.quality import (
    QualityEngine,
    QualityRuleResult,
    apply_quality_gate,
)
from databricks_metadata_etl.framework.silver_state import (
    CdfProgressStore,
    CdfState,
    WatermarkProgressStore,
    WatermarkState,
)
from databricks_metadata_etl.framework.types import DataFrameLike, SparkSessionLike
from databricks_metadata_etl.metadata import PipelineDefinition, SilverProcessingError

logger = logging.getLogger(__name__)
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CAST_TYPES = {
    "string": "STRING",
    "integer": "INT",
    "long": "BIGINT",
    "double": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
}
HASH_COLUMN = "_row_hash"
_HASH_SOURCE_VIEW = "_silver_hash_source"
_HASH_TARGET_VIEW = "_silver_hash_target"
_FULL_SNAPSHOT_SOURCE_VIEW = "_silver_full_snapshot_source"
_FULL_SNAPSHOT_TARGET_VIEW = "_silver_full_snapshot_target"


class DataTypeLike(Protocol):
    def simpleString(self) -> str: ...


class SchemaFieldLike(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def dataType(self) -> DataTypeLike: ...


class SchemaLike(Protocol):
    @property
    def fields(self) -> Sequence[SchemaFieldLike]: ...


class RowLike(Protocol):
    def __getitem__(self, key: str) -> object: ...


class SilverDataFrame(DataFrameLike, Protocol):
    @property
    def schema(self) -> SchemaLike: ...

    def selectExpr(self, *expr: str) -> SilverDataFrame: ...

    def filter(self, condition: str) -> SilverDataFrame: ...

    def createOrReplaceTempView(self, name: str) -> None: ...
    def collect(self) -> list[RowLike]: ...


@dataclass(frozen=True)
class _GatedWrite:
    """Rows approved by the quality gate and the rule results to record."""

    dataframe: SilverDataFrame
    results: tuple[QualityRuleResult, ...]


class SilverSparkSession(SparkSessionLike, Protocol):
    def sql(self, sqlQuery: str, args: dict[str, object] | None = None) -> SilverDataFrame: ...

    def table(self, tableName: str) -> SilverDataFrame: ...


@dataclass(frozen=True)
class Select:
    columns: tuple[str, ...]


@dataclass(frozen=True)
class Rename:
    source: str
    target: str


@dataclass(frozen=True)
class Cast:
    column: str
    target_type: str


Operation = Select | Rename | Cast


def _column_name(value: object) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise SilverProcessingError("column names must be simple SQL identifiers")
    return value


def _operations(definition: PipelineDefinition) -> tuple[Operation, ...]:
    steps = definition.document["transformations"]
    if not isinstance(steps, tuple):
        raise SilverProcessingError("transformations must be a validated list")
    operations: list[Operation] = []
    for step in steps:
        if not isinstance(step, Mapping) or not isinstance(step.get("parameters"), Mapping):
            raise SilverProcessingError("invalid transformation metadata")
        params = step["parameters"]
        operation = step.get("operation")
        if step.get("code_ref") is not None:
            raise SilverProcessingError("code references are not supported by Silver")
        if operation == "select" and set(params) == {"columns"}:
            columns = params["columns"]
            if not isinstance(columns, tuple) or not columns:
                raise SilverProcessingError("select requires a non-empty columns list")
            names = tuple(_column_name(column) for column in columns)
            if len({name.casefold() for name in names}) != len(names):
                raise SilverProcessingError("select columns must be unique")
            operations.append(Select(names))
        elif operation == "rename" and set(params) == {"source", "target"}:
            operations.append(Rename(_column_name(params["source"]), _column_name(params["target"])))
        elif operation == "cast" and set(params) == {"column", "type"}:
            target_type = params["type"]
            if not isinstance(target_type, str) or target_type not in _CAST_TYPES:
                raise SilverProcessingError("cast type is not supported")
            operations.append(Cast(_column_name(params["column"]), target_type))
        else:
            raise SilverProcessingError("unsupported operation or invalid transformation parameters")
    return tuple(operations)


def _hash_expression(columns: Sequence[str]) -> str:
    """Hash non-key columns as JSON so NULL, empty strings, and values stay distinct."""
    fields = ", ".join(_quote_identifier(column) for column in sorted(columns))
    return f"sha2(to_json(struct({fields})), 256)"


def _require_columns(dataframe: SilverDataFrame, columns: Sequence[str]) -> None:
    names = dataframe.columns
    if len({name.casefold() for name in names}) != len(names):
        raise SilverProcessingError("input has ambiguous column names")
    if any(column not in names for column in columns):
        raise SilverProcessingError("transformation references a missing column")


def _apply(dataframe: SilverDataFrame, operations: Sequence[Operation]) -> SilverDataFrame:
    for operation in operations:
        if isinstance(operation, Select):
            _require_columns(dataframe, operation.columns)
            dataframe = dataframe.selectExpr(
                *(_quote_identifier(column) for column in operation.columns)
            )
        elif isinstance(operation, Rename):
            _require_columns(dataframe, (operation.source,))
            if operation.target.casefold() in {c.casefold() for c in dataframe.columns if c != operation.source}:
                raise SilverProcessingError("rename would produce duplicate columns")
            dataframe = dataframe.selectExpr(*(
                f"{_quote_identifier(c)} AS {_quote_identifier(operation.target)}"
                if c == operation.source else _quote_identifier(c)
                for c in dataframe.columns
            ))
        else:
            _require_columns(dataframe, (operation.column,))
            source = _quote_identifier(operation.column)
            expression = f"try_cast({source} AS {_CAST_TYPES[operation.target_type]})"
            if dataframe.filter(f"{source} IS NOT NULL AND {expression} IS NULL").limit(1).count():
                raise SilverProcessingError(
                    f"cast failed for non-null values in column {operation.column!r}"
                )
            dataframe = dataframe.selectExpr(*(
                f"{expression} AS {source}" if c == operation.column else _quote_identifier(c)
                for c in dataframe.columns
            ))
    return dataframe


@dataclass(frozen=True)
class SilverResult:
    pipeline_id: str
    source_table: str
    source_version: int
    target_table: str
    action: str
    quality: tuple[QualityRuleResult, ...] = ()


class SilverProcessor:
    """Apply approved transformations to a single pinned Delta snapshot."""

    def __init__(
        self,
        sink: DeltaMergeSink | None = None,
        quality: QualityEngine | None = None,
    ) -> None:
        self._sink = sink or DeltaMergeSink()
        self._quality = quality

    def process(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        *,
        cdf_state: CdfProgressStore | None = None,
        watermark_state: WatermarkProgressStore | None = None,
        run_id: str | None = None,
    ) -> SilverResult:
        load = definition.document["load"]
        if not isinstance(load, Mapping):
            raise SilverProcessingError("invalid load metadata")
        change_detection = load.get("change_detection")
        if change_detection is not None:
            if not isinstance(change_detection, Mapping) or definition.load_mode != "incremental":
                raise SilverProcessingError(
                    "Silver change detection requires an incremental load"
                )
            strategy = change_detection.get("strategy")
            if strategy == "delta_cdf":
                if cdf_state is None:
                    raise SilverProcessingError("delta_cdf requires a configured progress table")
                return self._process_cdf(spark, definition, change_detection, cdf_state, run_id)
            if strategy == "watermark":
                if watermark_state is None:
                    raise SilverProcessingError("watermark requires a configured progress table")
                return self._process_watermark(spark, definition, watermark_state, run_id)
            if strategy == "batch_sequence":
                if watermark_state is None:
                    raise SilverProcessingError("batch_sequence requires a configured progress table")
                return self._process_batch_sequence(
                    spark,
                    definition,
                    watermark_state,
                    str(change_detection.get("sequence_column", _BATCH_SEQUENCE_COLUMN)),
                    run_id,
                )
            if strategy == "hash":
                return self._process_hash(spark, definition, change_detection, run_id)
            if strategy == "full_snapshot":
                return self._process_full_snapshot(spark, definition, change_detection, run_id)
            raise SilverProcessingError(
                "Silver supports only incremental delta_cdf, watermark, batch_sequence, hash, "
                "or full_snapshot change detection"
            )
        if definition.load_mode != "full":
            raise SilverProcessingError(
                "incremental Silver requires a configured change-detection strategy"
            )
        return self._process_snapshot(spark, definition, run_id)

    def _process_snapshot(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        run_id: str | None = None,
    ) -> SilverResult:
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "full"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError("Silver requires an enabled full Delta-to-Silver merge")
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")

        source = definition.document["source"]
        target_options = definition.document["target"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")
        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")
        operations = _operations(definition)
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        history = spark.sql(f"DESCRIBE HISTORY {quoted_source} LIMIT 1").collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        version = history[0]["version"]
        dataframe = spark.sql(f"SELECT * FROM {quoted_source} VERSION AS OF {version}")
        transformed = _apply(dataframe, operations)
        _require_columns(transformed, definition.primary_key)
        if spark.catalog.tableExists(target):
            existing = spark.table(target)
            incoming_schema = {field.name: field.dataType.simpleString() for field in transformed.schema.fields}
            target_schema = {field.name: field.dataType.simpleString() for field in existing.schema.fields}
            if incoming_schema != target_schema:
                raise SilverProcessingError("Silver source and target column types must match")
        outcome = apply_quality_gate(
            self._quality, cast(Any, spark), cast(Any, transformed), definition, run_id
        )
        action = self._sink.write(spark, cast(SilverDataFrame, outcome.dataframe), definition)
        logger.info("Completed Silver pipeline %s on source version %s", definition.pipeline_id, version)
        return SilverResult(
            definition.pipeline_id, source_name, version, target, action, outcome.results
        )

    def _gate(
        self,
        spark: SilverSparkSession,
        dataframe: SilverDataFrame,
        definition: PipelineDefinition,
        run_id: str | None,
        *,
        allow_quarantine: bool = True,
    ) -> _GatedWrite:
        """Run quality rules on the rows about to be written, before any write or checkpoint."""
        outcome = apply_quality_gate(
            self._quality, cast(Any, spark), cast(Any, dataframe), definition, run_id,
            allow_quarantine=allow_quarantine,
        )
        return _GatedWrite(cast(SilverDataFrame, outcome.dataframe), outcome.results)

    def _process_cdf(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        config: Mapping[str, object],
        state_store: CdfProgressStore,
        run_id: str | None = None,
    ) -> SilverResult:
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "incremental"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError(
                "CDF Silver requires an enabled incremental Delta-to-Silver merge"
            )
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")

        source = definition.document["source"]
        target_options = definition.document["target"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")
        if config.get("delete_policy") not in {"propagate", "ignore", "fail"}:
            raise SilverProcessingError("CDF delete_policy must be propagate, ignore, or fail")

        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")
        if any(
            not _IDENTIFIER.fullmatch(key)
            or any(
                isinstance(operation, Rename) and operation.source == key
                or isinstance(operation, Cast) and operation.column == key
                for operation in _operations(definition)
            )
            for key in definition.primary_key
        ):
            raise SilverProcessingError("CDF primary-key columns cannot be renamed or cast")

        operations = _operations(definition)
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        properties = spark.sql(
            f"SHOW TBLPROPERTIES {quoted_source} ('delta.enableChangeDataFeed')"
        ).collect()
        if not properties or str(properties[0]["value"]).casefold() != "true":
            raise SilverProcessingError(
                "Delta Change Data Feed is not enabled on the source table"
            )
        history = spark.sql(f"DESCRIBE HISTORY {quoted_source} LIMIT 1").collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        latest_version = history[0]["version"]

        state_store.initialize()
        state = state_store.read()
        if state is None:
            if spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "CDF state is missing for an existing Silver target; explicit rebootstrap is required"
                )
            state_store.reserve_bootstrap(latest_version)
            state = state_store.read()
            if state != CdfState("pending", None, "bootstrap", latest_version, latest_version):
                raise SilverProcessingError("CDF bootstrap reservation was not recorded")

        if state.status == "pending" and state.pending_kind == "bootstrap":
            version = state.pending_end_version
            if version is None or state.pending_start_version != version:
                raise SilverProcessingError("CDF bootstrap state is invalid")
            dataframe = spark.sql(
                f"SELECT * FROM {quoted_source} VERSION AS OF {version}"
            )
            transformed = _apply(dataframe, operations)
            _require_columns(transformed, definition.primary_key)
            self._validate_target_schema(spark, target, transformed)
            outcome = self._gate(spark, transformed, definition, run_id)
            action = self._sink.write(spark, outcome.dataframe, definition)
            state_store.complete(version)
            if state_store.read() != CdfState("completed", version, None, None, None):
                raise SilverProcessingError("CDF bootstrap completion was not recorded")
            return SilverResult(
                definition.pipeline_id, source_name, version, target,
                f"bootstrapped_{action}", outcome.results,
            )

        if state.status == "completed":
            if state.last_processed_version is None:
                raise SilverProcessingError("CDF checkpoint has no committed source version")
            if not spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "Silver target is missing for an existing CDF checkpoint"
                )
            if latest_version <= state.last_processed_version:
                return SilverResult(
                    definition.pipeline_id, source_name,
                    state.last_processed_version, target, "no_changes",
                )
            start_version = state.last_processed_version + 1
            end_version = latest_version
            state_store.reserve_changes(
                state.last_processed_version, start_version, end_version
            )
            state = state_store.read()
        if state is None:
            raise SilverProcessingError("CDF checkpoint was not recorded")
        if (
            state.status != "pending" or state.pending_kind != "changes"
            or state.last_processed_version is None
            or state.pending_start_version != state.last_processed_version + 1
            or state.pending_end_version is None
            or state.pending_end_version > latest_version
        ):
            raise SilverProcessingError("CDF pending version range is invalid")
        if not spark.catalog.tableExists(target):
            raise SilverProcessingError(
                "Silver target is missing for a pending CDF change range"
            )

        start_version = state.pending_start_version
        end_version = state.pending_end_version
        key_projection = ", ".join(
            f"c.{_quote_identifier(key)}" for key in definition.primary_key
        )
        table_argument = _sql_string(source_name)
        changes = spark.sql(
            f"""SELECT * EXCEPT (_cdf_rank)
                FROM (
                  SELECT c.*,
                         ROW_NUMBER() OVER (
                           PARTITION BY {key_projection}
                           ORDER BY c._commit_version DESC,
                             CASE WHEN c._change_type = 'delete' THEN 1 ELSE 0 END DESC
                         ) AS _cdf_rank
                  FROM table_changes({table_argument}, {start_version}, {end_version}) c
                  WHERE c._change_type IN ('insert', 'update_postimage', 'delete')
                ) ranked
                WHERE _cdf_rank = 1"""
        )
        if not changes.limit(1).count():
            state_store.complete(end_version)
            self._verify_completed_state(state_store, end_version)
            return SilverResult(
                definition.pipeline_id, source_name, end_version, target, "no_changes"
            )

        delete_keys = changes.filter("_change_type = 'delete'").selectExpr(
            *(_quote_identifier(key) for key in definition.primary_key)
        )
        delete_count = delete_keys.limit(1).count()
        delete_policy = config["delete_policy"]
        if delete_count and delete_policy == "fail":
            raise SilverProcessingError(
                "CDF range contains deletes and the configured policy is fail"
            )

        upsert_columns = tuple(
            column for column in changes.columns
            if column not in {"_change_type", "_commit_version", "_commit_timestamp"}
        )
        upserts = changes.filter("_change_type <> 'delete'").selectExpr(
            *(_quote_identifier(column) for column in upsert_columns)
        )
        upsert_count = upserts.limit(1).count()
        actions: list[str] = []
        quality: tuple[QualityRuleResult, ...] = ()
        if upsert_count:
            transformed = _apply(upserts, operations)
            _require_columns(transformed, definition.primary_key)
            self._validate_target_schema(spark, target, transformed)
            outcome = self._gate(spark, transformed, definition, run_id)
            quality = outcome.results
            actions.append(self._sink.write(spark, outcome.dataframe, definition))
        if delete_count and delete_policy == "propagate":
            actions.append(self._sink.delete_by_keys(spark, delete_keys, definition))

        state_store.complete(end_version)
        self._verify_completed_state(state_store, end_version)
        return SilverResult(
            definition.pipeline_id, source_name, end_version, target,
            "+".join(actions) if actions else "no_changes", quality,
        )

    def _process_watermark(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        state_store: WatermarkProgressStore,
        run_id: str | None = None,
    ) -> SilverResult:
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "incremental"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError(
                "watermark Silver requires an enabled incremental Delta-to-Silver merge"
            )
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")

        source = definition.document["source"]
        target_options = definition.document["target"]
        load = definition.document["load"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")
        watermark = load.get("watermark") if isinstance(load, Mapping) else None
        column = definition.watermark_column
        if not isinstance(watermark, Mapping) or column is None or not _IDENTIFIER.fullmatch(column):
            raise SilverProcessingError("watermark change detection requires a safe load.watermark column")
        watermark_type = watermark["type"]
        lookback = int(watermark.get("lookback_minutes" if watermark_type == "timestamp" else "lookback_value", 0))

        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")
        operations = _operations(definition)
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        quoted_column = _quote_identifier(column)

        history = spark.sql(f"DESCRIBE HISTORY {quoted_source} LIMIT 1").collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        latest_version = history[0]["version"]

        state_store.initialize()
        state = state_store.read()
        if state is None:
            if spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "watermark state is missing for an existing Silver target; explicit rebootstrap is required"
                )
            previous = None
            lower = None
        else:
            if not spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "Silver target is missing for an existing watermark checkpoint"
                )
            previous = state.last_watermark
            lower = _watermark_lower_bound(previous, lookback)

        nulls = spark.sql(
            f"""SELECT count(*) AS null_rows FROM {quoted_source}
                VERSION AS OF {latest_version} WHERE {quoted_column} IS NULL"""
        ).collect()
        if nulls[0]["null_rows"] != 0:
            raise SilverProcessingError(
                "watermark column contains NULL values; incremental detection would miss those rows"
            )

        where = f" WHERE {quoted_column} > :lower" if lower is not None else ""
        args: dict[str, object] | None = (
            {"lower": lower} if lower is not None else None
        )
        stats = spark.sql(
            f"""SELECT count(*) AS rows_read, max({quoted_column}) AS high_watermark
                FROM {quoted_source} VERSION AS OF {latest_version}{where}""",
            args,
        ).collect()[0]
        quality: tuple[QualityRuleResult, ...] = ()
        if stats["rows_read"] == 0:
            new_watermark = previous
            action = "no_changes"
        else:
            high = cast("datetime | int | None", stats["high_watermark"])
            if high is None:
                raise SilverProcessingError("watermark column produced no maximum value")
            new_watermark = high if _watermark_advances(high, previous) else previous
            dataframe = spark.sql(
                f"SELECT * FROM {quoted_source} VERSION AS OF {latest_version}{where}",
                args,
            )
            transformed = _apply(dataframe, operations)
            _require_columns(transformed, definition.primary_key)
            self._validate_target_schema(spark, target, transformed)
            outcome = self._gate(spark, transformed, definition, run_id)
            quality = outcome.results
            action = self._sink.write(spark, outcome.dataframe, definition)

        state_store.complete(new_watermark, latest_version)
        if state_store.read() != WatermarkState(watermark_type, new_watermark, latest_version):
            raise SilverProcessingError("watermark completion was not recorded")
        logger.info("Completed watermark Silver pipeline %s on source version %s", definition.pipeline_id, latest_version)
        return SilverResult(
            definition.pipeline_id, source_name, latest_version, target, action, quality
        )

    def _process_batch_sequence(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        state_store: WatermarkProgressStore,
        sequence_column: str,
        run_id: str | None = None,
    ) -> SilverResult:
        """Merge Bronze rows whose batch sequence is above the checkpoint.

        Bronze ordered commits guarantee batch order; Silver does not infer gaps from
        Bronze rows because MERGE supersedes earlier sequences for updated keys.
        """
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "incremental"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError(
                "batch_sequence Silver requires an enabled incremental Delta-to-Silver merge"
            )
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")

        source = definition.document["source"]
        target_options = definition.document["target"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")

        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")
        operations = _operations(definition)
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        quoted_sequence = _quote_identifier(sequence_column)
        quoted_keys = ", ".join(_quote_identifier(key) for key in definition.primary_key)

        history = spark.sql(f"DESCRIBE HISTORY {quoted_source} LIMIT 1").collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        latest_version = history[0]["version"]

        columns = spark.sql(f"SELECT * FROM {quoted_source} VERSION AS OF {latest_version} LIMIT 0")
        if sequence_column not in {field.name for field in columns.schema.fields}:
            raise SilverProcessingError(
                f"batch_sequence source must contain {sequence_column}; "
                "rebuild the Bronze table with --write-batch-sequence and set "
                "load.batch_sequence_column to the same name"
            )

        state_store.initialize()
        state = state_store.read()
        if state is None:
            if spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "batch_sequence state is missing for an existing Silver target; explicit rebootstrap is required"
                )
            previous = None
        else:
            if not spark.catalog.tableExists(target):
                raise SilverProcessingError(
                    "Silver target is missing for an existing batch_sequence checkpoint"
                )
            previous = state.last_watermark
            if not isinstance(previous, int):
                raise SilverProcessingError("batch_sequence checkpoint must be an integer")

        nulls = spark.sql(
            f"""SELECT count(*) AS null_rows FROM {quoted_source}
                VERSION AS OF {latest_version} WHERE {quoted_sequence} IS NULL"""
        ).collect()
        if nulls[0]["null_rows"] != 0:
            raise SilverProcessingError("batch sequence column contains NULL values")

        where = f" WHERE {quoted_sequence} > :lower" if previous is not None else ""
        args: dict[str, object] | None = (
            {"lower": previous} if previous is not None else None
        )
        sequences = [
            cast(int, row[sequence_column])
            for row in spark.sql(
                f"""SELECT DISTINCT {quoted_sequence} AS {_quote_identifier(sequence_column)}
                    FROM {quoted_source} VERSION AS OF {latest_version}{where}
                    ORDER BY {quoted_sequence}""",
                args,
            ).collect()
        ]
        quality: tuple[QualityRuleResult, ...] = ()
        if not sequences:
            new_sequence = previous
            action = "no_changes"
        else:
            new_sequence = max(sequences)
            dedupe = spark.sql(
                f"""SELECT * EXCEPT (_batch_sequence_rank) FROM (
                        SELECT *, row_number() OVER (
                            PARTITION BY {quoted_keys} ORDER BY {quoted_sequence} DESC
                        ) AS _batch_sequence_rank
                        FROM {quoted_source} VERSION AS OF {latest_version}{where}
                    ) WHERE _batch_sequence_rank = 1""",
                args,
            )
            transformed = _apply(dedupe, operations)
            _require_columns(transformed, definition.primary_key)
            self._validate_target_schema(spark, target, transformed)
            outcome = self._gate(spark, transformed, definition, run_id)
            quality = outcome.results
            action = self._sink.write(spark, outcome.dataframe, definition)

        state_store.complete(new_sequence, latest_version)
        if state_store.read() != WatermarkState("integer", new_sequence, latest_version):
            raise SilverProcessingError("batch_sequence completion was not recorded")
        logger.info(
            "Completed batch_sequence Silver pipeline %s through sequence %s on source version %s",
            definition.pipeline_id, new_sequence, latest_version,
        )
        return SilverResult(
            definition.pipeline_id, source_name, latest_version, target, action, quality
        )

    def _process_hash(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        config: Mapping[str, object],
        run_id: str | None = None,
    ) -> SilverResult:
        """Merge source rows whose business-column hash differs from the target.

        Both sides are hashed at run time, so the comparison does not depend on stored
        hashes. Deletes follow the CDF delete_policy contract and run before upserts.
        """
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "incremental"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError(
                "hash Silver requires an enabled incremental Delta-to-Silver merge"
            )
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")
        delete_policy = config.get("delete_policy")
        if delete_policy not in {"propagate", "ignore", "fail"}:
            raise SilverProcessingError("hash delete_policy must be propagate, ignore, or fail")

        source = definition.document["source"]
        target_options = definition.document["target"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")
        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")

        operations = _operations(definition)
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        history = spark.sql(f"DESCRIBE HISTORY {quoted_source} LIMIT 1").collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        version = history[0]["version"]
        transformed = _apply(
            spark.sql(f"SELECT * FROM {quoted_source} VERSION AS OF {version}"), operations
        )
        _require_columns(transformed, definition.primary_key)
        if any(column.casefold() == HASH_COLUMN for column in transformed.columns):
            raise SilverProcessingError(f"{HASH_COLUMN} is reserved for hash change detection")
        business_columns = [c for c in transformed.columns if c not in definition.primary_key]
        hash_expression = _hash_expression(business_columns)
        hashed = transformed.selectExpr(
            *(_quote_identifier(column) for column in transformed.columns),
            f"{hash_expression} AS {_quote_identifier(HASH_COLUMN)}",
        )

        if not spark.catalog.tableExists(target):
            outcome = self._gate(spark, hashed, definition, run_id)
            action = self._sink.write(spark, outcome.dataframe, definition)
            logger.info("Created hash Silver pipeline %s target on source version %s", definition.pipeline_id, version)
            return SilverResult(
                definition.pipeline_id, source_name, version, target, action, outcome.results
            )

        self._validate_target_schema(spark, target, hashed)
        target_hashes = spark.table(target).selectExpr(
            *(_quote_identifier(key) for key in definition.primary_key),
            f"{hash_expression} AS _target_hash",
        )
        hashed.createOrReplaceTempView(_HASH_SOURCE_VIEW)
        target_hashes.createOrReplaceTempView(_HASH_TARGET_VIEW)
        join = " AND ".join(
            f"s.{_quote_identifier(key)} = t.{_quote_identifier(key)}"
            for key in definition.primary_key
        )
        key_columns = ", ".join(f"t.{_quote_identifier(key)}" for key in definition.primary_key)
        deletes = spark.sql(
            f"""SELECT {key_columns} FROM {_HASH_TARGET_VIEW} t
                LEFT ANTI JOIN {_HASH_SOURCE_VIEW} s ON {join}"""
        )
        upserts = spark.sql(
            f"""SELECT s.* FROM {_HASH_SOURCE_VIEW} s
                LEFT JOIN {_HASH_TARGET_VIEW} t ON {join}
                WHERE t.{_quote_identifier(definition.primary_key[0])} IS NULL
                   OR NOT (s.{_quote_identifier(HASH_COLUMN)} <=> t._target_hash)"""
        )

        delete_count = deletes.limit(1).count()
        if delete_count and delete_policy == "fail":
            raise SilverProcessingError(
                "hash change detection found deleted keys and the configured policy is fail"
            )
        # Gate the upserts before any write, so a failed rule leaves the target untouched.
        quality: tuple[QualityRuleResult, ...] = ()
        approved: SilverDataFrame | None = None
        if upserts.limit(1).count():
            outcome = self._gate(spark, upserts, definition, run_id)
            quality = outcome.results
            approved = outcome.dataframe
        actions: list[str] = []
        if delete_count and delete_policy == "propagate":
            actions.append(self._sink.delete_by_keys(spark, deletes, definition))
        if approved is not None:
            actions.append(self._sink.write(spark, approved, definition))

        logger.info(
            "Completed hash Silver pipeline %s on source version %s", definition.pipeline_id, version
        )
        return SilverResult(
            definition.pipeline_id, source_name, version, target,
            "+".join(actions) if actions else "no_changes", quality,
        )

    def _process_full_snapshot(
        self,
        spark: SilverSparkSession,
        definition: PipelineDefinition,
        config: Mapping[str, object],
        run_id: str | None = None,
    ) -> SilverResult:
        """Reconcile a target from one complete, version-pinned Delta snapshot."""
        if (
            not definition.enabled or definition.source_type != "delta"
            or definition.target_layer != "silver" or definition.load_mode != "incremental"
            or definition.write_mode != "merge" or not definition.primary_key
        ):
            raise SilverProcessingError(
                "full_snapshot Silver requires an enabled incremental Delta-to-Silver merge"
            )
        if definition.dependencies:
            raise SilverProcessingError("Silver does not execute dependencies")
        delete_policy = config.get("delete_policy")
        if delete_policy not in {"propagate", "ignore", "fail"}:
            raise SilverProcessingError(
                "full_snapshot delete_policy must be propagate, ignore, or fail"
            )

        source = definition.document["source"]
        target_options = definition.document["target"]
        if not isinstance(source, Mapping) or not isinstance(target_options, Mapping):
            raise SilverProcessingError("invalid source or target metadata")
        if source.get("path") or source["format_options"]:
            raise SilverProcessingError("Silver does not support source paths or format options")
        if target_options["schema_evolution"] != "strict" or target_options["partition_by"]:
            raise SilverProcessingError("Silver requires strict schema and no partition configuration")
        source_name = source.get("object")
        if not isinstance(source_name, str):
            raise SilverProcessingError("Silver requires a fully qualified source table")
        parts = source_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise SilverProcessingError("Silver requires a safe three-part source table name")
        target = f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
        if source_name.casefold() == target.casefold():
            raise SilverProcessingError("source and target must be different tables")

        history = spark.sql(
            f"DESCRIBE HISTORY {'.'.join(_quote_identifier(part) for part in parts)} LIMIT 1"
        ).collect()
        if len(history) != 1 or not isinstance(history[0]["version"], int):
            raise SilverProcessingError("could not resolve a Delta source version")
        version = history[0]["version"]
        quoted_source = ".".join(_quote_identifier(part) for part in parts)
        transformed = _apply(
            spark.sql(f"SELECT * FROM {quoted_source} VERSION AS OF {version}"),
            _operations(definition),
        )
        _require_columns(transformed, definition.primary_key)
        self._validate_target_schema(spark, target, transformed)

        if not spark.catalog.tableExists(target):
            outcome = self._gate(spark, transformed, definition, run_id)
            action = self._sink.write(spark, outcome.dataframe, definition)
        elif delete_policy == "propagate":
            # reconcile derives deletes from the frame it receives, so quarantined rows
            # must not be removed from the target as if they were absent from the source.
            outcome = self._gate(spark, transformed, definition, run_id, allow_quarantine=False)
            action = self._sink.reconcile(spark, outcome.dataframe, definition)
        else:
            if delete_policy == "fail":
                transformed.createOrReplaceTempView(_FULL_SNAPSHOT_SOURCE_VIEW)
                spark.table(target).createOrReplaceTempView(_FULL_SNAPSHOT_TARGET_VIEW)
                join = " AND ".join(
                    f"s.{_quote_identifier(key)} = t.{_quote_identifier(key)}"
                    for key in definition.primary_key
                )
                keys = ", ".join(
                    f"t.{_quote_identifier(key)}" for key in definition.primary_key
                )
                deletes = spark.sql(
                    f"""SELECT {keys} FROM {_FULL_SNAPSHOT_TARGET_VIEW} t
                        LEFT ANTI JOIN {_FULL_SNAPSHOT_SOURCE_VIEW} s ON {join}"""
                )
                if deletes.limit(1).count():
                    raise SilverProcessingError(
                        "full_snapshot change detection found deleted keys and the "
                        "configured policy is fail"
                    )
            outcome = self._gate(spark, transformed, definition, run_id)
            action = self._sink.write(spark, outcome.dataframe, definition)

        logger.info(
            "Completed full_snapshot Silver pipeline %s on source version %s",
            definition.pipeline_id, version,
        )
        return SilverResult(
            definition.pipeline_id, source_name, version, target, action, outcome.results
        )

    @staticmethod
    def _verify_completed_state(
        state_store: CdfProgressStore,
        version: int,
    ) -> None:
        if state_store.read() != CdfState("completed", version, None, None, None):
            raise SilverProcessingError("CDF completion was not recorded")

    @staticmethod
    def _validate_target_schema(
        spark: SilverSparkSession,
        target: str,
        dataframe: SilverDataFrame,
    ) -> None:
        if not spark.catalog.tableExists(target):
            return
        existing = spark.table(target)
        incoming_schema = {
            field.name: field.dataType.simpleString()
            for field in dataframe.schema.fields
        }
        target_schema = {
            field.name: field.dataType.simpleString()
            for field in existing.schema.fields
        }
        if incoming_schema != target_schema:
            raise SilverProcessingError("Silver source and target column types must match")


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _watermark_lower_bound(last: datetime | int | None, lookback: int) -> datetime | int | None:
    """Return the exclusive lower bound; lookback re-reads late-committed rows (minutes or integer value)."""
    if last is None:
        return None
    if isinstance(last, datetime):
        return last - timedelta(minutes=lookback)
    return last - lookback


def _watermark_advances(
    candidate: datetime | int, previous: datetime | int | None
) -> bool:
    """Return True when candidate moves the checkpoint forward; types must match the checkpoint."""
    if previous is None:
        return True
    if isinstance(candidate, datetime) and isinstance(previous, datetime):
        return candidate > previous
    if isinstance(candidate, int) and isinstance(previous, int):
        return candidate > previous
    raise SilverProcessingError("watermark checkpoint type does not match the source column")
