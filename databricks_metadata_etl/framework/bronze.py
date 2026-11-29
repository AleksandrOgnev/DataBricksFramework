"""Bronze-layer ingestion and idempotent Delta upsert."""

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol, cast

from databricks_metadata_etl.framework.quality import (
    QualityEngine,
    QualityRuleResult,
    apply_quality_gate,
)
from databricks_metadata_etl.framework.schema_contract import (
    ContractDataFrame,
    column_contracts,
    merge_keys,
    scd1_columns,
    validate_output_schema,
)
from databricks_metadata_etl.framework.sources import (
    SourceConnectorFactory,
)
from databricks_metadata_etl.framework.types import (
    DataFrameLike,
    DeltaTableLike,
    SparkSessionLike,
)
from databricks_metadata_etl.metadata.errors import (
    BronzeProcessingError,
    DeltaRuntimeUnavailableError,
    DuplicateMergeKeyError,
    NullMergeKeyError,
    PipelineDisabledError,
    SourceConfigurationError,
    UnsupportedLoadConfigurationError,
)
from databricks_metadata_etl.metadata.models import PipelineDefinition

logger = logging.getLogger(__name__)
BATCH_SEQUENCE_COLUMN = "_ingest_batch_sequence"
_PROVENANCE_COLUMNS = (
    "_ingest_pipeline_id",
    "_ingest_source_id",
    "_ingest_run_id",
    "_ingest_timestamp",
    BATCH_SEQUENCE_COLUMN,
)
FILE_PROVENANCE_COLUMNS = (
    "_ingest_source_file",
    "_ingest_file_modification_time",
)
# Framework-added columns that never count as a data change in a merge.
_CHANGE_IGNORED_COLUMNS = frozenset((*_PROVENANCE_COLUMNS, *FILE_PROVENANCE_COLUMNS))
_SQL_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class DeltaTableLoader(Protocol):
    """Resolve an existing Delta table by its Unity Catalog name."""

    def __call__(
        self,
        spark: SparkSessionLike,
        table_name: str,
    ) -> DeltaTableLike: ...


def _load_delta_table(
    spark: SparkSessionLike,
    table_name: str,
) -> DeltaTableLike:
    try:
        from delta.tables import DeltaTable
    except ImportError as exc:
        raise DeltaRuntimeUnavailableError(
            "Delta Lake Python APIs are unavailable; run this processor on "
            "Databricks Runtime or install a compatible Delta Lake package"
        ) from exc
    return DeltaTable.forName(spark, table_name)


def _quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _target_table_name(definition: PipelineDefinition) -> str:
    identifiers = (
        definition.target_catalog,
        definition.target_schema,
        definition.target_table,
    )
    if not all(_SQL_IDENTIFIER.fullmatch(identifier) for identifier in identifiers):
        raise SourceConfigurationError(
            "Target names must be validated SQL identifiers"
        )
    return ".".join(_quote_identifier(identifier) for identifier in identifiers)


def clustering_columns(definition: PipelineDefinition) -> tuple[str, ...]:
    target = definition.document["target"]
    columns = target.get("cluster_by") if isinstance(target, Mapping) else None
    return tuple(str(column) for column in columns) if columns else ()


def create_target_table(
    dataframe: DataFrameLike, table_name: str, definition: PipelineDefinition
) -> None:
    """Create a target once (never overwrite), with declared liquid clustering."""
    writer = dataframe.write.format("delta")
    columns = clustering_columns(definition)
    if columns:
        writer = writer.clusterBy(*columns)
    writer.mode("error").saveAsTable(table_name)


def ensure_clustering(
    spark: SparkSessionLike, table_name: str, definition: PipelineDefinition
) -> None:
    """Align an existing table's clustering keys with metadata.

    ``ALTER TABLE ... CLUSTER BY`` changes only table metadata; existing files
    are reclustered by later OPTIMIZE runs. Clustering that metadata does not
    declare is left unchanged.
    """
    columns = clustering_columns(definition)
    if not columns:
        return
    session = cast(Any, spark)
    detail = session.sql(f"DESCRIBE DETAIL {table_name}").collect()[0]
    current = tuple(detail["clusteringColumns"] or ())
    if tuple(column.casefold() for column in current) == tuple(
        column.casefold() for column in columns
    ):
        return
    if detail["partitionColumns"]:
        raise BronzeProcessingError(
            "cannot apply cluster_by to a partitioned table; migrate it explicitly"
        )
    session.sql(
        f"ALTER TABLE {table_name} CLUSTER BY "
        f"({', '.join(_quote_identifier(column) for column in columns)})"
    )
    logger.info(
        "Changed clustering of pipeline %s target from %s to %s",
        definition.pipeline_id, list(current), list(columns),
    )


class DeltaMergeSink:
    """Create or upsert a Delta table without destructive replacement."""

    def __init__(
        self,
        delta_table_loader: DeltaTableLoader = _load_delta_table,
    ) -> None:
        self._delta_table_loader = delta_table_loader

    def write(
        self,
        spark: SparkSessionLike,
        dataframe: DataFrameLike,
        definition: PipelineDefinition,
    ) -> str:
        """Create a target once, or merge source keys into an existing Delta table."""
        return self._write(spark, dataframe, definition, watermark_column=None)

    def write_guarded(
        self,
        spark: SparkSessionLike,
        dataframe: DataFrameLike,
        definition: PipelineDefinition,
        *,
        watermark_column: str | None = None,
    ) -> str:
        """Merge with a source watermark that prevents stale matched updates."""
        return self._write(
            spark,
            dataframe,
            definition,
            watermark_column=watermark_column,
        )

    def _write(
        self,
        spark: SparkSessionLike,
        dataframe: DataFrameLike,
        definition: PipelineDefinition,
        *,
        watermark_column: str | None,
    ) -> str:
        table_name = _target_table_name(definition)
        validate_output_schema(cast(ContractDataFrame, dataframe), definition)
        keys = merge_keys(definition)
        if not keys:
            raise BronzeProcessingError(
                "merge-by-key requires at least one configured primary key"
            )
        self._validate_merge_keys(dataframe, keys, "source")
        if watermark_column is not None and watermark_column not in dataframe.columns:
            raise BronzeProcessingError(
                f"source is missing watermark column {watermark_column!r}"
            )
        if tuple(keys) != definition.primary_key:
            self._validate_merge_keys(dataframe, definition.primary_key, "source")

        if not spark.catalog.tableExists(table_name):
            create_target_table(dataframe, table_name, definition)
            logger.info(
                "Created Delta table for pipeline %s",
                definition.pipeline_id,
            )
            return "created"

        ensure_clustering(spark, table_name, definition)
        target = spark.table(table_name)
        self._validate_target_keys(target, dataframe, keys, definition)
        if tuple(keys) != definition.primary_key:
            self._validate_target_keys(target, dataframe, definition.primary_key, definition)
        condition = " AND ".join(
            f"target.{_quote_identifier(key)} = source.{_quote_identifier(key)}"
            for key in keys
        )
        merge = self._delta_table_loader(spark, table_name).alias("target").merge(
            dataframe.alias("source"), condition
        )
        update_columns = scd1_columns(definition)
        if update_columns:
            changes = " OR ".join(
                f"NOT (target.{_quote_identifier(column)} <=> "
                f"source.{_quote_identifier(column)})"
                for column in update_columns
            )
            values = {
                column: f"source.{_quote_identifier(column)}"
                for column in update_columns
            }
            merge = merge.whenMatchedUpdate(condition=changes, set=values)
        elif definition.load_mode == "incremental":
            if set(dataframe.columns) != set(target.columns):
                raise BronzeProcessingError(
                    "incremental source and target columns must match"
                )
            data_columns = (
                column
                for column in dataframe.columns
                if column.casefold() not in _CHANGE_IGNORED_COLUMNS
            )
            changed = " OR ".join(
                f"NOT (target.{_quote_identifier(column)} <=> "
                f"source.{_quote_identifier(column)})"
                for column in data_columns
            )
            condition = (
                f"({changed}) AND "
                f"(source.{_quote_identifier(watermark_column)} >= "
                f"target.{_quote_identifier(watermark_column)})"
                if watermark_column is not None
                else changed
            )
            merge = merge.whenMatchedUpdateAll(condition=condition)
        else:
            merge = merge.whenMatchedUpdateAll()
        merge.whenNotMatchedInsertAll().execute()
        logger.info(
            "Merged Delta table for pipeline %s",
            definition.pipeline_id,
        )
        return "merged"

    def delete_by_keys(
        self,
        spark: SparkSessionLike,
        dataframe: DataFrameLike,
        definition: PipelineDefinition,
    ) -> str:
        """Delete matched target rows for a unique, validated set of keys."""
        table_name = _target_table_name(definition)
        keys = merge_keys(definition)
        if not keys:
            raise BronzeProcessingError("delete-by-key requires configured primary keys")
        self._validate_merge_keys(dataframe, keys, "delete source")
        if not spark.catalog.tableExists(table_name):
            raise BronzeProcessingError("cannot apply deletes to a missing target table")
        target = spark.table(table_name)
        self._validate_merge_keys(target, keys, "target")
        condition = " AND ".join(
            f"target.{_quote_identifier(key)} = source.{_quote_identifier(key)}"
            for key in keys
        )
        self._delta_table_loader(spark, table_name).alias("target").merge(
            dataframe.alias("source"), condition
        ).whenMatchedDelete().execute()
        logger.info("Applied Delta key deletes for pipeline %s", definition.pipeline_id)
        return "deleted"

    def reconcile(
        self,
        spark: SparkSessionLike,
        dataframe: DataFrameLike,
        definition: PipelineDefinition,
    ) -> str:
        """Atomically upsert a complete snapshot and delete missing target keys."""
        table_name = _target_table_name(definition)
        validate_output_schema(cast(ContractDataFrame, dataframe), definition)
        keys = merge_keys(definition)
        if not keys:
            raise BronzeProcessingError("snapshot reconciliation requires configured primary keys")
        self._validate_merge_keys(dataframe, keys, "source")
        if not spark.catalog.tableExists(table_name):
            create_target_table(dataframe, table_name, definition)
            logger.info("Created Delta table for pipeline %s", definition.pipeline_id)
            return "created"

        ensure_clustering(spark, table_name, definition)
        target = spark.table(table_name)
        self._validate_target_keys(target, dataframe, keys, definition)
        if set(dataframe.columns) != set(target.columns):
            raise BronzeProcessingError("snapshot source and target columns must match")
        condition = " AND ".join(
            f"target.{_quote_identifier(key)} = source.{_quote_identifier(key)}"
            for key in keys
        )
        merge = self._delta_table_loader(spark, table_name).alias("target").merge(
            dataframe.alias("source"), condition
        )
        contracts = column_contracts(definition)
        data_columns = (
            list(scd1_columns(definition))
            if contracts
            else [
                column
                for column in dataframe.columns
                if column not in keys and column.casefold() not in _CHANGE_IGNORED_COLUMNS
            ]
        )
        if data_columns:
            changed = " OR ".join(
                f"NOT (target.{_quote_identifier(column)} <=> "
                f"source.{_quote_identifier(column)})"
                for column in data_columns
            )
            if contracts:
                merge = merge.whenMatchedUpdate(
                    condition=changed,
                    set={
                        column: f"source.{_quote_identifier(column)}"
                        for column in data_columns
                    },
                )
            else:
                merge = merge.whenMatchedUpdateAll(condition=changed)
        merge.whenNotMatchedInsertAll().whenNotMatchedBySourceDelete().execute()
        logger.info("Reconciled Delta table for pipeline %s", definition.pipeline_id)
        return "reconciled"

    def _validate_target_keys(
        self,
        target: DataFrameLike,
        source: DataFrameLike,
        keys: tuple[str, ...],
        definition: PipelineDefinition,
    ) -> None:
        """Validate existing-target keys at the configured scope.

        ``matched`` checks only target rows whose key occurs in the validated
        source: these are the rows a MERGE can update, so a duplicate there
        would be updated twice. It skips the full-table NULL and duplicate scan.
        """
        options = definition.document["target"]
        mode = options.get("key_validation", "full") if isinstance(options, Mapping) else "full"
        if mode != "matched":
            self._validate_merge_keys(target, keys, "target")
            return
        matched = target.join(source.selectExpr(*map(_quote_identifier, keys)), list(keys),
                              "left_semi")
        self._validate_merge_keys(matched, keys, "matched target")

    @staticmethod
    def _validate_merge_keys(
        dataframe: DataFrameLike,
        keys: tuple[str, ...],
        side: str,
    ) -> None:
        missing = tuple(key for key in keys if key not in dataframe.columns)
        if missing:
            raise BronzeProcessingError(
                f"{side} data is missing merge key columns: {', '.join(missing)}"
            )

        null_condition = " OR ".join(
            f"{_quote_identifier(key)} IS NULL" for key in keys
        )
        if dataframe.filter(null_condition).limit(1).count():
            raise NullMergeKeyError(f"{side} data contains null merge key values")

        key_projection = tuple(
            f"{_quote_identifier(key)} AS {_quote_identifier(f'_merge_key_{index}')}"
            for index, key in enumerate(keys)
        )
        duplicate_keys = (
            dataframe.selectExpr(*key_projection)
            .groupBy(*(f"_merge_key_{index}" for index in range(len(keys))))
            .count()
            .filter("count > 1")
            .limit(1)
            .count()
        )
        if duplicate_keys:
            raise DuplicateMergeKeyError(
                f"{side} data contains duplicate merge key values"
            )


class DeltaBronzeSink(DeltaMergeSink):
    """Backward-compatible Bronze Delta sink."""


@dataclass(frozen=True)
class BronzeResult:
    """Result summary for a successful Bronze table write."""

    pipeline_id: str
    source_id: str
    target_table: str
    action: str
    quality: tuple[QualityRuleResult, ...] = ()


class BronzeProcessor:
    """Read a configured CSV source and persist it to a Bronze Delta table."""

    def __init__(
        self,
        connector_factory: SourceConnectorFactory | None = None,
        sink: DeltaBronzeSink | None = None,
        quality: QualityEngine | None = None,
    ) -> None:
        self._connector_factory = connector_factory or SourceConnectorFactory()
        self._sink = sink or DeltaBronzeSink()
        self._quality = quality

    def process(
        self,
        spark: SparkSessionLike,
        definition: PipelineDefinition,
        run_id: str,
        batch_sequence: int | None = None,
    ) -> BronzeResult:
        """Merge a full CSV load or a caller-selected incremental CSV batch."""
        if not definition.enabled:
            raise PipelineDisabledError(
                f"pipeline {definition.pipeline_id!r} is disabled"
            )
        if definition.target_layer != "bronze":
            raise UnsupportedLoadConfigurationError(
                "BronzeProcessor only accepts Bronze targets"
            )
        if (
            definition.source_type != "csv"
            or definition.load_mode not in {"full", "incremental"}
            or definition.write_mode != "merge"
            or not definition.primary_key
        ):
            raise UnsupportedLoadConfigurationError(
                "this processor supports CSV full or incremental loads "
                "with merge-by-primary-key"
            )
        if not run_id.strip():
            raise SourceConfigurationError("run_id must not be empty")
        if batch_sequence is not None and (
            isinstance(batch_sequence, bool) or not 1 <= batch_sequence <= 9223372036854775807
        ):
            raise SourceConfigurationError("batch_sequence must be a positive 64-bit integer")
        reserved: tuple[str, ...] = _PROVENANCE_COLUMNS
        batch_sequence_column = definition.batch_sequence_column or BATCH_SEQUENCE_COLUMN
        if batch_sequence is not None:
            if not _SQL_IDENTIFIER.fullmatch(batch_sequence_column):
                raise SourceConfigurationError("batch_sequence_column must be a SQL identifier")
            if batch_sequence_column.casefold() in {
                column.casefold() for column in _PROVENANCE_COLUMNS
            } - {BATCH_SEQUENCE_COLUMN.casefold()}:
                raise SourceConfigurationError(
                    f"batch_sequence_column {batch_sequence_column!r} is a reserved framework column"
                )
            reserved = (*_PROVENANCE_COLUMNS, batch_sequence_column)

        dataframe = self._connector_factory.create(definition.source_type).read(
            spark, definition
        )
        if definition.load_mode == "incremental" and (
            not definition.watermark_column
            or definition.watermark_column not in dataframe.columns
        ):
            raise BronzeProcessingError(
                "incremental source is missing the configured watermark column"
            )
        source_columns = {column.casefold() for column in dataframe.columns}
        collisions = tuple(
            column
            for column in reserved
            if column.casefold() in source_columns
        )
        if collisions:
            raise BronzeProcessingError(
                "source contains reserved framework columns: "
                + ", ".join(collisions)
            )

        sequence_expressions = (
            (f"CAST({batch_sequence} AS BIGINT) AS {_quote_identifier(batch_sequence_column)}",)
            if batch_sequence is not None
            else ()
        )
        enriched = dataframe.selectExpr(
            *(_quote_identifier(column) for column in dataframe.columns),
            f"{_sql_string(definition.pipeline_id)} AS "
            f"{_quote_identifier('_ingest_pipeline_id')}",
            f"{_sql_string(definition.source_id)} AS "
            f"{_quote_identifier('_ingest_source_id')}",
            f"{_sql_string(run_id)} AS {_quote_identifier('_ingest_run_id')}",
            f"current_timestamp() AS {_quote_identifier('_ingest_timestamp')}",
            *sequence_expressions,
        )
        outcome = apply_quality_gate(
            self._quality, cast(Any, spark), cast(Any, enriched), definition, run_id
        )
        action = self._sink.write(spark, cast(DataFrameLike, outcome.dataframe), definition)
        result = BronzeResult(
            pipeline_id=definition.pipeline_id,
            source_id=definition.source_id,
            target_table=(
                f"{definition.target_catalog}."
                f"{definition.target_schema}."
                f"{definition.target_table}"
            ),
            action=action,
            quality=outcome.results,
        )
        logger.info(
            "Completed Bronze pipeline %s from source %s with action %s",
            result.pipeline_id,
            result.source_id,
            result.action,
        )
        return result
