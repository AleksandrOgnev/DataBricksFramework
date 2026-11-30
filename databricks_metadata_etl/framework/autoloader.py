"""Checkpointed Auto Loader ingestion into keyed Bronze Delta tables."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, cast

from databricks_metadata_etl.framework.bronze import (
    _PROVENANCE_COLUMNS,
    FILE_PROVENANCE_COLUMNS,
    DeltaBronzeSink,
    _quote_identifier,
    _sql_string,
)
from databricks_metadata_etl.framework.quality import (
    QualityEngine,
    QualityRuleResult,
    aggregate_quality_results,
    apply_quality_gate,
)
from databricks_metadata_etl.framework.sources import (
    AutoLoaderSourceConnector,
    declared_columns,
)
from databricks_metadata_etl.framework.types import DataFrameLike, SparkSessionLike
from databricks_metadata_etl.metadata.errors import (
    BronzeProcessingError,
    PipelineDisabledError,
    SourceConfigurationError,
    UnsupportedLoadConfigurationError,
)
from databricks_metadata_etl.metadata.models import PipelineDefinition

logger = logging.getLogger(__name__)
_FILE_PROVENANCE_COLUMNS = FILE_PROVENANCE_COLUMNS
_UNRESOLVED_PATH_MARKERS = ("<", ">", "${", "{{")
RESCUED_DATA_COLUMN = "_rescued_data"


def _validate_declared_types(batch: DataFrameLike, definition: PipelineDefinition) -> None:
    """Fail when the stream's types differ from the declared columns.

    This catches a schema location inferred before the declarations changed.
    """
    declared = declared_columns(definition)
    if not declared:
        return
    fields = cast(Any, batch).schema.fields
    actual = {field.name: field.dataType.simpleString().replace(" ", "") for field in fields}
    for name, data_type in declared:
        expected = data_type.lower().replace(" ", "")
        if name not in actual:
            raise BronzeProcessingError(f"source files are missing declared column {name!r}")
        if actual[name] != expected:
            raise BronzeProcessingError(
                f"column {name!r} is read as {actual[name]} but declared as {expected}; "
                "the Auto Loader schema location predates the declaration. Reset the "
                "schema location, checkpoint, and target together"
            )


@dataclass(frozen=True)
class AutoLoaderResult:
    """Summary of an available-now Auto Loader run."""

    pipeline_id: str
    source_id: str
    target_table: str
    rows_written: int
    quality: tuple[QualityRuleResult, ...] = ()


class AutoLoaderBronzeProcessor:
    """Discover files, then merge each micro-batch through the Bronze sink."""

    def __init__(
        self,
        connector: AutoLoaderSourceConnector | None = None,
        sink: DeltaBronzeSink | None = None,
        quality: QualityEngine | None = None,
    ) -> None:
        self._connector = connector or AutoLoaderSourceConnector()
        self._sink = sink or DeltaBronzeSink()
        self._quality = quality

    def process(
        self,
        spark: SparkSessionLike,
        definition: PipelineDefinition,
        run_id: str,
        *,
        checkpoint_location: str,
        schema_location: str,
    ) -> AutoLoaderResult:
        """Run one available-now query and merge its micro-batches safely."""
        self._validate(definition, run_id, checkpoint_location, schema_location)
        stream = self._connector.read(spark, definition, schema_location)
        batch_quality: list[tuple[QualityRuleResult, ...]] = []

        def process_batch(batch: DataFrameLike, epoch_id: int) -> None:
            row_count = batch.count()
            if row_count == 0:
                logger.info(
                    "Auto Loader pipeline %s processed empty epoch %s",
                    definition.pipeline_id,
                    epoch_id,
                )
                return
            data_columns = [
                column for column in batch.columns if column != RESCUED_DATA_COLUMN
            ]
            if RESCUED_DATA_COLUMN in batch.columns:
                rescued = batch.filter(
                    f"{_quote_identifier(RESCUED_DATA_COLUMN)} IS NOT NULL"
                ).count()
                if rescued:
                    # The rescued values themselves are never logged: they are source data.
                    raise BronzeProcessingError(
                        f"{rescued} rows contain values that do not match the declared "
                        "source column types or schema; nothing was written. Inspect "
                        "the files in the landing location, fix them, and rerun"
                    )
            _validate_declared_types(batch, definition)
            watermark = definition.watermark_column
            if watermark is None:
                raise BronzeProcessingError("Auto Loader requires a watermark column")
            if watermark not in batch.columns:
                raise BronzeProcessingError(
                    f"Auto Loader batch is missing watermark column {watermark!r}"
                )
            if batch.filter(f"{_quote_identifier(watermark)} IS NULL").count():
                raise BronzeProcessingError(
                    "Auto Loader watermark columns must not contain NULL values"
                )

            reserved = set((*_PROVENANCE_COLUMNS, *_FILE_PROVENANCE_COLUMNS))
            collisions = sorted(
                column for column in data_columns if column.casefold() in reserved
            )
            if collisions:
                raise BronzeProcessingError(
                    "source contains reserved framework columns: "
                    + ", ".join(collisions)
                )

            enriched = batch.selectExpr(
                *(_quote_identifier(column) for column in data_columns),
                f"{_sql_string(definition.pipeline_id)} AS "
                f"{_quote_identifier('_ingest_pipeline_id')}",
                f"{_sql_string(definition.source_id)} AS "
                f"{_quote_identifier('_ingest_source_id')}",
                f"{_sql_string(run_id)} AS {_quote_identifier('_ingest_run_id')}",
                f"current_timestamp() AS {_quote_identifier('_ingest_timestamp')}",
                "_metadata.file_name AS `_ingest_source_file`",
                "_metadata.file_modification_time AS "
                "`_ingest_file_modification_time`",
            )
            outcome = apply_quality_gate(
                self._quality,
                cast(Any, spark),
                cast(Any, enriched),
                definition,
                run_id,
                allow_quarantine=False,
                record_results=False,
            )
            batch_quality.append(outcome.results)
            self._sink.write_guarded(
                spark,
                cast(DataFrameLike, outcome.dataframe),
                definition,
                watermark_column=watermark,
            )

        query = (
            stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", checkpoint_location)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        failure = query.exception()
        if failure is not None:
            raise BronzeProcessingError(
                f"Auto Loader stream failed: {failure}"
            ) from failure

        target = (
            f"{definition.target_catalog}."
            f"{definition.target_schema}."
            f"{definition.target_table}"
        )
        rows_written = 0
        if spark.catalog.tableExists(target):
            rows_written = spark.table(target).filter(
                f"{_quote_identifier('_ingest_run_id')} = {_sql_string(run_id)}"
            ).count()
        quality = aggregate_quality_results(definition, batch_quality)
        if self._quality is not None and quality:
            self._quality.record(cast(Any, spark), definition, run_id, quality)
        logger.info(
            "Completed Auto Loader pipeline %s: %s rows written",
            definition.pipeline_id,
            rows_written,
        )
        return AutoLoaderResult(
            definition.pipeline_id,
            definition.source_id,
            target,
            rows_written,
            quality,
        )

    @staticmethod
    def _validate(
        definition: PipelineDefinition,
        run_id: str,
        checkpoint_location: str,
        schema_location: str,
    ) -> None:
        if not definition.enabled:
            raise PipelineDisabledError(
                f"pipeline {definition.pipeline_id!r} is disabled"
            )
        target = definition.document["target"]
        if (
            definition.ingestion_mode != "autoloader"
            or definition.source_type not in {"csv", "json", "parquet"}
            or definition.target_layer != "bronze"
            or definition.load_mode != "incremental"
            or definition.write_mode != "merge"
            or not definition.primary_key
            or definition.watermark_column is None
        ):
            raise UnsupportedLoadConfigurationError(
                "Auto Loader requires an enabled incremental file-to-Bronze "
                "merge with a primary key and watermark"
            )
        if (
            definition.dependencies
            or definition.document["transformations"]
        ):
            raise UnsupportedLoadConfigurationError(
                "Auto Loader Bronze does not execute dependencies, "
                "or transformations"
            )
        if not isinstance(target, Mapping):
            raise BronzeProcessingError("target metadata is invalid")
        schema_evolution = target.get("schema_evolution")
        if schema_evolution != "strict":
            raise UnsupportedLoadConfigurationError(
                "Auto Loader currently requires strict schema evolution"
            )
        if not run_id.strip():
            raise SourceConfigurationError("run_id must not be empty")
        for name, value in (
            ("checkpoint_location", checkpoint_location),
            ("schema_location", schema_location),
        ):
            if (
                not isinstance(value, str)
                or not value.strip()
                or any(marker in value for marker in _UNRESOLVED_PATH_MARKERS)
            ):
                raise SourceConfigurationError(
                    f"{name} must be a resolved, non-empty location"
                )
        if checkpoint_location == schema_location:
            raise SourceConfigurationError(
                "checkpoint and schema locations must be distinct"
            )
