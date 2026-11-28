"""Run one load-group pipeline: resolve its environment and call its processor."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from databricks_metadata_etl.framework.autoloader import AutoLoaderBronzeProcessor
from databricks_metadata_etl.framework.bronze import BronzeProcessor
from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.framework.silver import SilverProcessor
from databricks_metadata_etl.framework.silver_state import (
    DeltaCdfProgressStore,
    DeltaWatermarkProgressStore,
)
from databricks_metadata_etl.framework.sources import (
    AutoLoaderSourceConnector,
    CsvSourceConnector,
    SourceConnectorFactory,
)
from databricks_metadata_etl.metadata import MetadataManager, PipelineDefinition
from databricks_metadata_etl.orchestration.environment import (
    EnvironmentConfig,
    resolve_document,
)
from databricks_metadata_etl.orchestration.graph import LoadGroupError, runnable_issue

logger = logging.getLogger(__name__)
QUALITY_RESULTS_TABLE = "pipeline_quality_results"


@dataclass(frozen=True)
class TaskResult:
    pipeline_id: str
    layer: str
    target_table: str
    action: str


def resolve_definition(
    definition: PipelineDefinition,
    environment: EnvironmentConfig,
    schema_path: Path,
) -> PipelineDefinition:
    """Map logical names to physical ones and re-validate the result."""
    allowed_catalogs = {mapping.catalog for mapping in environment.schemas.values()}
    return MetadataManager(
        schema_path,
        allowed_catalogs=allowed_catalogs,
        allowed_code_refs=set(_code_refs(definition)),
    ).load_document(resolve_document(definition.document, environment))


def progress_table(pipeline_id: str) -> str:
    return "_progress_" + pipeline_id.replace("-", "_")


def run_task(
    spark: Any,
    logical: PipelineDefinition,
    environment: EnvironmentConfig,
    *,
    schema_path: Path,
    sql_model_root: Path,
    run_id: str,
    effective_at: str | None,
) -> TaskResult:
    """Execute one pipeline with environment-resolved locations."""
    issue = runnable_issue(logical)
    if issue is not None:
        raise LoadGroupError(f"{logical.pipeline_id} {issue}")
    definition = resolve_definition(logical, environment, schema_path)
    quality = QualityEngine(
        DeltaQualityResultSink(environment.control_table(QUALITY_RESULTS_TABLE))
    )
    target = (
        f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
    )
    logger.info("Running pipeline %s into %s", definition.pipeline_id, target)

    if definition.target_layer == "bronze":
        if definition.ingestion_mode == "autoloader":
            location = f"{environment.storage_root}/{definition.pipeline_id}"
            autoloader = AutoLoaderBronzeProcessor(
                connector=AutoLoaderSourceConnector(path_resolver=environment.connection)
            ).process(
                spark,
                definition,
                run_id,
                checkpoint_location=f"{location}/checkpoint",
                schema_location=f"{location}/schema",
            )
            return TaskResult(
                definition.pipeline_id, "bronze", target,
                f"{autoloader.rows_written} rows written",
            )
        connector = CsvSourceConnector(path_resolver=environment.connection)
        bronze = BronzeProcessor(
            connector_factory=SourceConnectorFactory({"csv": connector}), quality=quality
        ).process(spark, definition, run_id)
        return TaskResult(definition.pipeline_id, "bronze", target, bronze.action)

    if definition.target_layer == "silver":
        cdf_state, watermark_state = _silver_state(spark, definition, environment, target)
        silver = SilverProcessor(quality=quality).process(
            spark, definition, cdf_state=cdf_state, watermark_state=watermark_state,
            run_id=run_id,
        )
        return TaskResult(definition.pipeline_id, "silver", target, silver.action)

    target_metadata = definition.document["target"]
    has_history = isinstance(target_metadata, Mapping) and "history" in target_metadata
    registry = SqlModelRegistry(sql_model_root, set(_code_refs(definition)))
    gold = GoldProcessor(registry, quality=quality).process(
        spark, definition, effective_at=effective_at if has_history else None, run_id=run_id
    )
    return TaskResult(definition.pipeline_id, "gold", target, gold.action)


def _silver_state(
    spark: Any,
    definition: PipelineDefinition,
    environment: EnvironmentConfig,
    target: str,
) -> tuple[DeltaCdfProgressStore | None, DeltaWatermarkProgressStore | None]:
    load = cast(Mapping[str, object], definition.document["load"])
    change = load.get("change_detection")
    strategy = change.get("strategy") if isinstance(change, Mapping) else None
    # One progress table per pipeline: parallel tasks never update a shared table.
    stream = {
        "catalog": environment.control_catalog,
        "schema": environment.control_schema,
        "table": progress_table(definition.pipeline_id),
        "pipeline_id": definition.pipeline_id,
        "source_id": definition.source_id,
        "target": target,
    }
    if strategy == "delta_cdf":
        return DeltaCdfProgressStore(spark, **stream), None
    if strategy == "watermark":
        watermark = cast(Mapping[str, object], load["watermark"])
        return None, DeltaWatermarkProgressStore(
            spark, **stream, watermark_type=cast(str, watermark["type"])
        )
    if strategy == "batch_sequence":
        return None, DeltaWatermarkProgressStore(spark, **stream, watermark_type="integer")
    return None, None


def _code_refs(definition: PipelineDefinition) -> tuple[str, ...]:
    transformations = definition.document["transformations"]
    return tuple(
        str(operation["code_ref"])
        for operation in cast(tuple[object, ...], transformations)
        if isinstance(operation, Mapping) and isinstance(operation.get("code_ref"), str)
    )
