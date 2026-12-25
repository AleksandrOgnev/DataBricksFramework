"""Run one load-group pipeline: resolve its environment and call its processor."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from databricks_metadata_etl.framework.autoloader import AutoLoaderBronzeProcessor
from databricks_metadata_etl.framework.bronze import BronzeProcessor
from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import (
    DeltaQualityResultSink,
    QualityEngine,
    QualityRuleResult,
    quarantine_table_name,
)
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
from databricks_metadata_etl.metadata import (
    DataQualityError,
    MetadataManager,
    PipelineDefinition,
)
from databricks_metadata_etl.orchestration.environment import (
    EnvironmentConfig,
    resolve_document,
)
from databricks_metadata_etl.orchestration.graph import LoadGroupError, runnable_issue
from databricks_metadata_etl.orchestration.run_log import (
    RUN_EVENTS_TABLE,
    RunContext,
    RunEventLog,
    WriteMetrics,
    ensure_run_events_table,
    quality_status,
    table_version,
    view_statements,
    write_metrics,
)

logger = logging.getLogger(__name__)
QUALITY_RESULTS_TABLE = "pipeline_quality_results"


@dataclass(frozen=True)
class TaskResult:
    pipeline_id: str
    layer: str
    target_table: str
    action: str
    quality: tuple[QualityRuleResult, ...] = ()
    metrics: WriteMetrics | None = None
    rows_quarantined: int | None = None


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


def create_run_log_views(spark: Any, environment: EnvironmentConfig) -> None:
    """Create the control tables (if absent) and the load-overview views."""
    events_table = environment.control_table(RUN_EVENTS_TABLE)
    quality_table = environment.control_table(QUALITY_RESULTS_TABLE)
    ensure_run_events_table(spark, events_table)
    DeltaQualityResultSink(quality_table).ensure_table(spark)
    prefix = (
        f"{environment.control_catalog}.{environment.control_schema}."
        f"{environment.control_table_prefix}"
    )
    for statement in view_statements(events_table, quality_table, prefix):
        spark.sql(statement)


def run_task(
    spark: Any,
    logical: PipelineDefinition,
    environment: EnvironmentConfig,
    *,
    schema_path: Path,
    sql_model_root: Path,
    run_id: str,
    effective_at: str | None,
    load_group: str | None = None,
    task_run_id: str | None = None,
) -> TaskResult:
    """Execute one pipeline with environment-resolved locations and log the run.

    Emits ``started`` then ``succeeded`` or ``failed`` events. Failures are
    re-raised so Lakeflow Jobs applies task retries and skips dependents.
    """
    issue = runnable_issue(logical)
    if issue is not None:
        raise LoadGroupError(f"{logical.pipeline_id} {issue}")
    definition = resolve_definition(logical, environment, schema_path)
    target = (
        f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}"
    )
    log = RunEventLog(
        spark,
        environment.control_table(RUN_EVENTS_TABLE),
        RunContext(
            environment.name, load_group, run_id, task_run_id, definition.pipeline_id,
            definition.definition_version, definition.target_layer, target,
        ),
    )
    log.emit("started")
    quarantine = quarantine_table_name(definition)
    versions = _versions(spark, (target, quarantine))
    started = time.monotonic()
    try:
        action, quality = _execute(
            spark, definition, environment, target,
            sql_model_root=sql_model_root, run_id=run_id, effective_at=effective_at,
        )
    except Exception as exc:
        log.emit(
            "failed",
            duration_ms=int((time.monotonic() - started) * 1000),
            quality_status="failed" if isinstance(exc, DataQualityError) else None,
            error_class=type(exc).__name__,
            error_message=str(exc),
        )
        raise
    duration_ms = int((time.monotonic() - started) * 1000)
    metrics = _metrics(spark, target, versions)
    quarantined = _metrics(spark, quarantine, versions)
    result = TaskResult(
        definition.pipeline_id, definition.target_layer, target, action, quality, metrics,
        quarantined.rows_inserted if quarantined is not None else None,
    )
    log.emit(
        "succeeded",
        action=action,
        rows_inserted=metrics.rows_inserted if metrics else None,
        rows_updated=metrics.rows_updated if metrics else None,
        rows_deleted=metrics.rows_deleted if metrics else None,
        rows_quarantined=result.rows_quarantined,
        target_version=metrics.target_version if metrics else None,
        quality_status=quality_status([rule.status for rule in quality]),
        duration_ms=duration_ms,
    )
    return result


def _execute(
    spark: Any,
    definition: PipelineDefinition,
    environment: EnvironmentConfig,
    target: str,
    *,
    sql_model_root: Path,
    run_id: str,
    effective_at: str | None,
) -> tuple[str, tuple[QualityRuleResult, ...]]:
    quality = QualityEngine(
        DeltaQualityResultSink(environment.control_table(QUALITY_RESULTS_TABLE))
    )
    logger.info("Running pipeline %s into %s", definition.pipeline_id, target)

    if definition.target_layer == "bronze":
        source_path = environment.source_location(
            cast(Mapping[str, object], definition.document["source"])
        )
        if definition.ingestion_mode == "autoloader":
            location = f"{environment.storage_root}/{definition.pipeline_id}"
            autoloader = AutoLoaderBronzeProcessor(
                connector=AutoLoaderSourceConnector(path_resolver=lambda _: source_path),
                quality=quality,
            ).process(
                spark,
                definition,
                run_id,
                checkpoint_location=f"{location}/checkpoint",
                schema_location=f"{location}/schema",
            )
            return f"{autoloader.rows_written} rows processed", autoloader.quality
        connector = CsvSourceConnector(path_resolver=lambda _: source_path)
        bronze = BronzeProcessor(
            connector_factory=SourceConnectorFactory({"csv": connector}), quality=quality
        ).process(spark, definition, run_id)
        return bronze.action, bronze.quality

    if definition.target_layer == "silver":
        cdf_state, watermark_state = _silver_state(spark, definition, environment, target)
        silver = SilverProcessor(quality=quality).process(
            spark, definition, cdf_state=cdf_state, watermark_state=watermark_state,
            run_id=run_id,
        )
        return silver.action, silver.quality

    target_metadata = definition.document["target"]
    needs_time = isinstance(target_metadata, Mapping) and (
        "history" in target_metadata or "refresh" in target_metadata
    )
    registry = SqlModelRegistry(sql_model_root, set(_code_refs(definition)))
    gold = GoldProcessor(registry, quality=quality).process(
        spark, definition, effective_at=effective_at if needs_time else None, run_id=run_id
    )
    return gold.action, gold.quality


def _versions(spark: Any, tables: tuple[str, ...]) -> dict[str, int | None] | None:
    try:
        return {table: table_version(spark, table) for table in tables}
    except Exception as exc:  # noqa: BLE001 - metrics must never fail the load
        logger.warning("Could not read table versions before the write: %s", type(exc).__name__)
        return None


def _metrics(
    spark: Any, table: str, versions: dict[str, int | None] | None
) -> WriteMetrics | None:
    if versions is None:
        return None
    try:
        return write_metrics(spark, table, versions[table])
    except Exception as exc:  # noqa: BLE001 - metrics must never fail the load
        logger.warning("Could not read write metrics for %s: %s", table, type(exc).__name__)
        return None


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
