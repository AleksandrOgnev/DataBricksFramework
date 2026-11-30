"""Run one metadata-driven Bronze batch as a Databricks Job task."""

import argparse
from pathlib import Path
from typing import Protocol, cast

from databricks_metadata_etl.framework.bronze import (
    BronzeProcessor,
    BronzeResult,
)
from databricks_metadata_etl.framework.incremental import (
    BatchProgressError,
    DeltaBatchStore,
    SqlSession,
    run_ordered_batch,
)
from databricks_metadata_etl.framework.quality import (
    DeltaQualityResultSink,
    QualityEngine,
)
from databricks_metadata_etl.framework.sources import CsvSourceConnector, SourceConnectorFactory
from databricks_metadata_etl.framework.types import SparkSessionLike
from databricks_metadata_etl.metadata import MetadataManager, PipelineDefinition


class JobSparkSession(SparkSessionLike, SqlSession, Protocol):
    """Spark operations needed for Bronze and durable progress."""


def load_definition(
    schema_path: Path, definition_path: Path, catalog: str, target_schema: str, table: str,
) -> PipelineDefinition:
    """Load and revalidate the environment-resolved pipeline definition."""
    template = MetadataManager(schema_path).load_file(definition_path)
    document = template.to_dict()
    target = cast(dict[str, object], document["target"])
    target.update(catalog=catalog, target_schema=target_schema, table=table)
    return MetadataManager(schema_path, allowed_catalogs={catalog}).load_document(document)


def process_batch(
    spark: SparkSessionLike,
    definition: PipelineDefinition,
    source_path: str,
    run_id: str,
    batch_sequence: int | None = None,
    quality_results_table: str = "",
) -> BronzeResult:
    connector = CsvSourceConnector(path_resolver=lambda _: source_path)
    quality = (
        QualityEngine(DeltaQualityResultSink(quality_results_table))
        if quality_results_table
        else None
    )
    return BronzeProcessor(
        connector_factory=SourceConnectorFactory({"csv": connector}),
        quality=quality,
    ).process(spark, definition, run_id, batch_sequence=batch_sequence)


def run_batch(
    spark: SparkSessionLike,
    *,
    schema_path: Path,
    definition_path: Path,
    source_path: str,
    catalog: str,
    target_schema: str,
    table: str,
    run_id: str,
    quality_results_table: str = "",
) -> BronzeResult:
    """Validate an environment-resolved definition and process one CSV batch."""
    definition = load_definition(schema_path, definition_path, catalog, target_schema, table)
    return process_batch(
        spark, definition, source_path, run_id,
        quality_results_table=quality_results_table,
    )


def run_incremental_job(
    spark: JobSparkSession,
    *,
    schema_path: Path,
    definition_path: Path,
    source_path: str,
    catalog: str,
    target_schema: str,
    table: str,
    state_table: str,
    batch_id: str,
    sequence: int,
    run_id: str,
    write_batch_sequence: bool = False,
    quality_results_table: str = "",
) -> BronzeResult:
    """Run one batch with durable progress in a dedicated Delta table.

    With ``write_batch_sequence`` every row also records the Bronze definition's
    ``load.batch_sequence_column`` (default ``_ingest_batch_sequence``), which Silver
    ``batch_sequence`` change detection reads through its ``sequence_column``.
    Enable it only for tables created with that column.
    """
    definition = load_definition(schema_path, definition_path, catalog, target_schema, table)
    if state_table.casefold() == table.casefold():
        raise BatchProgressError("progress and Bronze target tables must be distinct")
    target = f"{catalog}.{target_schema}.{table}"
    store = DeltaBatchStore(
        spark, catalog=catalog, schema=target_schema, table=state_table,
        pipeline_id=definition.pipeline_id, source_id=definition.source_id, target=target,
    )
    store.initialize()
    return run_ordered_batch(
        definition,
        store=store,
        target_exists=lambda: spark.catalog.tableExists(target),
        process=lambda: process_batch(
            spark, definition, source_path, run_id,
            batch_sequence=sequence if write_batch_sequence else None,
            quality_results_table=quality_results_table,
        ),
        source_path=source_path,
        batch_id=batch_id,
        sequence=sequence,
        run_id=run_id,
    )


def main() -> None:
    """Parse task arguments and invoke the processor on the job Spark session."""
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in (
        "schema-path", "definition-path", "source-path",
        "catalog", "target-schema", "table", "state-table", "batch-id", "run-id",
    ):
        parser.add_argument(f"--{argument}", required=True)
    parser.add_argument("--sequence", required=True, type=int)
    parser.add_argument("--write-batch-sequence", action="store_true")
    parser.add_argument("--quality-results-table", default="")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    result = run_incremental_job(
        cast(JobSparkSession, SparkSession.builder.getOrCreate()),
        schema_path=Path(args.schema_path),
        definition_path=Path(args.definition_path),
        source_path=args.source_path,
        catalog=args.catalog,
        target_schema=args.target_schema,
        table=args.table,
        state_table=args.state_table,
        batch_id=args.batch_id,
        sequence=args.sequence,
        run_id=args.run_id,
        write_batch_sequence=args.write_batch_sequence,
        quality_results_table=args.quality_results_table,
    )
    print(
        f"Bronze pipeline {result.pipeline_id}: {result.action} "
        f"{result.target_table} (run {args.run_id})",
        flush=True,
    )


if __name__ == "__main__":
    main()
