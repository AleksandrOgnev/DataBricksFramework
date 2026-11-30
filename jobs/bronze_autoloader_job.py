"""Run one metadata-driven Auto Loader Bronze query as a Databricks Job task."""

import argparse
from pathlib import Path
from typing import cast

from databricks_metadata_etl.framework.autoloader import (
    AutoLoaderBronzeProcessor,
    AutoLoaderResult,
)
from databricks_metadata_etl.framework.quality import (
    DeltaQualityResultSink,
    QualityEngine,
)
from databricks_metadata_etl.framework.sources import AutoLoaderSourceConnector
from databricks_metadata_etl.framework.types import SparkSessionLike
from databricks_metadata_etl.metadata import MetadataManager, PipelineDefinition


def load_definition(
    schema_path: Path,
    definition_path: Path,
    catalog: str,
    target_schema: str,
    table: str,
) -> PipelineDefinition:
    """Resolve deployment target names and validate the resulting definition."""
    template = MetadataManager(schema_path).load_file(definition_path)
    document = template.to_dict()
    target = cast(dict[str, object], document["target"])
    target.update(catalog=catalog, target_schema=target_schema, table=table)
    return MetadataManager(schema_path, allowed_catalogs={catalog}).load_document(
        document
    )


def run(
    spark: SparkSessionLike,
    *,
    schema_path: Path,
    definition_path: Path,
    source_path: str,
    checkpoint_location: str,
    schema_location: str,
    catalog: str,
    target_schema: str,
    table: str,
    run_id: str,
    quality_results_table: str = "",
) -> AutoLoaderResult:
    """Process currently available files using a checkpointed Auto Loader query."""
    definition = load_definition(
        schema_path, definition_path, catalog, target_schema, table
    )
    connector = AutoLoaderSourceConnector(path_resolver=lambda _: source_path)
    quality = (
        QualityEngine(DeltaQualityResultSink(quality_results_table))
        if quality_results_table
        else None
    )
    return AutoLoaderBronzeProcessor(connector=connector, quality=quality).process(
        spark,
        definition,
        run_id,
        checkpoint_location=checkpoint_location,
        schema_location=schema_location,
    )


def main() -> None:
    """Parse Job arguments and execute one available-now Auto Loader run."""
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in (
        "schema-path",
        "definition-path",
        "source-path",
        "checkpoint-location",
        "schema-location",
        "catalog",
        "target-schema",
        "table",
        "run-id",
    ):
        parser.add_argument(f"--{argument}", required=True)
    parser.add_argument("--quality-results-table", default="")
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    result = run(
        cast(SparkSessionLike, SparkSession.builder.getOrCreate()),
        schema_path=Path(args.schema_path),
        definition_path=Path(args.definition_path),
        source_path=args.source_path,
        checkpoint_location=args.checkpoint_location,
        schema_location=args.schema_location,
        catalog=args.catalog,
        target_schema=args.target_schema,
        table=args.table,
        run_id=args.run_id,
        quality_results_table=args.quality_results_table,
    )
    print(
        f"Bronze Auto Loader pipeline {result.pipeline_id}: "
        f"{result.rows_written} rows written into {result.target_table} "
        f"(run {args.run_id})",
        flush=True,
    )


if __name__ == "__main__":
    main()
