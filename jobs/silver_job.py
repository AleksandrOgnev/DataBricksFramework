"""Run one full Bronze-to-Silver snapshot as a Databricks Job."""

import argparse
from pathlib import Path
from typing import cast

from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.framework.silver import SilverProcessor, SilverSparkSession
from databricks_metadata_etl.framework.silver_state import (
    CdfSparkSession,
    DeltaCdfProgressStore,
    DeltaWatermarkProgressStore,
)
from databricks_metadata_etl.metadata import MetadataManager


def main() -> None:
    """Resolve environment-specific tables, validate metadata, and run Silver."""
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in (
        "schema-path", "definition-path", "source-table",
        "catalog", "target-schema", "table", "state-table",
    ):
        parser.add_argument(f"--{argument}", required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--quality-results-table", default="",
        help="Three-part pipeline_quality_results table; required when rules exist.",
    )
    args = parser.parse_args()

    schema_path = Path(args.schema_path)
    template = MetadataManager(schema_path).load_file(Path(args.definition_path))
    document = template.to_dict()
    source = cast(dict[str, object], document["source"])
    target = cast(dict[str, object], document["target"])
    source["object"] = args.source_table
    target.update(catalog=args.catalog, target_schema=args.target_schema, table=args.table)
    definition = MetadataManager(schema_path, allowed_catalogs={args.catalog}).load_document(
        document
    )

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    if args.state_table.casefold() == args.table.casefold():
        raise ValueError("progress and Silver target tables must be distinct")
    stream = {
        "catalog": args.catalog,
        "schema": args.target_schema,
        "table": args.state_table,
        "pipeline_id": definition.pipeline_id,
        "source_id": definition.source_id,
        "target": f"{args.catalog}.{args.target_schema}.{args.table}",
    }
    load = cast(dict[str, object], document["load"])
    change = cast(dict[str, object] | None, load.get("change_detection"))
    strategy = change.get("strategy") if change is not None else None
    cdf_state = (
        DeltaCdfProgressStore(cast(CdfSparkSession, spark), **stream)
        if strategy == "delta_cdf"
        else None
    )
    watermark = cast(dict[str, object] | None, load.get("watermark"))
    watermark_state = (
        DeltaWatermarkProgressStore(
            cast(CdfSparkSession, spark), **stream, watermark_type=cast(str, watermark["type"])
        )
        if strategy == "watermark" and watermark is not None
        else None
    )
    if strategy == "batch_sequence":
        watermark_state = DeltaWatermarkProgressStore(
            cast(CdfSparkSession, spark), **stream, watermark_type="integer"
        )
    quality = (
        QualityEngine(DeltaQualityResultSink(args.quality_results_table))
        if args.quality_results_table
        else None
    )
    result = SilverProcessor(quality=quality).process(
        cast(SilverSparkSession, spark), definition,
        cdf_state=cdf_state, watermark_state=watermark_state,
        run_id=args.run_id,
    )
    print(
        f"Silver pipeline {result.pipeline_id}: {result.action} {result.target_table}; "
        f"source {result.source_table} version {result.source_version}",
        flush=True,
    )


if __name__ == "__main__":
    main()
