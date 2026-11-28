"""Run one allowlisted, metadata-defined Gold SQL model."""

import argparse
from pathlib import Path
from typing import cast

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.metadata import MetadataManager


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in (
        "schema-path", "definition-path", "source-table",
        "catalog", "target-schema", "table", "sql-model-root",
    ):
        parser.add_argument(f"--{argument}", required=True)
    parser.add_argument("--allowed-code-ref", action="append", required=True)
    parser.add_argument("--effective-at", required=False)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--quality-results-table", default="",
        help="Three-part pipeline_quality_results table; required when rules exist.",
    )
    args = parser.parse_args()

    registry = SqlModelRegistry(
        Path(args.sql_model_root), set(args.allowed_code_ref)
    )
    template = MetadataManager(
        Path(args.schema_path), allowed_code_refs=registry.allowed_refs
    ).load_file(Path(args.definition_path))
    document = template.to_dict()
    source = cast(dict[str, object], document["source"])
    target = cast(dict[str, object], document["target"])
    source["object"] = args.source_table
    target.update(catalog=args.catalog, target_schema=args.target_schema, table=args.table)
    definition = MetadataManager(
        Path(args.schema_path),
        allowed_catalogs={args.catalog},
        allowed_code_refs=registry.allowed_refs,
    ).load_document(document)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    quality = (
        QualityEngine(DeltaQualityResultSink(args.quality_results_table))
        if args.quality_results_table
        else None
    )
    result = GoldProcessor(registry, quality=quality).process(
        spark, definition, effective_at=args.effective_at or None, run_id=args.run_id
    )
    print(
        f"Gold pipeline {result.pipeline_id}: {result.action} {result.target_table} "
        f"using {result.model_ref}",
        flush=True,
    )


if __name__ == "__main__":
    main()
