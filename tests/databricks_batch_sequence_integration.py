"""Opt-in live Serverless test for batch_sequence Bronze-to-Silver; drops its UUID tables on exit."""

import subprocess
import uuid
from pathlib import Path
from typing import cast

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.bronze import BATCH_SEQUENCE_COLUMN, BronzeProcessor
from databricks_metadata_etl.framework.quality import (
    DeltaQualityResultSink,
    QualityEngine,
)
from databricks_metadata_etl.framework.sources import SourceConnectorFactory
from databricks_metadata_etl.metadata import MetadataManager
from jobs.bronze_job import load_definition as load_bronze_definition

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
BRONZE_PATH = ROOT / "config" / "metadata" / "examples" / "customers-bronze.json"
BUNDLE_PATH = ROOT / "silver_bundle"
JOB_KEY = "silver_batch_sequence"
CATALOG = "alekscatalog"
SCHEMA = "aleksschema"
CUSTOM_SEQUENCE_COLUMN = "source_batch_seq"
ROW_SCHEMA = "customer_id STRING, name STRING, updated_at BIGINT"

BATCHES = [
    [("1001", "Ada Example", 1), ("1002", "Grace Example", 1)],
    # Updates 1001, which batch 1 created: its batch-1 sequence is superseded.
    [("1001", "Ada Updated", 2), ("1003", "Lin Example", 2)],
    [("1002", "Grace Updated", 3)],
    [("1003", "Lin Updated", 4), ("1004", "Mia Example", 4)],
]


class MemoryConnector:
    """Return one in-memory batch as a Spark DataFrame; stands in for a source system."""

    def __init__(self, rows):
        self.rows = rows

    def read(self, spark, definition):
        return spark.createDataFrame(self.rows, ROW_SCHEMA)


def expected_silver(batches: list[list[tuple]]) -> list[tuple]:
    """Latest name per key across batches, in the Silver shape (customer_id, customer_name)."""
    latest: dict[str, str] = {}
    for rows in batches:
        for customer_id, name, _updated_at in rows:
            latest[customer_id] = name
    return sorted(latest.items())


def silver_snapshot(spark, table: str) -> list[tuple]:
    rows = spark.table(table).select("customer_id", "customer_name").collect()
    return sorted((r.customer_id, r.customer_name) for r in rows)


def run_silver_job(tables: dict[str, str], definition_path: str) -> None:
    """Run the deployed batch_sequence Silver job against the test tables and fail on error."""
    params = (
        f"source_table={tables['bronze']},"
        f"target_table={tables['silver'].split('.')[-1]},"
        f"state_table={tables['state'].split('.')[-1]},"
        f"definition_path={definition_path}"
    )
    variables = [
        "--var", f"silver_source_table={CATALOG}.{SCHEMA}.silver_wm_job_wmjob01_src",
        "--var", f"silver_target_catalog={CATALOG}",
        "--var", f"silver_target_schema={SCHEMA}",
        "--var", "silver_target_table=silver_wm_job_wmjob01_tgt",
        "--var", "silver_state_table=silver_wm_job_wmjob01_state",
        "--var", "silver_definition_path=config/metadata/examples/customers-silver-watermark.json",
    ]
    completed = subprocess.run(
        ["databricks", "bundle", "run", JOB_KEY, "-p", "DB_DEV", *variables, "--params", params],
        cwd=BUNDLE_PATH,
        capture_output=True,
        text=True,
        check=False,
    )
    output = completed.stdout + completed.stderr
    if completed.returncode != 0 or "TERMINATED" not in output or "SUCCESS" not in output:
        raise RuntimeError(f"Silver job {JOB_KEY} failed:\n{output}")
    print(f"Silver job {JOB_KEY} succeeded", flush=True)


def run_check(spark, sequence_column: str, silver_definition_path: str) -> None:
    """Run bootstrap, incremental, and rerun for one Bronze/Silver sequence column name."""
    token = uuid.uuid4().hex
    names = {
        key: f"batch_sequence_{token}_{key}"
        for key in ("bronze", "silver", "state", "quality")
    }
    tables = {key: f"{CATALOG}.{SCHEMA}.{name}" for key, name in names.items()}
    for table in tables.values():
        if spark.catalog.tableExists(table):
            raise RuntimeError(f"refusing to modify existing table {table}")

    print(f"Test prefix: batch_sequence_{token} (column {sequence_column})", flush=True)
    try:
        bronze_definition = load_bronze_definition(
            SCHEMA_PATH, BRONZE_PATH, CATALOG, SCHEMA, names["bronze"]
        )
        if sequence_column != BATCH_SEQUENCE_COLUMN:
            document = bronze_definition.to_dict()
            cast(dict, document["load"])["batch_sequence_column"] = sequence_column
            bronze_definition = MetadataManager(
                SCHEMA_PATH, allowed_catalogs={CATALOG}
            ).load_document(document)

        def write_bronze(sequence: int, rows: list[tuple]) -> None:
            processor = BronzeProcessor(
                connector_factory=SourceConnectorFactory({"csv": MemoryConnector(rows)}),
                quality=QualityEngine(DeltaQualityResultSink(tables["quality"])),
            )
            processor.process(
                spark, bronze_definition, f"batch-{sequence}", batch_sequence=sequence
            )

        for sequence, rows in enumerate(BATCHES[:3], start=1):
            write_bronze(sequence, rows)
        print("Bronze batches 1-3 written with batch_sequence", flush=True)

        run_silver_job(tables, silver_definition_path)
        expected = expected_silver(BATCHES[:3])
        assert silver_snapshot(spark, tables["silver"]) == expected, "bootstrap mismatch"
        print(f"Silver bootstrap: {len(expected)} keys match", flush=True)

        write_bronze(4, BATCHES[3])
        run_silver_job(tables, silver_definition_path)
        expected = expected_silver(BATCHES)
        assert silver_snapshot(spark, tables["silver"]) == expected, "incremental mismatch"
        print(f"Silver incremental: {len(expected)} keys match", flush=True)

        run_silver_job(tables, silver_definition_path)
        assert silver_snapshot(spark, tables["silver"]) == expected, "rerun mismatch"
        print("Silver rerun: no new batches, snapshot unchanged", flush=True)
    finally:
        for table in reversed(list(tables.values())):
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        print("Dropped all integration tables", flush=True)


def main() -> None:
    spark = DatabricksSession.builder.profile("DB_DEV").serverless().getOrCreate()
    run_check(
        spark,
        BATCH_SEQUENCE_COLUMN,
        "config/metadata/examples/customers-silver-batch-sequence.json",
    )
    run_check(
        spark,
        CUSTOM_SEQUENCE_COLUMN,
        "config/metadata/examples/customers-silver-batch-sequence-custom.json",
    )


if __name__ == "__main__":
    main()
