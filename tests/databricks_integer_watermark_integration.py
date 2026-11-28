"""Opt-in live Serverless test for integer watermark lookback; drops its UUID tables on exit."""

import subprocess
import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

ROOT = Path(__file__).resolve().parents[1]
BUNDLE_PATH = ROOT / "silver_bundle"
JOB_KEY = "silver_integer_watermark"
CATALOG = "alekscatalog"
SCHEMA = "aleksschema"


def run_silver_job(tables: dict[str, str]) -> None:
    """Run the deployed integer-watermark Silver job against the test tables and fail on error."""
    params = (
        f"source_table={tables['source']},"
        f"target_table={tables['target'].split('.')[-1]},"
        f"state_table={tables['state'].split('.')[-1]}"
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


def snapshot(spark, table: str) -> list[tuple]:
    rows = spark.table(table).select("customer_id", "customer_name", "city").collect()
    return sorted((r.customer_id, r.customer_name, r.city) for r in rows)


def main() -> None:
    spark = DatabricksSession.builder.profile("DB_DEV").serverless().getOrCreate()
    token = uuid.uuid4().hex
    names = {key: f"int_wm_{token}_{key}" for key in ("source", "target", "state")}
    tables = {key: f"{CATALOG}.{SCHEMA}.{name}" for key, name in names.items()}
    for table in tables.values():
        if spark.catalog.tableExists(table):
            raise RuntimeError(f"refusing to modify existing table {table}")

    print(f"Test prefix: int_wm_{token}", flush=True)
    try:
        spark.sql(
            f"CREATE TABLE {tables['source']} "
            "(customer_id STRING, name STRING, city STRING, updated_seq BIGINT) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {tables['source']} VALUES "
            "('A', 'Ada', 'Oslo', 1), ('B', 'Bob', 'Rome', 2), ('C', 'Cy', 'Lima', 3)"
        )

        run_silver_job(tables)
        bootstrap = [("A", "Ada", "Oslo"), ("B", "Bob", "Rome"), ("C", "Cy", "Lima")]
        assert snapshot(spark, tables["target"]) == bootstrap, "bootstrap mismatch"
        print("Bootstrap: checkpoint at 3, 3 keys match", flush=True)

        # Checkpoint is 3 and lookback_value is 2, so the lower bound is 1 (exclusive).
        # Eve (seq 2) is inside the window and must merge; Fay (seq 1) is at the bound and must not.
        spark.sql(
            f"INSERT INTO {tables['source']} VALUES "
            "('E', 'Eve', 'Paris', 2), ('F', 'Fay', 'Nice', 1)"
        )
        expected = bootstrap + [("E", "Eve", "Paris")]

        run_silver_job(tables)
        assert snapshot(spark, tables["target"]) == expected, "late in-window insert mismatch"
        print("Late insert at seq 2 merged; late insert at seq 1 (outside window) not merged", flush=True)

        run_silver_job(tables)
        assert snapshot(spark, tables["target"]) == expected, "rerun mismatch"
        print("Rerun: snapshot unchanged", flush=True)
    finally:
        for table in reversed(list(tables.values())):
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        print("Dropped all integration tables", flush=True)


if __name__ == "__main__":
    main()
