"""Opt-in live Serverless test for hash change detection on a Delta source; drops its UUID tables on exit."""

import subprocess
import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

ROOT = Path(__file__).resolve().parents[1]
BUNDLE_PATH = ROOT / "silver_bundle"
JOB_KEY = "silver_hash"
CATALOG = "alekscatalog"
SCHEMA = "aleksschema"
DEFINITION_PATH = "config/metadata/examples/customers-silver-hash.json"


def run_silver_job(tables: dict[str, str]) -> None:
    """Run the deployed hash Silver job against the test tables and fail on error."""
    params = (
        f"source_table={tables['source']},"
        f"target_table={tables['target'].split('.')[-1]},"
        f"state_table={tables['state'].split('.')[-1]},"
        f"definition_path={DEFINITION_PATH}"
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


def target_version(spark, table: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"]


def main() -> None:
    spark = DatabricksSession.builder.profile("DB_DEV").serverless().getOrCreate()
    token = uuid.uuid4().hex
    names = {key: f"hash_{token}_{key}" for key in ("source", "target", "state")}
    tables = {key: f"{CATALOG}.{SCHEMA}.{name}" for key, name in names.items()}
    for table in tables.values():
        if spark.catalog.tableExists(table):
            raise RuntimeError(f"refusing to modify existing table {table}")

    print(f"Test prefix: hash_{token}", flush=True)
    try:
        spark.sql(
            f"CREATE TABLE {tables['source']} (customer_id STRING, name STRING, city STRING) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {tables['source']} VALUES "
            "('A', 'Ada', 'Oslo'), ('B', 'Bob', ''), ('C', 'Cy', 'Rome')"
        )

        run_silver_job(tables)
        bootstrap = [("A", "Ada", "Oslo"), ("B", "Bob", ""), ("C", "Cy", "Rome")]
        assert snapshot(spark, tables["target"]) == bootstrap, "bootstrap mismatch"
        print("Bootstrap: 3 keys match", flush=True)

        # Mixed change: update name, NULL-ing a value that was an empty string, delete C, insert D.
        spark.sql(f"UPDATE {tables['source']} SET name = 'Bobby' WHERE customer_id = 'B'")
        spark.sql(f"UPDATE {tables['source']} SET city = NULL WHERE customer_id = 'A'")
        spark.sql(f"DELETE FROM {tables['source']} WHERE customer_id = 'C'")
        spark.sql(f"INSERT INTO {tables['source']} VALUES ('D', 'Dee', 'Lima')")
        expected = [("A", "Ada", None), ("B", "Bobby", ""), ("D", "Dee", "Lima")]

        run_silver_job(tables)
        assert snapshot(spark, tables["target"]) == expected, "incremental mismatch"
        print("Incremental: update, NULL-vs-empty, delete, and insert applied", flush=True)

        version = target_version(spark, tables["target"])
        run_silver_job(tables)
        assert snapshot(spark, tables["target"]) == expected, "rerun mismatch"
        assert target_version(spark, tables["target"]) == version, "rerun wrote to target"
        print("Rerun: no_changes, target version unchanged", flush=True)
    finally:
        for table in reversed(list(tables.values())):
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        print("Dropped all integration tables", flush=True)


if __name__ == "__main__":
    main()
