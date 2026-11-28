"""Opt-in DB_DEV live check: load-group tasks, write metrics, run log, and views.

Runs the real task runner in dependency order (as the generated job would)
against UUID-prefixed tables in the profile's current schema, then drops them.
"""

import uuid
from dataclasses import replace
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.metadata import DataQualityError, MetadataManager
from databricks_metadata_etl.orchestration.environment import SchemaMapping, load_environment
from databricks_metadata_etl.orchestration.generator import RepositoryLayout, load_definitions
from databricks_metadata_etl.orchestration.graph import LoadGroup, build_graph
from databricks_metadata_etl.orchestration.runner import create_run_log_views, run_task

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
LAYOUT = RepositoryLayout.default(ROOT)
GROUP = LoadGroup("it_group", "", (
    "customers_silver_full_snapshot", "customers_gold", "customers_gold_scd2",
))


def run_group(spark, tasks, environment, run_id, effective_at):
    results = {}
    for index, task in enumerate(tasks):
        result = run_task(
            spark, task.definition, environment,
            schema_path=LAYOUT.schema_path, sql_model_root=LAYOUT.sql_model_root,
            run_id=run_id, effective_at=effective_at,
            load_group=GROUP.group_id, task_run_id=f"{run_id}{index}",
        )
        metrics = result.metrics
        results[task.pipeline_id] = (
            result.action, metrics.rows_inserted, metrics.rows_updated, metrics.rows_deleted,
        )
        print(f"  {task.pipeline_id}: {results[task.pipeline_id]}", flush=True)
    return results


def main() -> None:
    spark = DatabricksSession.builder.profile(PROFILE).serverless().getOrCreate()
    row = spark.sql("SELECT current_catalog() AS c, current_schema() AS s").collect()[0]
    catalog, schema = row["c"], row["s"]
    token = f"t{uuid.uuid4().hex[:12]}"
    dev = load_environment(ROOT / "config" / "environments" / "dev.yaml")
    environment = replace(
        dev,
        schemas={
            f"example_catalog.{layer}": SchemaMapping(catalog, schema, f"{token}_{prefix}_")
            for layer, prefix in (("bronze", "brz"), ("silver", "slv"), ("gold", "gld"))
        },
        control_catalog=catalog, control_schema=schema, control_table_prefix=f"{token}_",
    )
    definitions = load_definitions(LAYOUT)
    tasks = build_graph(GROUP, definitions)
    source = f"{catalog}.{schema}.{token}_brz_customers"
    events = environment.control_table("pipeline_run_events")

    try:
        spark.sql(
            f"CREATE TABLE {source} (customer_id STRING, name STRING, updated_at INT) USING DELTA"
        )
        spark.sql(f"INSERT INTO {source} VALUES ('A', 'Ada', 10), ('B', 'Bob', 20)")
        print("run 1", flush=True)
        first = run_group(spark, tasks, environment, f"{token}r1", "2026-01-01T00:00:00")
        assert first == {
            "customers_silver_full_snapshot": ("created", 2, 0, 0),
            "customers_gold": ("created", 2, 0, 0),
            "customers_gold_scd2": ("created", 2, 0, 0),
        }, first

        spark.sql(f"UPDATE {source} SET name = 'Bobby', updated_at = 21 WHERE customer_id = 'B'")
        spark.sql(f"DELETE FROM {source} WHERE customer_id = 'A'")
        spark.sql(f"INSERT INTO {source} VALUES ('C', 'Cy', 30)")
        print("run 2", flush=True)
        second = run_group(spark, tasks, environment, f"{token}r2", "2026-01-02T00:00:00")
        assert second == {
            "customers_silver_full_snapshot": ("reconciled", 1, 1, 1),
            "customers_gold": ("merged", 1, 1, 0),
            "customers_gold_scd2": ("merged", 2, 2, 0),
        }, second

        print("run 3 (failing quality gate)", flush=True)
        gold = definitions["customers_gold"][1].to_dict()
        gold["quality_rules"] = [{
            "id": "known_ids", "stage": "gold", "type": "accepted_values",
            "columns": ["customer_id"], "severity": "error", "action": "fail",
            "threshold": 0.0, "parameters": {"values": ["Z"]},
        }]
        failing = MetadataManager(
            LAYOUT.schema_path, allowed_code_refs={"gold/customer_summary.sql"}
        ).load_document(gold)
        try:
            run_task(
                spark, failing, environment, schema_path=LAYOUT.schema_path,
                sql_model_root=LAYOUT.sql_model_root, run_id=f"{token}r3",
                effective_at=None, load_group=GROUP.group_id, task_run_id=f"{token}r30",
            )
        except DataQualityError:
            pass
        else:
            raise AssertionError("failing quality rule did not fail the task")

        counts = {
            (r["job_run_id"], r["event_type"]): r["n"]
            for r in spark.sql(
                f"SELECT job_run_id, event_type, count(*) AS n FROM {events} "
                "GROUP BY job_run_id, event_type"
            ).collect()
        }
        assert counts == {
            (f"{token}r1", "started"): 3, (f"{token}r1", "succeeded"): 3,
            (f"{token}r2", "started"): 3, (f"{token}r2", "succeeded"): 3,
            (f"{token}r3", "started"): 1, (f"{token}r3", "failed"): 1,
        }, counts

        create_run_log_views(spark, environment)
        groups = {
            r["job_run_id"]: (r["pipelines_succeeded"], r["pipelines_failed"],
                              r["rows_inserted"], r["rows_updated"], r["rows_deleted"],
                              list(r["failed_pipelines"]))
            for r in spark.table(environment.control_table("v_load_group_runs")).collect()
        }
        assert groups == {
            f"{token}r1": (3, 0, 6, 0, 0, []),
            f"{token}r2": (3, 0, 4, 4, 1, []),
            f"{token}r3": (0, 1, None, None, None, ["customers_gold"]),
        }, groups
        failed = spark.table(environment.control_table("v_pipeline_runs")).where(
            f"job_run_id = '{token}r3'"
        ).collect()[0]
        assert (failed["status"], failed["quality_status"], failed["error_class"]) == (
            "failed", "failed", "DataQualityError"
        )
        print(f"{PROFILE} orchestration run-log checks passed for {token}", flush=True)
    finally:
        for item in spark.sql(f"SHOW TABLES IN {catalog}.{schema} LIKE '{token}_*'").collect():
            name = f"{catalog}.{schema}.{item['tableName']}"
            kind = "VIEW" if item["tableName"].startswith(f"{token}_v_") else "TABLE"
            spark.sql(f"DROP {kind} IF EXISTS {name}")


if __name__ == "__main__":
    main()
