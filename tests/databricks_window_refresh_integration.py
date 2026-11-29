"""Opt-in DB_DEV live check: Gold window_replace refresh."""

import uuid
from datetime import date
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.metadata import GoldProcessingError, MetadataManager
from databricks_metadata_etl.orchestration.run_log import write_metrics

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "orders-gold-window.json"
REFS = {"gold/fact_orders_window.sql"}


def definition(source, catalog, schema, table):
    document = MetadataManager(SCHEMA_PATH, allowed_code_refs=REFS).load_file(EXAMPLE).to_dict()
    document["source"]["object"] = source
    document["target"].update(catalog=catalog, target_schema=schema, table=table)
    return MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}, allowed_code_refs=REFS
    ).load_document(document)


def rows(spark, table):
    return sorted(
        (r.order_id, r.order_date.isoformat(), float(r.amount))
        for r in spark.table(table).collect()
    )


def version(spark, table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"]


def main() -> None:
    spark = DatabricksSession.builder.profile(PROFILE).serverless().getOrCreate()
    row = spark.sql("SELECT current_catalog() AS c, current_schema() AS s").collect()[0]
    catalog, schema = row["c"], row["s"]
    token = uuid.uuid4().hex[:12]
    source = f"{catalog}.{schema}.window_{token}_source"
    table = f"window_{token}_target"
    target = f"{catalog}.{schema}.{table}"
    gold = definition(source, catalog, schema, table)
    results = f"{catalog}.{schema}.window_{token}_quality"
    processor = GoldProcessor(
        SqlModelRegistry(ROOT / "sql_models", REFS),
        quality=QualityEngine(DeltaQualityResultSink(results)),
    )
    try:
        spark.sql(
            f"CREATE TABLE {source} (order_id BIGINT, customer_id STRING, order_date DATE, "
            "amount DOUBLE) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {source} VALUES (1, 'C1', DATE'2026-01-01', 10.0), "
            "(2, 'C2', DATE'2026-01-08', 20.0), (3, 'C3', DATE'2026-01-09', 30.0)"
        )
        # Backfill everything from 2026-01-01 on the first run.
        first = processor.process(spark, gold, window_start=date(2026, 1, 1), run_id="r1")
        assert first.action == "created"
        assert rows(spark, target) == [
            (1, "2026-01-01", 10.0), (2, "2026-01-08", 20.0), (3, "2026-01-09", 30.0)
        ]

        # Inside the 7-day window (>= 2026-01-03): order 2 changes, 3 is deleted,
        # 4 is new. Order 1 is older than the window and must not change, even
        # though its source row changed too.
        spark.sql(f"UPDATE {source} SET amount = 99.0 WHERE order_id IN (1, 2)")
        spark.sql(f"DELETE FROM {source} WHERE order_id = 3")
        spark.sql(f"INSERT INTO {source} VALUES (4, 'C4', DATE'2026-01-10', 40.0)")
        before = version(spark, target)
        second = processor.process(spark, gold, effective_at="2026-01-10T06:00:00", run_id="r2")
        assert second.action == "replaced"
        assert rows(spark, target) == [
            (1, "2026-01-01", 10.0), (2, "2026-01-08", 99.0), (4, "2026-01-10", 40.0)
        ], rows(spark, target)
        commits = [
            r for r in spark.sql(f"DESCRIBE HISTORY {target}").collect()
            if r["version"] > before and r["operation"] != "OPTIMIZE"
        ]
        assert [r["operation"] for r in commits] == ["WRITE"], [r["operation"] for r in commits]
        print("commit", dict(commits[0]["operationMetrics"]), flush=True)
        print("metrics", write_metrics(spark, target, before), flush=True)
        metrics = write_metrics(spark, target, before)
        assert (metrics.rows_inserted, metrics.rows_deleted) == (2, 2), metrics

        spark.sql(f"DELETE FROM {source} WHERE order_date >= DATE'2026-01-03'")
        try:
            processor.process(spark, gold, effective_at="2026-01-10T06:00:00", run_id="r2")
        except GoldProcessingError as error:
            assert "refusing to empty the window" in str(error)
        else:
            raise AssertionError("empty window result was not rejected")

        spark.sql(f"INSERT INTO {source} VALUES (1, 'C1', DATE'2026-01-09', 5.0)")
        try:
            processor.process(spark, gold, effective_at="2026-01-10T06:00:00", run_id="r2")
        except GoldProcessingError as error:
            assert "stored before the window" in str(error)
        else:
            raise AssertionError("key moved into the window was not rejected")
        assert [r[0] for r in rows(spark, target)] == [1, 2, 4], "rejected runs changed data"
        print(f"{PROFILE} window_replace checks passed for {token}", flush=True)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")
        spark.sql(f"DROP TABLE IF EXISTS {results}")


if __name__ == "__main__":
    main()
