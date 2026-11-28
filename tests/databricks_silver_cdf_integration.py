"""Opt-in live Serverless Silver test for delta_cdf and watermark; drops its UUID tables on exit."""

import json
import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.silver import SilverProcessor
from databricks_metadata_etl.framework.silver_state import (
    DeltaCdfProgressStore,
    DeltaWatermarkProgressStore,
)
from databricks_metadata_etl.metadata import MetadataManager

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
SAMPLE_PATH = ROOT / "config" / "metadata" / "examples" / "customers-silver.json"
CATALOG = "alekscatalog"
SCHEMA = "aleksschema"
PROVENANCE = "'p', 's', 'initial', current_timestamp()"


def load_definition(
    table: str,
    source: str,
    change: dict[str, object],
    watermark: dict[str, object] | None,
    *,
    timestamp: bool = False,
):
    document = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
    document["source"]["object"] = source
    document["target"].update(catalog=CATALOG, target_schema=SCHEMA, table=table)
    document["load"]["change_detection"] = change
    if watermark is None:
        document["load"].pop("watermark", None)
    else:
        document["load"]["watermark"] = watermark
    if timestamp:
        # The integer cast is only for the CDF sample; the timestamp source keeps its type.
        document["transformations"] = [
            step for step in document["transformations"] if step["id"] != "cast_update"
        ]
    return MetadataManager(SCHEMA_PATH, allowed_catalogs={CATALOG}).load_document(document)


def snapshot(spark, table: str, *, silver: bool) -> list[tuple]:
    name_column = "customer_name" if silver else "name"
    rows = spark.table(table).select("customer_id", name_column, "updated_at").collect()
    return sorted((r.customer_id, r[name_column], r.updated_at) for r in rows)


def run(
    spark,
    definition,
    *,
    cdf_state_table: str | None = None,
    wm_state_table: str | None = None,
    watermark_type: str = "integer",
) -> str:
    stream = {
        "catalog": CATALOG,
        "schema": SCHEMA,
        "pipeline_id": definition.pipeline_id,
        "source_id": definition.source_id,
        "target": f"{CATALOG}.{SCHEMA}.{definition.target_table}",
    }
    if cdf_state_table is not None:
        store = DeltaCdfProgressStore(spark, table=cdf_state_table, **stream)
        result = SilverProcessor().process(spark, definition, cdf_state=store)
    else:
        store = DeltaWatermarkProgressStore(
            spark, table=wm_state_table, watermark_type=watermark_type, **stream
        )
        result = SilverProcessor().process(spark, definition, watermark_state=store)
    return result.action


def main() -> None:
    token = uuid.uuid4().hex
    names = {
        key: f"silver_integration_{token}_{key}"
        for key in (
            "source", "cdf_target", "cdf_state", "wm_target", "wm_state",
            "ts_source", "ts_target", "ts_state",
        )
    }
    tables = {key: f"{CATALOG}.{SCHEMA}.{name}" for key, name in names.items()}
    spark = DatabricksSession.builder.profile("DB_DEV").serverless().getOrCreate()
    for table in tables.values():
        if spark.catalog.tableExists(table):
            raise RuntimeError(f"refusing to modify existing table {table}")

    print(f"Test prefix: silver_integration_{token}", flush=True)
    source = tables["source"]
    try:
        spark.sql(
            f"""CREATE TABLE {source} (
                customer_id STRING, name STRING, updated_at BIGINT,
                _ingest_pipeline_id STRING, _ingest_source_id STRING,
                _ingest_run_id STRING, _ingest_timestamp TIMESTAMP)
                USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)"""
        )
        spark.sql(
            f"""INSERT INTO {source} VALUES
                ('1001', 'Ada Example', 1, {PROVENANCE}),
                ('1002', 'Grace Example', 1, {PROVENANCE})"""
        )

        cdf = load_definition(
            names["cdf_target"], source,
            {"strategy": "delta_cdf", "delete_policy": "propagate"}, None,
        )
        action = run(spark, cdf, cdf_state_table=names["cdf_state"])
        assert snapshot(spark, tables["cdf_target"], silver=True) == snapshot(spark, source, silver=False)
        print(f"CDF bootstrap: {action}; target equals source", flush=True)

        spark.sql(f"UPDATE {source} SET name = 'Ada Updated', updated_at = 2 WHERE customer_id = '1001'")
        spark.sql(f"DELETE FROM {source} WHERE customer_id = '1002'")
        spark.sql(f"INSERT INTO {source} VALUES ('1003', 'Lin Example', 2, {PROVENANCE})")
        action = run(spark, cdf, cdf_state_table=names["cdf_state"])
        assert action != "no_changes"
        assert snapshot(spark, tables["cdf_target"], silver=True) == snapshot(spark, source, silver=False)
        print(f"CDF update, delete, insert: {action}; target equals source", flush=True)

        action = run(spark, cdf, cdf_state_table=names["cdf_state"])
        assert action == "no_changes", action
        print("CDF rerun: no_changes", flush=True)

        watermark = load_definition(
            names["wm_target"], source,
            {"strategy": "watermark"},
            {"column": "updated_at", "type": "integer"},
        )
        action = run(spark, watermark, wm_state_table=names["wm_state"])
        assert snapshot(spark, tables["wm_target"], silver=True) == snapshot(spark, source, silver=False)
        print(f"Watermark bootstrap: {action}; target equals source", flush=True)

        spark.sql(f"UPDATE {source} SET name = 'Lin Updated', updated_at = 5 WHERE customer_id = '1003'")
        spark.sql(f"INSERT INTO {source} VALUES ('1004', 'Mia Example', 6, {PROVENANCE})")
        action = run(spark, watermark, wm_state_table=names["wm_state"])
        assert action != "no_changes"
        assert snapshot(spark, tables["wm_target"], silver=True) == snapshot(spark, source, silver=False)
        print(f"Watermark update and insert: {action}; target equals source", flush=True)

        action = run(spark, watermark, wm_state_table=names["wm_state"])
        assert action == "no_changes", action
        print("Watermark rerun: no_changes", flush=True)

        # Timestamp watermark with a 5-minute lookback. The late row at 12:08 sits
        # below the 12:10 checkpoint but inside the lookback window, so it must merge.
        ts_source = tables["ts_source"]
        spark.sql(
            f"""CREATE TABLE {ts_source} (
                customer_id STRING, name STRING, updated_at TIMESTAMP,
                _ingest_pipeline_id STRING, _ingest_source_id STRING,
                _ingest_run_id STRING, _ingest_timestamp TIMESTAMP)
                USING DELTA"""
        )
        spark.sql(
            f"""INSERT INTO {ts_source} VALUES
                ('1001', 'Ada Example', TIMESTAMP '2026-01-01 12:00:00', {PROVENANCE}),
                ('1002', 'Grace Example', TIMESTAMP '2026-01-01 12:00:00', {PROVENANCE})"""
        )
        ts_definition = load_definition(
            names["ts_target"], ts_source,
            {"strategy": "watermark"},
            {"column": "updated_at", "type": "timestamp", "lookback_minutes": 5},
            timestamp=True,
        )
        def ts_run() -> str:
            return run(
                spark, ts_definition, wm_state_table=names["ts_state"], watermark_type="timestamp"
            )

        action = ts_run()
        assert snapshot(spark, tables["ts_target"], silver=True) == snapshot(spark, ts_source, silver=False)
        print(f"Timestamp watermark bootstrap: {action}; target equals source", flush=True)

        spark.sql(
            f"UPDATE {ts_source} SET name = 'Ada Updated', updated_at = TIMESTAMP '2026-01-01 12:10:00' "
            "WHERE customer_id = '1001'"
        )
        spark.sql(
            f"""INSERT INTO {ts_source} VALUES
                ('1003', 'Lin Example', TIMESTAMP '2026-01-01 12:08:00', {PROVENANCE})"""
        )
        action = ts_run()
        assert snapshot(spark, tables["ts_target"], silver=True) == snapshot(spark, ts_source, silver=False)
        print(f"Timestamp update and late in-lookback insert: {action}; target equals source", flush=True)

        # The lookback re-reads recent rows, so a rerun may merge them again; only equality is required.
        action = ts_run()
        assert snapshot(spark, tables["ts_target"], silver=True) == snapshot(spark, ts_source, silver=False)
        print(f"Timestamp rerun: {action}; target equals source", flush=True)
    finally:
        for table in reversed(list(tables.values())):
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        print("Dropped all integration tables", flush=True)


if __name__ == "__main__":
    main()
