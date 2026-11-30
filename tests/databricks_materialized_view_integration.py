"""Opt-in DB_DEV check for a managed Gold materialized view."""

import json
import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import (
    DeltaQualityResultSink,
    QualityEngine,
)
from databricks_metadata_etl.metadata import MetadataManager

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = (
    ROOT / "config" / "metadata" / "examples" / "orders-gold-materialized.json"
)
MODEL_REF = "gold/orders_daily_summary.sql"
MODEL_ROOT = ROOT / "sql_models"


def main() -> None:
    spark = DatabricksSession.builder.profile(PROFILE).serverless().getOrCreate()
    namespace = spark.sql(
        "SELECT current_catalog() AS catalog, current_schema() AS schema"
    ).collect()[0]
    catalog = namespace["catalog"]
    schema = namespace["schema"]
    if not catalog or not schema:
        raise RuntimeError(f"{PROFILE} has no current catalog or schema")

    token = uuid.uuid4().hex
    source = f"{catalog}.{schema}.mv_{token}_source"
    target = f"mv_{token}_summary"
    quality_table = f"mv_{token}_quality"
    target_fqn = f"{catalog}.{schema}.{target}"
    quality_fqn = f"{catalog}.{schema}.{quality_table}"
    template = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    template["source"]["object"] = source
    template["target"].update(
        catalog=catalog,
        target_schema=schema,
        table=target,
    )
    definition = MetadataManager(
        SCHEMA_PATH,
        allowed_catalogs={catalog},
        allowed_code_refs={MODEL_REF},
    ).load_document(template)
    processor = GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
        quality=QualityEngine(DeltaQualityResultSink(quality_fqn)),
    )

    try:
        spark.sql(
            f"CREATE TABLE {source} "
            "(order_date DATE, amount DECIMAL(18, 2)) "
            "USING DELTA TBLPROPERTIES ("
            "'delta.enableRowTracking' = 'true', "
            "'delta.enableDeletionVectors' = 'true')"
        )
        spark.sql(
            f"INSERT INTO {source} VALUES "
            "(DATE'2026-01-01', 10.00), (DATE'2026-01-01', 20.00)"
        )

        created = processor.process(
            spark, definition, run_id=f"create-{token}", effective_at=None
        )
        assert created.action == "materialized_view_created"
        assert [
            (row.order_date.isoformat(), row.revenue, row.order_count)
            for row in spark.table(target_fqn).collect()
        ] == [("2026-01-01", 30, 2)]

        spark.sql(f"UPDATE {source} SET amount = 25.00 WHERE amount = 20.00")
        refreshed = processor.process(
            spark, definition, run_id=f"refresh-{token}", effective_at=None
        )
        assert refreshed.action == "materialized_view_refreshed"
        assert [
            (row.order_date.isoformat(), row.revenue, row.order_count)
            for row in spark.table(target_fqn).collect()
        ] == [("2026-01-01", 35, 2)]
        print(f"{PROFILE} managed materialized-view check passed for {token}", flush=True)
    finally:
        spark.sql(f"DROP MATERIALIZED VIEW IF EXISTS {target_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {quality_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")


if __name__ == "__main__":
    main()
