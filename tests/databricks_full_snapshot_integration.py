"""Opt-in DEV_DW live check for full-snapshot Silver reconciliation."""

import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.silver import SilverProcessor
from databricks_metadata_etl.metadata import MetadataManager

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
DEFINITION_PATH = (
    ROOT / "config" / "metadata" / "examples" /
    "customers-silver-full-snapshot.json"
)


def snapshot(spark, table: str) -> list[tuple[str, str | None]]:
    return sorted(
        (row.customer_id, row.customer_name)
        for row in spark.table(table).select("customer_id", "customer_name").collect()
    )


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
    source = f"{catalog}.{schema}.full_snapshot_{token}_source"
    target = f"{catalog}.{schema}.full_snapshot_{token}_target"
    template = MetadataManager(SCHEMA_PATH).load_file(DEFINITION_PATH).to_dict()
    template["source"]["object"] = source
    template["target"].update(
        catalog=catalog, target_schema=schema, table=target.split(".")[-1]
    )
    definition = MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}
    ).load_document(template)

    try:
        spark.sql(
            f"CREATE TABLE {source} "
            "(customer_id STRING, name STRING, updated_at INT) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {source} VALUES ('A', 'Ada', 10), ('B', 'Bob', 20)"
        )

        processor = SilverProcessor()
        first = processor.process(spark, definition)
        assert first.action == "created"
        assert snapshot(spark, target) == [("A", "Ada"), ("B", "Bob")]

        spark.sql(f"UPDATE {source} SET name = 'Bobby' WHERE customer_id = 'B'")
        spark.sql(f"DELETE FROM {source} WHERE customer_id = 'A'")
        spark.sql(f"INSERT INTO {source} VALUES ('C', 'Cy', 30)")

        second = processor.process(spark, definition)
        assert second.action == "reconciled"
        assert snapshot(spark, target) == [("B", "Bobby"), ("C", "Cy")]
        print(f"{PROFILE} full_snapshot check passed for {token}", flush=True)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")


if __name__ == "__main__":
    main()
