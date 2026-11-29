"""Opt-in DB_DEV live check: liquid clustering and matched key validation on Gold."""

from pathlib import Path
import uuid

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.metadata import DuplicateMergeKeyError, MetadataManager

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "orders-gold.json"
REFS = {"gold/fact_orders.sql"}


def definition(source, catalog, schema, table):
    document = MetadataManager(SCHEMA_PATH, allowed_code_refs=REFS).load_file(EXAMPLE).to_dict()
    document["source"]["object"] = source
    document["target"].update(catalog=catalog, target_schema=schema, table=table)
    return MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}, allowed_code_refs=REFS
    ).load_document(document)


def clustering(spark, table):
    return list(spark.sql(f"DESCRIBE DETAIL {table}").collect()[0]["clusteringColumns"])


def main() -> None:
    spark = DatabricksSession.builder.profile(PROFILE).serverless().getOrCreate()
    row = spark.sql("SELECT current_catalog() AS c, current_schema() AS s").collect()[0]
    catalog, schema = row["c"], row["s"]
    token = uuid.uuid4().hex[:12]
    source = f"{catalog}.{schema}.layout_{token}_source"
    created = f"layout_{token}_created"
    existing = f"layout_{token}_existing"
    processor = GoldProcessor(SqlModelRegistry(ROOT / "sql_models", REFS))
    tables = [source, f"{catalog}.{schema}.{created}", f"{catalog}.{schema}.{existing}"]
    try:
        spark.sql(
            f"CREATE TABLE {source} (customer_id STRING, order_id BIGINT, amount DOUBLE) USING DELTA"
        )
        spark.sql(f"INSERT INTO {source} VALUES ('C1', 1, 10.0), ('C2', 2, 20.0)")

        new = definition(source, catalog, schema, created)
        assert processor.process(spark, new).action == "created"
        assert clustering(spark, tables[1]) == ["order_id"], clustering(spark, tables[1])

        spark.sql(
            f"CREATE TABLE {tables[2]} (customer_id STRING, order_id BIGINT, amount DECIMAL(18,2)) "
            "USING DELTA"
        )
        spark.sql(f"INSERT INTO {tables[2]} VALUES ('C1', 1, 5.00), ('X', 99, 1.00), ('X', 99, 1.00)")
        assert clustering(spark, tables[2]) == []
        old = definition(source, catalog, schema, existing)
        # Key 99 is duplicated in the target but absent from the source: a MERGE
        # cannot touch it, so matched validation allows the write.
        assert processor.process(spark, old).action == "merged"
        assert clustering(spark, tables[2]) == ["order_id"], clustering(spark, tables[2])
        rows = sorted(tuple(r) for r in spark.table(tables[2]).collect())
        assert [r[:2] for r in rows] == [("C1", 1), ("C2", 2), ("X", 99), ("X", 99)], rows

        spark.sql(f"INSERT INTO {source} VALUES ('X', 99, 3.0)")
        try:
            processor.process(spark, old)
        except DuplicateMergeKeyError as error:
            assert "matched target" in str(error)
        else:
            raise AssertionError("duplicate target key matched by the source was not rejected")
        print(f"{PROFILE} clustering and key validation checks passed for {token}", flush=True)
    finally:
        for table in tables:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


if __name__ == "__main__":
    main()
