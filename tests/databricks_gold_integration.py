"""Opt-in DB_DEV live check for Gold SQL-model merge and generated SCD2 history."""

import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.metadata import (
    MetadataManager,
    PipelineDefinition,
    SchemaContractError,
)

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLES = ROOT / "config" / "metadata" / "examples"
SQL_MODEL_ROOT = ROOT / "sql_models"
MODEL_REFS = {"gold/customer_summary.sql", "gold/dim_customer_scd2.sql"}


def resolve(
    file_name: str, source: str, catalog: str, schema: str, table: str
) -> PipelineDefinition:
    template = MetadataManager(
        SCHEMA_PATH, allowed_code_refs=MODEL_REFS
    ).load_file(EXAMPLES / file_name).to_dict()
    template["source"]["object"] = source
    template["target"].update(catalog=catalog, target_schema=schema, table=table)
    return MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}, allowed_code_refs=MODEL_REFS
    ).load_document(template)


def current_names(spark, table: str) -> list[tuple[str, str | None, int | None]]:
    return sorted(
        (row.customer_id, row.customer_name, row.updated_at)
        for row in spark.table(table).collect()
    )


def history(spark, table: str) -> list[tuple[str, str | None, bool, bool]]:
    return sorted(
        (row.customer_id, row.customer_name, row.is_current, row.valid_to is None)
        for row in spark.table(table).collect()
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
    source = f"{catalog}.{schema}.gold_{token}_source"
    summary_table = f"gold_{token}_summary"
    scd2_table = f"gold_{token}_scd2"
    changed_scd2_table = f"gold_{token}_scd2_changed"
    summary = resolve("customers-gold.json", source, catalog, schema, summary_table)
    scd2 = resolve("customers-gold-scd2.json", source, catalog, schema, scd2_table)
    changed_document = resolve(
        "customers-gold-scd2.json", source, catalog, schema, changed_scd2_table
    ).to_dict()
    processor = GoldProcessor(SqlModelRegistry(SQL_MODEL_ROOT, MODEL_REFS))
    changed_document["target"]["history"].update(
        input_scope="changed_keys", delete_policy="ignore"
    )
    changed_scd2 = MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}, allowed_code_refs=MODEL_REFS
    ).load_document(changed_document)
    summary_fqn = f"{catalog}.{schema}.{summary_table}"
    scd2_fqn = f"{catalog}.{schema}.{scd2_table}"
    changed_scd2_fqn = f"{catalog}.{schema}.{changed_scd2_table}"

    try:
        spark.sql(
            f"CREATE TABLE {source} "
            "(customer_id STRING, customer_name STRING, updated_at INT) USING DELTA"
        )
        spark.sql(f"INSERT INTO {source} VALUES ('A', 'Ada', 10), ('B', 'Bob', 20)")

        assert processor.process(spark, summary).action == "created"
        first = processor.process(spark, scd2, effective_at="2026-01-01T00:00:00")
        assert first.action == "created"
        assert history(spark, scd2_fqn) == [
            ("A", "Ada", True, True),
            ("B", "Bob", True, True),
        ]
        bootstrap = resolve(
            "customers-gold-scd2.json",
            source,
            catalog,
            schema,
            changed_scd2_table,
        )
        assert processor.process(
            spark, bootstrap, effective_at="2026-01-01T00:00:00"
        ).action == "created"

        spark.sql(f"UPDATE {source} SET customer_name = 'Bobby', updated_at = 21 WHERE customer_id = 'B'")
        spark.sql(f"DELETE FROM {source} WHERE customer_id = 'A'")
        spark.sql(f"INSERT INTO {source} VALUES ('C', 'Cy', 30)")

        assert processor.process(spark, summary).action == "merged"
        # Keyed merge does not delete keys that disappeared from the source.
        assert current_names(spark, summary_fqn) == [
            ("A", "Ada", 10), ("B", "Bobby", 21), ("C", "Cy", 30),
        ]

        second = processor.process(spark, scd2, effective_at="2026-01-02T00:00:00")
        assert second.action == "merged"
        expected_history = [
            ("A", "Ada", False, False),
            ("B", "Bob", False, False),
            ("B", "Bobby", True, True),
            ("C", "Cy", True, True),
        ]
        assert history(spark, scd2_fqn) == expected_history
        changed = processor.process(
            spark,
            changed_scd2,
            effective_at="2026-01-02T00:00:00",
        )
        assert changed.action == "merged"
        assert history(spark, changed_scd2_fqn) == [
            ("A", "Ada", True, True),
            ("B", "Bob", False, False),
            ("B", "Bobby", True, True),
            ("C", "Cy", True, True),
        ]

        processor.process(spark, scd2, effective_at="2026-01-02T00:00:00")
        assert history(spark, scd2_fqn) == expected_history, "replay changed history"

        spark.sql(f"UPDATE {source} SET customer_name = 'Robert' WHERE customer_id = 'B'")
        try:
            processor.process(spark, scd2, effective_at="2026-01-01T12:00:00")
        except SchemaContractError:
            pass
        else:
            raise AssertionError("late SCD2 change was not rejected")
        assert history(spark, scd2_fqn) == expected_history

        print(f"{PROFILE} Gold merge and SCD2 checks passed for {token}", flush=True)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {changed_scd2_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {scd2_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {summary_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")


if __name__ == "__main__":
    main()
