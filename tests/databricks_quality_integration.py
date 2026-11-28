"""Opt-in DB_DEV live check for the data quality engine on a Gold keyed merge."""

import uuid
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.metadata import DataQualityError, MetadataManager

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "DB_DEV"
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "customers-gold.json"
MODEL_REFS = {"gold/customer_summary.sql"}


def rule(rule_id, rule_type, column, action, threshold=0.0, parameters=None):
    return {
        "id": rule_id, "stage": "gold", "type": rule_type, "columns": [column],
        "severity": "warning" if action == "warn" else "error", "action": action,
        "threshold": threshold, "parameters": parameters or {},
    }


def definition(rules, source, catalog, schema, table):
    document = MetadataManager(
        SCHEMA_PATH, allowed_code_refs=MODEL_REFS
    ).load_file(EXAMPLE).to_dict()
    document["source"]["object"] = source
    document["target"].update(catalog=catalog, target_schema=schema, table=table)
    document["quality_rules"] = rules
    return MetadataManager(
        SCHEMA_PATH, allowed_catalogs={catalog}, allowed_code_refs=MODEL_REFS
    ).load_document(document)


def rows(spark, table, *columns):
    return sorted(tuple(row) for row in spark.table(table).select(*columns).collect())


def main() -> None:
    spark = DatabricksSession.builder.profile(PROFILE).serverless().getOrCreate()
    namespace = spark.sql(
        "SELECT current_catalog() AS catalog, current_schema() AS schema"
    ).collect()[0]
    catalog, schema = namespace["catalog"], namespace["schema"]
    if not catalog or not schema:
        raise RuntimeError(f"{PROFILE} has no current catalog or schema")

    token = uuid.uuid4().hex
    prefix = f"{catalog}.{schema}.dq_{token}"
    source, results_table = f"{prefix}_source", f"{prefix}_results"
    table = f"dq_{token}_target"
    target = f"{catalog}.{schema}.{table}"
    quarantine = f"{target}_quarantine"
    processor = GoldProcessor(
        SqlModelRegistry(ROOT / "sql_models", MODEL_REFS),
        quality=QualityEngine(DeltaQualityResultSink(results_table)),
    )
    passing_rules = [
        rule("name_present", "not_null", "customer_name", "warn"),
        rule("id_known", "accepted_values", "customer_id", "quarantine", 0.5,
             {"values": ["A", "B", "D"]}),
        rule("id_unique", "unique", "customer_id", "fail"),
    ]
    passing = definition(passing_rules, source, catalog, schema, table)

    try:
        spark.sql(
            f"CREATE TABLE {source} "
            "(customer_id STRING, customer_name STRING, updated_at INT) USING DELTA"
        )
        spark.sql(
            f"INSERT INTO {source} VALUES "
            "('A', 'Ada', 10), ('B', NULL, 20), ('C', 'Cy', 30), ('D', 'Dee', 40)"
        )

        first = processor.process(spark, passing, run_id=f"{token}-1")
        assert [(r.rule_id, r.status, r.rows_failed) for r in first.quality] == [
            ("name_present", "warned", 1),
            ("id_known", "quarantined", 1),
            ("id_unique", "passed", 0),
        ], first.quality
        assert rows(spark, target, "customer_id") == [("A",), ("B",), ("D",)]
        assert rows(spark, quarantine, "customer_id", "_dq_run_id") == [("C", f"{token}-1")]
        assert spark.table(quarantine).collect()[0]["_dq_rule_ids"] == ["id_known"]

        processor.process(spark, passing, run_id=f"{token}-1")
        assert spark.table(quarantine).count() == 1, "same-run replay duplicated quarantine"
        results = spark.table(results_table)
        assert results.count() == 6, "replay appends results with the same IDs"
        assert results.select("quality_result_id").distinct().count() == 3

        spark.sql(f"UPDATE {source} SET customer_name = 'Ada2' WHERE customer_id = 'A'")
        failing = definition(
            [rule("name_required", "not_null", "customer_name", "fail")],
            source, catalog, schema, table,
        )
        try:
            processor.process(spark, failing, run_id=f"{token}-2")
        except DataQualityError as error:
            assert error.failed_rule_ids == ("name_required",)
        else:
            raise AssertionError("failing rule did not stop the run")
        assert rows(spark, target, "customer_id", "customer_name") == [
            ("A", "Ada"), ("B", None), ("D", "Dee"),
        ], "target changed after a failed quality gate"
        assert sorted(set(rows(spark, results_table, "run_id", "rule_id", "status"))) == sorted([
            (f"{token}-1", "name_present", "warned"),
            (f"{token}-1", "id_known", "quarantined"),
            (f"{token}-1", "id_unique", "passed"),
            (f"{token}-2", "name_required", "failed"),
        ])
        print(f"{PROFILE} data quality checks passed for {token}", flush=True)
    finally:
        for name in (quarantine, target, results_table, source):
            spark.sql(f"DROP TABLE IF EXISTS {name}")


if __name__ == "__main__":
    main()
