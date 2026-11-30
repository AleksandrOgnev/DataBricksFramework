"""Tests for managed Gold materialized-view refresh."""

import json
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.materialized_view import (
    MaterializedViewSink,
    materialized_view_statement,
)
from databricks_metadata_etl.metadata import (
    GoldProcessingError,
    MetadataManager,
    MetadataValidationError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = (
    ROOT / "config" / "metadata" / "examples" / "orders-gold-materialized.json"
)
MODEL = "gold/orders_daily_summary.sql"


def document():
    return json.loads(EXAMPLE.read_text(encoding="utf-8"))


def definition(value=None):
    return MetadataManager(SCHEMA, allowed_code_refs={MODEL}).load_document(
        value or document()
    )


def test_materialized_view_example_loads_without_primary_key():
    value = definition()

    assert value.write_mode == "managed"
    assert value.primary_key == ()
    assert value.document["target"]["refresh"]["post_quality"] is True


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"write_mode": "overwrite"}, "refresh_contract"),
        ({"write_mode": "managed", "output_schema": None}, "materialized_view_schema_required"),
        ({"partition_by": ["order_date"]}, "materialized_view_layout_unsupported"),
        ({"cluster_by": ["order_date"]}, "materialized_view_layout_unsupported"),
        ({"key_validation": "matched"}, "materialized_view_key_validation_unsupported"),
    ],
)
def test_materialized_view_target_contract(change, code):
    value = document()
    for key, item in change.items():
        if item is None:
            value["target"].pop(key, None)
        else:
            value["target"][key] = item

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    assert code in {issue.code for issue in error.value.issues}


def test_managed_write_requires_materialized_view_refresh():
    value = document()
    del value["target"]["refresh"]

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    assert "managed_write_requires_materialized_view" in {
        issue.code for issue in error.value.issues
    }


def test_materialized_view_rejects_quarantine_and_non_operational_roles():
    value = document()
    value["quality_rules"][0]["action"] = "quarantine"
    value["target"]["output_schema"]["columns"][0]["role"] = "primary_key"

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    codes = {issue.code for issue in error.value.issues}
    assert "refresh_quarantine_unsupported" in codes
    assert "materialized_view_column_roles_unsupported" in codes


def test_materialized_view_rejects_unused_keys_and_generated_columns():
    value = document()
    value["load"]["primary_key"] = ["order_date"]
    value["target"]["output_schema"]["columns"][0]["source"] = False

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    codes = {issue.code for issue in error.value.issues}
    assert "materialized_view_primary_key_unsupported" in codes
    assert "materialized_view_generated_column_unsupported" in codes


def test_statement_persists_declared_inputs_and_strict_policy():
    statement = materialized_view_statement(
        "catalog.schema.summary",
        "WITH totals AS (SELECT * FROM orders) SELECT * FROM totals",
        {"orders": "catalog.silver.orders"},
        "incremental",
    )

    assert statement.startswith(
        "CREATE OR REFRESH MATERIALIZED VIEW `catalog`.`schema`.`summary`\n"
        "REFRESH POLICY INCREMENTAL\nAS"
    )
    assert (
        "`orders` AS (SELECT * FROM `catalog`.`silver`.`orders`),\n"
        "totals AS"
    ) in statement


def test_statement_rejects_cte_that_shadows_an_input():
    with pytest.raises(GoldProcessingError, match="shadows"):
        materialized_view_statement(
            "catalog.schema.summary",
            "WITH orders AS (SELECT * FROM other) SELECT * FROM orders",
            {"orders": "catalog.silver.orders"},
            "auto",
        )


def test_statement_rejects_direct_physical_table_references():
    with pytest.raises(GoldProcessingError, match="declare model inputs"):
        materialized_view_statement(
            "catalog.schema.summary",
            "SELECT * FROM catalog.silver.orders",
            {"silver_orders": "catalog.silver.orders"},
            "auto",
        )


class Catalog:
    def __init__(self, exists):
        self.exists = exists

    def tableExists(self, table_name):
        return self.exists


class Spark:
    def __init__(self, exists):
        self.catalog = Catalog(exists)
        self.calls = []

    def sql(self, statement, args=None):
        self.calls.append((statement, args))


@pytest.mark.parametrize(
    ("exists", "action"),
    [(False, "materialized_view_created"), (True, "materialized_view_refreshed")],
)
def test_sink_uses_create_or_refresh_and_reports_lifecycle(exists, action):
    spark = Spark(exists)

    result = MaterializedViewSink().write(
        spark,
        definition(),
        "SELECT * FROM silver_orders",
        {"silver_orders": "catalog.silver.orders"},
        {"minimum": 1},
    )

    assert result == action
    assert spark.calls[0][0].startswith("CREATE OR REFRESH MATERIALIZED VIEW")
    assert spark.calls[0][1] == {"minimum": 1}
