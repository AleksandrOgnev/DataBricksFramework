"""Tests for the Gold window_replace refresh strategy."""

import json
from datetime import date
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.window_refresh import (
    RefreshWindow,
    WindowReplaceSink,
    resolve_window,
)
from databricks_metadata_etl.metadata import (
    GoldProcessingError,
    MetadataManager,
    MetadataValidationError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "orders-gold-window.json"
REF = "gold/fact_orders_window.sql"


def document(**target):
    value = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    value["target"].update(target)
    return value


def definition(value=None):
    return MetadataManager(SCHEMA, allowed_code_refs={REF}).load_document(value or document())


def test_window_starts_lookback_days_before_the_run_date():
    window = resolve_window(definition(), effective_at="2026-01-10T23:30:00Z")

    assert window.start == date(2026, 1, 3)
    assert window.predicate == "`order_date` >= DATE'2026-01-03'"


def test_explicit_window_start_supports_backfills():
    window = resolve_window(definition(), effective_at=None, window_start=date(2025, 1, 1))

    assert window.start == date(2025, 1, 1)


def test_timestamp_window_columns_start_at_midnight():
    value = document()
    value["target"]["output_schema"]["columns"][2]["type"] = "timestamp"

    window = resolve_window(definition(value), effective_at="2026-01-10T06:00:00")

    assert window.predicate == "`order_date` >= TIMESTAMP'2026-01-03 00:00:00'"


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"write_mode": "merge"}, "refresh_contract"),
        ({"refresh": {"strategy": "window_replace", "column": "customer_id",
                      "lookback_days": 7}}, "refresh_column_invalid"),
    ],
)
def test_refresh_metadata_is_validated(change, code):
    with pytest.raises(MetadataValidationError) as error:
        definition(document(**change))
    assert code in {issue.code for issue in error.value.issues}


def test_overwrite_without_a_refresh_scope_stays_disabled():
    value = document(write_mode="overwrite")
    del value["target"]["refresh"]

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    assert "overwrite_not_supported" in {issue.code for issue in error.value.issues}


def test_quarantine_rules_are_rejected_for_window_refresh():
    value = document()
    value["quality_rules"][0]["action"] = "quarantine"

    with pytest.raises(MetadataValidationError) as error:
        definition(value)
    assert "refresh_quarantine_unsupported" in {issue.code for issue in error.value.issues}


class Frame:
    def __init__(self, outside=0, rows=1):
        self.outside = outside
        self.rows = rows

    def filter(self, condition):
        return Frame(rows=self.outside if condition.startswith("NOT") else self.rows)

    def limit(self, _):
        return self

    def count(self):
        return self.rows


def test_rows_outside_the_window_fail_before_any_write():
    window = RefreshWindow("order_date", "date", date(2026, 1, 3), False)

    with pytest.raises(GoldProcessingError, match="filter the model on :window_start"):
        WindowReplaceSink().write(None, Frame(outside=1), definition(), window)


class Spark:
    def __init__(self):
        self.args = None

    def table(self, _):
        return type("View", (), {"createOrReplaceTempView": lambda self, name: None})()

    def sql(self, query, args=None):
        self.args = args
        raise RuntimeError("stop after binding")


def test_window_start_is_bound_and_reserved():
    spark = Spark()
    processor = GoldProcessor(SqlModelRegistry(ROOT / "sql_models", {REF}))

    with pytest.raises(RuntimeError, match="stop after binding"):
        processor.process(spark, definition(), effective_at="2026-01-10T06:00:00")
    assert spark.args == {"window_start": date(2026, 1, 3)}

    value = document()
    value["transformations"][0]["parameters"]["arguments"] = {"window_start": "x"}
    with pytest.raises(GoldProcessingError, match="reserved"):
        processor.process(Spark(), definition(value), effective_at="2026-01-10T06:00:00")
