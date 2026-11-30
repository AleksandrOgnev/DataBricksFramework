"""Focused tests for the metadata-driven data quality engine."""

import json
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.quality import (
    QualityEngine,
    QualityRule,
    aggregate_quality_results,
    evaluate_rule,
    quality_rules,
)
from databricks_metadata_etl.metadata import (
    DataQualityError,
    MetadataManager,
    MetadataValidationError,
    QualityConfigurationError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "customers-gold.json"
COLUMNS = ["customer_id", "customer_name", "updated_at"]


def rule(**overrides):
    value = {
        "id": "customer_id_required",
        "stage": "gold",
        "type": "not_null",
        "columns": ["customer_id"],
        "severity": "error",
        "action": "fail",
        "threshold": 0.0,
        "parameters": {},
    }
    value.update(overrides)
    return value


def definition(*rules):
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["quality_rules"] = list(rules)
    code_ref = document["transformations"][0]["code_ref"]
    return MetadataManager(SCHEMA, allowed_code_refs={code_ref}).load_document(document)


class FakeFrame:
    def __init__(self, spark, columns, origin=None):
        self.spark = spark
        self.columns = columns
        self.origin = origin

    def createOrReplaceTempView(self, name):
        self.spark.views.append(name)

    def selectExpr(self, *expressions):
        return FakeFrame(self.spark, list(expressions), ("select", self, expressions))

    def filter(self, condition):
        return FakeFrame(self.spark, self.columns, ("filter", self, condition))

    def collect(self):
        return [self.spark.counts]


class FakeSpark:
    def __init__(self, counts):
        self.counts = counts
        self.views = []
        self.queries = []

    def sql(self, query, args=None):
        self.queries.append((query, args))
        return FakeFrame(self, COLUMNS, ("sql", query))


class RecordingSink:
    def __init__(self):
        self.calls = []

    def write(self, *args):
        self.calls.append(args)


def engine():
    results, quarantine = RecordingSink(), RecordingSink()
    return QualityEngine(results, quarantine), results, quarantine


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"type": "custom"}, "not supported yet"),
        ({"severity": "warning"}, "requires severity"),
        ({"action": "warn"}, "requires severity"),
        ({"parameters": {"values": ["A"]}}, "does not accept parameters"),
        (
            {"type": "accepted_values", "columns": ["customer_id", "customer_name"],
             "parameters": {"values": ["A"]}},
            "requires one column",
        ),
        ({"type": "accepted_values", "parameters": {"values": []}}, "non-empty list"),
        ({"type": "accepted_values", "parameters": {"values": ["A", "A"]}}, "unique"),
    ],
)
def test_rule_parsing_rejects_unsupported_metadata(overrides, message):
    with pytest.raises(QualityConfigurationError, match=message):
        quality_rules(definition(rule(**overrides)))


def test_rule_parsing_rejects_duplicate_ids():
    with pytest.raises(QualityConfigurationError, match="duplicated"):
        quality_rules(definition(rule(), rule(type="unique")))


def test_referential_integrity_rule_uses_a_declared_input_alias():
    parsed = quality_rules(definition(rule(
        type="referential_integrity",
        parameters={"input": "silver_customers", "column": "customer_id"},
    )))

    assert parsed[0].reference_input == "silver_customers"
    assert parsed[0].reference_column == "customer_id"


@pytest.mark.parametrize(
    "parameters",
    [
        {},
        {"input": "silver_customers"},
        {"input": "catalog.schema.table", "column": "customer_id"},
    ],
)
def test_referential_integrity_rejects_invalid_parameters(parameters):
    with pytest.raises(MetadataValidationError):
        definition(rule(type="referential_integrity", parameters=parameters))


def test_referential_integrity_rejects_undeclared_input_alias():
    with pytest.raises(MetadataValidationError) as error:
        definition(rule(
            type="referential_integrity",
            parameters={"input": "orders", "column": "customer_id"},
        ))

    assert "referential_integrity_input_unknown" in {
        issue.code for issue in error.value.issues
    }


@pytest.mark.parametrize(
    ("action", "failed", "threshold", "status"),
    [
        ("fail", 0, 0.0, "passed"),
        ("warn", 3, 0.0, "warned"),
        ("fail", 1, 0.25, "tolerated"),
        ("fail", 2, 0.25, "failed"),
        ("quarantine", 1, 0.25, "quarantined"),
        ("quarantine", 2, 0.25, "failed"),
    ],
)
def test_threshold_is_maximum_tolerated_failing_fraction(action, failed, threshold, status):
    severity = "warning" if action == "warn" else "error"
    parsed = QualityRule("r", "gold", "not_null", ("c",), severity, action, threshold)

    assert evaluate_rule(parsed, 4, failed).status == status


def test_empty_input_passes():
    parsed = QualityRule("r", "gold", "not_null", ("c",), "error", "fail", 0.0)

    assert evaluate_rule(parsed, 0, 0).failed_fraction == 0.0


def test_failed_rule_records_results_and_blocks_write():
    quality, results, quarantine = engine()
    spark = FakeSpark({"rows_checked": 4, "_dq_flag_0": 1, "_dq_quarantine_rows": 0})
    dataframe = FakeFrame(spark, COLUMNS)

    with pytest.raises(DataQualityError) as error:
        quality.apply(spark, dataframe, definition(rule()), "123")

    assert error.value.failed_rule_ids == ("customer_id_required",)
    [(_, _, run_id, recorded)] = results.calls
    assert run_id == "123"
    assert [(r.status, r.rows_failed) for r in recorded] == [("failed", 1)]
    assert quarantine.calls == []
    assert "`customer_id` IS NULL" in spark.queries[0][0]


def test_successful_batch_results_can_be_deferred_and_aggregated():
    quality, results, _ = engine()
    spark = FakeSpark({"rows_checked": 2, "_dq_flag_0": 1, "_dq_quarantine_rows": 0})
    dataframe = FakeFrame(spark, COLUMNS)

    first = quality.apply(
        spark,
        dataframe,
        definition(rule(action="warn", severity="warning")),
        "run-1",
        record_results=False,
    ).results
    second = quality.apply(
        spark,
        dataframe,
        definition(rule(action="warn", severity="warning")),
        "run-1",
        record_results=False,
    ).results
    combined = aggregate_quality_results(
        definition(rule(action="warn", severity="warning")), [first, second]
    )
    quality.record(
        spark,
        definition(rule(action="warn", severity="warning")),
        "run-1",
        combined,
    )

    assert results.calls == [
        (
            spark,
            definition(rule(action="warn", severity="warning")),
            "run-1",
            combined,
        )
    ]
    assert [(result.rows_checked, result.rows_failed) for result in combined] == [(4, 2)]


def test_accepted_values_are_bound_as_parameters_not_sql_text():
    quality, _, _ = engine()
    spark = FakeSpark({"rows_checked": 2, "_dq_flag_0": 0, "_dq_quarantine_rows": 0})
    risky = "x' OR '1'='1"

    quality.apply(
        spark,
        FakeFrame(spark, COLUMNS),
        definition(rule(type="accepted_values", parameters={"values": ["Ada", risky]})),
        "123",
    )

    query, args = spark.queries[0]
    assert risky not in query
    assert ":dq_0_0, :dq_0_1" in query
    assert args == {"dq_0_0": "Ada", "dq_0_1": risky}


def test_quarantine_diverts_failing_rows_and_writes_the_rest():
    quality, results, quarantine = engine()
    spark = FakeSpark({
        "rows_checked": 4, "_dq_flag_0": 1, "_dq_flag_1": 3, "_dq_quarantine_rows": 1,
    })

    outcome = quality.apply(
        spark,
        FakeFrame(spark, COLUMNS),
        definition(
            rule(action="quarantine", threshold=0.5),
            rule(id="name_present", columns=["customer_name"], severity="warning",
                 action="warn"),
        ),
        "run-1",
    )

    assert [r.status for r in outcome.results] == ["quarantined", "warned"]
    assert outcome.quarantined_rows == 1
    [(_, quarantined, _, run_id)] = quarantine.calls
    assert run_id == "run-1"
    assert quarantined.origin[1].origin[2] == "`_dq_flag_0`"
    assert "'run-1' AS _dq_run_id" in quarantined.columns
    kind, approved_source, expressions = outcome.dataframe.origin
    assert kind == "select" and expressions == tuple(f"`{c}`" for c in COLUMNS)
    assert approved_source.origin[2] == "NOT (`_dq_flag_0`)"
    assert len(results.calls) == 1


def test_quarantine_is_rejected_when_the_write_deletes_missing_rows():
    quality, _, _ = engine()
    spark = FakeSpark({})

    with pytest.raises(QualityConfigurationError, match="quarantine is not allowed"):
        quality.apply(
            spark, FakeFrame(spark, COLUMNS), definition(rule(action="quarantine")), "1",
            allow_quarantine=False,
        )
    assert spark.queries == []


def test_referential_integrity_builds_an_anti_existence_predicate():
    quality, _, _ = engine()
    spark = FakeSpark({"rows_checked": 2, "_dq_flag_0": 1, "_dq_quarantine_rows": 0})

    quality.apply(
        spark,
        FakeFrame(spark, COLUMNS),
        definition(rule(
            type="referential_integrity",
            action="warn",
            severity="warning",
            parameters={"input": "silver_customers", "column": "customer_id"},
        )),
        "run-1",
        reference_inputs=("silver_customers",),
    )

    query, _ = spark.queries[0]
    assert "FROM `_dq_input_" in query
    assert "FROM `silver_customers` AS `_dq_reference_0`" in query
    assert "`_dq_reference_0`.`customer_id` = `_dq_source`.`customer_id`" in query


def test_referential_integrity_requires_the_input_to_be_registered():
    quality, _, _ = engine()
    spark = FakeSpark({})

    with pytest.raises(QualityConfigurationError, match="not registered"):
        quality.apply(
            spark,
            FakeFrame(spark, COLUMNS),
            definition(rule(
                type="referential_integrity",
                parameters={"input": "silver_customers", "column": "customer_id"},
            )),
            "run-1",
        )
    assert spark.queries == []


@pytest.mark.parametrize("run_id", ["", "run'1", "a" * 129])
def test_unsafe_run_ids_are_rejected(run_id):
    quality, _, _ = engine()
    spark = FakeSpark({})

    with pytest.raises(QualityConfigurationError, match="run_id"):
        quality.apply(spark, FakeFrame(spark, COLUMNS), definition(rule()), run_id)


def test_rules_referencing_missing_columns_fail_before_spark_work():
    quality, _, _ = engine()
    spark = FakeSpark({})

    with pytest.raises(QualityConfigurationError, match="missing columns: email"):
        quality.apply(
            spark, FakeFrame(spark, COLUMNS), definition(rule(columns=["email"])), "1"
        )
    assert spark.queries == []
