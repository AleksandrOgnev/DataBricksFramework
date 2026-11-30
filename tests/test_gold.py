"""Focused tests for reviewed Gold SQL models."""

import json
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import QualityOutcome
from databricks_metadata_etl.framework.scd2 import build_scd2_merge_sql
from databricks_metadata_etl.metadata import (
    GoldProcessingError,
    MetadataManager,
    MetadataValidationError,
    QualityConfigurationError,
    SchemaContractError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = ROOT / "config" / "metadata" / "examples" / "customers-gold.json"
MODEL_ROOT = ROOT / "sql_models"
MODEL_REF = "gold/customer_summary.sql"


class FakeCatalog:
    def __init__(self, target=None):
        self.target = target

    def tableExists(self, table_name):
        return self.target is not None


class FakeField:
    def __init__(self, name, data_type=None):
        self.name = name
        self.nullable = True
        self.dataType = self
        self.type_name = data_type or (
            "int" if name == "updated_at" else "string"
        )

    def simpleString(self):
        return self.type_name


class FakeDataFrame:
    columns = ["customer_id", "customer_name", "updated_at"]

    def __init__(self):
        self.schema = type("Schema", (), {
            "fields": [FakeField(name) for name in self.columns]
        })()
        self.views = []

    def createOrReplaceTempView(self, name):
        self.views.append(name)


class FakeSpark:
    def __init__(self, target=None):
        self.catalog = FakeCatalog(target)
        self.target = target
        self.table_reads = []
        self.models = []
        self.arguments = []

    def table(self, name):
        self.table_reads.append(name)
        if self.target is not None and name == "example_catalog.gold.customer_summary":
            return self.target
        return FakeDataFrame()

    def sql(self, query, args=None):
        self.models.append(query)
        self.arguments.append(args)
        return FakeDataFrame()


class FakeSink:
    def __init__(self):
        self.writes = []

    def write(self, spark, dataframe, definition):
        self.writes.append(dataframe)
        return "created"


class FakeScd2Sink:
    def __init__(self):
        self.calls = []

    def write(self, spark, dataframe, definition, effective_at):
        self.calls.append((dataframe, definition, effective_at))
        return "merged"


def definition(document=None, *, allowed_refs=None):
    if document is None:
        document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    code_ref = document["transformations"][0]["code_ref"]
    manager = MetadataManager(
        SCHEMA, allowed_code_refs=allowed_refs or {code_ref}
    )
    return manager.load_document(document)


def test_sql_model_loads_allowlisted_file_and_binds_arguments():
    sink = FakeSink()
    spark = FakeSpark()
    registry = SqlModelRegistry(MODEL_ROOT, {MODEL_REF})

    result = GoldProcessor(registry, sink).process(spark, definition())

    assert result.action == "created"
    assert result.model_ref == MODEL_REF
    assert spark.table_reads == ["example_catalog.silver.customers"]
    assert "FROM silver_customers" in spark.models[0]
    assert spark.arguments == [{}]
    assert len(sink.writes) == 1


def test_quality_rules_without_engine_fail_closed_before_write():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["quality_rules"] = [{
        "id": "customer_id_required", "stage": "gold", "type": "not_null",
        "columns": ["customer_id"], "severity": "error", "action": "fail",
        "threshold": 0.0, "parameters": {},
    }]
    sink = FakeSink()
    registry = SqlModelRegistry(MODEL_ROOT, {MODEL_REF})

    with pytest.raises(QualityConfigurationError, match="no QualityEngine"):
        GoldProcessor(registry, sink).process(FakeSpark(), definition(document))
    assert sink.writes == []


def test_sql_model_registers_additional_metadata_inputs_and_scalar_arguments():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    params = document["transformations"][0]["parameters"]
    params["inputs"] = {"orders": "example_catalog.silver.customer_orders"}
    params["arguments"] = {"minimum_total": 10, "active": True}
    spark = FakeSpark()

    GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {MODEL_REF}), FakeSink()
    ).process(spark, definition(document))

    assert spark.table_reads == [
        "example_catalog.silver.customers",
        "example_catalog.silver.customer_orders",
    ]
    assert spark.arguments == [{"minimum_total": 10, "active": True}]


def test_gold_quality_receives_registered_input_aliases():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["transformations"][0]["parameters"]["inputs"] = {
        "orders": "example_catalog.silver.customer_orders"
    }
    document["quality_rules"] = [{
        "id": "orders_customer_exists",
        "stage": "gold",
        "type": "referential_integrity",
        "columns": ["customer_id"],
        "severity": "warning",
        "action": "warn",
        "threshold": 0.0,
        "parameters": {"input": "orders", "column": "customer_id"},
    }]

    class RecordingQuality:
        def __init__(self):
            self.inputs = ()

        def apply(
            self, spark, dataframe, definition, run_id, *,
            allow_quarantine=True, reference_inputs=(),
        ):
            self.inputs = reference_inputs
            return QualityOutcome(dataframe, (), 0)

    quality = RecordingQuality()
    GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
        FakeSink(),
        quality=quality,
    ).process(FakeSpark(), definition(document), run_id="run-1")

    assert quality.inputs == ("silver_customers", "orders")


@pytest.mark.parametrize(
    "query",
    [
        "DELETE FROM silver_customers",
        "SELECT * FROM silver_customers; DROP TABLE target",
        "CREATE TABLE target AS SELECT * FROM silver_customers",
    ],
)
def test_registry_rejects_non_read_only_or_multiple_statements(tmp_path, query):
    (tmp_path / "model.sql").write_text(query, encoding="utf-8")
    with pytest.raises(GoldProcessingError, match="read-only"):
        SqlModelRegistry(tmp_path, {"model.sql"}).load("model.sql")


def test_registry_rejects_unapproved_or_escaping_reference(tmp_path):
    model = tmp_path / "model.sql"
    model.write_text("SELECT 1", encoding="utf-8")
    registry = SqlModelRegistry(tmp_path, {"model.sql"})

    with pytest.raises(GoldProcessingError, match="not allowlisted"):
        registry.load("other.sql")
    with pytest.raises(GoldProcessingError, match="not allowlisted"):
        registry.load("../model.sql")


def test_sql_model_requires_exact_parameter_contract():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["transformations"][0]["parameters"]["raw_sql"] = "SELECT 1"

    with pytest.raises(GoldProcessingError, match="exactly inputs and arguments"):
        GoldProcessor(
            SqlModelRegistry(MODEL_ROOT, {MODEL_REF}), FakeSink()
        ).process(FakeSpark(), definition(document))


def test_metadata_rejects_non_allowlisted_sql_model():
    with pytest.raises(MetadataValidationError) as error:
        definition(allowed_refs={"other.sql"})
    assert any(issue.code == "code_ref_not_allowed" for issue in error.value.issues)


def test_processor_rejects_existing_target_schema_mismatch():
    target = FakeDataFrame()
    target.schema.fields = [FakeField("wrong_column")]
    with pytest.raises(GoldProcessingError, match="schemas must match"):
        GoldProcessor(
            SqlModelRegistry(MODEL_ROOT, {MODEL_REF}), FakeSink()
        ).process(FakeSpark(target), definition())


def test_processor_rejects_model_output_that_differs_from_schema_contract():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["target"]["output_schema"]["columns"][1]["name"] = "unexpected"

    with pytest.raises(SchemaContractError, match="schema contract"):
        GoldProcessor(
            SqlModelRegistry(MODEL_ROOT, {MODEL_REF}), FakeSink()
        ).process(FakeSpark(), definition(document))


def test_scd2_roles_are_declared_but_not_silently_applied():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["target"]["output_schema"]["columns"][1]["role"] = "scd2"

    with pytest.raises(MetadataValidationError) as error:
        definition(document)
    assert any(issue.code == "history_required" for issue in error.value.issues)


def test_scd2_uses_generated_history_sink_and_effective_timestamp():
    document = json.loads(
        (ROOT / "config" / "metadata" / "examples" / "customers-gold-scd2.json")
        .read_text(encoding="utf-8")
    )
    scd2_sink = FakeScd2Sink()
    class Scd2Spark(FakeSpark):
        def sql(self, query, args=None):
            self.models.append(query)
            self.arguments.append(args)
            dataframe = FakeDataFrame()
            dataframe.columns = ["customer_id", "customer_name"]
            dataframe.schema.fields = [
                FakeField("customer_id"), FakeField("customer_name")
            ]
            return dataframe

    GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {"gold/dim_customer_scd2.sql"}),
        FakeSink(),
        scd2_sink,
    ).process(
        Scd2Spark(),
        definition(document),
        effective_at="2026-11-26T10:00:00Z",
    )

    assert scd2_sink.calls[0][2] == "2026-11-26T10:00:00Z"


def test_scd2_merge_sql_is_generated_from_roles(tmp_path):
    source = json.loads(
        (ROOT / "config" / "metadata" / "examples" / "customers-gold-scd2.json")
        .read_text(encoding="utf-8")
    )
    parsed = definition(source)
    merge = build_scd2_merge_sql(parsed)

    assert "MERGE INTO" in merge
    assert "t.`customer_id` = s.`customer_id`" in merge
    assert "'expire'" in merge
    assert "'insert'" in merge
    assert "sha2(concat(to_json(struct(s.`customer_id`))" in merge


def materialized_document():
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["target"]["write_mode"] = "managed"
    document["target"]["refresh"] = {
        "strategy": "materialized_view",
        "policy": "incremental",
    }
    for column in document["target"]["output_schema"]["columns"]:
        column["role"] = "operational"
    document["load"]["primary_key"] = []
    return document


def test_materialized_view_does_not_require_a_primary_key():
    spark = FakeSpark()
    sink = MaterializedSink()
    result = GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
        materialized_view_sink=sink,
    ).process(spark, definition(materialized_document()))

    assert result.action == "materialized_view_created"
    assert sink.calls[0][1] == {
        "silver_customers": "example_catalog.silver.customers"
    }
    assert sink.calls[0][2] == {}


class MaterializedSink:
    def __init__(self):
        self.calls = []

    def write(self, spark, definition, model_sql, table_inputs, arguments):
        self.calls.append((model_sql, dict(table_inputs), dict(arguments)))
        return "materialized_view_created"


class FailingQuality:
    def apply(self, spark, dataframe, definition, run_id, *, allow_quarantine=True):
        assert allow_quarantine is False
        raise RuntimeError("quality rejected")


def test_materialized_view_quality_gate_runs_before_refresh():
    document = materialized_document()
    document["quality_rules"] = [{
        "id": "customer_id_required", "stage": "gold", "type": "not_null",
        "columns": ["customer_id"], "severity": "error", "action": "fail",
        "threshold": 0.0, "parameters": {},
    }]
    sink = MaterializedSink()

    with pytest.raises(RuntimeError, match="quality rejected"):
        GoldProcessor(
            SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
            quality=FailingQuality(),
            materialized_view_sink=sink,
        ).process(FakeSpark(), definition(document), run_id="run-1")
    assert sink.calls == []


class PostRefreshQuality:
    def __init__(self, fail_after_refresh=False):
        self.calls = []
        self.fail_after_refresh = fail_after_refresh

    def apply(
        self, spark, dataframe, definition, run_id, *,
        allow_quarantine=True, reference_inputs=(),
    ):
        self.calls.append((dataframe, allow_quarantine, reference_inputs))
        if self.fail_after_refresh and len(self.calls) == 2:
            raise RuntimeError("persisted quality rejected")
        return QualityOutcome(dataframe, (), 0)


def test_materialized_view_can_validate_persisted_target_after_refresh():
    document = materialized_document()
    document["target"]["refresh"]["post_quality"] = True
    document["quality_rules"] = [{
        "id": "customer_id_required", "stage": "gold", "type": "not_null",
        "columns": ["customer_id"], "severity": "error", "action": "fail",
        "threshold": 0.0, "parameters": {},
    }]
    quality = PostRefreshQuality()
    sink = MaterializedSink()

    GoldProcessor(
        SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
        quality=quality,
        materialized_view_sink=sink,
    ).process(FakeSpark(), definition(document), run_id="run-1")

    assert len(quality.calls) == 2
    assert all(not call[1] for call in quality.calls)
    assert quality.calls[0][2] == ()
    assert quality.calls[1][2] == ("silver_customers",)
    assert len(sink.calls) == 1


def test_materialized_view_post_refresh_failure_reports_after_persisted_refresh():
    document = materialized_document()
    document["target"]["refresh"]["post_quality"] = True
    document["quality_rules"] = [{
        "id": "customer_id_required", "stage": "gold", "type": "not_null",
        "columns": ["customer_id"], "severity": "error", "action": "fail",
        "threshold": 0.0, "parameters": {},
    }]
    sink = MaterializedSink()

    with pytest.raises(RuntimeError, match="persisted quality rejected"):
        GoldProcessor(
            SqlModelRegistry(MODEL_ROOT, {MODEL_REF}),
            quality=PostRefreshQuality(fail_after_refresh=True),
            materialized_view_sink=sink,
        ).process(FakeSpark(), definition(document), run_id="run-1")

    assert len(sink.calls) == 1


def test_materialized_view_rejects_direct_table_reference_before_model_execution(
    tmp_path,
):
    document = materialized_document()
    document["transformations"][0]["code_ref"] = "direct.sql"
    (tmp_path / "direct.sql").write_text(
        "SELECT * FROM example_catalog.silver.customers",
        encoding="utf-8",
    )
    spark = FakeSpark()

    with pytest.raises(GoldProcessingError, match="declare model inputs"):
        GoldProcessor(
            SqlModelRegistry(tmp_path, {"direct.sql"})
        ).process(spark, definition(document, allowed_refs={"direct.sql"}))
    assert spark.models == []
