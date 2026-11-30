"""Unit tests for metadata-generated SCD2 MERGE SQL."""

import json
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.scd2 import (
    Scd2MergeSink,
    _initial_expression,
    build_scd2_merge_sql,
)
from databricks_metadata_etl.framework.schema_contract import (
    ColumnContract,
    column_contracts,
)
from databricks_metadata_etl.metadata import (
    MetadataManager,
    MetadataValidationError,
    SchemaContractError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLE = (
    ROOT / "config" / "metadata" / "examples" / "customers-gold-scd2.json"
)
MODEL_REF = "gold/dim_customer_scd2.sql"


def definition(document=None):
    if document is None:
        document = EXAMPLE
    return MetadataManager(
        SCHEMA, allowed_code_refs={MODEL_REF}
    ).load_file(document) if isinstance(document, Path) else MetadataManager(
        SCHEMA, allowed_code_refs={MODEL_REF}
    ).load_document(document)


def test_generated_merge_contains_atomic_history_branches():
    sql = build_scd2_merge_sql(definition())

    assert "'insert' AS `_merge_action`" in sql
    assert "'expire' AS `_merge_action`" in sql
    assert "WHEN MATCHED AND s.`_merge_action` = 'update'" not in sql
    assert (
        "WHEN MATCHED AND s.`_merge_action` IN ('expire', 'delete') THEN UPDATE SET"
        in sql
    )
    assert "WHEN NOT MATCHED AND s.`_merge_action` = 'insert'" in sql
    assert "customer_id, customer_name" not in sql
    assert "sha2(concat(to_json(struct(s.`customer_id`))" in sql


def changed_keys_document(delete_policy="ignore"):
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    document["target"]["history"]["input_scope"] = "changed_keys"
    document["target"]["history"]["delete_policy"] = delete_policy
    return document


def test_changed_keys_merge_does_not_infer_missing_key_deletes():
    sql = build_scd2_merge_sql(definition(changed_keys_document()))

    assert "LEFT ANTI JOIN" not in sql
    assert "'expire' AS `_merge_action`" in sql
    assert "'insert' AS `_merge_action`" in sql


def test_changed_keys_scope_rejects_full_snapshot_delete_policies():
    with pytest.raises(MetadataValidationError) as error:
        definition(changed_keys_document("expire"))

    assert "changed_keys_delete_policy_unsupported" in {
        issue.code for issue in error.value.issues
    }


class NoopKeyValidator:
    def _validate_merge_keys(self, dataframe, keys, side):
        return None


class FakeType:
    def simpleString(self):
        return "string"


class FakeField:
    def __init__(self, name):
        self.name = name
        self.nullable = True
        self.dataType = FakeType()


class ChangedKeyFrame:
    columns = ["customer_id", "customer_name"]
    schema = type(
        "Schema",
        (),
        {"fields": [FakeField("customer_id"), FakeField("customer_name")]},
    )()


class MissingTargetSpark:
    catalog = type("Catalog", (), {"tableExists": lambda self, name: False})()


def test_changed_keys_scope_requires_a_fully_bootstrapped_target():
    with pytest.raises(SchemaContractError, match="fully bootstrapped"):
        Scd2MergeSink(key_validator=NoopKeyValidator()).write(
            MissingTargetSpark(),
            ChangedKeyFrame(),
            definition(changed_keys_document()),
            "2026-01-01T00:00:00Z",
        )


@pytest.mark.parametrize("effective_at", ["not-a-time", "2026-13-01"])
def test_effective_at_must_be_iso_timestamp(effective_at):
    with pytest.raises(SchemaContractError, match="ISO-8601"):
        Scd2MergeSink().write(None, None, definition(), effective_at)


@pytest.mark.parametrize("nullable", [True, False])
def test_initial_generated_literal_matches_contract_nullability(nullable):
    loaded = definition()
    history = loaded.document["target"]["history"]
    contract = next(c for c in column_contracts(loaded) if c.name == "is_current")
    contract = ColumnContract(
        contract.name, contract.data_type, nullable, contract.role, contract.source
    )

    expression = _initial_expression(contract, ("customer_id",), "2026-01-01", history)

    expected = "CASE WHEN true THEN true END" if nullable else "true"
    assert expression == f"{expected} AS `is_current`"


def test_history_validation_rejects_source_supplied_system_column(tmp_path):
    document = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    valid_from = document["target"]["output_schema"]["columns"][3]
    valid_from["source"] = True
    path = tmp_path / "invalid-scd2.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(MetadataValidationError) as error:
        MetadataManager(
            SCHEMA, allowed_code_refs={MODEL_REF}
        ).load_file(path)

    assert any(
        issue.code == "invalid_history_column_role"
        for issue in error.value.issues
    )
