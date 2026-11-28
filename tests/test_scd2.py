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


def definition():
    return MetadataManager(
        SCHEMA, allowed_code_refs={MODEL_REF}
    ).load_file(EXAMPLE)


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
