"""Focused tests for local pipeline metadata loading and validation."""

import copy
import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from databricks_metadata_etl.metadata import (
    MetadataFileError,
    MetadataManager,
    MetadataValidationError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
SAMPLE_PATH = ROOT / "config" / "metadata" / "examples" / "customers-bronze.json"


def _sample() -> dict[str, Any]:
    return json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))


def _manager(
    *,
    allowed_catalogs: set[str] | None = None,
    allowed_code_refs: set[str] | None = None,
) -> MetadataManager:
    return MetadataManager(
        SCHEMA_PATH,
        allowed_catalogs=allowed_catalogs,
        allowed_code_refs=allowed_code_refs,
    )


def _write_json(directory: Path, name: str, document: dict[str, Any]) -> Path:
    path = directory / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_load_file_returns_typed_definition() -> None:
    definition = _manager().load_file(SAMPLE_PATH)

    assert definition.pipeline_id == "customers_ingest"
    assert definition.definition_version == "1.0.0"
    assert definition.source_type == "csv"
    assert definition.target_layer == "bronze"
    assert definition.load_mode == "full"
    assert definition.watermark_column is None
    with pytest.raises(TypeError):
        definition.document["pipeline"]["name"] = "mutated"
    mutable_copy = definition.to_dict()
    mutable_copy["pipeline"]["name"] = "changed copy"
    assert definition.document["pipeline"]["name"] == "Customer source ingestion"


def test_load_yaml_file(tmp_path: Path) -> None:
    path = tmp_path / "customers.yaml"
    path.write_text(yaml.safe_dump(_sample()), encoding="utf-8")

    assert _manager().load_file(path).pipeline_id == "customers_ingest"


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("duplicate.json", '{"pipeline": {}, "pipeline": {}}'),
        ("duplicate.yaml", "pipeline:\n  id: first\n  id: second\n"),
        ("unsafe.yaml", "pipeline: !!python/object/apply:os.system ['echo unsafe']\n"),
    ],
)
def test_loader_rejects_duplicate_keys_and_unsafe_yaml(
    tmp_path: Path,
    name: str,
    content: str,
) -> None:
    path = tmp_path / name
    path.write_text(content, encoding="utf-8")

    with pytest.raises(MetadataFileError):
        _manager().load_file(path)


def test_incremental_load_requires_watermark(tmp_path: Path) -> None:
    document = _sample()
    document["load"]["mode"] = "incremental"
    path = _write_json(tmp_path, "incremental.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "schema_required" for issue in error.value.issues)


def test_incremental_delta_cdf_requires_delete_policy(tmp_path: Path) -> None:
    document = _sample()
    document["source"]["type"] = "delta"
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "delta_cdf"}
    path = _write_json(tmp_path, "cdf.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "schema_required" for issue in error.value.issues)


def test_delta_cdf_requires_a_delta_source(tmp_path: Path) -> None:
    document = _sample()
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {
        "strategy": "delta_cdf",
        "delete_policy": "propagate",
    }
    path = _write_json(tmp_path, "invalid-cdf-source.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(
        issue.code == "change_detection_source_mismatch"
        for issue in error.value.issues
    )


@pytest.mark.parametrize(
    ("watermark", "source_type", "expected_code"),
    [
        (None, "delta", "watermark_required"),
        ({"column": "updated_at", "type": "integer", "lookback_minutes": 5}, "delta",
         "watermark_lookback_unsupported"),
        ({"column": "updated_at", "type": "timestamp", "lookback_value": 5}, "delta",
         "watermark_lookback_unsupported"),
        ({"column": "updated_at", "type": "timestamp"}, "csv", "change_detection_source_mismatch"),
    ],
)
def test_watermark_change_detection_validation(
    tmp_path: Path,
    watermark: dict[str, Any] | None,
    source_type: str,
    expected_code: str,
) -> None:
    document = _sample()
    document["source"]["type"] = source_type
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "watermark"}
    if watermark is not None:
        document["load"]["watermark"] = watermark
    path = _write_json(tmp_path, "watermark.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == expected_code for issue in error.value.issues)


@pytest.mark.parametrize(
    ("source_type", "watermark", "expected_code"),
    [
        ("csv", None, "change_detection_source_mismatch"),
        ("delta", {"column": "updated_at", "type": "integer"}, "watermark_unsupported"),
    ],
)
def test_batch_sequence_change_detection_validation(
    tmp_path: Path,
    source_type: str,
    watermark: dict[str, Any] | None,
    expected_code: str,
) -> None:
    document = _sample()
    document["source"]["type"] = source_type
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "batch_sequence"}
    if watermark is not None:
        document["load"]["watermark"] = watermark
    path = _write_json(tmp_path, "batch_sequence.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == expected_code for issue in error.value.issues)


@pytest.mark.parametrize(
    ("source_type", "watermark", "expected_code"),
    [
        ("csv", None, "change_detection_source_mismatch"),
        ("delta", {"column": "updated_at", "type": "integer"}, "watermark_unsupported"),
    ],
)
def test_hash_change_detection_validation(
    tmp_path: Path,
    source_type: str,
    watermark: dict[str, Any] | None,
    expected_code: str,
) -> None:
    document = _sample()
    document["source"]["type"] = source_type
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "hash", "delete_policy": "propagate"}
    if watermark is not None:
        document["load"]["watermark"] = watermark
    path = _write_json(tmp_path, "hash.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == expected_code for issue in error.value.issues)


def test_hash_change_detection_requires_delete_policy(tmp_path: Path) -> None:
    document = _sample()
    document["source"]["type"] = "delta"
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "hash"}
    path = _write_json(tmp_path, "hash-no-policy.json", document)

    with pytest.raises(MetadataValidationError):
        _manager().load_file(path)


@pytest.mark.parametrize("source_type, expected_code", [
    ("csv", "change_detection_source_mismatch"),
    ("delta", None),
])
def test_full_snapshot_change_detection_validation(
    tmp_path: Path, source_type: str, expected_code: str | None
) -> None:
    document = _sample()
    document["source"]["type"] = source_type
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {
        "strategy": "full_snapshot",
        "delete_policy": "propagate",
    }
    path = _write_json(tmp_path, "full-snapshot.json", document)

    if expected_code is None:
        _manager().load_file(path)
    else:
        with pytest.raises(MetadataValidationError) as error:
            _manager().load_file(path)
        assert any(issue.code == expected_code for issue in error.value.issues)


def test_full_snapshot_change_detection_requires_delete_policy(tmp_path: Path) -> None:
    document = _sample()
    document["source"]["type"] = "delta"
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {"strategy": "full_snapshot"}
    path = _write_json(tmp_path, "full-snapshot-no-policy.json", document)

    with pytest.raises(MetadataValidationError):
        _manager().load_file(path)


def test_sequence_column_requires_batch_sequence_strategy(tmp_path: Path) -> None:
    document = _sample()
    document["source"]["type"] = "delta"
    document["source"]["object"] = "example_catalog.bronze.customers"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {
        "strategy": "watermark",
        "sequence_column": "source_batch_seq",
    }
    document["load"]["watermark"] = {"column": "updated_at", "type": "integer"}
    path = _write_json(tmp_path, "sequence-column.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "sequence_column_unsupported" for issue in error.value.issues)


def test_merge_requires_primary_key(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["write_mode"] = "merge"
    document["load"]["primary_key"] = []

    path = _write_json(tmp_path, "merge.json", document)
    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "merge_key_required" for issue in error.value.issues)


def test_full_table_overwrite_is_disabled_until_scoped(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["write_mode"] = "overwrite"
    path = _write_json(tmp_path, "overwrite.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "overwrite_not_supported" for issue in error.value.issues)


def test_file_source_requires_path(tmp_path: Path) -> None:
    document = _sample()
    del document["source"]["path"]

    path = _write_json(tmp_path, "missing-path.json", document)
    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "source_path_required" for issue in error.value.issues)


def test_target_identifier_must_be_safe(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["table"] = "customers; DROP TABLE users"

    issues = _manager()._validator.validate_document(document)

    assert any(issue.code == "unsafe_target_identifier" for issue in issues)


def test_source_object_must_be_an_identifier(tmp_path: Path) -> None:
    document = _sample()
    document["source"]["type"] = "jdbc"
    document["source"]["object"] = "customers; DROP TABLE users"
    path = _write_json(tmp_path, "unsafe-source.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(issue.code == "unsafe_source_object" for issue in error.value.issues)


def test_catalog_allowlist_is_applied(tmp_path: Path) -> None:
    path = _write_json(tmp_path, "pipeline.json", _sample())

    with pytest.raises(MetadataValidationError) as error:
        _manager(allowed_catalogs={"approved_catalog"}).load_file(path)

    assert any(issue.code == "catalog_not_allowed" for issue in error.value.issues)


def test_registered_transform_requires_allowlisted_reference(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["layer"] = "silver"
    document["quality_rules"][0]["stage"] = "silver"
    document["transformations"] = [
        {
            "id": "normalize_customer",
            "stage": "silver",
            "operation": "registered_transform",
            "parameters": {},
            "code_ref": "customer.normalize",
        }
    ]

    with pytest.raises(MetadataValidationError) as error:
        _write_json_and_load(tmp_path, document)

    assert any(issue.code == "code_ref_not_allowed" for issue in error.value.issues)


def test_registered_transform_accepts_allowlisted_reference(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["layer"] = "silver"
    document["quality_rules"][0]["stage"] = "silver"
    document["transformations"] = [
        {
            "id": "normalize_customer",
            "stage": "silver",
            "operation": "registered_transform",
            "parameters": {},
            "code_ref": "customer.normalize",
        }
    ]
    path = _write_json(tmp_path, "registered.json", document)

    definition = _manager(
        allowed_code_refs={"customer.normalize"}
    ).load_file(path)

    assert definition.pipeline_id == "customers_ingest"


def test_sensitive_parameter_key_is_rejected_without_logging_value(
    tmp_path: Path,
) -> None:
    document = _sample()
    document["target"]["layer"] = "silver"
    document["transformations"] = [
        {
            "id": "filter_customers",
            "stage": "silver",
            "operation": "filter",
            "parameters": {"api_key": "sensitive-value"},
        }
    ]

    with pytest.raises(MetadataValidationError) as error:
        _write_json_and_load(tmp_path, document)

    assert any(
        issue.code == "sensitive_field_not_allowed" for issue in error.value.issues
    )


def test_output_schema_rejects_duplicate_and_mismatched_keys(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["output_schema"] = {
        "columns": [
            {
                "name": "customer_id",
                "type": "string",
                "nullable": True,
                "role": "business_key",
            },
            {
                "name": "customer_id",
                "type": "string",
                "nullable": True,
                "role": "scd1",
            },
        ]
    }
    path = _write_json(tmp_path, "duplicate-schema.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(
        issue.code == "duplicate_schema_column" for issue in error.value.issues
    )


def test_output_schema_primary_role_must_match_load_primary_key(tmp_path: Path) -> None:
    document = _sample()
    document["target"]["output_schema"] = {
        "columns": [
            {
                "name": "other_id",
                "type": "string",
                "nullable": True,
                "role": "primary_key",
            },
            {
                "name": "customer_id",
                "type": "string",
                "nullable": True,
                "role": "scd1",
            },
        ]
    }
    path = _write_json(tmp_path, "mismatched-schema.json", document)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_file(path)

    assert any(
        issue.code == "schema_primary_key_mismatch" for issue in error.value.issues
    )
    assert "sensitive-value" not in str(error.value)


def test_pipeline_stage_must_match_target_layer(tmp_path: Path) -> None:
    document = _sample()
    document["transformations"] = [
        {
            "id": "silver_step",
            "stage": "silver",
            "operation": "select",
            "parameters": {},
        }
    ]

    with pytest.raises(MetadataValidationError) as error:
        _write_json_and_load(tmp_path, document)

    assert any(issue.code == "stage_target_mismatch" for issue in error.value.issues)


def test_directory_load_orders_dependencies_first(tmp_path: Path) -> None:
    dependent = _sample()
    dependent["pipeline"]["id"] = "dependent"
    dependent["pipeline"]["dependencies"] = ["customers_ingest"]
    _write_json(tmp_path, "a-dependent.json", dependent)
    _write_json(tmp_path, "z-source.json", _sample())

    definitions = _manager().load_directory(tmp_path)

    assert [definition.pipeline_id for definition in definitions] == [
        "customers_ingest",
        "dependent",
    ]


def test_directory_load_rejects_missing_dependency(tmp_path: Path) -> None:
    dependent = _sample()
    dependent["pipeline"]["dependencies"] = ["not_present"]
    _write_json(tmp_path, "dependent.json", dependent)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_directory(tmp_path)

    assert any(issue.code == "unknown_dependency" for issue in error.value.issues)


def test_directory_load_rejects_dependency_cycle(tmp_path: Path) -> None:
    first = _sample()
    first["pipeline"]["id"] = "first"
    first["pipeline"]["dependencies"] = ["second"]
    second = copy.deepcopy(first)
    second["pipeline"]["id"] = "second"
    second["pipeline"]["dependencies"] = ["first"]
    _write_json(tmp_path, "first.json", first)
    _write_json(tmp_path, "second.json", second)

    with pytest.raises(MetadataValidationError) as error:
        _manager().load_directory(tmp_path)

    assert any(issue.code == "dependency_cycle" for issue in error.value.issues)


def _write_json_and_load(
    directory: Path,
    document: dict[str, Any],
) -> None:
    path = _write_json(directory, "pipeline.json", document)
    _manager().load_file(path)
