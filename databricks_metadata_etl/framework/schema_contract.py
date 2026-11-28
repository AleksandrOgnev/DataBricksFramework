"""Runtime validation for explicit target schema contracts."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from databricks_metadata_etl.framework.types import DataFrameLike
from databricks_metadata_etl.metadata import PipelineDefinition, SchemaContractError

_TYPE_ALIASES = {
    "integer": "int",
    "smallint": "smallint",
    "bigint": "bigint",
    "long": "bigint",
    "float": "float",
    "real": "float",
    "double": "double",
    "varchar": "string",
    "text": "string",
}
_DECIMAL = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$", re.IGNORECASE)


class ContractDataType(Protocol):
    def simpleString(self) -> str: ...


class ContractField(Protocol):
    name: str
    dataType: ContractDataType
    nullable: bool


class ContractSchema(Protocol):
    fields: Sequence[ContractField]


class ContractDataFrame(DataFrameLike, Protocol):
    @property
    def schema(self) -> ContractSchema: ...


@dataclass(frozen=True)
class ColumnContract:
    name: str
    data_type: str
    nullable: bool
    role: str
    source: bool = True


def column_contracts(definition: PipelineDefinition) -> tuple[ColumnContract, ...]:
    target = definition.document["target"]
    if not isinstance(target, Mapping):
        raise SchemaContractError("invalid target metadata")
    output_schema = target.get("output_schema")
    if output_schema is None:
        return ()
    if not isinstance(output_schema, Mapping):
        raise SchemaContractError("target output schema is invalid")
    raw_columns = output_schema.get("columns")
    if not isinstance(raw_columns, tuple):
        raise SchemaContractError("target output schema columns are invalid")
    contracts: list[ColumnContract] = []
    for raw in raw_columns:
        if not isinstance(raw, Mapping):
            raise SchemaContractError("target output schema column is invalid")
        name = raw.get("name")
        data_type = raw.get("type")
        nullable = raw.get("nullable")
        role = raw.get("role")
        source_value = raw.get("source", True)
        if (
            not isinstance(name, str)
            or not isinstance(data_type, str)
            or not isinstance(nullable, bool)
            or not isinstance(role, str)
            or not isinstance(source_value, bool)
        ):
            raise SchemaContractError("target output schema column is invalid")
        contracts.append(ColumnContract(name, data_type, nullable, role, source_value))
    return tuple(contracts)


def validate_output_schema(
    dataframe: ContractDataFrame,
    definition: PipelineDefinition,
) -> None:
    contracts = column_contracts(definition)
    if not contracts:
        return
    expected = [
        (column.name, _normalize_type(column.data_type), column.nullable)
        for column in contracts
        if column.source
    ]
    actual = [
        (
            field.name,
            _normalize_type(field.dataType.simpleString()),
            bool(field.nullable),
        )
        for field in dataframe.schema.fields
    ]
    if actual != expected:
        raise SchemaContractError(
            "output DataFrame does not match the target schema contract "
            "(name, order, type, or nullability differs)"
        )

def validate_target_schema(
    dataframe: ContractDataFrame,
    definition: PipelineDefinition,
) -> None:
    contracts = column_contracts(definition)
    if not contracts:
        return
    expected = [
        (column.name, _normalize_type(column.data_type), column.nullable)
        for column in contracts
    ]
    actual = [
        (
            field.name,
            _normalize_type(field.dataType.simpleString()),
            bool(field.nullable),
        )
        for field in dataframe.schema.fields
    ]
    if actual != expected:
        raise SchemaContractError(
            "target table does not match the target schema contract "
            "(name, order, type, or nullability differs)"
        )


def merge_keys(definition: PipelineDefinition) -> tuple[str, ...]:
    contracts = column_contracts(definition)
    if not contracts:
        return definition.primary_key
    business = tuple(
        column.name for column in contracts if column.role == "business_key"
    )
    return business or definition.primary_key


def scd1_columns(definition: PipelineDefinition) -> tuple[str, ...]:
    return tuple(
        column.name
        for column in column_contracts(definition)
        if column.role == "scd1"
    )


def _normalize_type(value: str) -> str:
    normalized = value.strip().lower()
    decimal = _DECIMAL.fullmatch(normalized)
    if decimal:
        return f"decimal({int(decimal.group(1))},{int(decimal.group(2))})"
    return _TYPE_ALIASES.get(normalized, normalized)
