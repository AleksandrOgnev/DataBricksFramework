"""Typed pipeline metadata values returned by the metadata manager."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal, cast

LoadMode = Literal["full", "incremental", "cdc"]
SourceType = Literal["csv", "json", "parquet", "delta", "jdbc", "api"]
MedallionLayer = Literal["bronze", "silver", "gold"]
WriteMode = Literal["append", "overwrite", "merge", "managed"]
IngestionMode = Literal["batch", "autoloader"]


@dataclass(frozen=True)
class PipelineDefinition:
    """Validated pipeline definition with commonly used fields promoted."""

    pipeline_id: str
    definition_version: str
    name: str
    enabled: bool
    dependencies: tuple[str, ...]
    source_id: str
    source_type: SourceType
    target_catalog: str
    target_schema: str
    target_table: str
    target_layer: MedallionLayer
    write_mode: WriteMode
    load_mode: LoadMode
    primary_key: tuple[str, ...]
    watermark_column: str | None
    document: Mapping[str, object]
    batch_sequence_column: str | None = None
    ingestion_mode: IngestionMode = "batch"

    def to_dict(self) -> dict[str, object]:
        """Return a fresh mutable JSON-compatible copy of the definition."""
        return cast(dict[str, object], thaw_json(self.document))


def freeze_json(value: object) -> object:
    """Create a recursively read-only representation of a parsed JSON value."""
    if isinstance(value, dict):
        return MappingProxyType(
            {key: freeze_json(child) for key, child in value.items()}
        )
    if isinstance(value, list):
        return tuple(freeze_json(child) for child in value)
    return value


def thaw_json(value: object) -> object:
    """Convert the immutable representation back to mutable JSON containers."""
    if isinstance(value, Mapping):
        return {key: thaw_json(child) for key, child in value.items()}
    if isinstance(value, tuple):
        return [thaw_json(child) for child in value]
    return value
