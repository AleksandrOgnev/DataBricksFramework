"""Safe JSON and YAML readers for pipeline metadata."""

import json
import math
from pathlib import Path
from typing import Any

import yaml
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode

from databricks_metadata_etl.metadata.errors import MetadataFileError


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate mapping keys."""

    def construct_mapping(
        self,
        node: MappingNode,
        deep: bool = False,
    ) -> dict[object, object]:
        self.flatten_mapping(node)
        mapping: dict[object, object] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                duplicate = key in mapping
            except TypeError as exc:
                raise ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    "found an unhashable mapping key",
                    key_node.start_mark,
                ) from exc
            if duplicate:
                raise ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    f"found duplicate key {key!r}",
                    key_node.start_mark,
                )
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key {key!r}")
        result[key] = value
    return result


def _reject_nonstandard_json_constant(value: str) -> None:
    raise ValueError(f"non-standard JSON constant {value!r} is not supported")


def _validate_json_values(value: object, path: str = "$") -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str):
                raise ValueError(f"{path} contains a non-string object key")
            _validate_json_values(child, f"{path}.{key}")
        return
    if isinstance(value, list):
        for index, child in enumerate(value):
            _validate_json_values(child, f"{path}[{index}]")
        return
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float) and math.isfinite(value):
        return
    raise ValueError(f"{path} contains a value that is not JSON-compatible")


class MetadataLoader:
    """Load a single JSON or YAML pipeline definition from disk."""

    def load_file(self, path: Path) -> dict[str, object]:
        """Parse a metadata file, rejecting duplicate keys and unsafe YAML."""
        suffix = path.suffix.casefold()
        if suffix not in {".json", ".yaml", ".yml"}:
            raise MetadataFileError(
                path, "unsupported file extension; expected .json, .yaml, or .yml"
            )
        if path.is_symlink():
            raise MetadataFileError(path, "symbolic links are not supported")
        try:
            content = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise MetadataFileError(path, "unable to read UTF-8 metadata") from exc

        try:
            if suffix == ".json":
                document = json.loads(
                    content,
                    object_pairs_hook=_reject_duplicate_json_keys,
                    parse_constant=_reject_nonstandard_json_constant,
                )
            elif suffix in {".yaml", ".yml"}:
                document = yaml.load(content, Loader=_UniqueKeySafeLoader)
            _validate_json_values(document)
        except MetadataFileError:
            raise
        except (json.JSONDecodeError, ValueError, yaml.YAMLError) as exc:
            raise MetadataFileError(path, "invalid or unsafe metadata document") from exc

        if not isinstance(document, dict):
            raise MetadataFileError(path, "top-level document must be an object")
        if not all(isinstance(key, str) for key in document):
            raise MetadataFileError(path, "object keys must be strings")
        return document
