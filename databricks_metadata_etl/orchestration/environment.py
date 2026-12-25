"""Environment configuration: map logical metadata names to physical locations.

Pipeline metadata is environment-independent (for example
``example_catalog.silver.customers``). An environment file maps each logical
``catalog.schema`` to a physical schema and optional table prefix, and sets the
``landing_root`` that file sources are resolved under. Only references and
locations are configured here; never credentials.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from databricks_metadata_etl.metadata.errors import MetadataError
from databricks_metadata_etl.metadata.loader import MetadataLoader

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Reserved connection_ref: source.path is relative to the environment's landing_root.
LANDING_CONNECTION = "landing"
_RELATIVE_PATH = re.compile(r"^(?:[A-Za-z0-9_.=-]+/)*[A-Za-z0-9_.=-]+/?$")
_ENVIRONMENT_KEYS = {
    "name", "schemas", "control_schema", "control_table_prefix", "storage_root",
    "landing_root", "connections", "triggers", "job_settings",
}
_JOB_SETTINGS = {"performance_target": {"PERFORMANCE_OPTIMIZED", "STANDARD"}}


class EnvironmentConfigurationError(MetadataError):
    """An environment file is invalid or does not cover a pipeline's names."""


@dataclass(frozen=True)
class SchemaMapping:
    catalog: str
    schema: str
    table_prefix: str = ""


@dataclass(frozen=True)
class EnvironmentConfig:
    """Validated physical locations for one deployment environment."""

    name: str
    schemas: Mapping[str, SchemaMapping]
    control_catalog: str
    control_schema: str
    storage_root: str
    connections: Mapping[str, str]
    triggers: Mapping[str, Mapping[str, object]]
    control_table_prefix: str = ""
    job_settings: Mapping[str, str] = field(default_factory=dict)
    landing_root: str = ""

    def physical_table(self, logical: str) -> str:
        """Map ``catalog.schema.table`` to its physical three-part name."""
        parts = logical.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise EnvironmentConfigurationError(
                f"logical table {logical!r} must be a safe three-part name"
            )
        mapping = self.schemas.get(f"{parts[0]}.{parts[1]}".casefold())
        if mapping is None:
            raise EnvironmentConfigurationError(
                f"environment {self.name!r} does not map logical schema "
                f"{parts[0]}.{parts[1]!r}"
            )
        return f"{mapping.catalog}.{mapping.schema}.{mapping.table_prefix}{parts[2]}"

    def control_table(self, table: str) -> str:
        name = self.control_table_prefix + table
        if not _IDENTIFIER.fullmatch(name):
            raise EnvironmentConfigurationError(f"control table {name!r} is not an identifier")
        return f"{self.control_catalog}.{self.control_schema}.{name}"

    def connection(self, connection_ref: str) -> str:
        try:
            return self.connections[connection_ref]
        except KeyError:
            raise EnvironmentConfigurationError(
                f"environment {self.name!r} does not map connection_ref {connection_ref!r}"
            ) from None

    def source_location(self, source: Mapping[str, object]) -> str:
        """Resolve a file source to its physical location in this environment.

        ``connection_ref: landing`` appends the relative ``source.path`` to
        ``landing_root``. Any other reference must be mapped in ``connections``.
        """
        connection_ref = str(source["connection_ref"])
        if connection_ref != LANDING_CONNECTION:
            return self.connection(connection_ref)
        if not self.landing_root:
            raise EnvironmentConfigurationError(
                f"environment {self.name!r} does not define landing_root"
            )
        path = source.get("path")
        if (
            not isinstance(path, str)
            or not _RELATIVE_PATH.fullmatch(path)
            or {".", ".."} & set(path.split("/"))
        ):
            raise EnvironmentConfigurationError(
                f"source path {path!r} must be relative to landing_root, for example 'customers/'"
            )
        return f"{self.landing_root}/{path}"


def load_environment(path: Path) -> EnvironmentConfig:
    """Load and validate an environment YAML or JSON file."""
    document = MetadataLoader().load_file(path)
    unknown = set(document) - _ENVIRONMENT_KEYS
    if unknown:
        raise EnvironmentConfigurationError(
            f"{path.name}: unknown keys: {', '.join(sorted(unknown))}"
        )
    name = document.get("name")
    if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name):
        raise EnvironmentConfigurationError(f"{path.name}: name must be an identifier")

    raw_schemas = document.get("schemas")
    if not isinstance(raw_schemas, Mapping) or not raw_schemas:
        raise EnvironmentConfigurationError(f"{path.name}: schemas must be a non-empty mapping")
    schemas: dict[str, SchemaMapping] = {}
    for logical, raw in raw_schemas.items():
        if not isinstance(logical, str) or not _is_schema_name(logical):
            raise EnvironmentConfigurationError(
                f"{path.name}: logical schema {logical!r} must be catalog.schema"
            )
        if not isinstance(raw, Mapping) or set(raw) - {"schema", "table_prefix"}:
            raise EnvironmentConfigurationError(
                f"{path.name}: {logical} must define schema and optional table_prefix"
            )
        physical = raw.get("schema")
        prefix = raw.get("table_prefix", "")
        if not isinstance(physical, str) or not _is_schema_name(physical):
            raise EnvironmentConfigurationError(
                f"{path.name}: {logical} physical schema must be catalog.schema"
            )
        if not isinstance(prefix, str) or (prefix and not _IDENTIFIER.fullmatch(prefix)):
            raise EnvironmentConfigurationError(
                f"{path.name}: {logical} table_prefix must be an identifier prefix"
            )
        catalog, schema = physical.split(".")
        schemas[logical.casefold()] = SchemaMapping(catalog, schema, prefix)

    control = document.get("control_schema")
    if not isinstance(control, str) or not _is_schema_name(control):
        raise EnvironmentConfigurationError(f"{path.name}: control_schema must be catalog.schema")
    control_catalog, control_schema = control.split(".")
    control_prefix = document.get("control_table_prefix", "")
    if not isinstance(control_prefix, str) or (
        control_prefix and not _IDENTIFIER.fullmatch(control_prefix)
    ):
        raise EnvironmentConfigurationError(
            f"{path.name}: control_table_prefix must be an identifier prefix"
        )

    storage_root = document.get("storage_root")
    if not isinstance(storage_root, str) or not storage_root.startswith("/Volumes/"):
        raise EnvironmentConfigurationError(
            f"{path.name}: storage_root must be a Unity Catalog Volume path"
        )

    landing_root = document.get("landing_root", "")
    if not isinstance(landing_root, str) or (
        landing_root and not landing_root.startswith("/Volumes/")
    ):
        raise EnvironmentConfigurationError(
            f"{path.name}: landing_root must be a Unity Catalog Volume path"
        )

    connections = document.get("connections", {})
    if not isinstance(connections, Mapping) or not all(
        isinstance(key, str) and isinstance(value, str) and value
        for key, value in connections.items()
    ):
        raise EnvironmentConfigurationError(f"{path.name}: connections must map names to paths")
    if LANDING_CONNECTION in connections:
        raise EnvironmentConfigurationError(
            f"{path.name}: connection {LANDING_CONNECTION!r} is reserved; set landing_root instead"
        )

    triggers = document.get("triggers", {})
    if not isinstance(triggers, Mapping) or not all(
        isinstance(key, str) and isinstance(value, Mapping) for key, value in triggers.items()
    ):
        raise EnvironmentConfigurationError(f"{path.name}: triggers must map load groups to objects")

    job_settings = document.get("job_settings", {})
    if not isinstance(job_settings, Mapping) or any(
        key not in _JOB_SETTINGS or value not in _JOB_SETTINGS[key]
        for key, value in job_settings.items()
    ):
        raise EnvironmentConfigurationError(
            f"{path.name}: job_settings supports performance_target "
            "PERFORMANCE_OPTIMIZED or STANDARD"
        )

    return EnvironmentConfig(
        name,
        schemas,
        control_catalog,
        control_schema,
        storage_root.rstrip("/"),
        cast(Mapping[str, str], dict(connections)),
        cast(Mapping[str, Mapping[str, object]], dict(triggers)),
        control_prefix,
        cast(Mapping[str, str], dict(job_settings)),
        landing_root.rstrip("/"),
    )


def resolve_document(
    document: Mapping[str, object], environment: EnvironmentConfig
) -> dict[str, object]:
    """Return a copy of a definition with logical table names made physical."""
    resolved = cast(dict[str, object], _thaw(document))
    target = cast(dict[str, object], resolved["target"])
    physical_target = environment.physical_table(
        f"{target['catalog']}.{target['target_schema']}.{target['table']}"
    )
    catalog, schema, table = physical_target.split(".")
    target.update(catalog=catalog, target_schema=schema, table=table)

    source = cast(dict[str, object], resolved["source"])
    if source.get("type") == "delta" and isinstance(source.get("object"), str):
        source["object"] = environment.physical_table(cast(str, source["object"]))
    for operation in cast(list[object], resolved["transformations"]):
        if not isinstance(operation, dict) or operation.get("operation") != "sql_model":
            continue
        parameters = operation.get("parameters")
        inputs = parameters.get("inputs") if isinstance(parameters, dict) else None
        if isinstance(inputs, dict):
            for alias, table_name in inputs.items():
                if isinstance(table_name, str):
                    inputs[alias] = environment.physical_table(table_name)
    return resolved


def _is_schema_name(value: str) -> bool:
    parts = value.split(".")
    return len(parts) == 2 and all(_IDENTIFIER.fullmatch(part) for part in parts)


def _thaw(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _thaw(child) for key, child in value.items()}
    if isinstance(value, list | tuple):
        return [_thaw(child) for child in value]
    return value
