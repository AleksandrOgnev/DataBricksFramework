"""Metadata-selected source connectors."""

import logging
from collections.abc import Mapping
from typing import Protocol, cast

from databricks_metadata_etl.framework.types import (
    DataFrameLike,
    DataFrameStreamReaderLike,
    SparkSessionLike,
    StreamingDataFrameLike,
)
from databricks_metadata_etl.metadata.errors import (
    SourceConfigurationError,
    UnsupportedSourceTypeError,
)
from databricks_metadata_etl.metadata.models import PipelineDefinition, SourceType

logger = logging.getLogger(__name__)

_UNRESOLVED_PATH_MARKERS = ("<", ">", "${", "{{")
_SPARK_TYPES = {
    "string": "STRING",
    "integer": "INT",
    "long": "BIGINT",
    "double": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
}


def declared_columns(definition: PipelineDefinition) -> tuple[tuple[str, str], ...]:
    """Return ``(name, Spark SQL type)`` for metadata-declared source columns."""
    source = cast(Mapping[str, object], definition.document["source"])
    raw = source.get("columns") or ()
    result: list[tuple[str, str]] = []
    for column in cast(tuple[Mapping[str, object], ...], raw):
        data_type = str(column["type"])
        result.append(
            (str(column["name"]), _SPARK_TYPES.get(data_type, data_type.upper()))
        )
    return tuple(result)


class SourceConnector(Protocol):
    """Read one supported source into a Spark DataFrame."""

    def read(
        self,
        spark: SparkSessionLike,
        definition: PipelineDefinition,
    ) -> DataFrameLike: ...


class CsvPathResolver(Protocol):
    """Resolve a non-secret connection reference to an environment path."""

    def __call__(self, connection_ref: str) -> str: ...


class CsvSourceConnector:
    """Read a CSV source using format options declared in pipeline metadata."""

    def __init__(self, path_resolver: CsvPathResolver | None = None) -> None:
        self._path_resolver = path_resolver

    def read(
        self,
        spark: SparkSessionLike,
        definition: PipelineDefinition,
    ) -> DataFrameLike:
        source = cast(Mapping[str, object], definition.document["source"])
        connection_ref = cast(str, source["connection_ref"])
        path = (
            self._path_resolver(connection_ref)
            if self._path_resolver is not None
            else source.get("path")
        )
        if not isinstance(path, str) or not path.strip():
            raise SourceConfigurationError("CSV source requires a configured path")
        if any(marker in path for marker in _UNRESOLVED_PATH_MARKERS):
            raise SourceConfigurationError(
                "CSV source path contains an unresolved environment placeholder"
            )

        options = cast(Mapping[str, str | int | float | bool], source["format_options"])
        logger.info(
            "Reading CSV source for pipeline %s",
            definition.pipeline_id,
        )
        return spark.read.options(**dict(options)).csv(path)


class AutoLoaderSourceConnector:
    """Create a strict-schema Auto Loader stream from file-based metadata."""

    def __init__(self, path_resolver: CsvPathResolver | None = None) -> None:
        self._path_resolver = path_resolver

    def read(
        self,
        spark: SparkSessionLike,
        definition: PipelineDefinition,
        schema_location: str,
    ) -> StreamingDataFrameLike:
        """Return an Auto Loader stream without starting it."""
        source = cast(Mapping[str, object], definition.document["source"])
        connection_ref = cast(str, source["connection_ref"])
        path = (
            self._path_resolver(connection_ref)
            if self._path_resolver is not None
            else source.get("path")
        )
        if not isinstance(path, str) or not path.strip():
            raise SourceConfigurationError(
                "Auto Loader source requires a configured landing path"
            )
        if any(marker in path for marker in _UNRESOLVED_PATH_MARKERS):
            raise SourceConfigurationError(
                "Auto Loader source path contains an unresolved environment placeholder"
            )

        options = cast(Mapping[str, str | int | float | bool], source["format_options"])
        reader: DataFrameStreamReaderLike = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", definition.source_type)
            .option("cloudFiles.schemaLocation", schema_location)
            .option("cloudFiles.schemaEvolutionMode", "failOnNewColumns")
            .options(**dict(options))
        )
        hints = declared_columns(definition)
        if hints:
            # Hints are name-based; mismatching values land in _rescued_data,
            # which the Auto Loader processor rejects.
            reader = reader.option(
                "cloudFiles.schemaHints",
                ", ".join(f"`{name}` {data_type}" for name, data_type in hints),
            )
        logger.info(
            "Created Auto Loader source for pipeline %s",
            definition.pipeline_id,
        )
        return reader.load(path)


class SourceConnectorFactory:
    """Create connectors from an explicit allowlist."""

    def __init__(
        self,
        connectors: Mapping[SourceType, SourceConnector] | None = None,
    ) -> None:
        self._connectors: dict[SourceType, SourceConnector] = dict(
            {"csv": CsvSourceConnector()} if connectors is None else connectors
        )

    def create(self, source_type: SourceType) -> SourceConnector:
        """Return the registered connector or fail with a typed error."""
        try:
            return self._connectors[source_type]
        except KeyError as exc:
            raise UnsupportedSourceTypeError(
                f"no source connector is registered for type {source_type!r}"
            ) from exc
