"""High-level file-backed metadata manager."""

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import cast

from databricks_metadata_etl.metadata.errors import (
    MetadataFileError,
    MetadataValidationError,
)
from databricks_metadata_etl.metadata.loader import MetadataLoader
from databricks_metadata_etl.metadata.models import (
    IngestionMode,
    LoadMode,
    MedallionLayer,
    PipelineDefinition,
    SourceType,
    WriteMode,
    freeze_json,
)
from databricks_metadata_etl.metadata.validator import MetadataValidator

logger = logging.getLogger(__name__)
_SUPPORTED_SUFFIXES = {".json", ".yaml", ".yml"}


class MetadataManager:
    """Load, validate, and order local pipeline definition files."""

    def __init__(
        self,
        schema_path: Path,
        *,
        allowed_catalogs: set[str] | None = None,
        allowed_code_refs: set[str] | None = None,
    ) -> None:
        self._loader = MetadataLoader()
        self._validator = MetadataValidator(
            schema_path,
            allowed_catalogs=allowed_catalogs,
            allowed_code_refs=allowed_code_refs or set(),
        )

    def load_file(self, path: Path) -> PipelineDefinition:
        """Load and validate one definition; collection dependencies are not resolved."""
        document = self._loader.load_file(path)
        try:
            return self.load_document(document)
        except MetadataValidationError:
            logger.error("Pipeline metadata validation failed for %s", path)
            raise

    def load_document(self, document: Mapping[str, object]) -> PipelineDefinition:
        """Validate one in-memory definition; collection dependencies are not resolved."""
        issues = self._validator.validate_document(document)
        if issues:
            raise MetadataValidationError(issues)
        definition = self._to_definition(document)
        logger.info(
            "Loaded pipeline metadata %s version %s",
            definition.pipeline_id,
            definition.definition_version,
        )
        return definition

    def load_directory(self, directory: Path) -> tuple[PipelineDefinition, ...]:
        """Load direct child definition files and validate their dependency graph."""
        if directory.is_symlink():
            raise MetadataFileError(
                directory, "symbolic-link metadata directories are not supported"
            )
        if not directory.is_dir():
            raise MetadataFileError(directory, "metadata directory does not exist")

        candidate_paths = tuple(directory.iterdir())
        symlink = next(
            (
                path
                for path in candidate_paths
                if path.suffix.casefold() in _SUPPORTED_SUFFIXES and path.is_symlink()
            ),
            None,
        )
        if symlink is not None:
            raise MetadataFileError(symlink, "symbolic links are not supported")

        paths = tuple(
            sorted(
                (
                    path for path in candidate_paths
                    if path.is_file() and path.suffix.casefold() in _SUPPORTED_SUFFIXES
                ),
                key=lambda path: path.name.casefold(),
            )
        )
        if not paths:
            raise MetadataFileError(
                directory, "no .json, .yaml, or .yml pipeline definitions found"
            )

        documents = tuple(self._loader.load_file(path) for path in paths)
        issues = self._validator.validate_collection(documents)
        if issues:
            logger.error(
                "Pipeline metadata collection validation failed for %s (%d issues)",
                directory,
                len(issues),
            )
            raise MetadataValidationError(issues)

        ordered = self._validator.order_by_dependencies(documents)
        logger.info("Loaded %d pipeline definitions from %s", len(ordered), directory)
        return tuple(self._to_definition(document) for document in ordered)

    @staticmethod
    def _to_definition(document: Mapping[str, object]) -> PipelineDefinition:
        pipeline = cast(Mapping[str, object], document["pipeline"])
        source = cast(Mapping[str, object], document["source"])
        target = cast(Mapping[str, object], document["target"])
        load = cast(Mapping[str, object], document["load"])
        watermark = cast(Mapping[str, object] | None, load.get("watermark"))

        return PipelineDefinition(
            pipeline_id=cast(str, pipeline["id"]),
            definition_version=cast(str, pipeline["definition_version"]),
            name=cast(str, pipeline["name"]),
            enabled=cast(bool, pipeline["enabled"]),
            dependencies=tuple(cast(list[str], pipeline["dependencies"])),
            source_id=cast(str, source["id"]),
            source_type=cast(SourceType, source["type"]),
            target_catalog=cast(str, target["catalog"]),
            target_schema=cast(str, target["target_schema"]),
            target_table=cast(str, target["table"]),
            target_layer=cast(MedallionLayer, target["layer"]),
            write_mode=cast(WriteMode, target["write_mode"]),
            load_mode=cast(LoadMode, load["mode"]),
            primary_key=tuple(cast(list[str], load["primary_key"])),
            watermark_column=(
                cast(str, watermark["column"]) if watermark is not None else None
            ),
            document=cast(Mapping[str, object], freeze_json(document)),
            batch_sequence_column=cast(str | None, load.get("batch_sequence_column")),
            ingestion_mode=cast(IngestionMode, load.get("ingestion", "batch")),
        )
