"""Loading, validating, and representing pipeline metadata."""

from databricks_metadata_etl.metadata.errors import (
    BronzeProcessingError,
    DataQualityError,
    DeltaRuntimeUnavailableError,
    DuplicateMergeKeyError,
    GoldProcessingError,
    MetadataError,
    MetadataFileError,
    MetadataSchemaError,
    MetadataValidationError,
    NullMergeKeyError,
    PipelineDisabledError,
    QualityConfigurationError,
    SchemaContractError,
    SilverProcessingError,
    SourceConfigurationError,
    UnsupportedLoadConfigurationError,
    UnsupportedSourceTypeError,
    ValidationIssue,
)
from databricks_metadata_etl.metadata.manager import MetadataManager
from databricks_metadata_etl.metadata.models import PipelineDefinition
from databricks_metadata_etl.metadata.validator import MetadataValidator

__all__ = [
    "BronzeProcessingError",
    "DataQualityError",
    "DeltaRuntimeUnavailableError",
    "DuplicateMergeKeyError",
    "GoldProcessingError",
    "MetadataError",
    "MetadataFileError",
    "MetadataManager",
    "MetadataSchemaError",
    "MetadataValidationError",
    "MetadataValidator",
    "NullMergeKeyError",
    "PipelineDisabledError",
    "PipelineDefinition",
    "QualityConfigurationError",
    "SchemaContractError",
    "SilverProcessingError",
    "SourceConfigurationError",
    "UnsupportedLoadConfigurationError",
    "UnsupportedSourceTypeError",
    "ValidationIssue",
]
