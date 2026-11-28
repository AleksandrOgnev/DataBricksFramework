"""Explicit errors raised while loading and validating metadata."""

from dataclasses import dataclass
from pathlib import Path


class MetadataError(Exception):
    """Base class for metadata loading and validation failures."""


class MetadataFileError(MetadataError):
    """A metadata file could not be read or parsed."""

    def __init__(self, path: Path, message: str) -> None:
        self.path = path
        super().__init__(f"{path}: {message}")


class MetadataSchemaError(MetadataError):
    """The JSON Schema contract is invalid or cannot be loaded."""


@dataclass(frozen=True)
class ValidationIssue:
    """A safe, actionable metadata validation issue."""

    path: str
    code: str
    message: str


class MetadataValidationError(MetadataError):
    """One or more pipeline definitions failed validation."""

    def __init__(self, issues: tuple[ValidationIssue, ...]) -> None:
        self.issues = issues
        details = "; ".join(
            f"{issue.path}: {issue.message} [{issue.code}]" for issue in issues
        )
        super().__init__(details)


class SourceConfigurationError(MetadataError):
    """A source or target setting is missing, unresolved, or unsafe."""


class UnsupportedSourceTypeError(MetadataError):
    """No connector is registered for the configured source type."""


class UnsupportedLoadConfigurationError(MetadataError):
    """A pipeline load configuration is not supported by the selected processor."""


class PipelineDisabledError(MetadataError):
    """Execution was requested for an inactive pipeline."""


class BronzeProcessingError(MetadataError):
    """Bronze processing could not safely validate or write the source data."""


class SilverProcessingError(MetadataError):
    """Silver metadata or data could not be safely transformed."""


class GoldProcessingError(MetadataError):
    """Gold SQL metadata or data could not be safely transformed."""


class SchemaContractError(MetadataError):
    """A target schema or SCD contract could not be safely applied."""


class QualityConfigurationError(MetadataError):
    """Quality rule metadata is unsupported or cannot be safely executed."""


class DataQualityError(MetadataError):
    """One or more quality rules failed; the target was not written."""

    def __init__(self, failed_rule_ids: tuple[str, ...]) -> None:
        self.failed_rule_ids = failed_rule_ids
        super().__init__("data quality rules failed: " + ", ".join(failed_rule_ids))


class NullMergeKeyError(BronzeProcessingError):
    """A source or existing target row contains a null merge key."""


class DuplicateMergeKeyError(BronzeProcessingError):
    """A source or existing target contains non-unique merge keys."""


class DeltaRuntimeUnavailableError(BronzeProcessingError):
    """The Delta Lake Python API is not available in the active runtime."""
