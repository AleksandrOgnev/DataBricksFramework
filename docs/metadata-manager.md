# Phase 3: Metadata manager and validator

## What is implemented

The local Python package in
[databricks_metadata_etl/metadata](../databricks_metadata_etl/metadata)
implements:

- strict JSON/YAML file loading, rejecting duplicate keys, unsafe YAML
  constructors, non-JSON values, and unsupported extensions;
- Draft 2020-12 schema validation using the Phase 2 contract;
- cross-field checks for source locations, merge keys, safe target identifiers,
  optional catalog allowlists, medallion-layer consistency, sensitive parameter
  names, and registered-transform references;
- collection validation for duplicate pipeline IDs, unresolved dependencies,
  and dependency cycles;
- deterministic dependency-first ordering and typed, recursively read-only
  `PipelineDefinition` objects with immutable metadata and a `to_dict()` copy
  for serialization;
- explicit, sanitized validation issues and standard-library logging.

The manager is intentionally file-backed in this phase. It does not publish to
or read from the Phase 2 Delta control tables because no Databricks workspace or
Unity Catalog namespace is configured.

## Public interfaces

| Interface | Responsibility |
|---|---|
| `MetadataLoader.load_file(path)` | Parse one UTF-8 JSON/YAML object safely; raise `MetadataFileError` on read/parse errors. |
| `MetadataValidator.validate_document(document)` | Return schema and semantic `ValidationIssue` values. |
| `MetadataValidator.validate_collection(documents)` | Also verify unique IDs, dependency references, and cycles. |
| `MetadataValidator.order_by_dependencies(documents)` | Return valid definitions in deterministic dependency-first order. |
| `MetadataManager.load_file(path)` | Load and validate one file; dependency references require collection context. |
| `MetadataManager.load_document(document)` | Validate an in-memory definition and return an immutable typed definition. |
| `MetadataManager.load_directory(path)` | Load supported files directly within a directory, validate them together, and return typed definitions in dependency order. |

`load_directory` scans direct child files only; use a dedicated pipeline
metadata directory so schemas and examples are not interpreted as definitions.
An empty or missing directory is an error. Dependency references are resolved
only when the full collection is loaded.

### Example

```python
from pathlib import Path

from databricks_metadata_etl.metadata import MetadataManager

manager = MetadataManager(
    schema_path=Path("config/metadata/schemas/pipeline-definition.schema.json"),
    allowed_catalogs={"example_catalog"},
)
definitions = manager.load_directory(Path("config/metadata/examples"))
for definition in definitions:
    print(definition.pipeline_id, definition.definition_version)
```

In PowerShell, install the declared development dependencies and run the
focused suite:

```powershell
python -m pip install -e ".[dev]"
python -m pytest
```

The repository package requires Python 3.12. Dependency versions are
declared in [pyproject.toml](../pyproject.toml).

## Validation and safety decisions

- Validation errors report JSON Pointer paths and safe messages, not
  configuration values. Loader errors do not include file contents.
- Target catalog/schema/table identifiers must be simple SQL identifiers.
  Supply a catalog allowlist when an environment has a defined target policy.
- Secret-like mapping keys are rejected throughout the document; metadata
  stores only connection references, never credential values.
- A `registered_transform` must provide a code reference explicitly included
  in the manager's allowlist. It is not imported or executed by this package.
- The manager validates transformation operation names and parameter object
  shape, but operation-specific parameter contracts belong to the relevant
  transformation phase and executor.
- A definition writes to one medallion layer. Build cross-layer processing as
  separate definitions joined by dependency references.
- `overwrite` is intentionally rejected until the contract provides a
  replacement-scope and approval policy. Use append or merge only where their
  semantics are correct; merge requires a primary key.
- Delta control-table publication and run-state writes remain out of scope until
  the corresponding phases and environment decisions.

## Project layout

```text
databricks_metadata_etl/
  metadata/
    errors.py
    loader.py
    manager.py
    models.py
    validator.py
config/metadata/
  schemas/
  examples/
tests/
  test_metadata_manager.py
```

## Verification boundary

Unit tests exercise parsing, schema/semantic validation, graph handling,
ordering, and safe errors without Spark or a live Databricks workspace.
Registered transformation execution, Delta publication, and workspace-specific
permissions are not implemented or validated here.
