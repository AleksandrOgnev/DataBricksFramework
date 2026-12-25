# Phase 2: Metadata model and control-plane design

## Status and scope

This phase defines the versioned pipeline contract and the logical Delta
control-plane tables. It does not create Unity Catalog objects, publish
metadata, connect to a workspace, or execute pipelines. The sample catalog,
schema, and path are placeholders, not deployable environment settings.

The canonical pipeline contract is
[pipeline-definition.schema.json](../config/metadata/schemas/pipeline-definition.schema.json).
The corresponding example is
[customers-bronze.json](../config/metadata/examples/customers-bronze.json).
The table DDL template is
[control-tables.sql](../resources/sql/control-tables.sql).

## 1. Design decisions

### Git as authoring source; Delta as runtime registry

- YAML/JSON definitions in Git are the authoring source of truth and receive
  normal review, history, and CI validation.
- A controlled publication step copies a validated, immutable definition
  snapshot to `pipeline_definitions`. The snapshot retains its canonical JSON,
  schema version, SHA-256 content hash, and source revision.
- `pipeline_assignments` selects the version enabled in each environment.
  Promotion changes the assignment, not the contents of a published snapshot.
- Runtime state and execution history are separate tables and are never
  encoded into the declarative definition.

This separates reviewed intent from mutable run state. The trade-off is an
additional publication step and a Delta control-plane dependency at runtime.
For a minimal local development loop, the same schema can be validated directly
from the checked-in JSON without publishing it.

### One document per pipeline; operation-specific semantics are registered

A pipeline definition groups its source, target, load behavior, transformations,
quality rules, and operational policy into one versioned document. JSON Schema
validates structure and basic constraints. Framework registries in Phase 3 must
validate source/target compatibility, field references, dependency existence
and cycles, and cross-field policies before publication and again before
execution. Each transformation executor must validate its operation-specific
parameters before applying them; those parameter contracts are introduced with
the corresponding transformation phases.

The metadata may name a registered operation or code reference but must not
contain executable Python, arbitrary SQL text, credentials, or unreviewed
expressions. Examples of transformation parameters are intentionally not
invented before the operation contracts are implemented. Transformation
array order is execution order.

### Runtime target names are explicit

Target catalog/schema/table are part of the definition so the target can be
reviewed and validated. Promotion policy must decide whether the same logical
target resolves differently by environment. Prefer a validated environment
mapping at publication time rather than arbitrary string interpolation in
runtime SQL.

File sources follow the same rule. With `connection_ref: landing`,
`source.path` is relative to the environment's `landing_root`, so one
definition works in every environment. Other references are mapped in the
environment's `connections`. See
[orchestration.md](./orchestration.md#environments).

### Incremental progress is source-scoped

State is keyed logically by environment, pipeline, and source. A serialized
state document can hold a timestamp watermark, source offset, or CDC token
without forcing incompatible source types into one SQL column. The framework
must validate that state against the load contract and source connector.

Only one active writer may update a given logical state key at a time. Enforce
this through job concurrency/ownership policy and publication validation;
Delta ACID transactions do not enforce primary-key uniqueness. Persist output
idempotently, then advance progress after all required writes and quality gates
succeed. Delta transactions across multiple tables are not assumed atomic.

## 2. Definition contract

| Section | Purpose | Important constraints |
|---|---|---|
| `metadata_schema_version` | Version of the definition shape. | Required; migrations must be explicit. |
| `pipeline` | Stable identity, semantic version, owner, enablement, and dependency IDs. | IDs are stable lowercase identifiers; dependencies are unique and acyclic. |
| `source` | Connector type, non-secret connection reference, object/path, and format options. | Secret values are prohibited. The connection reference resolves through approved identity/secret management. |
| `target` | Unity Catalog location, Delta format, layer, write mode, schema evolution, layout, and Gold refresh/history strategy. | Target identifiers and permissions are validated before execution. Merge requires keys; `window_replace` requires overwrite; `materialized_view` requires managed mode, strict schema evolution, and an operational-only output contract. SCD2 changed-key scope requires an existing bootstrapped target and `delete_policy: ignore`. |
| `load` | Full, incremental, or CDC semantics, keys, watermark, source CDC contract, and per-pipeline change-detection strategy. | Incremental requires a typed watermark or explicit `change_detection`; CDF requires a Delta source and delete policy. Full load must not silently append on every retry. Silver strategies: `delta_cdf`, `watermark`, `batch_sequence`, `hash`, and `full_snapshot`. Snapshot strategies that reconcile deletes require an explicit `delete_policy`. See [silver-transformations.md](./silver-transformations.md). |
| `transformations` | Ordered, typed operations assigned to Silver or Gold. | Operation-specific parameters and source/target field references are checked against the operation registry. Gold `sql_model` operations reference an allowlisted reviewed SQL file rather than embedding SQL in metadata. See [gold-transformations.md](./gold-transformations.md). |
| `quality_rules` | Typed checks, columns, severity, action, threshold, and rule-specific parameters. | Threshold is a fraction in `[0, 1]`; supported rule/action combinations are checked by the framework. Referential checks reference a governed Gold SQL-model input alias and referenced column, never inline SQL or an arbitrary physical table. |
| `operational` | Bounded retries and run timeout. | Retry count is bounded in the schema; effective timeout and retry authority must not conflict with Lakeflow Jobs settings. |

### Cross-field validation required beyond JSON Schema

The schema deliberately does not pretend to validate runtime semantics. The
Phase 3 metadata validator should reject at least:

- unknown or duplicate pipeline/source/operation/rule IDs and missing
  dependency references;
- dependency cycles;
- incompatible source type, path/object, and connector options;
- incremental mode without a usable watermark, or CDC without a supported
  source contract, keys, and delete/sequence semantics where required;
- a change-detection strategy incompatible with the source type or load mode;
- merge without a non-empty primary key, or duplicate target key definitions;
- overwrite without an explicitly approved replacement scope and safe
  idempotency policy;
- a managed target without `refresh.strategy: materialized_view`, or a
  materialized view with merge/SCD2 roles, layout settings, or quarantine;
- missing transformation columns and invalid stage ordering;
- incompatible quality rule parameters, severity/action combinations, or
  missing referential-integrity dependencies;
- secrets or credential-like values in any metadata field;
- target identifiers outside an approved catalog/schema allowlist.

## 3. Control-plane tables

The DDL template defines six Delta tables. Replace the Unity Catalog
`<catalog>.<schema>` identifier before execution; it intentionally does not
assume a catalog or schema exists.

| Table | Logical key (not enforced by Delta) | Writer and use |
|---|---|---|
| `pipeline_definitions` | `(pipeline_id, definition_version)` | Publisher inserts immutable validated snapshots. Duplicate keys or hash mismatches block publication. |
| `pipeline_assignments` | `(environment_name, pipeline_id)` | Deployment identity updates the selected version and enablement. Serialize publication writes; runtime readers are read-only. |
| `pipeline_runs` | `run_id` | Runner inserts/updates the lifecycle record and final counts/status. |
| `pipeline_stage_runs` | `stage_run_id` | Runner records each stage attempt, timing, counts, and sanitized error summary. |
| `pipeline_state` | `(environment_name, pipeline_id, source_id)` | Incremental state manager reads and advances source progress after successful data commits. One active writer per key. |
| `pipeline_quality_results` | `quality_result_id` | Quality engine merges one result per evaluated rule, keyed deterministically by run, pipeline, stage, and rule. See [data-quality.md](./data-quality.md). |

Primary/unique keys are documented logical invariants only. Databricks primary,
foreign-key, and unique constraints are informational rather than enforced;
all duplicate prevention and referential validation must happen in the
publisher/runner, with serialized writes where needed. Start without
partitioning or clustering these small control tables; add layout optimization
only when measured workload justifies it.

### State and idempotency boundary

Delta provides transactional writes per table, not a presumed atomic commit
across Bronze/Silver/Gold, run history, quality results, and state. If a data
write succeeds but a later state update fails, replay the prior boundary using
an idempotent write/merge strategy. Do not mark the run successful or advance
the watermark until all required stages and quality gates succeed. The precise
replay and partial-stage policy is part of implementing the Phase 3/4 runner.

For the first Phase 4 CSV full-load example, `merge` plus the declared primary
key makes repeated input upserts idempotent for those keys. This policy updates
matching rows and inserts new ones; it deliberately does **not** delete target
rows absent from a later full source read. Source and target keys must be
non-null and unique. A true snapshot replacement requires a separately approved
replacement scope; it is not inferred from `load.mode: full`.

### Retention, privacy, and access

- Keep definition snapshots for the approved audit/rollback period.
- Set explicit retention for run/stage/quality history and state separately;
  do not rely on Delta table cleanup behavior as the retention policy.
- Store sanitized error messages and counts, not source records or secrets.
- Grant publication and state mutation only to designated identities. Separate
  metadata readers, publishers, runners, and operators where practical.
- Agree on access controls, sensitive-data classification, audit retention, and
  quarantine storage before production use.

## 4. Local project layout

```text
config/
  metadata/
    schemas/
      pipeline-definition.schema.json
    examples/
      customers-bronze.json
resources/
  sql/
    control-tables.sql
docs/
  architecture.md
  metadata-model.md
```

The Phase 3 Python metadata loader, validator, dependency checks, and focused
pytest coverage are described in the
[metadata manager documentation](./metadata-manager.md). Runtime publication
to the Delta control tables remains a later integration because this workspace
has no configured Databricks environment.

## 5. Validation and unresolved deployment choices

The JSON Schema and example are local, portable artifacts. The SQL DDL has not
been run because this workspace has no configured Databricks connection and
the placeholder Unity Catalog namespace must be selected by the platform owner.
Before deployment, confirm the catalog/schema, permissions and identities,
retention periods, metadata publisher, CI/CD promotion authority, and
environment-specific target mapping.

## References

- [Databricks constraints](https://docs.databricks.com/aws/en/tables/constraints):
  Delta enforced constraints are available, while primary/foreign-key
  constraints are informational and not enforced.
- [CREATE TABLE](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using):
  Databricks SQL table creation syntax.
- [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/):
  governance, access control, lineage, and audit capabilities.
