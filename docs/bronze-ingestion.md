# Phase 4: CSV ingestion and Bronze processing

## Status

Implemented: metadata-selected CSV reading, Bronze provenance columns, and
Delta create-or-merge behavior for full loads and caller-selected incremental
batches. Quality gates can run before ordered-batch and Auto Loader writes.
Incremental progress for caller-selected batches is stored in a dedicated
control table; the caller still supplies the ordered batch ID and sequence.

### Non-production workspace validation status

The `DB_DEV` profile can access the managed Volume
`alekscatalog.aleksschema.alexvolume`. Synthetic CSV fixtures were uploaded
there. The SQL warehouse successfully read an earlier temporary fixture, but
that did not exercise the Python processor.

On 2026-11-22, a Serverless Databricks Connect session using `DB_DEV` ran
the Bronze integration test successfully against a new, dedicated test table.
It verified the initial load, incremental insert and update, unchanged rows,
replay, and duplicate-key rejection. The test table was retained for
inspection. This was a Connect session, not a Lakeflow Job run.

A separate Bundle-managed development Job has also run successfully on
Serverless: initial ingestion, an incremental merge, and a replay were checked
against the retained test table. Those runs appear in Lakeflow Jobs history.
The ordered-batch implementation was subsequently verified with an initial
batch, an incremental batch, a rejected sequence gap, a skipped completed
retry, and recovery after a simulated post-write completion failure.

## Development Job

The separate [Bronze Bundle](../bronze_bundle/databricks.yml) defines one
unscheduled `bronze_ingestion` Job for development, with a Python task
in [bronze_job.py](../jobs/bronze_job.py). The task loads a validated metadata
template, applies the deployment's target catalog, schema, and table, validates
the resolved definition again, and processes one caller-selected CSV path.
The Lakeflow Job run ID is used as the Bronze provenance run ID. The default
template is [customers-bronze-incremental.json](../config/metadata/examples/customers-bronze-incremental.json);
choose another approved definition at deployment with the
`bronze_definition_path` Bundle variable, a path relative to the repository
root.

Use this Job only when a caller selects each file. Tables that load landed
files automatically belong in a [load group](./orchestration.md#add-a-table),
which needs no Bundle variables.

Set `bronze_target_catalog`, `bronze_target_schema`,
`bronze_target_table`, and `bronze_state_table` as Bundle variables when
validating, deploying, and running. The state table is created in the target
schema and must be different from the Bronze target. Supply the `source_path`,
`batch_id`, and `batch_sequence` Job parameters for each run. Batch IDs must
be non-sensitive identifiers. Paths and Job parameters must not contain
credentials. The target and state table are fixed at deployment; changing
them requires an explicitly reviewed Bundle deployment. Use dedicated test
tables and a least-privilege development identity.

For example, after configuring an authorized development profile and replacing
the placeholders with approved values:

```powershell
$bundleVars = @(
  '--var', 'bronze_target_catalog=<dev-catalog>',
  '--var', 'bronze_target_schema=<dev-schema>',
  '--var', 'bronze_target_table=<dedicated-test-table>',
  '--var', 'bronze_state_table=<dedicated-state-table>'
)
Set-Location bronze_bundle
databricks bundle validate --strict --profile DB_DEV @bundleVars
databricks bundle deploy --profile DB_DEV @bundleVars
databricks bundle run --profile DB_DEV @bundleVars --params 'source_path=<approved-initial-csv-path>,batch_id=batch-1,batch_sequence=1' bronze_ingestion
databricks bundle run --profile DB_DEV @bundleVars --params 'source_path=<approved-next-csv-path>,batch_id=batch-2,batch_sequence=2' bronze_ingestion
```

A copy deployed earlier from the root Bundle is deleted by the next root
deployment. Its target and state tables stay, so the Job here continues the
same stream when given the same tables.

The Job limits itself to one concurrent run, but does not prevent other Jobs
or writers from accessing the same table. Coordinate all writers externally.
This development Job does not publish metadata, schedule batches, select or
persist watermarks, execute quality rules or dependencies, or create a
Lakeflow pipeline. Definitions containing quality rules, transformations, or
dependencies are rejected by the ordered-batch Job. A caller must supply
batches in the correct order.

### Ordered-batch progress and recovery

The Job accepts immutable CSV batches with contiguous positive sequence numbers
starting at 1. Before writing, it records a `pending` reservation keyed by
pipeline, source, and target. After the Bronze write succeeds, it records
`completed`. Progress is stored in the dedicated Delta table, not in the
proposed `pipeline_state` table. The table contains batch IDs, sequence
numbers, run IDs, and hashes of the resolved definition and source path;
it does not contain the source path or source records.

An exact retry of the latest completed batch is skipped. A pending batch must
be retried with the same sequence, batch ID, path, and resolved definition
before any later batch. Older sequences, gaps, reused IDs, an existing target
at the start of a new stream, and a missing target after completion fail
closed. If a data write succeeds but recording completion fails, retrying the
pending batch repeats the idempotent merge. Keep the batch file immutable:
the path hash does **not** check file contents. A wrong or unavailable path
can leave a reservation pending; resolving that condition requires an
authorized operator and an explicit recovery procedure.

The caller assigns sequence numbers; the framework cannot detect batches
that are missing or incorrectly labeled by the caller. The definition hash
does not pin framework code or the Databricks runtime: keep those compatible
and unchanged when recovering a pending batch.

There is no atomic transaction across the Bronze and progress tables, no
cross-Job lock, and no enforcement of single-writer access by Delta key
constraints. Restrict writes to both tables and serialize all writers. This
initial implementation reads stream history on each run and is not yet
optimized for large batch counts. Do not delete or reset progress separately
from the target.

## Execution path

```text
PipelineDefinition
    -> SourceConnectorFactory
    -> CsvSourceConnector (metadata path and format options)
    -> BronzeProcessor (checks run mode, keys, reserved columns, provenance)
    -> DeltaBronzeSink
         -> new table: Delta saveAsTable with error-on-existing mode
         -> existing table: DeltaTable MERGE by declared primary key
```

### Public components

| Component | Responsibility |
|---|---|
| `CsvSourceConnector` | Read CSV through the provided Spark session using the validated metadata options. Reject unresolved path placeholders without logging the path. |
| `SourceConnectorFactory` | Resolve source types from an explicit connector registry; only CSV is registered in this phase. |
| `BronzeProcessor` | Accept enabled CSV full or incremental Bronze merge-by-key definitions, validate keys and framework columns, add provenance, and call the sink. |
| `DeltaBronzeSink` | Create the target once without overwrite, or use Delta `MERGE` for matched updates and new inserts. Validate non-null, unique keys on both source and an existing target. |
| `BronzeResult` | Return the pipeline/source IDs, fully qualified table name, and whether the table was created or merged. |

### Run example

```python
from pathlib import Path
from uuid import uuid4

from databricks_metadata_etl.framework.bronze import BronzeProcessor
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine
from databricks_metadata_etl.metadata import MetadataManager

metadata = MetadataManager(
    Path("config/metadata/schemas/pipeline-definition.schema.json"),
    allowed_catalogs={"<approved-nonprod-catalog>"},
)
definition = metadata.load_file(
    Path("config/metadata/examples/customers-bronze.json")
)

# The example declares a quality rule, so a QualityEngine is required.
quality = QualityEngine(
    DeltaQualityResultSink("<approved-nonprod-catalog>.<schema>.pipeline_quality_results")
)

# In a Databricks notebook/job, pass the provided SparkSession as `spark`.
result = BronzeProcessor(quality=quality).process(spark, definition, str(uuid4()))
print(result.action, result.target_table)
```

`BronzeProcessor` evaluates the definition's quality rules immediately before
the Delta write and fails closed if rules are declared but no engine is
configured. See [data-quality.md](./data-quality.md).

Replace the catalog and schema with confirmed non-production values before
running against a workspace. Resolve `connection_ref` through an injected
`CsvSourceConnector` path resolver to the approved Volume path; do not commit
workspace-specific locations into shared metadata. The sample input is
[customers.csv](../tests/fixtures/customers.csv); stage it to an approved
Unity Catalog Volume for workspace execution. Do not put credentials in the
path or metadata.

## Auto Loader file ingestion

Auto Loader pipelines run as tasks of a generated load-group job; see
[orchestration.md](./orchestration.md). An example definition is
[customers-bronze-autoloader.json](../config/metadata/examples/customers-bronze-autoloader.json).
The task discovers CSV, JSON, or Parquet files with an
`availableNow` query, adds file and run provenance, and merges each non-empty
micro-batch by the declared primary key. It is separate from caller-selected
CSV batch ingestion and must use a dedicated target.

Auto Loader definitions require `load.ingestion: "autoloader"`, incremental
mode, a non-empty primary key, a watermark, `merge` write mode, strict schema
evolution, and no transformations. `warn` and `fail` quality rules are
supported; quarantine is rejected because one available-now query may contain
multiple micro-batches and cannot safely replace the complete run's
quarantine set one batch at a time. The framework rejects NULL watermarks and
duplicate keys within a micro-batch. For matching
keys, a row is updated only when its data differs and its watermark is greater
than or equal to the existing Bronze watermark. Framework provenance, including
the source file name and modification time, is not compared, so an unchanged
row re-delivered in a new file keeps its original provenance. Older arrivals therefore do
not regress the current state. Equal-watermark changed rows are allowed and
must be governed by the source's event-order contract.

### Declared column types

Without declarations, Auto Loader reads every CSV and JSON column as a
string. The watermark comparison is then a string comparison (`"10" < "9"`),
and downstream contracts that expect numbers fail. Declare types in
`source.columns`:

```json
"columns": [
  {"name": "customer_id", "type": "string"},
  {"name": "updated_at", "type": "integer"}
]
```

- **Allowed types:** `string`, `integer`, `long`, `double`, `boolean`,
  `date`, `timestamp`, or `decimal(p,s)`. Undeclared columns stay strings.
- **Matched by name:** the declarations become Auto Loader `cloudFiles.schemaHints`,
  which match columns by name, not position.
- **Watermark type:** the watermark column's declared type must match
  `load.watermark.type`.
- **Bad values fail the run:** Auto Loader does not fail on a value that
  cannot be parsed, even in `FAILFAST` mode. It sets the field to NULL and
  copies the raw value to `_rescued_data`. The framework therefore fails the
  micro-batch, writing nothing, when any row has rescued data, and reports
  only the row count, since rescued values are source data. Rescued data
  also captures a column whose case differs from the schema.
- **`_rescued_data` is not stored:** the column is no longer written to
  Bronze. An existing Auto Loader target created before this change still
  has the column and fails the strict schema check; reset it together with
  its checkpoint and schema location.
- **Declarations are tied to the schema location:** the declared types are
  checked against the stream's schema on every micro-batch. The inferred
  schema is stored in the schema location, so a declaration changed after
  the first run fails with a "schema location predates the declaration"
  error. Recover by resetting the schema location, checkpoint, and target
  together.

The landing location is `<landing_root>/<source.path>`. The checkpoint and schema
locations are `<storage_root>/<pipeline_id>/checkpoint` and `/schema`. All come
from the [environment file](./orchestration.md#environments). Checkpoint and schema locations must be distinct and durable. A
checkpoint identifies one pipeline/source/target stream: do not reset it
independently of the target, and do not share it between pipelines or
environments. The Job permits one concurrent run, but external writers must
still be serialized.

This first implementation fails on new input columns after schema inference,
does not infer deletes from missing files, and does not execute dependencies,
transformations, or quality rules. It does not provide an atomic transaction
across a Delta merge and the streaming checkpoint. Replay remains safe for
keyed current-state merges because matching source keys are validated and
newer watermark values cannot be replaced by older values. A target reset or
checkpoint reset requires a coordinated, authorized recovery procedure.

On 2026-11-26, the Bundle Job was verified on Serverless `DB_DEV` with
UUID-isolated synthetic CSVs and table names. The initial run wrote two rows;
the incremental run updated one key and inserted another; an older watermark
did not overwrite the current row; and an immediate checkpoint replay reported
zero writes. Final row assertions passed, and the temporary table, landing
directory, checkpoint, and schema locations were removed.

## Full-load policy and consequences

The approved first implementation uses `load.mode: full` and
`target.write_mode: merge`. This means the source is reread and each primary
key is inserted or updated. Rows missing from the source are **not deleted**
from Bronze. If source snapshots define the entire desired target state and
must remove disappeared keys, use an explicitly approved replacement policy
or a separately designed, scoped `WHEN NOT MATCHED BY SOURCE` operation.
Neither destructive path is enabled implicitly.

## Incremental batches

For `load.mode: incremental`, the caller selects each batch. The standalone
`BronzeProcessor` does not track ordering or progress; the development Job's
ordered-batch wrapper provides the limited progress contract above. The caller
remains responsible for batch completeness and late-arriving data.
Metadata still requires a typed watermark, and its column must be present in
the CSV, but the processor does not filter on it, validate its values or type,
apply lookback, or persist watermarks. In particular, using the processor
directly to replay an older batch after a newer one can overwrite newer values:
the caller must prevent this.
This is not automatic watermark-based ingestion.

The merge uses `load.primary_key` and compares source data columns using
null-safe equality. Unchanged rows retain their existing provenance; changed
rows are updated and new keys inserted. Replaying the same batch leaves its
rows and provenance unchanged. Source and target column names must match
exactly for incremental merges. Concurrent writers must be serialized by the
orchestrator. Append remains unsupported by the processor; overwrite remains
disabled by metadata validation.

The processor rejects null or duplicate primary keys in the input and existing
target. This costs Spark actions before each merge and protects Delta merge from
ambiguous matches; it is appropriate for the initial correctness-first
implementation but should be measured before high-volume production use.
`_ingest_pipeline_id`, `_ingest_source_id`, `_ingest_run_id`, and
`_ingest_timestamp` are reserved provenance columns; an input using one is
rejected instead of silently overwritten. Source file paths are not persisted
or logged.

## Tests and verification

`tests/test_bronze_ingestion.py` uses Spark/Delta structural test doubles.
These unit tests are not evidence of successful Databricks execution.

`tests/databricks_bronze_integration.py` is an opt-in live test using
Databricks Connect and `DB_DEV`. Upload the three `customers_incremental_*`
fixtures under a shared unique `bronze_incremental_<32-hex>` prefix with
`_initial.csv`, `_changes.csv`, and `_duplicate.csv` suffixes. Set
`BRONZE_INTEGRATION_PREFIX` to that prefix and `BRONZE_INTEGRATION_TABLE` to
an unused `bronze_integration_<32-hex>` name before running the script from
the project root with a compatible Databricks Connect Python environment.
The test refuses an existing table and retains the newly created test table.
It checks create, update, unchanged, insert, replay, and duplicate rejection.
Execution requires `databricks-connect` token scope, Serverless compute access,
Volume read and test schema table creation permissions. Do not put credentials
in the script or metadata.

For example, from PowerShell with the compatible environment active:

```powershell
$env:PYTHONPATH = (Get-Location).Path
$env:BRONZE_INTEGRATION_PREFIX = "bronze_incremental_<32-hex>"
$env:BRONZE_INTEGRATION_TABLE = "bronze_integration_<different-32-hex>"
python tests\databricks_bronze_integration.py
```

## References

- [Spark CSV reader](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameReader.csv.html)
- [Spark reader options](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameReader.options.html)
- [Delta Lake merge](https://docs.databricks.com/aws/en/delta/merge)
