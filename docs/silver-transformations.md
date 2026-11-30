# Phase 5: Silver transformations and CDF

## Scope

The Silver processor applies metadata-defined transformations in order and
creates or merges a Silver Delta table by primary key. The development Job is
separate from the Bronze Job and is not automatically triggered after Bronze.
Every supported Silver path evaluates declared quality rules before target
mutations and, for stateful strategies, before progress completion. A failed
gate leaves CDF, watermark, and batch-sequence checkpoints uncommitted.
Full-snapshot reconciliation rejects quarantine because diverted rows would
otherwise be interpreted as source deletions.

Each table selects its change strategy in `load.change_detection`, so tables
can use different approaches. The Silver implementation supports
`strategy: delta_cdf`, `strategy: watermark`, `strategy: batch_sequence`,
`strategy: hash`, and `strategy: full_snapshot`. Pipelines without a
change strategy can still use the `load.mode: full` pinned-snapshot path. CDF
requires an incremental load, `delete_policy`, a Delta source, a Silver target,
and `write_mode: merge`. Watermark requires an incremental load, a
`load.watermark` block, a Delta source, a Silver target, `write_mode: merge`,
and no `delete_policy`.
Source paths and format options, target partition configuration, additive
schema evolution, and dependencies are rejected. Quality rules run on the
`load.mode: full` pinned-snapshot path and on every incremental change-detection
strategy, before the target write and before the checkpoint advances (see
[data-quality.md](./data-quality.md)). A failed rule leaves the checkpoint where it
was, so the next run retries the same range. Only strict
schema is supported: for existing tables, column names and data types must
match.

## Transformation contract

Each operation is applied in array order. Names must be simple SQL identifiers,
references must exist at the point they are used, and ambiguous or duplicate
columns are rejected. Parameters must contain exactly the fields listed:

| Operation | Parameters | Behavior |
|---|---|---|
| `select` | `{"columns": ["id", "name"]}` | Select non-empty, unique columns in order. |
| `rename` | `{"source": "name", "target": "customer_name"}` | Rename an existing column without colliding with another column. |
| `cast` | `{"column": "updated_at", "type": "integer"}` | Convert a column, failing if any non-null value cannot be converted. |

Supported cast types are `string`, `integer`, `long`, `double`, `boolean`,
`date`, and `timestamp`. Null input remains null. Conversion semantics follow
Databricks `try_cast`; successful conversions are not a guarantee of
losslessness. Unsupported conversions or invalid data fail before any target
write. Metadata cannot supply SQL expressions or arbitrary Python.

See [customers-silver.json](../config/metadata/examples/customers-silver.json)
for an example that selects `delta_cdf`, propagates deletes, renames `name`,
casts `updated_at` to an integer, and selects columns including Bronze
provenance. Operation contracts are checked by the Silver processor, not by
the general metadata manager alone.

## Snapshot and write semantics

### CDF bootstrap and incremental processing

The source Delta table must have legacy Change Data Feed enabled before the
Silver Job runs. The framework verifies
`delta.enableChangeDataFeed = true` and fails closed otherwise; it does not
alter source-table properties. CDF records changes only after it is enabled.

On the first run, Silver reserves a bootstrap version in its progress table,
reads that exact source snapshot, applies transformations, creates the target,
then commits the source version. Later runs reserve the range from the next
version after the checkpoint through the latest source version. CDF `insert`
and `update_postimage` records are transformed and merged; update preimages
are ignored. The configured `delete_policy` can propagate deletes, ignore
them, or fail before advancing the checkpoint. The example uses `propagate`.

The version-range reservation remains pending until every Silver write
succeeds. A failed run replays the same range; key-based upserts and deletes
are idempotent. If no rows changed, the version checkpoint still advances.
CDF history is retained for a limited time. If the checkpoint falls behind
available change history, Spark fails the CDF read; operators must explicitly
rebootstrap rather than silently fall back to a snapshot. Rebootstrap needs
an authorized, coordinated target/state reset and is not automated. Keep the
source CDF retention longer than the expected outage and backfill delay.

Delta source commits are collapsed to the last change per primary key in the
reserved range, so multiple changes to a key produce its final state. A
snapshot bootstrap handles rows existing when CDF is first enabled; it does
not recreate historical changes before that point.

A CDF bootstrap creates the Silver table without overwriting an existing
table. CDF changes merge matched records and insert new keys; with
`delete_policy: propagate`, deletes remove matching Silver keys. The processor
rejects null or duplicate keys via the shared Delta sink. Bronze provenance
remains source provenance; no separate Silver row-level run provenance is
added.

### Watermark incremental processing

`strategy: watermark` reads rows whose `load.watermark.column` is above the
stored checkpoint. Use it for a source with a strictly increasing column for
new and updated rows; it cannot detect deletes, so use `delta_cdf` when deletes
must propagate.

- The first run, with no progress row, reads and merges a full snapshot pinned
  to the latest source version. If the Silver target exists without a progress
  row, the run fails; rebootstrap must be explicit.
- Each run pins the latest Delta version. A NULL watermark value fails the run,
  because those rows could never be selected incrementally.
- `timestamp` watermarks re-read from `last - lookback_minutes`; late-committed
  rows are merged idempotently. `integer` watermarks re-read from
  `last - lookback_value`, where `lookback_value` is a range of values on the
  integer column, not a row count. With the default of 0 they read strictly
  above the checkpoint. The validator rejects `lookback_minutes` on integer
  watermarks and `lookback_value` on timestamp watermarks. Rows committed more
  than `lookback_value` below the checkpoint are never picked up.
- The checkpoint advances to the larger of the previous value and the highest
  value read. It is written only after the target merge succeeds, so a crash
  causes an idempotent re-read. An empty increment still advances the recorded
  source version without changing the watermark.

### Batch sequence incremental processing

`strategy: batch_sequence` requires an incremental load with a primary key, a
Delta source, a Silver target, `write_mode: merge`, and no `load.watermark`,
`delete_policy`, or dependencies. Quality rules run on the merged upserts before
the write, and the checkpoint advances only after the write succeeds. The Bronze job opts in with
`--write-batch-sequence`, which adds a `BIGINT` sequence column to the Bronze
table. Tables without the flag are unchanged.

The column name defaults to `_ingest_batch_sequence` on both sides. To use a
different name, set `load.batch_sequence_column` in the Bronze definition and
set `load.change_detection.sequence_column` to the same name in the Silver
definition. The two names must match by hand, because Silver does not read the
Bronze definition. A mismatch fails the Silver run with "batch_sequence source
must contain <name>". Other strategies reject `sequence_column`.

- Silver reads rows whose sequence column is above the checkpoint. It keeps the
  highest sequence per primary key and merges through the normal sink. The
  checkpoint is an integer watermark, advanced to the highest sequence read, and
  written only after the merge succeeds.
- A bootstrap with no checkpoint on an existing target fails and requires an
  explicit rebootstrap. A NULL sequence or a missing column fails the run.
- Silver does not detect gaps. Bronze's ordered batch commits enforce order. A
  Bronze MERGE keeps only the latest sequence per key, so the sequences Silver
  sees are not contiguous and a gap check would fail on normal bootstraps.
- Deletes are not propagated.
- The example definition is
  `config/metadata/examples/customers-silver-batch-sequence.json`. The dev
  bundle job `silver_batch_sequence` in `silver_bundle/databricks.yml` runs it
  with per-run `source_table`, `target_table`, and `state_table` parameters.

### Hash snapshot comparison

`strategy: hash` works on any Delta source without a sequence column or CDF. It
requires an incremental load with a primary key, `write_mode: merge`,
`delete_policy` (`propagate`, `ignore`, or `fail`), and no `load.watermark`.
It is available only for Delta sources. Other source types fail validation with
`change_detection_source_mismatch`.

- Each run pins the source version and computes `sha2(to_json(struct(...)))`
  over the transformed non-key columns. Both source and target hashes are
  recomputed at run time, so a stored `_row_hash` is never trusted. The target
  includes `_row_hash` as a column, and a source column with that name fails.
- Rows are classified by key. Missing keys are inserts. Matching keys with
  different hashes are updates. Target keys missing from the source are deletes.
  A key change appears as a delete plus an insert.
- `to_json` keeps NULL and empty string distinct. Changing only a key does not
  trigger an update, because keys are excluded from the hash.
- Hash detection keeps no checkpoint. Each run compares the whole source with
  the target, so there is no state table to maintain.
- The `delete_policy` enum is the same as for CDF: `propagate` deletes target
  rows, `ignore` leaves them, and `fail` stops the run when deletes exist.
- The example definition is `config/metadata/examples/customers-silver-hash.json`.
  The dev bundle job `silver_hash` runs it. `jobs/silver_job.py` still requires
  `--state-table`, but this strategy does not use it.

### Full snapshot reconciliation

`strategy: full_snapshot` is for a complete Delta source snapshot when CDF,
watermark, and source ordering are unavailable. It requires an incremental
load, a primary key, `write_mode: merge`, and an explicit `delete_policy`.

- Each run pins the latest Delta source version and transforms the complete
  snapshot.
- A missing target is created from that snapshot.
- `propagate` performs inserts, changed-row updates, and target-key deletes in
  one Delta MERGE transaction.
- `ignore` performs only keyed upserts, retaining target rows absent from the
  source.
- `fail` checks for absent source keys before writing and fails without
  changing the target when deletes exist.
- Null and duplicate primary keys are rejected by the shared Delta sink. No
  progress table or `_row_hash` column is used.

Unlike `hash`, full-snapshot reconciliation submits the complete transformed
snapshot to the Delta merge writer. Choose `hash` when computing and sending
only the changed subset is important, at the cost of its `_row_hash` target
column. Choose `full_snapshot` for direct snapshot semantics and atomic delete
propagation.

The example definition is
`config/metadata/examples/customers-silver-full-snapshot.json`.

### Shared operational limits

The Job limits its own concurrent runs to one. This does not prevent other
Jobs or external writers from accessing the same source, target, or checkpoint
table. Serialize all writers; an older snapshot must not overwrite a newer
one. Delta constraints do not enforce unique progress keys. Do not delete or
reset progress separately from the target.

## Development deployment

The separate [Silver Bundle](../silver_bundle/databricks.yml) uses the
[Silver Job task](../jobs/silver_job.py) and the existing Python package. It
does not update the Bronze Bundle or its Job. Supply a permitted Bronze source
and an isolated Silver target:

```powershell
Set-Location silver_bundle
$bundleVars = @(
  '--var', 'silver_source_table=<catalog>.<schema>.<bronze-table>',
  '--var', 'silver_target_catalog=<dev-catalog>',
  '--var', 'silver_target_schema=<dev-schema>',
  '--var', 'silver_target_table=<dedicated-silver-table>',
  '--var', 'silver_state_table=<dedicated-change-detection-state-table>',
  '--var', 'silver_definition_path=config/metadata/examples/customers-silver.json'
)
databricks bundle validate --strict --profile DB_DEV @bundleVars
databricks bundle deploy --profile DB_DEV @bundleVars
databricks bundle run --profile DB_DEV @bundleVars silver_transform
```

The deployed identity requires permission to read the source and its Delta
history and to create or merge the development target. The execution uses
Serverless environment version 5. `silver_definition_path` selects the pipeline
definition (default: the CDF example; `config/metadata/examples/customers-silver-watermark.json`
uses a timestamp watermark). Job history contains execution results;
framework run/audit tables and automatic cross-layer orchestration remain
future work.

## Verification

Local tests cover transformation ordering, malformed parameters, invalid casts,
schema mismatch, CDF checkpoint reservation and completion, and source/target
safeguards. A Serverless Spark check verified successful casts, null
preservation, and invalid-cast rejection. The CDF-enabled development Job
bootstrapped source version 5, applied a controlled update, insert, and delete
through version 10, and returned `no_changes` on an immediate repeat. The
development source rows were restored, and a final run advanced the checkpoint
to version 15; the final Silver rows match the source, with no synthetic test
row remaining.

The opt-in live script [databricks_silver_cdf_integration.py](../tests/databricks_silver_cdf_integration.py)
repeats these checks on dedicated UUID-named tables in `DB_DEV`, covering both
`delta_cdf` (bootstrap, update/delete/insert, rerun) and `watermark`
(bootstrap, update/insert, rerun) and a `timestamp` watermark with a 5-minute
lookback (bootstrap, a later update plus a late insert inside the lookback
window, rerun). It asserts that each Silver target equals its source after each
step, then drops all of its tables. Its latest run passed. The timestamp rerun
returns `merged` rather than `no_changes` because lookback re-reads the window.
Deleted rows are not checked for watermark, because that strategy does not
propagate deletes. Cross-timezone session behavior is not covered.
