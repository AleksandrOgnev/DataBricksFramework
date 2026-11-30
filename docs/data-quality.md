# Phase 7: Data quality engine

## Status

Implemented: metadata-driven `not_null`, `unique`, and `accepted_values` rules
with `warn`, `fail`, and `quarantine` actions, recorded in
`pipeline_quality_results`. The engine runs in `BronzeProcessor`, the Silver
full-load and change-detection paths, Auto Loader Bronze micro-batches, and
`GoldProcessor`.

Not yet implemented: `custom` rules. Auto Loader supports `warn` and `fail`,
but rejects `quarantine` because a quarantine `replaceWhere` per micro-batch
cannot preserve the complete run result.

On 2026-11-28, [databricks_quality_integration.py](../tests/databricks_quality_integration.py)
passed on Serverless `DB_DEV` against a Gold keyed merge. It checked the
warn, quarantine, and fail outcomes, replay with the same run ID, and that the
target was unchanged after a failed gate.

## Execution model

```text
processor builds the outgoing DataFrame
    -> apply_quality_gate (no rules: unchanged; rules but no engine: fail closed)
    -> QualityEngine.apply
         1. parse and validate rules against the supported registry
         2. one SQL pass adds a boolean failure flag per rule
         3. one aggregate action counts checked and failing rows
         4. classify each rule (see below)
         5. any rule failed -> record results, raise DataQualityError (no writes)
         6. otherwise       -> write quarantined rows, record results,
                               return the remaining rows
    -> processor writes approved rows to the target
```

Rules evaluate the DataFrame that is about to be written. For Bronze this
includes provenance columns. For an incremental batch, `unique` checks
uniqueness **within that batch only**, not across the merged table.

### Classification

`threshold` is the maximum tolerated failing-row fraction. A rule *breaches*
only when `rows_failed / rows_checked > threshold`. Empty input passes.

| Action | No failures | Failures within threshold | Threshold breached |
|---|---|---|---|
| `warn` | `passed` | `warned` | `warned` |
| `fail` | `passed` | `tolerated` (rows are written) | `failed` (run stops) |
| `quarantine` | `passed` | `quarantined` (rows diverted) | `failed` (run stops) |

`warn` requires `severity: warning`; `fail` and `quarantine` require
`severity: error`.

## Rule registry

| Type | Columns | Parameters | Failing row |
|---|---|---|---|
| `not_null` | one or more | `{}` | any listed column is NULL |
| `unique` | one or more (composite key) | `{}` | all key columns are non-NULL and the key occurs more than once |
| `accepted_values` | exactly one | `{"values": [...]}` non-empty, unique scalars | value is non-NULL and not in `values` |
| `referential_integrity` | exactly one | `{"input": "orders", "column": "customer_id"}` | non-NULL output value has no match in the declared input |

NULLs pass `unique` and `accepted_values`: combine them with `not_null` when
NULLs are not allowed. Accepted values are bound as SQL named parameters and
never interpolated into SQL text. Rule columns must exist in the outgoing
DataFrame, and input columns must not use the reserved `_dq_` prefix.

Referential integrity is currently available for Gold SQL models. `input`
must name the pipeline source ID or a table alias declared in the model's
`parameters.inputs`; it cannot contain a physical table name or SQL
expression. The framework resolves and registers the governed input view
before evaluating a correlated `NOT EXISTS` predicate. Duplicate reference
rows do not fan out the output or alter counts. Combine the rule with
`not_null` when NULL foreign keys must fail.

```json
{
  "id": "orders_customer_exists",
  "stage": "gold",
  "type": "referential_integrity",
  "columns": ["customer_id"],
  "severity": "error",
  "action": "fail",
  "threshold": 0.0,
  "parameters": {"input": "orders", "column": "customer_id"}
}
```

Example:

```json
{
  "id": "status_known",
  "stage": "silver",
  "type": "accepted_values",
  "columns": ["status"],
  "severity": "error",
  "action": "quarantine",
  "threshold": 0.01,
  "parameters": {"values": ["active", "closed"]}
}
```

## Quarantine

Quarantined rows go to the sibling Delta table `<target>_quarantine` in the
target schema, with every data column plus `_dq_rule_ids` (array of the
quarantine rules the row failed), `_dq_run_id`, and `_dq_quarantined_at`.
The table is created on first use. Later writes use Delta `replaceWhere` on
`_dq_run_id`, so retrying the same run ID replaces that run's rows instead of
duplicating them. A retry with a *new* run ID adds new rows.

Quarantine is rejected for writes that delete or expire target rows missing
from the input, because quarantined keys would be treated as deletions. This
covers Gold SCD2 with `delete_policy` `expire` or `fail`, and Silver
`full_snapshot` with `delete_policy: propagate` on an existing target. Gold
`materialized_view` refresh rejects quarantine too: Databricks owns the target
write, so the framework cannot divert rows while preserving exact MV semantics.
Its supported `warn` and `fail` rules run against the model result before
creation or refresh. SCD2 with `ignore`, keyed merges, and Silver `delta_cdf`
and `hash` propagation allow quarantine, because their deletes come from the
change feed or an anti-join rather than from the gated rows.

Quarantined rows can contain sensitive source data. The quarantine table
inherits the target schema's Unity Catalog permissions: grant access and set
retention deliberately, and assign an owner to triage it.

Auto Loader evaluates each non-empty micro-batch before its guarded merge.
Successful per-batch counts are aggregated after the available-now query and
recorded once as the run-level quality outcome. A failed rule is recorded
immediately and aborts the stream before that micro-batch target write.
Ordered-batch Bronze and Auto Loader Jobs accept an optional
`quality_results_table`; the generated load-group runner always configures the
environment's control table.

Managed materialized-view pipelines may set
`target.refresh.post_quality: true`. The rule set runs once against the model
result before refresh and once against the persisted materialized view after
refresh. The post-refresh result is returned to orchestration as the final
quality status. A failure in the second phase cannot undo the already
completed MV refresh, so it is an alertable run failure rather than a
transactional rollback boundary.

## Results table

`DeltaQualityResultSink` creates `pipeline_quality_results` if absent (the
same columns as [control-tables.sql](../resources/sql/control-tables.sql)).
It **appends** one row per rule with a blind `INSERT`, because parallel
load-group tasks write this table concurrently. Blind appends cannot
conflict; a MERGE reads the table and can. Each row has a deterministic
`quality_result_id` derived from run ID, pipeline ID, stage, and rule ID.
Replaying a run appends rows with the same ID, and the
`v_pipeline_quality_results` view ([orchestration.md](./orchestration.md))
keeps the latest. `pipeline_id` was added to the Phase 2 table because a
Lakeflow `{{job.run_id}}` is shared by all tasks of a multi-task job.
Results contain counts and the failing fraction, never row values.

Results are written before `DataQualityError` is raised, so failed gates are
auditable. Writes to the results, quarantine, and target tables are separate
Delta transactions, not one atomic commit.

## Configuration

```python
from databricks_metadata_etl.framework.gold import GoldProcessor, SqlModelRegistry
from databricks_metadata_etl.framework.quality import DeltaQualityResultSink, QualityEngine

quality = QualityEngine(DeltaQualityResultSink("<catalog>.<schema>.pipeline_quality_results"))
result = GoldProcessor(registry, quality=quality).process(spark, definition, run_id="<job-run-id>")
for rule in result.quality:
    print(rule.rule_id, rule.status, rule.rows_failed)
```

Run IDs must be 1-128 letters, digits, `_`, or `-`. The Gold and Silver Jobs
accept `--quality-results-table` and `--run-id`; the Gold Bundle passes
`{{job.run_id}}` and the `gold_quality_results_table` variable.

## Cost and consistency

Each gated write adds one aggregate Spark action over the outgoing data. The
target write recomputes the flags, and `unique` adds a window partitioned by
the key. The DataFrame is not cached, so the counting pass and the write each
read their inputs. Silver reads a pinned source version, so both passes see
the same data. Gold and Bronze inputs are not pinned: if they change between
the passes, the recorded results can differ from the rows written. Serialize
writers to those inputs. Serverless compute supports `df.cache()` with
snapshot semantics
([docs](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/dataframe-cache)),
which could close this gap and avoid recomputation. It has not been adopted or
verified here yet. Measure before enabling many rules on high-volume tables.

## Tests

[test_quality.py](../tests/test_quality.py) covers rule parsing,
classification, fail-closed behavior, parameter binding, and quarantine
routing with structural test doubles. The live check above requires the
`DB_DEV` profile and table-creation permission in its current schema; all of
its tables are dropped afterwards:

```powershell
$env:PYTHONPATH = (Get-Location).Path
uv run python tests\databricks_quality_integration.py
```
