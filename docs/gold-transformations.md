# Phase 6: Metadata-driven Gold SQL models

## Scope

Gold business logic is stored in reviewed `.sql` files and referenced from
pipeline metadata with an `operation: sql_model` transformation. Metadata stays
responsible for the pipeline, inputs, bound scalar parameters, target, merge
keys, dependencies, and operational policy. SQL owns the read-only business
query.

The initial implementation supports one SQL model per pipeline, a Delta primary
source, optional named Delta inputs, a `full` load, and a keyed merge into a
strict-schema Gold Delta target. Quality rules run before the write (see
[data-quality.md](./data-quality.md)). Dependencies remain declared metadata but
are rejected by the standalone processor until the orchestrator owns their
execution.

## SQL model contract

Each model:

- must be explicitly listed in the job's `allowed_code_ref` values;
- must resolve beneath the configured `sql-model-root`;
- must be a regular `.sql` file, not a symbolic link;
- must be one read-only `SELECT` or `WITH` statement;
- cannot contain multiple statements or DDL/DML;
- receives only scalar bound parameters supplied by metadata;
- reads registered temporary views, not directly interpolated table names.

The primary source uses the metadata `source.id` as its SQL view alias.
Additional inputs are declared in `parameters.inputs`:

```json
"parameters": {
  "inputs": {
    "orders": "approved_catalog.silver.customer_orders"
  },
  "arguments": {
    "minimum_total": 100
  }
}
```

The framework validates each alias and three-part table name, registers Spark
temporary views, and binds `arguments` through `SparkSession.sql(..., args)`.
SQL table identifiers are therefore not built by interpolating model parameters.

## Execution and write boundary

The model produces one DataFrame. Existing target names and types must match
exactly. The shared Delta merge sink validates null and duplicate keys, then
creates or merges the Gold target. The job limits concurrent runs for one job,
but external writers must still be serialized.

## Explicit schema and column roles

Gold targets can declare `target.output_schema.columns`. Each column has an
ordered name, Spark-compatible type, nullability, and role:

| Role | Delta behavior |
|---|---|
| `primary_key` | Declares the target's unique physical key and is used as the fallback merge key. |
| `business_key` | Drives the MERGE match condition when present, allowing a separate surrogate primary key. |
| `scd1` | Updated in place only when its source value changed. |
| `scd2` | Compared on the current version; a change expires the old version and inserts a new version atomically. |
| `operational` | Contracted column that is not used as a merge or history attribute. |

The framework compares SQL output and the target table against the contract in
exact column order, including names, types, and nullability. A missing table is
created only after its DataFrame satisfies the contract. MERGE still enforces
null-free, unique target and source keys at runtime.

If `business_key` roles exist, they determine the Delta MERGE condition;
otherwise `load.primary_key` is used. Contract-defined `scd1` columns are the
only matched columns updated. Columns are not silently generated or evolved.

## Generated SCD2 merge

SCD2 keeps business SQL independent from history mechanics:

1. The Gold SQL model produces source columns such as business keys and
   attributes.
2. Columns marked `"source": false` are supplied by the framework. These include
   the surrogate key, effective timestamps, and current flag.
3. `target.history` names those system columns and the missing-key policy.
4. The framework registers the SQL result as a temporary view and generates one
   Delta MERGE statement from the schema roles.

The generated MERGE stages `insert`, `expire`, and `update` records:

- A new or changed business key receives a new deterministic SHA-256 surrogate
  key and a current row.
- A changed current version is expired at `effective_at`.
- A row changed only in SCD1 columns updates the current row in place.
- `delete_policy: ignore` leaves absent source keys unchanged.
- `delete_policy: expire` expires absent source keys.
- `delete_policy: fail` stops before MERGE when a current key is absent.
- `effective_at` must be later than the existing current version; late arrival
  is rejected in this first implementation. Repeating an identical run at the
  same effective timestamp is idempotent; changing data at that same timestamp
  is rejected as a conflicting restatement.

The expire and insert operations run in one Delta MERGE, preventing partial
history transitions. The job receives `--effective-at` as an ISO-8601 timestamp.

### Changed-key recomputation

Full snapshots remain the default (`input_scope: "full"`). After a dimension
has been bootstrapped completely, an incremental Gold model can declare
`target.history.input_scope: "changed_keys"`. In that scope:

- the SQL result contains only affected business keys;
- missing target keys are outside the recompute and are not expired;
- `delete_policy` must be `ignore`;
- the target must already exist, so a partial first query cannot silently
  create an incomplete dimension;
- unchanged, SCD1-only, and changed-SCD2 keys follow the normal MERGE branches.

Bootstrap or repair with `input_scope: "full"` first, then change the metadata
to `changed_keys`. A full-to-partial transition is therefore an explicit,
reviewed operational change rather than an inference from a small result set.

The example
[customers-gold-scd2.json](../config/metadata/examples/customers-gold-scd2.json)
uses [dim_customer_scd2.sql](../sql_models/gold/dim_customer_scd2.sql). The SQL
model selects only `customer_id` and `customer_name`; all six-column target
history mechanics are generated from metadata.

Example metadata is in
[customers-gold.json](../config/metadata/examples/customers-gold.json), with its
model in [customer_summary.sql](../sql_models/gold/customer_summary.sql).
[databricks.yml](../gold_bundle/databricks.yml) defines the development job.

## Tests and verification

`tests/test_gold.py` and `tests/test_scd2.py` use structural test doubles and
are not evidence of Databricks execution.

`tests/databricks_gold_integration.py` is an opt-in live check using
Databricks Connect Serverless and the `DB_DEV` profile's current catalog and
schema. It creates UUID-isolated source and target tables, then checks the
keyed merge from `customers-gold.json` and the SCD2 history from
`customers-gold-scd2.json`: the initial create, an update, insert, and expired
deletion, an idempotent replay, rejection of a late change, and changed-key
refresh after a full bootstrap. All tables it creates are dropped afterwards.
Run it from the project root with a compatible
environment:

```powershell
$env:PYTHONPATH = (Get-Location).Path
uv run python tests\databricks_gold_integration.py
```

On 2026-11-28 this check passed on Serverless `DB_DEV`. Its first run found
that the initial SCD2 table creation failed the contract: Spark marks the
generated `true` current flag as non-nullable. Generated columns declared
nullable are now wrapped so that their nullability matches the contract.

## Heavy models: physical tuning

These settings apply to any Delta target, but they matter most for large
Gold tables. They do not change query results.

### Liquid clustering

```json
"target": { "cluster_by": ["order_id"], "partition_by": [] }
```

- **Choosing columns:** 1 to 4 columns, usually the merge key plus the most
  common join or filter column.
- **Validation:** `cluster_by` cannot be combined with `partition_by`, and
  when `output_schema` is declared the columns must be in it.
- **New tables** are created with `clusterBy`.
- **Existing tables:** if a table's clustering keys differ from metadata, the
  framework runs `ALTER TABLE ... CLUSTER BY` before the write and logs the
  change. This changes table metadata only; existing files are reclustered
  by later `OPTIMIZE` runs, which predictive optimization can schedule.
  Clustering that metadata does not declare is left unchanged, and a
  partitioned table fails instead of being converted.
- **Why it helps:** clustering on the merge key lets Delta skip files while
  matching MERGE rows, and lets downstream joins on that key read less data.
- **Automatic clustering:** `CLUSTER BY AUTO` needs predictive optimization
  and is not exposed yet.

### Scoped existing-key validation

By default (`key_validation: full`) every merge scans the whole existing
target twice, once for NULL keys and once with a group-by for duplicate
keys, before writing. For large targets this can cost more than the merge.

`"key_validation": "matched"` checks duplicate target keys only among target
rows whose key occurs in the incoming data, using a left-semi join. Those
are the rows a MERGE can update: a duplicate there would be updated twice,
so it still fails before the write. The trade-offs:

- Duplicate or NULL keys in rows the load does not touch are no longer
  detected; NULL target keys can never match a MERGE.
- In snapshot reconciliation (`WHEN NOT MATCHED BY SOURCE DELETE`), rows
  with NULL keys are deleted as "missing from the source".
- It is not yet available for SCD2 targets, which also scan current rows to
  check history invariants.

Use `matched` for large tables that only the framework writes (load groups
enforce one writer per table). [orders-gold.json](../config/metadata/examples/orders-gold.json)
uses both settings.

### Compute

The generated load-group jobs run each pipeline as its own task, so a heavy
Gold model does not share a driver with other pipelines, and its retries and
timeouts are its own.

- **Serverless sizing:** serverless sizes each task automatically and has no
  per-task size setting.
- **Job-level mode:** the environment's `job_settings.performance_target`
  sets the serverless mode for the whole job. `PERFORMANCE_OPTIMIZED`, the
  default, starts fast; `STANDARD` costs less but starts in about 4-6
  minutes. See [orchestration.md](./orchestration.md#environments).
- **Classic job clusters:** sizing a single task needs classic job clusters,
  which need a cloud-specific node type and the framework packaged as a
  wheel. It is not implemented, because classic compute is not confirmed for
  this workspace.

On 2026-11-29,
[databricks_physical_layout_integration.py](../tests/databricks_physical_layout_integration.py)
passed on Serverless `DB_DEV`. It created a clustered table, re-clustered an
existing unclustered table, and confirmed that `matched` validation allowed
a duplicate key the load does not touch and rejected one it does.

## Refresh strategy: window replace

For large fact tables where only recent data changes, recompute just a
recent window instead of the whole model:

```json
"target": {
  "write_mode": "overwrite",
  "cluster_by": ["order_date", "order_id"],
  "refresh": {"strategy": "window_replace", "column": "order_date", "lookback_days": 7}
}
```

```sql
SELECT order_id, customer_id, order_date, CAST(amount AS DECIMAL(18, 2)) AS amount
FROM silver_orders
WHERE order_date >= :window_start
```

See [orders-gold-window.json](../config/metadata/examples/orders-gold-window.json)
and [fact_orders_window.sql](../sql_models/gold/fact_orders_window.sql). The
model reads Silver orders, which get `order_date` from the
`orders_autoloader_ingest` Bronze pipeline, and runs in the
`customers_daily` load group after `orders_silver_full_snapshot`. On
2026-11-29 it ran in the deployed load group on `dev` and wrote the 3 orders
inside the 7-day window.

**How it works**

1. **Window start:** `window_start` = run date − `lookback_days`. In load
   groups the run date is `{{job.start_time}}` (UTC), so a repair run
   recomputes the same window.
2. **The model:** the framework binds `:window_start` as a SQL `DATE`
   parameter, and the model must return only rows with
   `column >= :window_start`. `window_start` is a reserved argument name.
3. **The write:** the result replaces every target row with
   `column >= window_start` in **one Delta commit**
   (`replaceWhere`). Readers see either the old window or the new one, never
   a mix, and rows before the window are not modified.
4. **Inside the window, the result is the truth:** changed rows are
   replaced, new rows inserted, and rows that disappeared from the model's
   output are deleted.

**Safety checks before writing**

| Check | Why |
|---|---|
| Every result row is inside the window (and not NULL) | A row outside would land in the table but never be replaced again. |
| Result primary keys are unique | Same as keyed merges. |
| No result key already exists in a target row *before* the window | It would create a duplicate. The window column must not change for an existing key. |
| An empty result does not wipe a non-empty window | Protects against an empty or broken upstream. Opt out with `allow_empty_window: true`. |
| Quarantine rules are rejected | Quarantined rows would simply vanish from the replaced window. Use `fail` or `warn`. |

`overwrite` remains invalid unless `target.refresh` declares this scope.
`window_replace` cannot be combined with SCD2 history.

**Choosing the lookback:** it must cover the latest a source row can still
change (late-arriving data). Changes older than the window are never picked
up; the trade-off is cost (larger window) against staleness. Clustering on
the window column lets the replace and the model's filter skip old files.

**Backfill / first load:** the first run creates the table from that run's
window only. To load history, call
`GoldProcessor.process(..., window_start=date(...))` once with an early
start date (for example from a notebook or Databricks Connect). Repeating a
backfill is safe, because it replaces the same range.

**Run log:** the replace is recorded as rows deleted from the window
(`numDeletedRows`) plus rows written. Unchanged rows that Delta rewrote
(`numCopiedRows`) are not counted, and updates are not distinguished from
delete plus insert.

On 2026-11-29,
[databricks_window_refresh_integration.py](../tests/databricks_window_refresh_integration.py)
passed on Serverless `DB_DEV`. It covered a backfill create, then a 7-day
replace that updated, deleted, and inserted inside the window while leaving
an older row whose source had changed untouched, in one data commit. It also
covered rejection of an empty result and of a key moving into the window,
and the run-log metrics (2 inserted, 2 deleted). Auto-compaction may add an
`OPTIMIZE` commit after the write; it changes no rows.

## Refresh strategy: materialized views

`materialized_view` delegates target creation and refresh to Databricks while
keeping the model, lineage, quality gate, and run log in the framework:

```json
"target": {
  "write_mode": "managed",
  "refresh": {
    "strategy": "materialized_view",
    "policy": "incremental"
  },
  "output_schema": {
    "columns": [
      {"name": "order_date", "type": "date", "nullable": true, "role": "operational"},
      {"name": "revenue", "type": "decimal(18,2)", "nullable": true, "role": "operational"},
      {"name": "order_count", "type": "long", "nullable": false, "role": "operational"}
    ]
  }
}
```

See
[orders-gold-materialized.json](../config/metadata/examples/orders-gold-materialized.json)
and [orders_daily_summary.sql](../sql_models/gold/orders_daily_summary.sql).
The aggregate has no merge key. Every output column uses the `operational`
role; primary/business/SCD roles, target history, partitioning, and clustering
are rejected because Databricks manages the materialized-view target.

The generated Spark Python task path remains unchanged. A load-group Gold task resolves the
metadata through the environment, validates the model result against the
output schema, applies `fail` or `warn` quality rules, and then issues
`CREATE OR REFRESH MATERIALIZED VIEW`. Declared source aliases become CTEs
bound to resolved three-part Unity Catalog names in the persistent definition.
They cannot be redefined by the SQL model, and direct undeclared three-part
references are rejected so the persistent definition cannot bypass lineage.

Refresh policy:

- `auto` (the default) allows Databricks to choose incremental or full
  recomputation based on cost and query support.
- `incremental` emits `REFRESH POLICY INCREMENTAL`; unsupported refreshes fail
  instead of silently performing a full recompute.

Incremental support is query- and source-dependent. Delta sources should use
row tracking and deletion vectors for supported change detection; Databricks
requires serverless compute for incremental MV refresh. A materialized view is
not a substitute for the `window_replace` strategy when the upstream repeatedly
overwrites a moving window, because the rewritten rows appear as changes to
the MV. In that case use `replaceWhere` directly.

Quality runs on the model result before the MV command, preserving the
framework's fail-before-write behavior. `refresh.post_quality: true` performs
a second evaluation against the persisted materialized view after refresh and
returns those results as the run's final quality status. Both evaluations are
append-only quality records with the same deterministic rule IDs; the latest
record represents the persisted-target check. A post-refresh failure marks the
run failed but cannot roll back the completed Databricks refresh. Quarantine
is deliberately unsupported in both phases. Warn/fail pre-refresh failure
leaves the MV unchanged. Post-refresh evaluation adds one target read but is
recommended where the MV definition or Databricks refresh behavior must be
verified independently from the source query result.

The opt-in
[databricks_materialized_view_integration.py](../tests/databricks_materialized_view_integration.py)
creates isolated Delta and MV objects on `DB_DEV`, verifies an initial create,
updates the source, verifies a second strict incremental refresh, and drops
its objects. On 2026-11-29 it passed on Serverless `DB_DEV`. The test token
was `1255509cb42442558716235cb5ad5245`; all UUID-scoped objects were dropped.
The root Bundle was then strictly validated and deployed to `dev`, with
0 resource changes and 3 unchanged jobs.

## Future extensions

No additional Gold refresh extensions are currently planned.

The standalone processor does not execute dependencies. The load-group
orchestrator runs its inferred and explicit dependencies first. Gold
row-level incremental Gold processing remains a separate future concern.

