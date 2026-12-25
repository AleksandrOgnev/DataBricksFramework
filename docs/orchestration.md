# Phase 8: Orchestration and observability

## Status

Implemented:

- **Environment-identifiable Bundle jobs.** Resource names include the
  `${bundle.target}` prefix so jobs deployed to the shared workspace are
  distinguishable as `dev-`, `staging-`, or `prod-` jobs. Redeploy each target
  to apply this naming change.
- **Increment 1, load groups and generated jobs.** On 2026-11-29 the Bundle
  was deployed to `dev` and `load-group-customers_daily` ran twice on
  Serverless, both runs `SUCCESS` on all six tasks. Run 1 loaded a landed
  CSV through Auto Loader, Silver, and both Gold models; the independent
  orders branch ran in parallel. Run 2 had no new files and changed zero
  rows in every table, including SCD2. Run 3 (after the increment 3
  redeploy) landed `customers_incremental_changes.csv`. Auto Loader picked
  up only the new file, Silver and Gold applied 1 update and 1 insert, SCD2
  expired the old version of 1001 and added the new one plus 1003, and the
  Gold tables were re-clustered. That run also found that Auto Loader
  Bronze counted the changed source-file name as a data change, reporting 2
  updates instead of 1. This is fixed. Run 4, on 2026-11-29, landed a file
  with one unchanged row (1001) and one real change (1003). Bronze recorded
  exactly 1 update, 1001 kept its original file provenance, and Silver, Gold,
  and SCD2 each applied the single change.
- **Dated orders in the group.** On 2026-11-29 the group was redeployed with
  eight tasks: the new `orders_autoloader_ingest` and `fact_orders_window_gold`.
  `brz_orders` and `slv_orders` were recreated with the typed schema. Run 5
  failed only in `orders_autoloader_ingest`, because `landing/orders/` was
  empty; see the Auto Loader note below. Run 6 landed
  `orders_dated_batch_001.csv` (4 orders) and succeeded on all eight tasks.
  Bronze and Silver loaded 4 rows with `order_date` as `DATE`. The window
  model wrote the 3 orders on or after 2026-11-22 (run date minus 7 days)
  and excluded the 2026-11-10 order. The customer branch changed 0 rows.
- **Increment 2, the append-only run log, write metrics, and load overview
  views.** On 2026-11-28,
  [databricks_orchestration_integration.py](../tests/databricks_orchestration_integration.py)
  passed on Serverless `DB_DEV`. It ran the real task runner in dependency
  order for two loads and one failing quality gate, then checked the Delta
  write metrics, the events, and the views. All test tables were dropped.
- **Increment 3, Gold physical tuning.** Liquid clustering, scoped key
  validation, and the job-level performance mode; see
  [gold-transformations.md](./gold-transformations.md#heavy-models-physical-tuning).
  Verified on `DB_DEV` on 2026-11-29 through Databricks Connect, and with
  strict Bundle validation. Not redeployed.

Next: changed-key Gold recompute. Window replace and managed materialized-view
refresh are implemented; see
[gold-transformations.md](./gold-transformations.md#refresh-strategy-window-replace).

## Load groups

A load group is a set of pipelines started together by one trigger:

```yaml
# config/load_groups/customers_daily.yaml
id: customers_daily
description: Customer and order domain, from landed customer and order files to Gold.
pipelines:
  - customers_autoloader_ingest
  - customers_silver_full_snapshot
  - customers_gold
  - customers_gold_scd2
  - orders_autoloader_ingest
  - orders_silver_full_snapshot
  - fact_orders_gold
  - fact_orders_window_gold
```

The file does not list an order. The generator builds the dependency graph
from metadata:

- **Inferred edges:** a pipeline depends on the group member that writes a
  table it reads: its Delta `source.object` or any Gold `sql_model`
  `parameters.inputs` value. If a model's inputs change, the graph changes
  the next time jobs are generated.
- **Explicit edges:** `pipeline.dependencies`, for ordering that lineage
  cannot express. An explicit dependency must be in the same group.
- **External inputs:** tables that no group member writes. To wait for one,
  start the group with a table-update trigger or an upstream-job trigger.

```mermaid
flowchart LR
  T["file arrival on landing/ (paused)"] --> A["customers_autoloader_ingest"]
  A --> S["customers_silver_full_snapshot"]
  S --> G1["customers_gold"]
  S --> G2["customers_gold_scd2"]
  T --> B["orders_autoloader_ingest"]
  B --> O["orders_silver_full_snapshot"]
  O --> F["fact_orders_gold"]
  O --> W["fact_orders_window_gold"]
```

The trigger watches `landing/`. A file arrival trigger also checks every
subdirectory
([docs](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers)), so
a file landed in `landing/customers/` or `landing/orders/` starts the
group. Each Auto Loader task picks up only new files from its own
connection path.

Generation fails when:

- a pipeline is unknown or disabled, or cannot run unattended. Ordered-batch
  Bronze needs caller-supplied batches; use Auto Loader.
- two group members write the same table (one writer per table);
- the graph has a cycle;
- a pipeline belongs to more than one group;
- an environment cannot resolve a name or connection, or maps two targets to
  one physical table.

### Ordering and priority

A Lakeflow Job starts every task whose dependencies have succeeded, so
independent branches run in parallel. Jobs have no per-task priority setting,
so the framework does not offer a priority field. If compute capacity becomes
the constraint, split a group into separately triggered jobs.

### Failure behavior

Each task with upstream tasks uses `run_if: ALL_SUCCESS`. A failed task skips
only its downstream tasks; independent branches continue. Use **Repair run**
in Lakeflow Jobs to rerun the failed task and the tasks it skipped. Task
retries come from `operational.max_retries`, with a one-minute interval, and
the task timeout comes from `operational.timeout_minutes`.

### Lineage guard

The generator warns when a Gold SQL model contains a three-part table name in
SQL code instead of reading a declared input alias. A direct reference is
invisible to the dependency graph. The check ignores comments and string
literals, but struct field access such as `alias.struct.field` can be
reported too.

## Environments

Metadata keeps logical names such as `example_catalog.silver.customers`.
`config/environments/<target>.yaml` maps them for one Bundle target:

| Key | Purpose |
|---|---|
| `schemas` | Logical `catalog.schema` to physical `catalog.schema`, with an optional `table_prefix`. Dev uses one schema with `brz_`, `slv_`, and `gld_` prefixes. |
| `control_schema` | Location of quality results, the run log, its views, and per-pipeline progress tables (`_progress_<pipeline_id>`). Each pipeline has its own progress table, so parallel tasks never update a shared table. |
| `control_table_prefix` | Optional prefix for those control tables and views, for a shared schema. |
| `storage_root` | Volume path for Auto Loader state: `<root>/<pipeline_id>/checkpoint` and `/schema`. |
| `landing_root` | Volume folder for landed files. A source with `connection_ref: landing` reads `<landing_root>/<source.path>`. |
| `connections` | Optional. Maps any other `connection_ref` to a location outside `landing_root`. Locations only; never credentials. |
| `triggers` | One trigger per group: `file_arrival`, `table_update`, or `schedule`. Triggers deploy **paused**; enabling one requires a reviewed `paused: false` change or an operator action. |
| `job_settings` | Job-level settings for every generated job. Currently `performance_target`: `PERFORMANCE_OPTIMIZED` (default, fast start) or `STANDARD` (cheaper, slower start). |

The environment file name must match the Bundle target. The task runner loads
`config/environments/${bundle.target}.yaml`. The catalogs, schemas, and volumes
must match the Terraform `environment_resources` output.

### Add a table

No GitHub variable, Bundle variable, or environment file changes are needed
for files that land under `landing_root`:

1. Copy an existing definition, such as
   [customers-bronze-autoloader.json](../config/metadata/examples/customers-bronze-autoloader.json),
   in the same folder. Give it a new pipeline ID, target table, keys, and
   columns, and point its source to the landing subfolder:

   ```json
   "source": {
     "id": "product_landing",
     "type": "csv",
     "connection_ref": "landing",
     "path": "products/"
   }
   ```

2. Add the pipeline ID to a file in `config/load_groups/`.
3. Regenerate the jobs (see below), commit, and deploy.

A new load group also needs a trigger in each environment file if it should
start automatically. `source.path` must be relative and cannot contain `..`.
Generation fails if any environment cannot resolve it.

## Generation and CI

```powershell
uv run python -m databricks_metadata_etl.orchestration.generator          # write
uv run python -m databricks_metadata_etl.orchestration.generator --check  # fail if stale
```

The generator writes `resources/generated/load_group_<id>.job.yml`, which
[databricks.yml](../databricks.yml) includes. Do not edit generated files.
`tests/test_orchestration.py` fails when a committed job file is stale, so a
metadata change that is not regenerated fails the test suite.

The GitHub Actions workflow in
[ci.yml](../.github/workflows/ci.yml) runs the locked unit test, lint, type-check,
and generator checks on pull requests and pushes to `main`. On `main` it also
strictly validates the Databricks Bundle. The
workflow has read-only repository permissions. Bundle validation authenticates
to the `dev` workspace; nothing is deployed or run.

Each task runs [run_pipeline.py](../jobs/run_pipeline.py). It loads the logical
definition and the target's environment, resolves physical names, validates
the result again against the approved catalogs, and calls the Bronze
(Auto Loader or full CSV), Silver, or Gold processor. The job's run ID is
`{{job.run_id}}`. SCD2 models use `{{job.start_time.iso_datetime}}` as their
effective time, so a repair run of the same job run replays with the same
timestamp.

Managed materialized-view Gold pipelines use the same generated Python task.
The runner resolves all declared input names, evaluates the reviewed model and
quality gate, and issues Databricks' `CREATE OR REFRESH MATERIALIZED VIEW`
through Serverless. Dependencies still come from the normal lineage graph.
The strict `incremental` refresh policy fails rather than falling back to a
full recompute; `auto` permits Databricks' cost-based fallback. No separate
Lakeflow pipeline resource or schedule is generated. The opt-in live harness
is documented in [gold-transformations.md](./gold-transformations.md#refresh-strategy-materialized-views).

## Run log and load overview

### Why it cannot crash loads

Every task appends events to `pipeline_run_events` in the control schema.
The log never updates or merges rows:

- **No conflicts:** under Delta's default WriteSerializable isolation, blind
  `INSERT`s, which append without reading the table, never conflict with
  each other or with `OPTIMIZE`
  ([row-level concurrency](https://learn.microsoft.com/en-us/azure/databricks/optimizations/isolation/row-level-concurrency)).
  Contention on a shared status row, the Snowflake failure mode, cannot
  occur because there is no status row.
- **Best-effort:** if a log write fails anyway, for example because of
  permissions, the task logs a warning and continues. Logging never fails a
  data load; Lakeflow Jobs run history remains the authoritative task status.
- **Same pattern elsewhere:** quality results are appended the same way, and
  each Silver pipeline has its own progress table.

Each task attempt writes `started`, then `succeeded` or `failed`:

| Field | Source |
|---|---|
| `environment`, `load_group`, `job_run_id`, `task_run_id`, `pipeline_id`, `definition_version`, `layer`, `target_table` | Job context and resolved metadata |
| `rows_inserted`, `rows_updated`, `rows_deleted` | Delta commit `operationMetrics` for the commits after the target version recorded before the write |
| `rows_quarantined` | Rows appended to `<target>_quarantine` by this task |
| `target_version`, `action`, `duration_ms`, `quality_status` | Write result, timing, and the worst quality rule outcome |
| `error_class`, `error_message` | Exception type and message, truncated to 1000 characters |

Row counts come from Delta's own commit metrics. The mapping depends on the
operation: MERGE uses `numTargetRowsInserted`, `numTargetRowsUpdated`, and
`numTargetRowsDeleted`; CREATE and WRITE use `numOutputRows`. MERGE's
`numOutputRows` also counts rewritten unchanged rows, so it is not used.
Maintenance commits count as zero. Attribution by version range is correct
only because load groups enforce one writer per table.

Error messages are framework messages or Spark exception text. Spark text
can occasionally include data values (for example a failed cast), so restrict
read access to the control schema accordingly.

### Views

Create them once per environment. They are `CREATE OR REPLACE`, so rerun
after upgrades:

```python
from databricks_metadata_etl.orchestration.environment import load_environment
from databricks_metadata_etl.orchestration.runner import create_run_log_views

create_run_log_views(spark, load_environment(Path("config/environments/dev.yaml")))
```

| View | Grain |
|---|---|
| `v_pipeline_runs` | One row per task attempt: status, timing, rows inserted, updated, deleted, and quarantined, quality status, error. `running` means no end event yet: in progress, or killed by a timeout. |
| `v_pipeline_latest_runs` | Latest attempt per pipeline per job run (retries collapsed). |
| `v_load_group_runs` | One row per load-group run: pipelines succeeded, failed, and unfinished, row totals, failed pipelines. |
| `v_pipeline_quality_results` | Latest result per `quality_result_id`. |

Pipelines skipped because an upstream task failed never start, so they have
no events. Lakeflow system tables record them. Join on
`job_run_id` and `task_key = pipeline_id`:

```sql
SELECT t.task_key, t.result_state, t.termination_code, r.status, r.rows_inserted, r.rows_updated
FROM system.lakeflow.job_task_run_timeline t
LEFT JOIN <control>.v_pipeline_latest_runs r
  ON r.job_run_id = t.job_run_id AND r.pipeline_id = t.task_key
WHERE t.job_run_id = :job_run_id
```

These views are a suitable source for an AI/BI dashboard: recent load-group
runs, failed pipelines, row trends per table, and quality status.

### Housekeeping

Frequent small appends create small files. Use predictive optimization for
Unity Catalog managed tables, or schedule `OPTIMIZE`, which does not conflict
with blind appends. Set retention for run events and quality results
explicitly.

## Dev deployment notes

- **Deployed state:** the trigger is deployed paused, and `mode: development`
  pauses triggers too. Runs so far were started manually with
  `databricks bundle run load_group_customers_daily`.
- **No table variables:** the root Bundle contains only generated load-group
  jobs and needs no variables to deploy. The standalone Auto Loader job was
  removed because the load group runs the same definition. The ordered-batch
  job moved to [bronze_bundle](../bronze_bundle/databricks.yml). The next
  deployment of each target deletes both old jobs; their tables, checkpoints,
  and files stay.
- **Test guide:** see [test-customers-load.md](./test-customers-load.md).
- **Orders Bronze:** `orders_autoloader_ingest` writes `brz_orders` from
  `landing/orders/` with declared types, including `order_date` as `DATE`.
  It replaced the manually seeded `brz_orders` (string columns, no
  `order_date`), which had no writer in the group. Because the schema is
  strict, moving an existing environment to it means recreating `brz_orders`
  and `slv_orders` once. A sample file is
  `tests/fixtures/orders_dated_batch_001.csv`.
- **Empty landing paths fail:** on its first run, Auto Loader fails with
  `CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE` if the connection path has no files,
  even with declared column types, and the task's downstream tasks are
  skipped. Land at least one file in every Auto Loader path of a group
  before its first run.
- **Merge-only Gold keeps removed keys:** `gld_FactOrders` merges without
  deletes. After `slv_orders` was rebuilt, the old seed orders 1001-1003
  remained in it. On 2026-11-29 it was dropped and rebuilt by run 7, which
  changed nothing else. The window model replaced its same 3 rows (3 written,
  3 deleted), confirming that a replayed window is idempotent.
- **Column types:** Auto Loader column types come from `source.columns`; see
  [bronze-ingestion.md](./bronze-ingestion.md#declared-column-types).
