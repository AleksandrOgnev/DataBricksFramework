# Phase 8: Orchestration and observability

## Status

Increment 1, load groups and generated jobs, is implemented. On 2026-11-28,
`databricks bundle validate --strict` accepted the generated job for `dev`.
It has not been deployed or run.

Next increments: an append-only run log with write metrics and load
dashboards (increment 2), and Gold compute and clustering tuning
(increment 3). Gold refresh strategies (window replace, materialized views,
changed keys) follow as a separate step.

## Load groups

A load group is a set of pipelines started together by one trigger:

```yaml
# config/load_groups/customers_daily.yaml
id: customers_daily
description: Customer and order domain, from landed customer files to Gold.
pipelines:
  - customers_autoloader_ingest
  - customers_silver_hash
  - customers_gold
  - customers_gold_scd2
  - orders_silver_full_snapshot
  - fact_orders_gold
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
  T["file arrival (paused)"] --> A["customers_autoloader_ingest"]
  A --> S["customers_silver_hash"]
  S --> G1["customers_gold"]
  S --> G2["customers_gold_scd2"]
  O["orders_silver_full_snapshot"] --> F["fact_orders_gold"]
```

Generation fails when:

- a pipeline is unknown or disabled, or cannot run unattended. Ordered-batch
  Bronze needs caller-supplied batches; use Auto Loader. Silver
  change-detection strategies with quality rules are not supported yet.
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
| `control_schema` | Location of quality results, the run log, and per-pipeline progress tables (`_progress_<pipeline_id>`). Each pipeline has its own progress table, so parallel tasks never update a shared table. |
| `storage_root` | Volume path for Auto Loader state: `<root>/<pipeline_id>/checkpoint` and `/schema`. |
| `connections` | `connection_ref` to landing location. Locations only; never credentials. |
| `triggers` | One trigger per group: `file_arrival`, `table_update`, or `schedule`. Triggers deploy **paused**; enabling one requires a reviewed `paused: false` change or an operator action. |

The environment file name must match the Bundle target. The task runner loads
`config/environments/${bundle.target}.yaml`.

## Generation and CI

```powershell
uv run python -m databricks_metadata_etl.orchestration.generator          # write
uv run python -m databricks_metadata_etl.orchestration.generator --check  # fail if stale
```

The generator writes `resources/generated/load_group_<id>.job.yml`, which
[databricks.yml](../databricks.yml) includes. Do not edit generated files.
`tests/test_orchestration.py` fails when a committed job file is stale, so a
metadata change that is not regenerated fails the test suite.

Each task runs [run_pipeline.py](../jobs/run_pipeline.py). It loads the logical
definition and the target's environment, resolves physical names, validates
the result again against the approved catalogs, and calls the Bronze
(Auto Loader or full CSV), Silver, or Gold processor. The job's run ID is
`{{job.run_id}}`. SCD2 models use `{{job.start_time.iso_datetime}}` as their
effective time, so a repair run of the same job run replays with the same
timestamp.

## Not yet verified

The generated job has not been deployed or run. A live run needs approval to
deploy to `dev`, landing files in the configured Volume path, and the
`_framework` storage directory. Increment 2 adds the run log.
