# Test the customers load, step by step

This guide loads two small customer files through Bronze, Silver, and Gold in
`dev` and checks the result after each run. It runs only the customers tasks
of the `load_group_customers_daily` job, so no order files are needed.

```text
landing/customers/*.csv
  -> brz_customers            customers_autoloader_ingest
  -> slv_customers            customers_silver_full_snapshot
  -> gld_customer_summary     customers_gold
  -> gld_dim_customer_scd2    customers_gold_scd2
```

No table settings are entered in GitHub or on the command line. They come from
[dev.yaml](../config/environments/dev.yaml) and the pipeline definitions:

| Item | Dev value |
|---|---|
| Catalog and schema | `framework_dev.etl` |
| Landing folder | `/Volumes/framework_dev/etl/files/landing/customers/` |
| Checkpoint and inferred schema | `/Volumes/framework_dev/etl/files/_framework/customers_autoloader_ingest/` |
| Run log | `framework_dev.etl.pipeline_run_events` |

## Before you start

- **GitHub:** the `dev` environment has the variable `DATABRICKS_HOST` and the
  secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`.
- **CLI:** the Databricks CLI is signed in. See
  [dev-db-authentication.md](./dev-db-authentication.md).

  ```powershell
  databricks auth login --host "https://dbc-e9341b67-e1b3.cloud.databricks.com" --profile DEV_DB
  databricks current-user me --profile DEV_DB
  ```

- **You:** can write to the `framework_dev.etl.files` volume, query the
  `framework_dev.etl` tables, and run the job (`Can Manage Run`).
- **The identity that runs the job:** the CI service principal for a GitHub
  deployment. It needs `USE CATALOG` on `framework_dev`; `USE SCHEMA`,
  `CREATE TABLE`, `SELECT`, and `MODIFY` on `framework_dev.etl`; and
  `READ VOLUME` and `WRITE VOLUME` on `framework_dev.etl.files`.

Run all PowerShell commands from the repository root, in one session. Set
these once:

```powershell
$profileName = 'DEV_DB'
$volume = 'dbfs:/Volumes/framework_dev/etl/files'
```

## Step 1. Check the starting state

The expected results below assume an empty start: no customer tables, no
checkpoint, and no files in the landing folder.

```powershell
databricks fs ls "$volume/landing/customers" --profile $profileName
databricks fs ls "$volume/_framework/customers_autoloader_ingest" --profile $profileName
```

A "not found" error means that folder does not exist yet, which is fine. In
the Databricks SQL editor, check for existing tables:

```sql
SHOW TABLES IN framework_dev.etl LIKE '*customer*';
```

- **Nothing found:** go to step 2.
- **Something found and you must keep it:** you can still run the test, but
  row counts will differ, and existing rows for customers 1001 to 1003 can be
  changed.
- **Something found and it is disposable:** do the [reset](#reset-dev-only)
  first.

## Step 2. Deploy to dev

1. Merge your changes to `main`.
2. In GitHub, open **Actions > Deploy Databricks Bundle > Run workflow**.
3. Select branch `main` and environment `dev`, then run it.
4. Confirm that **Validate bundle** and **Deploy bundle** succeed.

The workflow deploys the job. It does not run it.

## Step 3. Find the job ID

A development deployment adds a `[dev <identity>]` prefix to the job name:

```powershell
$jobs = databricks jobs list --profile $profileName -o json | ConvertFrom-Json
$jobs | Where-Object { $_.settings.name -like '*dev-load-group-customers_daily' } |
  Select-Object job_id, creator_user_name, @{ n = 'name'; e = { $_.settings.name } }
```

If two jobs are listed, one is from a personal deployment. Use the one created
by the CI service principal. The two copies share the same tables and
checkpoint, so never run both.

Prepare the run request with that job ID. It selects only the customers tasks:

```powershell
$jobId = <job_id>
$request = Join-Path $env:TEMP 'run-customers.json'
@{
  job_id = [long]$jobId
  only   = @(
    'customers_autoloader_ingest',
    'customers_silver_full_snapshot',
    'customers_gold',
    'customers_gold_scd2'
  )
} | ConvertTo-Json | Set-Content -Encoding ascii $request
```

## Step 4. Run 1: initial load

Upload the first file, which has customers 1001 and 1002:

```powershell
databricks fs mkdir "$volume/landing/customers" --profile $profileName
databricks fs cp tests\fixtures\customers_incremental_initial.csv "$volume/landing/customers/customers_incremental_initial.csv" --profile $profileName
```

**Upload only this file for now.** Both test files contain customer 1001. If
they are first read in the same run, Bronze stops with a duplicate-key error.

Run the job. The command waits until the run finishes:

```powershell
databricks jobs run-now --json "@$request" --profile $profileName
```

You can follow the run under **Jobs & Pipelines** in Databricks. The four
customers tasks should succeed. The orders tasks are not part of this run.

### Check run 1

```sql
SELECT 'bronze' AS layer, count(*) AS row_count FROM framework_dev.etl.brz_customers
UNION ALL SELECT 'silver', count(*) FROM framework_dev.etl.slv_customers
UNION ALL SELECT 'gold summary', count(*) FROM framework_dev.etl.gld_customer_summary
UNION ALL SELECT 'gold scd2', count(*) FROM framework_dev.etl.gld_dim_customer_scd2;
```

Expected: **2 rows in every table.**

```sql
SELECT customer_id, customer_name, updated_at
FROM framework_dev.etl.gld_customer_summary ORDER BY customer_id;
```

| customer_id | customer_name | updated_at |
|---|---|---|
| 1001 | Ada Example | 1 |
| 1002 | Grace Example | 1 |

## Step 5. Run 2: one update and one new customer

The second file changes 1001, repeats 1002 unchanged, and adds 1003:

```powershell
databricks fs cp tests\fixtures\customers_incremental_changes.csv "$volume/landing/customers/customers_incremental_changes.csv" --profile $profileName
databricks jobs run-now --json "@$request" --profile $profileName
```

### Check run 2

Run the row-count query from step 4 again. Expected:

| Layer | Rows |
|---|---|
| bronze | 3 |
| silver | 3 |
| gold summary | 3 |
| gold scd2 | 4 (3 current, 1 expired) |

`gld_customer_summary` should now contain:

| customer_id | customer_name | updated_at |
|---|---|---|
| 1001 | Ada Updated | 2 |
| 1002 | Grace Example | 1 |
| 1003 | Lin Example | 2 |

Check the history of customer 1001:

```sql
SELECT customer_id, customer_name, is_current, valid_from, valid_to
FROM framework_dev.etl.gld_dim_customer_scd2 ORDER BY customer_id, valid_from;
```

Expected: 1001 has an expired `Ada Example` row (`is_current = false`) and a
current `Ada Updated` row. 1002 and 1003 have one current row each.

## Step 6. Run 3: nothing new

Run the job again without uploading a file:

```powershell
databricks jobs run-now --json "@$request" --profile $profileName
```

Expected: all four tasks succeed and no row changes. This proves that the
checkpoint works and files are not loaded twice.

## Step 7. Check the run log

```sql
SELECT job_run_id, pipeline_id, event_type, action,
       rows_inserted, rows_updated, rows_deleted, error_message
FROM framework_dev.etl.pipeline_run_events
WHERE pipeline_id LIKE 'customers%'
  AND event_type IN ('succeeded', 'failed')
ORDER BY event_time DESC
LIMIT 12;
```

Expected inserted / updated / deleted counts:

| Pipeline | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| `customers_autoloader_ingest` | 2 / 0 / 0 | 1 / 1 / 0 | 0 / 0 / 0 |
| `customers_silver_full_snapshot` | 2 / 0 / 0 | 1 / 1 / 0 | 0 / 0 / 0 |
| `customers_gold` | 2 / 0 / 0 | 1 / 1 / 0 | 0 / 0 / 0 |
| `customers_gold_scd2` | 2 / 0 / 0 | 2 / 1 / 0 | 0 / 0 / 0 |

SCD2 inserts two rows in run 2: the new version of 1001, and 1003. Its one
update expires the old version of 1001.

The test passes when the row counts, values, and run log match these tables.

## Alternative: deploy and run from your computer

Use this for quick iteration instead of steps 2 and 3. It creates a personal
copy of the job that runs as you:

```powershell
databricks bundle validate --strict -t dev --profile $profileName
databricks bundle deploy -t dev --profile $profileName
databricks bundle run load_group_customers_daily -t dev --profile $profileName --only customers_autoloader_ingest,customers_silver_full_snapshot,customers_gold,customers_gold_scd2
```

Tables belong to the identity that first creates them. Do not switch between
the CI copy and your personal copy without a reset, or the second identity can
fail on permissions.

## Troubleshooting

| Problem | Cause and fix |
|---|---|
| `CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE` in `customers_autoloader_ingest` | The landing folder is empty on the first run. Upload the first file and run again. |
| The same error in `orders_autoloader_ingest` | The full job was started, not only the customers tasks. Use the step 3 request, or upload an orders file. |
| `source data contains duplicate merge key values` | Two unread files contain the same customer. In dev, reset and upload one file per run. |
| A changed file is ignored | Auto Loader reads each file name once. Upload it under a new name. |
| `schema location predates the declaration` | The column types changed after the first run. Reset dev. |
| `PERMISSION_DENIED` or `INSUFFICIENT_PERMISSIONS` | Check the grants in [Before you start](#before-you-start) for the identity that runs the job. |
| Silver or Gold tasks are skipped | An earlier task failed. Fix that one first, then use **Repair run**. |

Do not upload `customers_incremental_duplicate.csv` to this folder. It is for
a separate test and makes every later run fail until you reset.

## Reset (dev only)

**This permanently deletes the dev customer tables and their load history.**
Run it only when that data is disposable and no job is running. Always reset
the tables and the checkpoint together. Otherwise rows are missing or old
files are not loaded again.

1. Drop the tables in the SQL editor:

   ```sql
   DROP TABLE IF EXISTS framework_dev.etl.brz_customers;
   DROP TABLE IF EXISTS framework_dev.etl.slv_customers;
   DROP TABLE IF EXISTS framework_dev.etl.gld_customer_summary;
   DROP TABLE IF EXISTS framework_dev.etl.gld_dim_customer_scd2;
   ```

2. Delete the Auto Loader state:

   ```powershell
   databricks fs rm "$volume/_framework/customers_autoloader_ingest" --recursive --profile $profileName
   ```

3. List the landing folder, then remove each file you no longer need:

   ```powershell
   databricks fs ls "$volume/landing/customers" --profile $profileName
   databricks fs rm "$volume/landing/customers/<file-name>.csv" --profile $profileName
   ```

The run log keeps its rows. Use `job_run_id` to tell old and new runs apart.

## Test in staging

Deploy with environment `staging`, then repeat the steps with these changes:

- `framework_dev` becomes `framework_staging` in the volume path, SQL, and
  grants.
- The job name ends with `staging-load-group-customers_daily`.

Do not use these test files in `prod`.
