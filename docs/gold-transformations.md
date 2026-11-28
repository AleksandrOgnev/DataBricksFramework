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
deletion, an idempotent replay, and rejection of a late change. All tables it
creates are dropped afterwards. Run it from the project root with a compatible
environment:

```powershell
$env:PYTHONPATH = (Get-Location).Path
uv run python tests\databricks_gold_integration.py
```

On 2026-11-28 this check passed on Serverless `DB_DEV`. Its first run found
that the initial SCD2 table creation failed the contract: Spark marks the
generated `true` current flag as non-nullable. Generated columns declared
nullable are now wrapped so that their nullability matches the contract.

## Future extensions

The implementation intentionally does not yet execute dependencies, resolve
environment-specific input mappings, refresh materialized views, or support
Gold incremental processing. Those responsibilities require the pipeline
orchestrator and control-plane run state.

