# Implementation Handoff

## Current checkpoint

- Latest completed increment: quality gates across ingestion paths.
- Commit: `95ded1a` (`Add quality gates across ingestion paths`).
- Working tree should be clean before continuing.

## Verified

- `uv run python -m pytest tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - 53 tests passed.
- `uv run python -m ruff check databricks_metadata_etl tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - Passed.
- `uv run python -m mypy databricks_metadata_etl jobs`
  - Passed for 32 source files.
- `uv run pytest`
  - 224 tests passed after quality-gate parity.
- Generated load-group job files are current.
- `.github/workflows/ci.yml` parses as YAML and its command sequence passes
  locally.
- `databricks bundle validate --strict -t dev` passed with the explicit
  non-secret placeholder variables defined in the workflow.
- The opt-in live materialized-view harness is documented and previously passed
  on `DB_DEV`; it has not been rerun from this handoff checkpoint.

## Next increment: referential-integrity quality rules

Implement one typed, metadata-validated referential-integrity rule:

1. Define the allowed rule parameters, including a governed input-table alias
   and referenced column.
2. Resolve only metadata-declared table inputs; never accept an arbitrary SQL
   expression or unqualified physical table name.
3. Evaluate missing references in the outgoing DataFrame without joining
   duplicate source rows into the write frame.
4. Support `warn`, `fail`, and `quarantine` where the surrounding write
   permits quarantine.
5. Add metadata validation, SQL-generation, aggregation, and failure-boundary
   tests.

Keep live deployments approval-gated. The committed CI workflow intentionally
does not contain Databricks credentials or perform workspace mutations.

## Subsequent roadmap

1. Implement changed-key SCD2 recomputation.
2. Add protected staging/production promotion and operational notifications.
3. Add production-hardening decisions for identities, retention, control-table
   publication, and support ownership.

## Continuation checklist

1. Run `git status --short` and confirm the repository is clean.
2. Start the referential-integrity increment above.
3. Commit the implementation, tests, and directly related documentation.
4. Update this file with the new commit and verified commands before moving to
   the next increment.
