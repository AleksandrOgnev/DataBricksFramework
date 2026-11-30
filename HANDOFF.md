# Implementation Handoff

## Current checkpoint

- Latest completed increment: baseline GitHub Actions CI.
- Commit: `7ec96bb` (`Add baseline GitHub Actions CI`).
- Working tree should be clean before continuing.

## Verified

- `uv run python -m pytest tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - 53 tests passed.
- `uv run python -m ruff check databricks_metadata_etl tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - Passed.
- `uv run python -m mypy databricks_metadata_etl jobs`
  - Passed for 32 source files.
- `uv run pytest`
  - 219 tests passed after the CI workflow was added.
- Generated load-group job files are current.
- `.github/workflows/ci.yml` parses as YAML and its command sequence passes
  locally.
- `databricks bundle validate --strict -t dev` passed with the explicit
  non-secret placeholder variables defined in the workflow.
- The opt-in live materialized-view harness is documented and previously passed
  on `DB_DEV`; it has not been rerun from this handoff checkpoint.

## Next increment: quality-gate parity

Extend the existing quality engine to Silver incremental strategies first, then
ordered Bronze and Auto Loader. Start by tracing the rejection points and write
contracts:

1. Inspect `silver.py`, `bronze.py`, and `autoloader.py` where definitions with
   quality rules are rejected.
2. Identify the outgoing DataFrame and final pre-commit write boundary for each
   strategy.
3. Apply quality only before the target mutation or stream write.
4. Preserve fail/warn/quarantine semantics; reject quarantine where a strategy
   could interpret diverted rows as deletions.
5. Add focused processor tests before running the existing live harnesses.

Keep live deployments approval-gated. The committed CI workflow intentionally
does not contain Databricks credentials or perform workspace mutations.

## Subsequent roadmap

1. Add referential-integrity quality rules.
2. Implement changed-key SCD2 recomputation.
3. Add protected staging/production promotion and operational notifications.
4. Add production-hardening decisions for identities, retention, control-table
   publication, and support ownership.

## Continuation checklist

1. Run `git status --short` and confirm the repository is clean.
2. Start the quality-gate parity increment above.
3. Commit the implementation, tests, and directly related documentation.
4. Update this file with the new commit and verified commands before moving to
   the next increment.
