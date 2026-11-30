# Implementation Handoff

## Current checkpoint

- Latest completed increment: managed Gold materialized views.
- Commit: `6262aa4` (`Add managed Gold materialized views`).
- Working tree should be clean before continuing.

## Verified

- `uv run python -m pytest tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - 53 tests passed.
- `uv run python -m ruff check databricks_metadata_etl tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - Passed.
- `uv run python -m mypy databricks_metadata_etl jobs`
  - Passed for 32 source files.
- Generated load-group job files are current.
- The opt-in live materialized-view harness is documented and previously passed
  on `DB_DEV`; it has not been rerun from this handoff checkpoint.

## Next increment: CI/CD baseline

Add a GitHub Actions workflow that runs:

1. `uv sync --frozen --group dev`
2. `uv run pytest`
3. `uv run ruff check .`
4. `uv run python -m mypy databricks_metadata_etl jobs`
5. `uv run python -m databricks_metadata_etl.orchestration.generator --check`
6. `databricks bundle validate -t dev`

Keep live jobs and deployments approval-gated. Do not include Databricks
credentials or run production-impacting commands in ordinary pull-request
checks.

## Subsequent roadmap

1. Extend quality gates to Silver incremental strategies, ordered Bronze, and
   Auto Loader.
2. Add referential-integrity quality rules.
3. Implement changed-key SCD2 recomputation.
4. Add protected staging/production promotion and operational notifications.
5. Add production-hardening decisions for identities, retention, control-table
   publication, and support ownership.

## Continuation checklist

1. Run `git status --short` and confirm the repository is clean.
2. Start the CI/CD baseline above.
3. Commit the CI workflow after local/static validation.
4. Update this file with the new commit and verified commands before moving to
   the next increment.
