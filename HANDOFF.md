# Implementation Handoff

## Current checkpoint

- Latest completed increment: referential-integrity quality rules.
- Commit: `96a9b02` (`Add referential integrity quality rules`).
- Working tree should be clean before continuing.

## Verified

- `uv run python -m pytest tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - 53 tests passed.
- `uv run python -m ruff check databricks_metadata_etl tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - Passed.
- `uv run python -m mypy databricks_metadata_etl jobs`
  - Passed for 32 source files.
- `uv run pytest`
  - 231 tests passed after referential-integrity support.
- Generated load-group job files are current.
- `.github/workflows/ci.yml` parses as YAML and its command sequence passes
  locally.
- `databricks bundle validate --strict -t dev` passed with the explicit
  non-secret placeholder variables defined in the workflow.
- The opt-in live materialized-view harness is documented and previously passed
  on `DB_DEV`; it has not been rerun from this handoff checkpoint.

## Next increment: changed-key Gold SCD2 recomputation

Implement a safe changed-key SCD2 strategy without assuming changed rows can be
recomputed from unrelated current target state:

1. Inspect `framework/scd2.py`, `framework/gold.py`, target history metadata,
   and the current window/full recompute behavior.
2. Define the refresh input contract for identifying changed business keys.
3. Keep target version/effective-time behavior deterministic and reject
   ambiguous same-key changes.
4. Preserve `delete_policy` semantics and quality fail-before-write behavior.
5. Add SQL-generation and processor tests, then an opt-in live harness.

Keep live deployments approval-gated. The committed CI workflow intentionally
does not contain Databricks credentials or perform workspace mutations.

## Subsequent roadmap

1. Add protected staging/production promotion and operational notifications.
2. Add production-hardening decisions for identities, retention, control-table
   publication, and support ownership.

## Continuation checklist

1. Run `git status --short` and confirm the repository is clean.
2. Start the changed-key Gold SCD2 increment above.
3. Commit the implementation, tests, and directly related documentation.
4. Update this file with the new commit and verified commands before moving to
   the next increment.
