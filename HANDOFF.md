# Implementation Handoff

## Current checkpoint

- Latest completed increment: deterministic Bronze quality failure boundaries.
- Feature commit: `81da98f` (`Harden Bronze quality failure boundaries`).
- Latest checkpoint commit: `cb55d20` (`Synchronize implementation handoff`).
- Remote `origin/main` includes through `0833110`; local hardening commits are
  ready for the next explicit push.
- Working tree should be clean before continuing.

## Verified

- `uv run python -m pytest tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - 53 tests passed.
- `uv run python -m ruff check databricks_metadata_etl tests/test_materialized_view.py tests/test_gold.py tests/test_orchestration.py`
  - Passed.
- `uv run pytest`
  - 238 tests passed after Bronze failure-boundary coverage.
- `uv run python -m pytest tests/test_bronze_ingestion.py tests/test_autoloader_ingestion.py`
  - 44 tests passed.
- `uv run python -m ruff check databricks_metadata_etl jobs tests`
  - Passed.
- `uv run python -m mypy databricks_metadata_etl jobs`
  - Passed for 32 source files.
- Generated load-group job files are current.
- `.github/workflows/ci.yml` parses as YAML and its command sequence passes
  locally.
- `databricks bundle validate --strict -t dev` passed with the explicit
  non-secret placeholder variables defined in the workflow.
- The opt-in live materialized-view harness is documented and previously passed
  on `DB_DEV`; it has not been rerun from this handoff checkpoint.

## Next increment: protected staging/production promotion

The local framework roadmap is complete through changed-key recomputation. The
next step depends on deployment and governance decisions:

1. Confirm GitHub Actions is the deployment authority and select protected
   GitHub environment names for staging and production.
2. Add `staging` and `prod` Databricks Bundle targets, hosts, approved
   environment mappings, and non-secret Bundle variable names.
3. Configure OIDC/workload identity or another approved short-lived
   authentication method; do not add static Databricks tokens.
4. Add a manually dispatched or release-gated workflow that validates first and
   deploys only the selected target.
5. Require explicit human approval for production and document rollback.

Do not implement or run a deployment workflow until the target hosts, identity
model, environment names, and authorized approvers are confirmed.

Approved decisions as of 2026-11-30:

- Deployment authority: GitHub Actions.
- Authentication direction: direct GitHub OIDC federation to Databricks for
  Bundle deployment; separate Azure OIDC is needed only if Terraform state is
  accessed from automation.
- Production trigger: manual workflow dispatch with protected environment
  approval.
- Static Databricks tokens are not approved.
- Staging Bundle target: `staging` on the `DB_DEV` workspace.
  Staging uses `alekscatalog/aleksschema/alexvolume`.
- Production Bundle target: `prod` on the same Databricks workspace host as
  `DB_DEV`. Production uses `prod_catalog/prod_schema/prod_vol`.
- The staging and production Bundle targets and environment mappings are
  implemented locally but have not been deployed.

Still required from the deployment owner:

- confirmation of the recommended GitHub environment names `staging` and
  `prod`, and the authorized production approver(s);
- Databricks deployment service-principal application/numeric IDs and the
  approved GitHub environment variable names; no Databricks client secret is
  needed for the planned federation flow;
- Azure identity and environment variable names only if Terraform state access
  is automated.

See [CI/CD deployment prerequisites](docs/cicd-deployment-setup.md) for the
step-by-step setup, including recovery from the Windows Terraform provider
execution block.

Keep live deployments approval-gated. The committed CI workflow intentionally
does not contain Databricks credentials or perform workspace mutations.

## Subsequent roadmap

1. Add operational notifications after a deployment authority is selected.
2. Add production-hardening decisions for identities, retention, control-table
   publication, and support ownership.

## Continuation checklist

1. Run `git status --short` and confirm the repository is clean.
2. Resolve the promotion decisions above.
3. Commit the Bundle targets and environment mappings, then implement the
   deployment workflow without connecting to or changing a live workspace
   during review.
4. Update this file with the new commit and verified commands before moving to
   the next increment.

Current unblocked hardening work is complete. The deterministic tests now prove
that a failed quality rule blocks the target write for both batch CSV Bronze
processing and Auto Loader micro-batch processing.
