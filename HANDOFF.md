# Implementation Handoff

## Current checkpoint

- Handoff updated 2026-12-17.
- The repository owner reports that the Bundle was successfully deployed via
  GitHub Actions to `dev`, `staging`, and `prod`; the production environment
  paused for confirmation before proceeding.
- Bundle-managed job names are being updated to include `${bundle.target}`.
  The generator and static job definitions have changed locally, but the
  workspace will show the new names only after redeploying each target.
- AWS is the currently configured cloud for Terraform. The Azure Terraform
  guide is reference-only.
- The latest reported Terraform run refreshed all nine Databricks resources
  and found no changes. The setup status below is based on the deployment
  owner's report; rerun the workflow after relevant configuration changes.
- The manually triggered Terraform workflow accepts `staging` or `prod` and
  runs init, validate, and plan. AWS OIDC, S3 remote state and locking,
  Databricks OAuth M2M, Unity Catalog permissions, and Databricks Terraform
  provider v1.146.0 are reported working.
- The Terraform plan workflow writes a concise plan result to the GitHub Actions
  run summary. A separate pull-request workflow checks Terraform formatting
  and validation without cloud credentials or remote-state access.
- Local `terraform fmt -check`, backend-disabled initialization, and
  `terraform validate` passed after formatting the Terraform root.
- The PR validation workflow has not yet run on GitHub. It triggers on pull
  requests changing `infra/terraform/**` or either Terraform workflow; push the
  branch and open/update a matching PR to verify the hosted run.
- Automatic Terraform apply is disabled. The Terraform workflow does not
  deploy framework code or jobs.
- All nine Terraform-managed resources share this state:
  `s3://brico-terraform-state-prod/databricks-framework/platform.tfstate`.
- Each of `dev`, `staging`, and `prod` has a catalog, schema, and managed
  volume. Do not remove the `prevent_destroy` safeguards.
- Documentation updated for this state:
  `docs/terraform-deployment-aws.md`,
  `docs/cicd-deployment-setup.md`, and
  `docs/terraform-deployment.md`.

## Previously verified framework checks

These checks were completed before the Terraform status update; they were not
rerun as part of the documentation changes:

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

## Recommended next work: verify deployment safeguards

The infrastructure setup and plan are working, and baseline Terraform CI
checks are in place. Recommended next steps, ordered to add value without
enabling deployment risk:

1. Verify the Terraform pull-request validation in GitHub Actions:
   - Push the Terraform CI changes to a branch and open a pull request against
     `main` (or update an existing pull request with those changes).
   - Ensure the pull request changes a file under `infra/terraform/` or either
     `.github/workflows/terraform-plan.yml` or
     `.github/workflows/terraform-validate.yml`; these are the workflow's path
     filters, so unrelated pull requests do not start this check.
   - In the pull request's **Checks** tab or the repository's **Actions** tab,
     confirm **Terraform Validation** completes successfully. It checks
     formatting with `terraform fmt -check -recursive .`, initializes the
     providers without a remote backend, and runs `terraform validate`.
   - If it fails, inspect the failing step, fix the configuration, push the
     correction, and confirm the pull-request check passes on the new commit.
     This workflow uses no cloud credentials and does not create a Terraform
     plan or apply infrastructure changes.
2. Configure and verify production approval rules before any deployment
   automation.
3. Review AWS IAM and Unity Catalog permissions.
4. Consider a manually triggered Terraform apply only when infrastructure
   changes are ready to be managed through GitHub Actions and the required
   review/approval controls are in place.

Keep automatic apply disabled unless there is a separate, explicit decision
to enable it. Continue to review every plan; a no-change plan is a baseline,
not a guarantee about future changes.
The PR checks intentionally omit remote planning because that would require
cloud state and provider credentials; add it only after those access boundaries
are explicitly reviewed.

## Current deployment boundaries

- Terraform changes Unity Catalog catalogs, schemas, and volumes only. It does
  not deploy framework code or Databricks jobs.
- Terraform state access uses AWS OIDC; the Databricks provider currently uses
  OAuth M2M. These are separate authentication flows.
- The Terraform plan workflow is manually triggered and does not apply.
- Bundle deployment is a separate manual workflow
  (`.github/workflows/databricks-bundle-deploy.yml`) with environment-specific
  targets. Production requires approval through the `prod` GitHub environment.
- Do not add credentials or secret values to source, documentation, or logs.

See [AWS Terraform setup](docs/terraform-deployment-aws.md) and
[CI/CD deployment status and next steps](docs/cicd-deployment-setup.md) for
the current configuration and recommendations.

## Subsequent roadmap

1. Review production approvals and least-privilege AWS/Unity Catalog access.
2. Decide whether to add a manually triggered apply after the safeguards are
   verified.
3. Keep Bundle deployment, operational notifications, and production
   hardening as separately reviewed work.

## Continuation checklist

1. Run `git status --short` and preserve unrelated worktree changes.
2. For documentation-only updates, run `git diff --check`.
3. For workflow changes, validate the YAML and inspect the resulting plan
   behavior; do not enable apply as an incidental change.
4. Update this file with verified results after completing the next increment.

Current unblocked hardening work is complete. The deterministic tests now prove
that a failed quality rule blocks the target write for both batch CSV Bronze
processing and Auto Loader micro-batch processing.
