# Implementation Handoff

## Current checkpoint

- Handoff updated 2026-12-25.
- **Table settings moved out of GitHub (2026-12-25, not deployed yet).** The
  root Bundle now contains only generated load-group jobs and needs no
  variables. The standalone Auto Loader job was removed, and the ordered-batch
  job moved to `bronze_bundle/`. Environments define a `landing_root`, so a new
  table needs only a definition and a load-group entry. Tests, lint, type
  checks, and the generator check pass locally; `databricks bundle validate`
  has not been run against the workspace.
- **Staging and prod locations corrected.** Their environment files now use the
  Terraform-managed `framework_staging.etl` and `framework_prod.etl`. They
  previously pointed to `alekscatalog.aleksschema` and
  `prod_catalog.prod_schema`. Data already loaded there is not migrated.
- **Next:** deploy `dev`, then follow `docs/test-customers-load.md`.
- The deployment notes below, up to 2026-12-20, describe the earlier state.
- The repository owner reports that the Bundle was successfully deployed via
  GitHub Actions to `dev`, `staging`, and `prod`; the production environment
  paused for confirmation before proceeding. The production deployment
  completed successfully, as did a subsequent production redeployment.
- The Bundle was redeployed successfully to `dev`, `staging`, and `prod`
  from the commit updating job names to include `${bundle.target}`. Actual
  job names in the Databricks workspace have not been independently checked.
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
- The Terraform PR validation workflow passed on GitHub (reported 2026-12-20).
  It triggers on pull requests changing `infra/terraform/**` or either
  Terraform workflow.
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

1. **Done — Terraform pull-request validation passed** in GitHub Actions
   (reported 2026-12-20). The check covers formatting, backend-disabled
   initialization, and `terraform validate`; it does not create a plan or
   apply infrastructure changes.
2. **Done — production Bundle approval safeguards verified**, as confirmed by
   the repository owner on 2026-12-20: only authorized reviewers are
   configured, self-review is prevented, and deployments are restricted to
   `main`; administrator bypass is disabled for `prod`. The reported
   production Bundle deployment paused for approval and subsequently completed
   successfully. The repository owner also confirmed that the `prod`
   environment supplies variables and secrets to deployment.
   - **Terraform apply approval verification: Not applicable yet (pending
     workflow implementation).** When an apply workflow is implemented, verify
     its job explicitly uses the protected `prod` environment. A plan-only
     workflow does not change infrastructure and cannot verify the apply
     approval gate.
   - See [protected GitHub environment setup](docs/cicd-deployment-setup.md)
     for the repository configuration guidance.
3. **Done — AWS IAM and Unity Catalog permissions reviewed**, as confirmed by
   the repository owner on 2026-12-20.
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

1. Verify administrator-bypass and production-only credential settings if
   required by policy.
2. Consider operational notifications and monitoring as separately reviewed
   framework work.
3. Decide whether to add a manually triggered apply when infrastructure
   changes are ready and the safeguards are verified.

## Continuation checklist

1. Run `git status --short` and preserve unrelated worktree changes.
2. For documentation-only updates, run `git diff --check`.
3. For workflow changes, validate the YAML and inspect the resulting plan
   behavior; do not enable apply as an incidental change.
4. Update this file with verified results after completing the next increment.

Current unblocked hardening work is complete. The deterministic tests now prove
that a failed quality rule blocks the target write for both batch CSV Bronze
processing and Auto Loader micro-batch processing.
