# CI/CD deployment status and next steps

AWS is the currently configured cloud for Terraform. The manually triggered
GitHub Actions Terraform workflow accepts `staging` or `prod`, authenticates to
AWS with OIDC for S3 state access, authenticates to Databricks with OAuth M2M,
and runs Terraform init, validate, and plan. It writes the concise plan result
to the workflow summary. A separate pull-request workflow runs `terraform fmt`
and `terraform validate` without initializing the remote backend or using cloud
credentials. The latest reported plan refreshed all nine Databricks resources
and found no changes. Automatic Terraform apply is disabled.

The AWS OIDC authentication workflow separately verifies the assumed AWS
identity and Terraform state object access. A successful Terraform plan does
not deploy framework code or jobs; that remains a separate Bundle workflow
responsibility.

## Current status

| Area | Status |
| --- | --- |
| GitHub Actions | Working |
| AWS OIDC authentication | Working |
| AWS S3 remote state and locking | Working |
| Databricks OAuth M2M | Working |
| Unity Catalog permissions | Working |
| Databricks Terraform provider v1.146.0 | Working |
| Terraform plan | No changes |
| Automatic Terraform apply | Disabled |

Terraform manages a catalog, schema, and volume for each of the `dev`,
`staging`, and `prod` environments. All nine resources use this shared state:

```text
s3://brico-terraform-state-prod/databricks-framework/platform.tfstate
```

## Recommended improvements

1. Production approval safeguards were confirmed by the repository owner on
   2026-12-20: only authorized reviewers are configured, self-review is
   prevented, deployments are restricted to `main`, and administrator bypass
   is disabled. The repository owner also confirmed that the `prod` environment
   supplies variables and secrets to deployment.
2. The repository owner confirmed that AWS IAM and Unity Catalog permissions
   were reviewed on 2026-12-20.
3. Consider a manually triggered Terraform apply only when ready to manage
   changes through GitHub Actions. Keep automatic apply disabled.

## Bundle deployment

[Databricks Bundle deployment](../.github/workflows/databricks-bundle-deploy.yml)
is a separate manual workflow. It takes a `dev`, `staging`, or `prod` input,
runs `databricks bundle validate -t <target>`, then
`databricks bundle deploy -t <target>`. It never runs jobs or pipelines, and
it is not triggered by Terraform or pushes.

It authenticates with OAuth M2M through the `DATABRICKS_CLIENT_ID` and
`DATABRICKS_CLIENT_SECRET` secrets of the matching GitHub environment. Each
GitHub environment (`dev`, `staging`, `prod`) must also define:

- Variable `DATABRICKS_HOST`.
- Required variables: `AUTOLOADER_SOURCE_PATH`, `AUTOLOADER_CHECKPOINT_LOCATION`,
  `AUTOLOADER_SCHEMA_LOCATION`, `AUTOLOADER_TARGET_CATALOG`,
  `AUTOLOADER_TARGET_SCHEMA`, `AUTOLOADER_TARGET_TABLE`, `BRONZE_SOURCE_PATH`,
  `BRONZE_TARGET_CATALOG`, `BRONZE_TARGET_SCHEMA`, `BRONZE_TARGET_TABLE`, and
  `BRONZE_STATE_TABLE`.
- Optional variables: `AUTOLOADER_DEFINITION_PATH`,
  `AUTOLOADER_QUALITY_RESULTS_TABLE`, `BRONZE_DEFINITION_PATH`, and
  `BRONZE_QUALITY_RESULTS_TABLE`. Leave them unset to use bundle defaults.

The repository owner confirmed that the `prod` environment has authorized
required reviewers, prevents self-review, and restricts deployments to `main`
(2026-12-20), and later confirmed that administrator bypass is disabled. The
repository owner also confirmed that the `prod` environment supplies variables
and secrets to deployment. The approval gate was exercised for the reported
production deployment.

Bundle-managed job names include the target, for example
`dev-metadata-bronze-autoloader`, `staging-metadata-bronze-autoloader`, and
`prod-metadata-bronze-autoloader`. Generated load-group jobs use the same
`${bundle.target}-` prefix. Redeploy each target to apply a job-name change;
this code change does not rename jobs in the workspace by itself.

## 1. Create protected GitHub environments

A repository administrator can configure these under the repository's
**Settings > Environments**:

1. Create an environment named `staging`.
2. Create an environment named `prod`.
3. Restrict both environments to deployments from the `main` branch.
4. For `prod`, add the authorized production approver(s) as required reviewers,
   enable **Prevent self-review**, and disallow administrator bypass where the
   GitHub plan and repository policy allow it.
5. Add staging reviewers only if required by the release policy.

Required reviewers can be people or teams with access to the repository. The
production approver list must be approved by the deployment owner; this guide
does not assume who is authorized. GitHub plan and repository visibility can
affect which environment protections are available. If a protection setting is
unavailable, resolve the plan or repository-policy limitation rather than
relying on an unprotected production deployment.

A workflow job must declare the matching environment (for example,
`environment: prod`) to receive its protection rules and environment-scoped
variables. The OIDC policy subject must use the exact environment name.

## 2. Configure Databricks workload identity federation

For a future Bundle deployment workflow, Databricks workload identity
federation is an option that avoids a long-lived client secret or PAT. The
current Terraform workflow instead uses the configured Databricks OAuth M2M
flow. Do not replace or duplicate the working authentication configuration
without reviewing the workflow and federation policies.

Ask a Databricks account administrator and workspace administrator to:

1. Create dedicated Databricks service principals for deployment. Prefer
   separate staging and production principals so their permissions can be
   isolated.
2. Add each service principal to the intended workspace and grant only the
   workspace, Bundle, job, and Unity Catalog permissions required for its
   environment. Do not grant the production principal to developer identities.
3. Record each service principal's **application/client ID** and numeric
   service-principal ID, plus the Databricks account ID and workspace host.
   These IDs are identifiers, not client secrets. Keep them out of source code
   unless stored as approved non-secret configuration.
4. Create a federation policy for each principal in the Databricks account
   console: **User management > Service principals > select the principal >
   Credentials & secrets > Federation policies > Create policy**.
5. Configure the policy with:
   - Issuer: `https://token.actions.githubusercontent.com`
   - Audience: the Databricks audience used by the CLI/workflow. Databricks
     recommends the Databricks account ID; the policy and requested token
     audience must match.
   - Subject: the exact GitHub OIDC `sub` for this repository and environment.

For this repository, the name-based subjects are expected to resemble:

```text
repo:AleksandrOgnev/DataBricksFramework:environment:staging
repo:AleksandrOgnev/DataBricksFramework:environment:prod
```

Do not copy these strings without checking the repository's actual OIDC subject.
GitHub's subject format can include immutable numeric IDs for newer, renamed,
or transferred repositories. Databricks matches the configured subject
exactly.

## 3. Current GitHub environment configuration

The working Terraform plan workflow uses Databricks OAuth M2M. The GitHub
environments provide `DATABRICKS_HOST` as a variable and
`DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` as secrets. The workflow
sets `DATABRICKS_AUTH_TYPE=oauth-m2m`. The AWS role ARN is supplied through the
`AWS_ROLE_ARN` environment variable; keep all secret values out of the
repository and documentation.

The CI workflow runs tests, lint, type checking, and generated-job checks
without Databricks credentials on every pull request. Bundle validation runs
as a separate job after those checks, only for pushes to `main` and manual
dispatches on `main`; pull requests and manual runs from other branches do not
receive Databricks credentials. Configure a GitHub environment named `dev`
with `DATABRICKS_HOST` as a variable and `DATABRICKS_CLIENT_ID` and
`DATABRICKS_CLIENT_SECRET` as secrets. Use a least-privilege identity scoped
to development, and configure environment protection rules if approval is
required before the job accesses those credentials. The dev target host and
the environment's `DATABRICKS_HOST` must refer to the same workspace.

### Repair and redeploy the CI-managed dev Bundle

The manual **Deploy Databricks Bundle** workflow authenticates with the
`DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` in the selected GitHub
environment. To update the existing CI-owned dev deployment, use the same
`dev` environment and the same CI service-principal credentials that own that
deployment. Do not use a personal Databricks profile for this redeploy.

In **Settings > Environments > dev > Environment variables**, configure these
Bundle variables. Use a CI-specific target and checkpoint so the CI copy does
not share writable state with a personal smoke-test job:

| Variable | Value |
| --- | --- |
| `AUTOLOADER_SOURCE_PATH` | `/Volumes/framework_dev/etl/files/landing/customers/` |
| `AUTOLOADER_CHECKPOINT_LOCATION` | `/Volumes/framework_dev/etl/files/_framework/ci_customers_autoloader/checkpoint` |
| `AUTOLOADER_SCHEMA_LOCATION` | `/Volumes/framework_dev/etl/files/_framework/ci_customers_autoloader/schema` |
| `AUTOLOADER_TARGET_CATALOG` | `framework_dev` |
| `AUTOLOADER_TARGET_SCHEMA` | `etl` |
| `AUTOLOADER_TARGET_TABLE` | `brz_customers_autoloader_ci_smoke` |
| `BRONZE_SOURCE_PATH` | `/Volumes/framework_dev/etl/files/landing/customers/` |
| `BRONZE_TARGET_CATALOG` | `framework_dev` |
| `BRONZE_TARGET_SCHEMA` | `etl` |
| `BRONZE_TARGET_TABLE` | `brz_customers_ci_batch_smoke` |
| `BRONZE_STATE_TABLE` | `brz_customers_ci_batch_smoke_state` |

The target tables must be unused and distinct from any personal test targets.
Keep the checkpoint and schema locations separate and durable. These are
non-secret values; do not change or copy credentials while configuring them.
Keep `AUTOLOADER_DEFINITION_PATH` and `BRONZE_DEFINITION_PATH` unset to use the
Bundle defaults. The workflow omits these overrides when unset, preserving
the default workspace paths instead of passing empty strings. Quality-results
table variables are optional and may remain unset.

After the workflow change is merged to `main` and the `dev` variables are
configured:

1. Confirm the existing `DATABRICKS_CLIENT_ID` secret belongs to the CI service
   principal that owns the deployment. Never print or paste the secret value.
2. Open **Actions > Deploy Databricks Bundle > Run workflow**, select branch
   `main` and environment `dev`, then start the workflow.
3. Confirm **Validate bundle** and **Deploy bundle** both succeed. This updates
   the CI-owned Bundle deployment; it does not start the Auto Loader job.
4. In Databricks Jobs, inspect the CI-owned `dev-metadata-bronze-autoloader`
   task parameters and confirm the Volume source, checkpoint, schema, and
   target values before manually running it.

Do not run the old CI job while its parameters are empty or point at the former
catalog. Bundle deployments are identity-scoped in development mode, so a
redeploy with a personal profile can create or update a different copy rather
than repairing the CI-owned one.

The separate AWS OIDC workflow also uses GitHub environment variables for its
role ARN and AWS region. It obtains short-lived AWS credentials through
GitHub's OIDC token; this does not replace the Databricks OAuth M2M
credentials.

For a future Bundle deployment using Databricks workload identity federation,
configure `DATABRICKS_HOST` and `DATABRICKS_CLIENT_ID` as environment variables,
set `DATABRICKS_AUTH_TYPE=github-oidc`, grant the job `id-token: write`, and
reference the matching GitHub environment. Do not mix this optional future
configuration with the current OAuth M2M workflow. Validate the Bundle target
and identity before permitting a deployment, and require production approval.

## 4. AWS OIDC for Terraform state

The active Terraform backend is AWS S3, not Azure Storage. The Terraform
workflow uses GitHub OIDC to assume the configured AWS role and access the S3
state and lock object. Keep the AWS role's trust policy scoped to the intended
repository and GitHub environments, and grant only the required bucket/key
permissions. Databricks OAuth M2M is a separate provider authentication flow.

The Azure deployment guide is retained as reference material only; Azure is
not the currently configured cloud for Terraform. Do not configure Azure
backend credentials or change the active backend as part of this AWS setup.

## 5. Optional local Terraform validation on Windows

The reported GitHub Actions plan has successfully refreshed the resources and
found no changes. For an independent local configuration check, use the
approved AWS and Databricks authentication setup. These commands skip backend
initialization and do not create or apply a plan:

```powershell
Set-Location C:\Repo\DB\infra\terraform
terraform version
terraform fmt -check -recursive .
terraform init -backend=false -lockfile=readonly
terraform validate
```

`terraform validate` checks the configuration and provider schema locally. It
does not validate AWS permissions, remote state access, or a live deployment.
The workflow's successful plan is the reported verification of those
integrations.

## Follow-up checklist

- [x] Add Terraform plan summaries to GitHub Actions.
- [x] Add pull-request `fmt` and `validate` checks without cloud credentials.
- [ ] Consider a read-only PR plan only after reviewing credential access and
      approval boundaries.
- [x] Verify `prod` required reviewers, self-review prevention, and `main`
      branch restriction (confirmed by the repository owner on 2026-12-20).
- [x] Disable administrator bypass for `prod` (confirmed by the repository
      owner on 2026-12-20).
- [x] Confirm the `prod` environment supplies variables and secrets to Bundle
      deployment (confirmed by the repository owner on 2026-12-20).
- [x] Review AWS IAM and Unity Catalog permissions (confirmed by the repository
      owner on 2026-12-20).
- [ ] Keep automatic Terraform apply disabled; consider manual apply only after
      review and approval.
- [x] Complete a manual Bundle deployment to `prod`; the approval gate was
      exercised and the deployment succeeded.
- [ ] Verify Bundle deployment environment variables and workspace access.

## References

- [Databricks: Enable workload identity federation for GitHub Actions](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-github)
- [Databricks: Configure a federation policy](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/oauth-federation-policy)
- [GitHub: Manage deployment environments](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
- [GitHub: Configure OpenID Connect in AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)
- [Terraform: S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3)
- [Terraform: `init`](https://developer.hashicorp.com/terraform/cli/commands/init) and [`validate`](https://developer.hashicorp.com/terraform/cli/commands/validate)
