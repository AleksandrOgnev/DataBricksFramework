# CI/CD deployment prerequisites

This guide covers the setup required before adding or running a deployment
workflow. It does not create GitHub environments, identities, federation
policies, or a deployment workflow, and it does not deploy to a Databricks
workspace.

The existing GitHub Actions workflow runs validation only. The Bundle targets
are named `staging` and `prod`; use those exact names for the corresponding
GitHub environments so the workflow environment and OIDC subject stay aligned.
The `staging` and `prod` targets currently point to the same Databricks
workspace host as `dev`, so confirm that is intentional before enabling
deployment.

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

For Bundle deployment, prefer GitHub's OIDC token directly with Databricks
workload identity federation. This uses short-lived tokens and does not require
a Databricks client secret, PAT, or an Azure login step.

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

## 3. Add GitHub environment variables

Under each GitHub environment's **Environment variables**, configure:

| Variable | Value |
| --- | --- |
| `DATABRICKS_HOST` | The approved workspace URL for that environment. |
| `DATABRICKS_CLIENT_ID` | That environment's Databricks service principal application/client ID. |

Set `DATABRICKS_AUTH_TYPE=github-oidc` in the deployment job's workflow
environment. It is not a secret. The job also needs `permissions: id-token:
write` and must reference the matching GitHub environment. Keep
`contents: read` unless the workflow has a separately approved need for more
permissions.

Do not create a Databricks client-secret or PAT GitHub secret for this flow.
After the deployment workflow is implemented, first run a validation-only
workflow and a Databricks identity check such as `databricks current-user me`.
Then validate the selected Bundle target before allowing a staging deployment.
Production deployment must remain manual and wait for the `prod` environment
approval.

## 4. Azure OIDC is separate and optional for Bundle deployment

The direct Databricks federation above is sufficient for a Bundle deployment.
The Terraform example uses an Azure Storage backend, so automating Terraform
against that backend would also require a separate Azure workload identity
federation setup:

1. Create or select an Entra application/service principal for Terraform state
   access.
2. Add a federated credential scoped to this repository and the intended
   GitHub environment, using GitHub's issuer and the Azure token-exchange
   audience `api://AzureADTokenExchange`.
3. Grant the identity `Storage Blob Data Contributor` only on the Terraform
   state container.
4. Provide the approved `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, and
   `AZURE_SUBSCRIPTION_ID` identifiers to the workflow as environment
   variables, and configure the Terraform AzureRM backend for OIDC.

Do not add Azure OIDC variables or an Azure login step to a Bundle-only
deployment job unless that job actually needs Azure APIs or Terraform state
access. Do not store client secrets or storage keys in GitHub or this
repository. Confirm the Azure federation subject and backend settings with the
Azure platform owner before automating Terraform.

## 5. Finish local Terraform validation on Windows

The last recorded `terraform validate` attempt was blocked because Windows
denied access to the cached Databricks provider executable. This does not
establish that the Terraform configuration is invalid. The following
initialization skips the remote backend, uses the committed provider lock file,
and does not contact or change a live workspace:

```powershell
Set-Location C:\Repo\DB\infra\terraform
terraform version
terraform fmt -check -recursive .
terraform init -backend=false -lockfile=readonly
terraform validate
```

If `init` or `validate` again reports **Access is denied** for
`terraform-provider-databricks`, do not disable antivirus, SmartScreen,
AppLocker, or other execution controls, and do not run the executable from an
unverified source. Give the exact error, provider version, and executable path
to the Windows security/platform administrator. Ask them to verify the
provider against the Terraform Registry and the hashes in
`infra/terraform/.terraform.lock.hcl`, then use the organization's approved
allowlisting or provider-mirror process. Rerun the commands above after the
approved remediation. Keep the lock file unchanged unless a reviewed provider
upgrade is intended.

`terraform validate` checks the configuration and provider schema locally. It
does not validate Azure permissions, remote state access, or a live deployment.
Do not run `terraform plan` or `apply` as part of this validation-only step.

## Setup checklist for the deployment owner

- [ ] Confirm `staging` and `prod` as the GitHub environment names.
- [ ] Name the authorized production reviewer(s) and configure the `prod`
      protection rules.
- [ ] Confirm the workspace host and destination catalog/schema/volume for
      each target.
- [ ] Create and assign the Databricks deployment service principal(s), grant
      least-privilege access, and record their application and numeric IDs.
- [ ] Create and verify the Databricks federation policies for the exact GitHub
      OIDC subjects and audience.
- [ ] Add `DATABRICKS_HOST` and `DATABRICKS_CLIENT_ID` to each GitHub
      environment.
- [ ] Complete Windows Terraform validation, or obtain approval for an
      organization-managed runner/provider mirror.
- [ ] Implement the deployment workflow only after the above items are
      confirmed; keep production manual and approval-gated.

## References

- [Databricks: Enable workload identity federation for GitHub Actions](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-github)
- [Databricks: Configure a federation policy](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/oauth-federation-policy)
- [GitHub: Manage deployment environments](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
- [GitHub: Configure OpenID Connect in Azure](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-azure)
- [Terraform: AzureRM backend authentication](https://developer.hashicorp.com/terraform/language/backend/azurerm)
- [Terraform: `init`](https://developer.hashicorp.com/terraform/cli/commands/init) and [`validate`](https://developer.hashicorp.com/terraform/cli/commands/validate)
