# Terraform workspace setup on AWS

AWS is the currently configured and validated Terraform deployment target.
The Terraform root uses the S3 backend and manages the Unity Catalog
development, staging, and production resources in the existing Databricks
workspace. Azure is not the active Terraform configuration.

## Current setup status

The latest reported Terraform run refreshed all nine Databricks resources and
found no differences:

| Component | Status |
| --- | --- |
| GitHub Actions | Working |
| AWS OIDC authentication | Working |
| AWS S3 remote state | Working |
| S3 state locking | Working |
| Databricks OAuth M2M | Working |
| Unity Catalog permissions | Working |
| Databricks Terraform provider v1.146.0 | Working |
| Terraform plan | No changes |
| Automatic Terraform apply | Disabled |

The three resources per environment are a catalog, schema, and managed volume.
All nine are tracked in one Terraform state:

```text
s3://brico-terraform-state-prod/databricks-framework/platform.tfstate
```

The current workflow is manually triggered for staging or production. It
initializes Terraform, validates the configuration, and creates a plan; it
does not apply changes. The workflow run and plan are the evidence for this
status. Re-run the workflow after infrastructure or provider changes to
confirm it remains current.

The initial deployment model is one AWS Databricks workspace with three
catalog-isolated environments:

```text
environment  catalog        schema  volume
dev          framework_dev  etl     files
staging      framework_staging etl  files
prod         framework_prod etl     files
```

Each catalog contains its own schema and managed volume. These names are
replaceable, but staging and production must never reuse the development
catalog or volume. Unity Catalog catalogs provide a data-governance boundary;
identity grants and deployment approvals provide the environment separation.

This guide does not create the AWS Databricks workspace, Unity Catalog
metastore, storage credentials, network, AWS account resources, identities, or
federation trust. Those are platform prerequisites. Databricks Asset Bundles
continue to own framework files and jobs.

## 1. Confirm the platform prerequisites

Ask the Databricks and AWS platform owners to confirm:

1. The existing AWS Databricks workspace is attached to the intended Unity
   Catalog metastore.
2. The metastore has an approved managed storage configuration. Managed volumes
   created by this project use that metastore configuration.
3. The Terraform identity can authenticate to the workspace and has the
   metastore privilege needed to create catalogs (`CREATE CATALOG`).
4. The Terraform identity can own or manage the created catalogs, schemas, and
   managed volumes.
5. Dedicated staging and production deployment principals and job run-as
   principals are available or approved for creation.
6. The production deployment principal and production job identity do not have
   access to development or staging resources unless a documented exception is
   approved.
7. Approved S3 catalog storage roots and the Unity Catalog storage credential,
   external location, and IAM permissions required to use them are available.

The Terraform identity only needs infrastructure privileges. It should not be
the same broad user or service principal used by normal data pipelines.

## 2. AWS remote-state backend

The active Terraform root is configured to store state outside the repository
in the following S3 location:

```text
s3://brico-terraform-state-prod/databricks-framework/platform.tfstate
```

The backend enables encryption and S3 native state locking with `use_lockfile`.
The Terraform workflow assumes an AWS role through GitHub OIDC. Keep the
bucket private and restrict access to the state and lock objects to the
Terraform identity. Do not use an application-data bucket for Terraform state.

The backend configuration is in `infra/terraform/main.tf`; do not create a
second backend root or migrate state for the current AWS deployment. AWS
backend authentication and Databricks provider authentication are separate
flows: GitHub OIDC provides AWS credentials, while Databricks OAuth M2M
authenticates the provider.

## 3. Backend configuration

The active root declares the S3 backend:

```hcl
backend "s3" {}
```

Do not change the backend or state key without a reviewed state migration.
The separate Azure guide is historical/reference guidance and is not the
active backend configuration.

The Databricks resources, variables, and outputs can remain the same:

- `databricks_catalog`
- `databricks_schema`
- `databricks_volume`

Only the state backend and approved authentication/configuration inputs differ.

## 4. Configure local authentication

Install Terraform 1.6 or later, the AWS CLI, and the Databricks CLI.

For the Terraform S3 backend, authenticate through the approved AWS mechanism,
such as AWS SSO:

```powershell
aws sso login --profile <approved-aws-profile>
aws sts get-caller-identity --profile <approved-aws-profile>
$env:AWS_PROFILE = "<approved-aws-profile>"
```

For Databricks, prefer Databricks CLI OAuth/U2M for local work:

```powershell
databricks auth login --host https://<workspace-host>
databricks auth describe
```

Set the workspace host only for the current PowerShell session if the Terraform
configuration requires it:

```powershell
$env:DATABRICKS_HOST = "https://<workspace-host>"
```

Do not place AWS secret keys, Databricks personal access tokens, or client
secrets in `.tfvars`, repository files, shell profiles, or workflow YAML. Use
the organization's approved short-lived workload identity for CI.

## 5. Configure the three environments

Copy the example variables to a local ignored file:

```powershell
Set-Location C:\Repo\DB\infra\terraform
Copy-Item terraform.tfvars.example terraform.tfvars
```

Set the existing workspace host and three distinct catalogs:

```hcl
workspace_host = "https://<workspace-host>"

environments = {
  dev = {
    catalog      = "framework_dev"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://<approved-unity-catalog-bucket>/framework_dev"
  }
  staging = {
    catalog      = "framework_staging"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://<approved-unity-catalog-bucket>/framework_staging"
  }
  prod = {
    catalog      = "framework_prod"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://<approved-unity-catalog-bucket>/framework_prod"
  }
}
```

The storage roots are placeholders. If the metastore's managed/default storage
root is valid and approved, the fields can be omitted. In the current failure
case, explicit storage roots are required because Databricks reports that the
metastore storage root URL does not exist. Register the S3 locations and grant
the catalog-creation identity the required Unity Catalog and AWS permissions
before retrying.

The resulting volume paths are:

```text
/Volumes/framework_dev/etl/files
/Volumes/framework_staging/etl/files
/Volumes/framework_prod/etl/files
```

Catalogs can share a metastore and workspace while remaining separate governed
objects. Never use overlapping landing or checkpoint paths between
environments.

## 6. Validate and plan Terraform

The GitHub Actions Terraform plan workflow is manually triggered, selects either
the `staging` or `prod` GitHub environment, and runs Terraform init, validate,
and plan. It adds a concise plan result to the workflow summary and does not
run `terraform apply`. A separate PR workflow runs `terraform fmt` and
`terraform validate` without cloud credentials or remote-state access. To
validate locally, use the approved AWS and Databricks identities and run these
commands from the Terraform root:

```powershell
Set-Location C:\Repo\DB\infra\terraform
terraform init
terraform fmt -check -recursive .
terraform validate
terraform plan -out=platform.tfplan
terraform show platform.tfplan
terraform output environment_resources
```

The latest reported plan found no changes after refreshing all nine resources.
Review any future plan before considering deployment. Automatic apply is
disabled; any future apply should be explicitly run by an authorized operator
after review and approval. The resources use `prevent_destroy`; do not remove
it to simplify cleanup.

## 7. Align the framework with Terraform output

Use `terraform output environment_resources` to update:

- `config/environments/dev.yaml`
- `config/environments/staging.yaml`
- `config/environments/prod.yaml`

For each environment:

- Map each layer to the output `schema_name`.
- Set `control_schema` to the same output `schema_name`.
- Set `storage_root` to the output `framework_root`.
- Set `landing_root` to the output `volume_path` followed by `/landing`, and the
  file-arrival triggers to that folder.

For example, staging should use:

```yaml
control_schema: framework_staging.etl
storage_root: /Volumes/framework_staging/etl/files/_framework
landing_root: /Volumes/framework_staging/etl/files/landing
```

Keep credentials out of environment YAML.

Confirm that all `dev`, `staging`, and `prod` Bundle targets currently use the
same approved AWS workspace host, then validate and deploy development:

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Deploy staging only after development is verified. Deploy production only
through an approved, manually triggered, production-protected workflow.

## 8. Enforce environment permissions

Catalog separation is effective only when Unity Catalog grants enforce it.
Apply least-privilege grants to approved groups and identities:

| Identity | Expected access |
| --- | --- |
| Development principal | `framework_dev` only |
| Staging deployment principal | Staging workspace resources and `framework_staging` |
| Staging job identity | `framework_staging` |
| Production deployment principal | Production workspace resources and `framework_prod` |
| Production job identity | `framework_prod` |

A job identity generally needs `USE CATALOG`, `USE SCHEMA`, and the object-level
privileges required to create or update framework-managed targets. Add
`READ VOLUME` and `WRITE VOLUME` only where the jobs require them.

The starter Terraform currently creates objects but does not manage grants
until the approved group and service-principal names are available. Do not
enable unattended deployment before these grants are recorded and reviewed.

## 9. CI/CD status and next steps

The current Terraform workflow is manually triggered and uses separate
GitHub environments:

- `staging`
- `prod`

The Terraform plan workflow uses AWS OIDC for S3 state access and Databricks
OAuth M2M for the provider. These are separate authentication flows. Its
successful plan does not enable automatic apply or deploy framework code and
jobs; those remain separate from Terraform.

Recommended improvements, in order:

1. Configure and verify production approval rules before any production
   deployment automation.
2. Review AWS IAM and Unity Catalog permissions.
3. Consider a manually triggered Terraform apply only when infrastructure
   changes are ready to be managed through GitHub Actions. Keep automatic
   apply disabled unless there is a separate, approved decision to enable it.

Continue to review every plan. A no-change plan is a useful baseline, not a
guarantee that future changes are safe.

## 10. Move to separate workspaces later

When separate AWS workspaces become available:

1. Provision and attach each workspace to the approved metastore.
2. Give each environment its own Terraform state key or state root.
3. Apply the dev, staging, or production catalog configuration to the
   corresponding workspace.
4. Change the relevant Bundle target's `workspace.host`.
5. Update the identity and federation configuration for that workspace.
6. Verify grants, storage paths, jobs, and triggers before promoting data.

Keep the same catalog names where possible. Changing a Bundle workspace host
does not migrate table data; any cross-workspace or cross-metastore data move
requires a separate reviewed migration plan.

## Ownership and cleanup

Terraform owns only the catalogs, schemas, and managed volumes declared in this
project. It does not own the AWS Databricks workspace, metastore, S3 state
bucket, tables, pipeline state, Bundle jobs, or workspace settings.

Do not run `terraform destroy` against a live environment. Since all three
environments initially share one workspace, strict grants, separate identities,
and protected deployments are required.

## References

- [Databricks on AWS: Terraform provider](https://docs.databricks.com/aws/en/dev-tools/terraform/)
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Terraform S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3)
- [Terraform Databricks provider: authentication](https://registry.terraform.io/providers/databricks/databricks/latest/docs#authentication)
