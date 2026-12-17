# Terraform workspace bootstrap on AWS

Use this guide when the existing Databricks workspace is hosted on AWS. The
current Terraform provider configuration can create Unity Catalog resources in
the workspace, but its committed `azurerm` backend is Azure-specific and must
not be used for an AWS deployment.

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

## 2. Prepare the AWS remote-state backend

Keep Terraform state outside the repository. Ask the AWS platform owner to
provide:

- A dedicated private S3 bucket for Terraform state.
- Bucket versioning, server-side encryption, restricted public access, and an
  approved retention/lifecycle policy.
- Least-privilege access to the state bucket for the Terraform identity.
- A dedicated DynamoDB table for state locking if the selected Terraform
  version requires it.

Do not use an application-data bucket as the Terraform state bucket.

Create an AWS-specific backend configuration outside Git. Replace the
placeholders with the approved account values:

```hcl
bucket         = "<terraform-state-bucket>"
key            = "databricks-framework/platform.tfstate"
region         = "<aws-region>"
encrypt        = true
use_lockfile   = true
profile        = "<approved-aws-profile>"
```

Terraform 1.10 and later support S3 native state locking through
`use_lockfile`. If the organization standardizes on an older Terraform version,
ask the AWS platform owner for the approved DynamoDB locking configuration and
document the migration plan. Do not mix locking mechanisms without a reviewed
backend migration.

The AWS credentials used for the S3 backend and the Databricks credentials used
by the Databricks provider are separate authentication flows.

## 3. Use an AWS-specific Terraform backend

The committed Terraform backend is:

```hcl
backend "azurerm" {}
```

An AWS deployment requires a separate Terraform root or an AWS-specific
distribution of the root that declares:

```hcl
backend "s3" {}
```

Do not switch the backend block in place after state has been created without
performing a reviewed `terraform init -migrate-state`. Keep the Azure and AWS
state roots separate if both deployment variants will be maintained.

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

## 6. Validate and apply Terraform

From the AWS-specific Terraform root:

```powershell
terraform init -reconfigure '-backend-config=backend.hcl'
terraform fmt -check -recursive .
terraform validate
terraform plan -out=platform.tfplan
terraform show platform.tfplan
terraform apply platform.tfplan
terraform output environment_resources
```

Review the complete plan before applying. Confirm that all changes are scoped
to the intended metastore and existing workspace. The resources use
`prevent_destroy`; do not remove it to simplify cleanup.

## 7. Align the framework with Terraform output

Use `terraform output environment_resources` to update:

- `config/environments/dev.yaml`
- `config/environments/staging.yaml`
- `config/environments/prod.yaml`

For each environment:

- Map each layer to the output `schema_name`.
- Set `control_schema` to the same output `schema_name`.
- Set `storage_root` to the output `framework_root`.
- Set connections and file-arrival triggers to that environment's landing
  paths.

For example, staging should use:

```yaml
control_schema: framework_staging.etl
storage_root: /Volumes/framework_staging/etl/files/_framework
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

## 9. CI/CD on AWS

The deployment workflow should use separate protected GitHub environments:

- `staging`
- `prod`

Databricks deployment should use short-lived GitHub-to-Databricks workload
identity federation when available. Terraform state access requires a separate
AWS OIDC/federated-role trust relationship; do not assume Databricks federation
also grants access to the AWS state bucket.

The production workflow must:

1. Validate the code and generated jobs.
2. Run `terraform validate` and create a reviewable plan.
3. Wait for production approval before apply.
4. Validate and deploy the `prod` Bundle target.
5. Run a post-deployment identity or smoke check.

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
