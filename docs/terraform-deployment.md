# Terraform workspace bootstrap

This project uses Terraform to create the Unity Catalog foundation for one
existing Azure Databricks workspace. It creates a distinct catalog, schema, and
managed volume for `dev`, `staging` (the test environment), and `prod`.
Terraform does not create or resize the Azure Databricks workspace, metastore,
cloud storage, identities, or network, and it does not deploy framework code or
jobs.

Use the existing Databricks Asset Bundles to validate and deploy framework
files and jobs after the Unity Catalog objects are ready. Keep workspace
infrastructure and data-platform resources in separate Terraform projects if
you later need to provision Azure resources.

## 1. Prepare the workspace and identity

Before running Terraform, an administrator should:

1. Create the Azure Databricks workspace and attach it to the correct Unity
   Catalog metastore. Confirm that the metastore has a managed storage
   location; the managed volumes below use that location.
2. Ensure the workspace has Unity Catalog enabled and the caller can access it.
3. Select the identity that will run Terraform. For initial local development,
   an authorized user can sign in through Azure CLI. For automation, use the
   approved short-lived workload identity; do not put Databricks tokens,
   client secrets, or Azure keys in Terraform files.
4. Grant the Terraform identity the metastore privilege needed to create
   catalogs (`CREATE CATALOG`) and make it owner of the created catalogs. The
   identity must also be allowed to create schemas and volumes within them.
5. Decide which groups and job run-as identity should use each environment.
   Grant those principals least-privilege Unity Catalog access after creation.
   The job run-as principal generally needs `USE CATALOG`, `USE SCHEMA`,
   `CREATE TABLE` for framework-managed targets, and `READ VOLUME` /
   `WRITE VOLUME` for landing files and checkpoints. Scope grants separately
   for each environment; this starter does not manage grants without the
   approved principal and group names.

The Terraform identity and the Bundle deployment/job identities may differ.
Do not grant production permissions to developer identities by default.

## 2. Prepare remote Terraform state

Terraform state contains resource identifiers and configuration data. Keep it
outside the repository in a restricted Azure Storage container. The storage
account and container are prerequisites and are intentionally not provisioned
by this workspace-only configuration.

Ask the Azure platform owner to create a private storage account/container,
enable blob versioning and soft delete, and grant the Terraform identity
`Storage Blob Data Contributor` on the state container. Do not enable public
access. For local Azure CLI authentication, the caller must be signed in to the
subscription that can access this state storage.

Copy `backend.hcl.example` to `backend.hcl` and replace its placeholder names.
This local backend config is ignored by Git. A single remote state manages all
three catalogs; do not use Terraform CLI workspaces to separate the data
environments.

## 3. Install tools and configure local authentication

Install Terraform 1.6 or later, Azure CLI, and the Databricks CLI. From
PowerShell, sign in with the approved identity:

```powershell
az login
$env:DATABRICKS_AUTH_TYPE = "azure-cli"
$env:DATABRICKS_HOST = "https://<your-workspace-host>"
```

Set `DATABRICKS_HOST` to the same host used in `terraform.tfvars`. These
environment variables apply only to the current PowerShell session. Do not
save access tokens or secrets in a `.tfvars` file.

Azure CLI authentication is intended here for interactive local use. For CI,
configure Databricks OAuth/workload identity federation and Azure Storage
OIDC access according to the organization’s approved GitHub environment and
identity setup; the exact federated subject and client IDs are organization
specific and are not included in this repository.

## 4. Configure and apply Terraform

From `infra/terraform`:

```powershell
Copy-Item terraform.tfvars.example terraform.tfvars
Copy-Item backend.hcl.example backend.hcl
# Edit both local copies and replace every placeholder.
terraform init -backend-config=backend.hcl
terraform fmt -check
terraform validate
terraform plan -out=platform.tfplan
terraform show platform.tfplan
terraform apply platform.tfplan
terraform output environment_resources
```

Review the plan before applying. The resources use `prevent_destroy` and do
not enable force-destroy, to avoid accidental deletion of catalogs containing
data. Renaming or removing an environment requires a deliberate, reviewed
Terraform change.

The example names `framework_dev`, `framework_test`, and `framework_prod` are
placeholders. Use names approved for the organization, and ensure the
catalog/schema/volume names match the environment configuration used by the
framework.

## 5. Align framework configuration and deploy

The output `environment_resources` provides the `catalog.schema` identifier,
three-part volume name, and paths. Update the locations in:

- `config/environments/dev.yaml`
- `config/environments/staging.yaml` (`staging` is the test environment)
- `config/environments/prod.yaml`

For each environment, use the output's `schema_name` for the layer mappings
and `control_schema`; `framework_root` for `storage_root`; and the landing
paths for `connections` and file-arrival triggers. Keep credentials out of
these YAML files.

Update the workspace host in the Bundle target configuration to the new
workspace. Then validate and deploy the existing Bundle targets, beginning
with development:

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Use `-t staging` for the test environment and `-t prod` only after the
organization's production approval gate is in place. Terraform does not
replace Bundle validation, deployment, or production approvals.

## Ownership and cleanup

Terraform owns only the catalogs, schemas, and managed volumes declared here.
It does not own tables, files, pipeline state, jobs, or workspace settings.
Do not run `terraform destroy` against a live environment. The state backend,
Unity Catalog permissions, and production approval process should be tested
before enabling automated apply.

## References

- [Databricks Terraform provider for Azure Databricks](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/terraform/)
- [Terraform `databricks_catalog` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/catalog.md)
- [Terraform `databricks_schema` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/schema.md)
- [Terraform `databricks_volume` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/volume.md)
