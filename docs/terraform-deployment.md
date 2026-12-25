# Azure Terraform workspace bootstrap (reference only)

This guide is retained for a possible Azure deployment and does not describe
the active setup. AWS is currently configured for Terraform, including the S3
remote state backend and GitHub Actions authentication. For the current
configuration and reported successful plan, follow
[Terraform workspace setup on AWS](terraform-deployment-aws.md).

This project uses Terraform to create the Unity Catalog foundation for three
logical environments in one existing Azure Databricks workspace. The temporary
environment boundary is a separate catalog for each environment:

```text
environment  catalog        schema  volume
dev          framework_dev  etl     files
staging      framework_staging etl  files
prod         framework_prod etl     files
```

Each catalog contains its own schema and managed volume. These names are
configurable, but the catalog, schema, and volume must remain distinct between
environments. Terraform does not create or resize the Azure Databricks workspace,
metastore, cloud storage, identities, or network, and it does not deploy
framework code or jobs.

When separate staging and production workspaces become available, move each
environment to its approved workspace without changing the catalog-based
environment model unless the organization also approves new catalog names.

Use the existing Databricks Asset Bundles to validate and deploy framework
files and jobs after the Unity Catalog objects are ready. For now, all three
Bundle targets can point to the same workspace while using different catalogs.
Keep shared-workspace infrastructure and Databricks data-platform resources in
separate Terraform projects if you later need to provision Azure resources.

## 1. Prepare the workspace and identity

Before running Terraform, an administrator should:

1. Confirm the existing Azure Databricks workspace is attached to the correct
   Unity Catalog metastore. Confirm that the metastore has a managed storage
   location; the managed volumes below use that location.
2. Ensure the shared workspace has Unity Catalog enabled and the caller can
   access it.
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
   approved principal and group names. Catalogs alone do not isolate the
   environments: never grant staging or developer identities access to the
   production catalog.

The Terraform identity and the Bundle deployment/job identities may differ.
Prefer separate staging and production deployment principals and separate
job run-as principals. Do not grant production catalog or volume permissions
to developer identities by default.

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
specific and are not included in this repository. See
[CI/CD deployment prerequisites](cicd-deployment-setup.md) for the GitHub
environment, Databricks federation, and Windows Terraform validation steps.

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

The example names `framework_dev`, `framework_staging`, and `framework_prod` are
replaceable. Use names approved for the organization, and ensure that all three
environment catalogs remain distinct. Every environment config must reference
its own catalog. In particular, staging must not reuse the development catalog
or volume.

## 5. Align framework configuration and deploy

The output `environment_resources` provides the `catalog.schema` identifier,
three-part volume name, and paths. Update the locations in:

- `config/environments/dev.yaml`
- `config/environments/staging.yaml` (`staging` is the test environment)
- `config/environments/prod.yaml`

For each environment, use the output's `schema_name` for the layer mappings
and `control_schema`; `framework_root` for `storage_root`; and `volume_path`
followed by `/landing` for `landing_root` and file-arrival triggers. Keep
credentials out of these YAML files.

Confirm that the dev, staging, and prod Bundle targets point to the existing
shared workspace. If the targets already point to that workspace, only the
environment-specific Unity Catalog locations need to differ. Then validate and
deploy the existing Bundle targets, beginning with development:

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

Use `-t staging` for the test environment and `-t prod` only after the
organization's production approval gate is in place. Terraform does not
replace Bundle validation, deployment, or production approvals.

## Moving to separate workspaces later

The catalog-oriented configuration supports a later workspace split:

1. Provision and attach each approved workspace to the intended Unity Catalog
   metastore.
2. Apply the production and staging Terraform configuration against their
   respective workspaces and state backends.
3. Change `staging.workspace.host` and `prod.workspace.host` in the Bundle
   configuration.
4. Use separate deployment identities and federation policies for the new
   workspace targets.
5. Verify grants, storage paths, jobs, and triggers before promoting any data.

Keep the same catalog names if possible so pipeline metadata and data contracts
remain stable. If data must move between workspaces or metastores, plan that as
a reviewed migration; Terraform resource names alone do not migrate table data.

## Ownership and cleanup

Terraform owns only the catalogs, schemas, and managed volumes declared here.
It does not own tables, files, pipeline state, jobs, or workspace settings.
Do not run `terraform destroy` against a live environment. Because all
environments initially share one workspace, identity permissions and approved
deployment boundaries are essential: the catalogs provide data separation, not
workspace-level compute or administration isolation. The state backend, Unity
Catalog permissions, and production approval process should be tested before
enabling automated apply.

## References

- [Databricks Terraform provider for Azure Databricks](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/terraform/)
- [Terraform `databricks_catalog` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/catalog.md)
- [Terraform `databricks_schema` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/schema.md)
- [Terraform `databricks_volume` resource](https://github.com/databricks/terraform-provider-databricks/blob/main/docs/resources/volume.md)
