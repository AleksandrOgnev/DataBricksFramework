# Development Databricks profile authentication

Use this guide to restore local authentication for the development Databricks
workspace. The preferred option is interactive OAuth, which avoids maintaining
a long-lived personal access token (PAT). Use a PAT only if your organization
approves it for local development.

The workspace host currently configured for the `dev` Bundle target is
`https://dbc-e9341b67-e1b3.cloud.databricks.com`. Confirm that this is the
intended workspace before signing in.

## Required access

Authentication proves which identity is connecting; it does not grant that
identity workspace, compute, or data permissions. Ask the workspace or Unity
Catalog administrator for only the access needed for your tasks:

| Task | Required access |
|---|---|
| Sign in with OAuth | A workspace identity with access to this workspace. |
| Create and use a PAT | PAT authentication enabled for the workspace and `CAN USE` PAT permission for your user. This permission allows you to create and use your own tokens; it does not grant workspace or data access. |
| Run Databricks Connect tests | Access to Serverless compute; `USE CATALOG` on `alekscatalog`; `USE SCHEMA` on `alekscatalog.aleksschema`; and `READ VOLUME` on `alekscatalog.aleksschema.alexvolume` when reading test input files. |
| Write test files or checkpoints to the development Volume | Also grant `WRITE VOLUME` on `alekscatalog.aleksschema.alexvolume`. |
| Create framework/test tables | Also grant `CREATE TABLE` on `alekscatalog.aleksschema`. For existing tables, grant the required `SELECT` and `MODIFY` privileges. Restrict destructive test cleanup to tables the developer owns or is explicitly allowed to drop. |
| Deploy or manage a Bundle job | Workspace access and the appropriate permissions to create or update the deployed job and its workspace files. To run an existing job, grant the applicable job run permission. |

These are development requirements, not a request for production access.
The Unity Catalog object names come from [dev.yaml](../config/environments/dev.yaml).
Grant additional permissions only when a specific command or job requires them.

## Option A: refresh the profile with OAuth (recommended)

In PowerShell, sign in to the workspace and save the OAuth profile under the
name used by your commands:

```powershell
databricks auth login `
  --host "https://dbc-e9341b67-e1b3.cloud.databricks.com" `
  --profile DEV_DB
```

Complete the browser sign-in as the intended development identity. The CLI
stores short-lived OAuth credentials and refreshes them as needed; it does not
require you to generate or paste a PAT. If `DEV_DB` already exists, select that
same profile name when prompted.

Verify the profile and identity:

```powershell
databricks auth profiles
databricks current-user me --profile DEV_DB
```

## Option B: create and configure a PAT (only if approved)

PATs are workspace-scoped credentials. Databricks recommends OAuth instead;
this repository's deployment guidance also does not approve static tokens for
automation. Do not use a personal PAT in CI/CD or production jobs.

### 1. Confirm PAT permission

If token creation is disabled or unavailable, ask a workspace administrator
to:

1. Enable personal access token authentication for this workspace.
2. Grant your user `CAN USE` under the workspace's personal-access-token
   permissions.
3. Keep the workspace's maximum token lifetime within organizational policy.

You do not need workspace-admin `CAN MANAGE` permission to create your own
token.

### 2. Generate a replacement token

In the development workspace:

1. Open your user menu, then **Settings** > **Developer**.
2. Beside **Access tokens**, select **Manage** > **Generate new token**.
3. Give it a clear name, such as `local-dev-cli`, and choose the shortest
   lifetime that fits your work and the workspace policy.
4. Choose only the API scopes required by the tools you will use. A PAT scope
   controls which API operations the token can call; it does not grant the
   underlying workspace, job, compute, or Unity Catalog permissions listed
   above. Do not grant the `authentication` scope unless the token must manage
   other tokens. If you cannot determine the minimum scopes for your CLI and
   Databricks Connect use, use OAuth or ask your administrator rather than
   selecting broad API access to work around an error.
5. Generate the token and copy it once to an approved secure location. Never
   put it in source control, a command-line argument, a script, a ticket, or
   chat.

See the official [PAT creation and scope guide](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/pat)
for current UI labels and API-scope details.

### 3. Replace the token in the CLI profile

Run the interactive configure command in PowerShell:

```powershell
databricks configure --profile DEV_DB
```

When prompted, enter the workspace host shown above and paste the new token at
the token prompt. Do not add the token as a command argument or print it in the
terminal. The profile is stored in the user's Databricks CLI configuration
(`%USERPROFILE%\.databrickscfg` by default); do not commit or share that file.

Verify that the profile authenticates as the expected user:

```powershell
databricks auth profiles
databricks current-user me --profile DEV_DB
```

After confirming the replacement works, revoke the expired token if it is
still listed. Revoke any token immediately if it may have been exposed.

## Profile-name note

This request names the profile `DEV_DB`, but several repository examples and
integration tests use `DB_DEV`. Profile names must match the name passed by
the command or by `DatabricksSession.builder.profile(...)`. Either authenticate
the exact name the caller uses, or update the caller intentionally; do not
assume one spelling is an alias for the other.

Bundle validation also requires values for the job variables that have no
defaults. This is separate from authentication. To validate structure only,
you can use non-secret placeholder values like CI does:

```powershell
$bundleVars = @(
  '--var', 'autoloader_source_path=/Volumes/ci/ci/validation',
  '--var', 'autoloader_checkpoint_location=/Volumes/ci/ci/checkpoint',
  '--var', 'autoloader_schema_location=/Volumes/ci/ci/schema',
  '--var', 'autoloader_target_catalog=ci_catalog',
  '--var', 'autoloader_target_schema=ci_schema',
  '--var', 'autoloader_target_table=ci_autoloader',
  '--var', 'bronze_source_path=/Volumes/ci/ci/input.csv',
  '--var', 'bronze_target_catalog=ci_catalog',
  '--var', 'bronze_target_schema=ci_schema',
  '--var', 'bronze_target_table=ci_bronze',
  '--var', 'bronze_state_table=ci_bronze_progress'
)
databricks bundle validate --profile DEV_DB -t dev @bundleVars
```

These example values are for validation only. Before deploying or running jobs,
replace them with approved development paths, catalog/schema names, and
dedicated tables. The CI workflow uses these placeholders in its credentialed
Bundle validation job, which runs only for pushes and manual dispatches on
`main`; pull-request checks do not require Databricks credentials. See the
[CI workflow](../.github/workflows/ci.yml) for the variable values and job
conditions.

## References

- [Databricks CLI authentication](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/authentication)
- [Personal access token permissions](https://learn.microsoft.com/en-us/azure/databricks/security/auth/api-access-permissions)
- [Manage and revoke personal access tokens](https://learn.microsoft.com/en-us/azure/databricks/admin/access-control/tokens)
