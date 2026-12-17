terraform {
  required_version = ">= 1.6.0, < 2.0.0"

  backend "s3" {
    bucket       = "brico-terraform-state-prod"
    key          = "databricks-framework/platform.tfstate"
    region       = "eu-north-1"
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

provider "databricks" {
  host = var.workspace_host
}

resource "databricks_catalog" "environment" {
  for_each = var.environments

  name           = each.value.catalog
  isolation_mode = "ISOLATED"
  storage_root   = each.value.storage_root
  comment        = "Unity Catalog boundary for the ${each.key} framework environment."

  properties = {
    environment = each.key
    managed_by  = "terraform"
    system      = "metadata-etl-framework"
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "databricks_schema" "environment" {
  for_each = var.environments

  catalog_name = databricks_catalog.environment[each.key].name
  name         = each.value.schema
  comment      = "Framework data and control schema for ${each.key}."

  lifecycle {
    prevent_destroy = true
  }
}

resource "databricks_volume" "environment" {
  for_each = var.environments

  catalog_name = databricks_catalog.environment[each.key].name
  schema_name  = databricks_schema.environment[each.key].name
  name         = each.value.volume
  volume_type  = "MANAGED"
  comment      = "Framework landing and checkpoint files for ${each.key}."

  lifecycle {
    prevent_destroy = true
  }
}
