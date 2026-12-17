variable "workspace_host" {
  description = "HTTPS URL of the existing Databricks workspace."
  type        = string

  validation {
    condition     = can(regex("^https://[^/]+$", var.workspace_host))
    error_message = "workspace_host must be an HTTPS workspace URL without a trailing slash or path."
  }
}

variable "environments" {
  description = "Unity Catalog objects to create for development, test/staging, and production."
  type = map(object({
    catalog      = string
    schema       = string
    volume       = string
    storage_root = optional(string)
  }))

  validation {
    condition     = toset(keys(var.environments)) == toset(["dev", "staging", "prod"])
    error_message = "environments must define exactly dev, staging (the test environment), and prod."
  }

  validation {
    condition = alltrue([
      for environment in values(var.environments) :
      trimspace(environment.catalog) != "" &&
      trimspace(environment.schema) != "" &&
      trimspace(environment.volume) != "" &&
      (environment.storage_root == null ||
      can(regex("^s3://[^/]+(?:/.*)?$", environment.storage_root)))
    ])
    error_message = "Each environment must provide non-empty catalog, schema, and volume names; storage_root, when set, must be an s3:// URI."
  }

  validation {
    condition = length(distinct([
      for environment in values(var.environments) : environment.catalog
    ])) == length(var.environments)
    error_message = "Each environment must use a distinct catalog."
  }
}
