environments = {
  dev = {
    catalog      = "framework_dev"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://dbstorage-prod-ad08ngbiiq/uc/c22fb133-e1be-44ca-bc22-7a17154604c3/edb45b93-668a-4063-b5cd-1f8e2cc70013"
  }
  staging = {
    catalog      = "framework_staging"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://dbstorage-prod-ad08ngbiiq/uc/c22fb133-e1be-44ca-bc22-7a17154604c3/edb45b93-668a-4063-b5cd-1f8e2cc70013"
  }
  prod = {
    catalog      = "framework_prod"
    schema       = "etl"
    volume       = "files"
    storage_root = "s3://dbstorage-prod-ad08ngbiiq/uc/c22fb133-e1be-44ca-bc22-7a17154604c3/edb45b93-668a-4063-b5cd-1f8e2cc70013"
  }
}
