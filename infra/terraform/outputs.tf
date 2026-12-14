output "environment_resources" {
  description = "Unity Catalog names and standard volume paths for the framework environments."
  value = {
    for environment, config in var.environments : environment => {
      catalog               = config.catalog
      schema                = config.schema
      schema_name           = "${config.catalog}.${config.schema}"
      volume                = config.volume
      volume_name           = "${config.catalog}.${config.schema}.${config.volume}"
      volume_path           = "/Volumes/${config.catalog}/${config.schema}/${config.volume}"
      framework_root        = "/Volumes/${config.catalog}/${config.schema}/${config.volume}/_framework"
      customer_landing_path = "/Volumes/${config.catalog}/${config.schema}/${config.volume}/landing/customers/"
      order_landing_path    = "/Volumes/${config.catalog}/${config.schema}/${config.volume}/landing/orders/"
    }
  }
}
