output "catalog" {
  value = databricks_catalog.orders.name
}

output "warehouse_http_path" {
  description = "Va en .env como DATABRICKS_HTTP_PATH para dbt."
  value       = databricks_sql_endpoint.dbt.odbc_params[0].path
}

output "job_url" {
  description = "Job de bronze + dbt en el workspace."
  value       = databricks_job.orders.url
}

output "landing_path" {
  description = "--landing de ingest_bronze.py."
  value       = "${local.lake_url}/landing/orders/"
}

output "checkpoint_path" {
  description = "--checkpoint de ingest_bronze.py."
  value       = "${local.lake_url}/checkpoints/bronze_orders/"
}
