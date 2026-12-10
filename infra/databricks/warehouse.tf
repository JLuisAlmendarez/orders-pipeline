# SQL warehouse para dbt: serverless, el más chico y que se apague rápido.
# Solo cobra (en DBUs, contra los créditos de la prueba) mientras está encendido.

resource "databricks_sql_endpoint" "dbt" {
  name                      = "${var.project}-dbt"
  cluster_size              = "2X-Small"
  min_num_clusters          = 1
  max_num_clusters          = 1
  auto_stop_mins            = var.warehouse_auto_stop_minutes
  enable_serverless_compute = true
  warehouse_type            = "PRO"
}
