variable "project" {
  description = "Nombre del proyecto. Debe ser el mismo que en infra/base."
  type        = string
  default     = "orders-pipeline"
}

variable "catalog" {
  description = "Catálogo de Unity Catalog donde viven bronze, silver y gold."
  type        = string
  default     = "orders"
}

variable "warehouse_auto_stop_minutes" {
  description = "Minutos sin consultas antes de que el SQL warehouse se apague y deje de cobrar."
  type        = number
  default     = 10
}
