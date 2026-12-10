variable "project" {
  description = "Nombre del proyecto. Debe ser el mismo que en infra/base: los permisos de IAM apuntan al clúster con este nombre."
  type        = string
  default     = "orders-pipeline"
}

variable "lambda_zip" {
  description = "Zip de la Lambda del producer; lo arma `make lambda-package`."
  type        = string
  default     = "../../build/producer-lambda.zip"
}

variable "producer_count" {
  description = "Pedidos por invocación de la Lambda si el evento no trae count."
  type        = number
  default     = 50000
}

variable "firehose_buffer_seconds" {
  description = "Cada cuántos segundos Firehose escribe un archivo en S3 (60 a 900)."
  type        = number
  default     = 60
}

variable "firehose_buffer_mb" {
  description = "Tamaño máximo de cada archivo que escribe Firehose, en MB."
  type        = number
  default     = 64
}
