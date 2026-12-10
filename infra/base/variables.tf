variable "region" {
  description = "Región de AWS donde vive todo el pipeline."
  type        = string
  default     = "us-east-1"
}

variable "project" {
  description = "Nombre del proyecto; prefijo de los recursos y valor de la etiqueta project."
  type        = string
  default     = "orders-pipeline"
}

variable "budget_limit_usd" {
  description = "Tope mensual de gasto para la alarma de AWS Budgets."
  type        = number
  default     = 10
}

variable "budget_email" {
  description = "Correo que recibe los avisos de AWS Budgets. Va en el .env como TF_VAR_budget_email; el Makefile lo carga."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email debe ser un correo válido."
  }
}

variable "vpc_cidr" {
  description = "Rango de IPs de la VPC privada donde corren MSK Serverless y la Lambda del producer."
  type        = string
  default     = "10.20.0.0/16"
}

variable "landing_expiration_days" {
  description = "Días que se guardan los archivos crudos de Firehose en landing/ antes de borrarse."
  type        = number
  default     = 30
}
