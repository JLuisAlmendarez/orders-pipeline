# Llave propia para cifrar el bucket (1 USD al mes). Con una llave propia se puede
# dar acceso a Firehose y a Databricks solo a lo que necesitan, y Trivy no marca
# el bucket por usar la llave genérica de AWS.

resource "aws_kms_key" "lake" {
  description             = "Cifrado del bucket ${var.project}-lake"
  enable_key_rotation     = true
  deletion_window_in_days = 7
}

resource "aws_kms_alias" "lake" {
  name          = "alias/${var.project}-lake"
  target_key_id = aws_kms_key.lake.key_id
}
