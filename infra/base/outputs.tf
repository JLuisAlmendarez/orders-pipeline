# infra/session y la configuración de Databricks leen estos valores.

output "region" {
  value = var.region
}

output "lake_bucket" {
  description = "Nombre del bucket del lake."
  value       = aws_s3_bucket.lake.bucket
}

output "lake_bucket_arn" {
  value = aws_s3_bucket.lake.arn
}

output "lake_kms_key_arn" {
  value = aws_kms_key.lake.arn
}

output "private_subnet_ids" {
  description = "Subredes privadas para MSK Serverless y la Lambda."
  value       = aws_subnet.private[*].id
}

output "kafka_security_group_id" {
  value = aws_security_group.kafka.id
}

output "producer_lambda_role_arn" {
  value = aws_iam_role.producer_lambda.arn
}

output "firehose_role_arn" {
  value = aws_iam_role.firehose.arn
}

output "workflow_role_arn" {
  description = "Rol de ejecución del workflow de MWAA Serverless."
  value       = aws_iam_role.workflow.arn
}
