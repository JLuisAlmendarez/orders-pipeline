output "producer_function_name" {
  description = "Lambda que invoca `make aws-load` y el workflow de MWAA Serverless."
  value       = aws_lambda_function.producer.function_name
}

output "workflow_arn" {
  description = "Workflow de MWAA Serverless que arranca `make aws-run`."
  value       = awscc_mwaaserverless_workflow.orders.workflow_arn
}

output "msk_cluster_arn" {
  value = aws_msk_serverless_cluster.main.arn
}

output "firehose_stream_name" {
  value = aws_kinesis_firehose_delivery_stream.orders.name
}

output "landing_path" {
  description = "Carpeta de S3 donde Firehose deja los pedidos; --landing de ingest_bronze.py."
  value       = "s3://${local.base.lake_bucket}/landing/orders/"
}
