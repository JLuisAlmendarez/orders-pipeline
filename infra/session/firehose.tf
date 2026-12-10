# Firehose: lee el topic orders de MSK y escribe archivos en s3://<bucket>/landing/orders/.
# Sin compresión y con un salto de línea después de cada mensaje: un pedido JSON por línea,
# que es lo que lee Auto Loader en Databricks (ingest_bronze.py).

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${var.project}-orders"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_stream" "firehose_s3" {
  name           = "DestinationDelivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

resource "aws_kinesis_firehose_delivery_stream" "orders" {
  name        = "${var.project}-orders"
  destination = "extended_s3"

  msk_source_configuration {
    msk_cluster_arn = aws_msk_serverless_cluster.main.arn
    topic_name      = "orders"

    authentication_configuration {
      connectivity = "PRIVATE"
      role_arn     = local.base.firehose_role_arn
    }
  }

  extended_s3_configuration {
    role_arn   = local.base.firehose_role_arn
    bucket_arn = local.base.lake_bucket_arn

    prefix              = "landing/orders/"
    error_output_prefix = "landing/errors/!{firehose:error-output-type}/"
    buffering_interval  = var.firehose_buffer_seconds
    buffering_size      = var.firehose_buffer_mb
    compression_format  = "UNCOMPRESSED"

    processing_configuration {
      enabled = true
      processors {
        type = "AppendDelimiterToRecord"
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose_s3.name
    }
  }

  # El topic debe existir y el clúster debe permitir la conexión privada antes de crear el stream.
  depends_on = [
    aws_lambda_invocation.create_topic,
    aws_msk_cluster_policy.firehose,
  ]
}
