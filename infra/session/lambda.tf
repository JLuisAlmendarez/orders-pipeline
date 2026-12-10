# Lambda del producer: publica el lote de pedidos en el topic orders de MSK.
# Corre dentro de la VPC privada (sin salida a internet); solo habla con MSK.

resource "aws_cloudwatch_log_group" "producer" {
  name              = "/aws/lambda/${var.project}-producer"
  retention_in_days = 7
}

resource "aws_lambda_function" "producer" {
  function_name    = "${var.project}-producer"
  description      = "Publica pedidos falsos en el topic orders de MSK Serverless"
  role             = local.base.producer_lambda_role_arn
  runtime          = "python3.12"
  architectures    = ["x86_64"]
  handler          = "lambda_handler.handler"
  filename         = var.lambda_zip
  source_code_hash = filebase64sha256(var.lambda_zip)
  memory_size      = 512
  # 50,000 pedidos tardan segundos; el margen cubre la espera de confirmaciones (FLUSH_TIMEOUT).
  timeout = 300

  vpc_config {
    subnet_ids         = local.base.private_subnet_ids
    security_group_ids = [local.base.kafka_security_group_id]
  }

  environment {
    variables = {
      KAFKA_AUTH      = "iam"
      KAFKA_BOOTSTRAP = aws_msk_serverless_cluster.main.bootstrap_brokers_sasl_iam
      TOPIC           = "orders"
      COUNT           = tostring(var.producer_count)
      FLUSH_TIMEOUT   = "120"
    }
  }

  depends_on = [aws_cloudwatch_log_group.producer]
}

# Crea el topic orders al levantar la sesión (MSK Serverless no lo crea solo),
# para que exista antes de crear Firehose, que lee de él.
resource "aws_lambda_invocation" "create_topic" {
  function_name = aws_lambda_function.producer.function_name
  input         = jsonencode({ setup = true })

  # Si cambia el clúster, el topic hay que crearlo de nuevo.
  triggers = {
    cluster = aws_msk_serverless_cluster.main.arn
  }
}
