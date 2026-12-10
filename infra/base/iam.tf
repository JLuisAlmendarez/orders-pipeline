# Roles que usan los servicios de infra/session. Viven aquí porque no cobran
# y así no se crean y borran en cada sesión.
#
# Los permisos de Kafka apuntan al clúster de MSK Serverless llamado var.project,
# que crea infra/session. MSK le agrega un UUID al ARN al crearlo; por eso el
# comodín va solo en esa parte.

locals {
  account_id  = data.aws_caller_identity.current.account_id
  msk_prefix  = "arn:aws:kafka:${var.region}:${local.account_id}"
  msk_cluster = "${local.msk_prefix}:cluster/${var.project}/*"
  msk_topic   = "${local.msk_prefix}:topic/${var.project}/*/orders"
  msk_group   = "${local.msk_prefix}:group/${var.project}/*/*"
}

# ---------------------------------------------------------------------------
# Lambda del producer: publica el lote de pedidos en el topic orders.
# ---------------------------------------------------------------------------

resource "aws_iam_role" "producer_lambda" {
  name               = "${var.project}-producer-lambda"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}

data "aws_iam_policy_document" "lambda_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

# Crear sus interfaces de red en la VPC y escribir logs en CloudWatch.
resource "aws_iam_role_policy_attachment" "producer_lambda_vpc" {
  role       = aws_iam_role.producer_lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

resource "aws_iam_role_policy" "producer_lambda_kafka" {
  name   = "kafka-escribir-orders"
  role   = aws_iam_role.producer_lambda.id
  policy = data.aws_iam_policy_document.producer_lambda_kafka.json
}

data "aws_iam_policy_document" "producer_lambda_kafka" {
  statement {
    sid = "Cluster"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
      # El producer usa enable.idempotence=True.
      "kafka-cluster:WriteDataIdempotently",
    ]
    resources = [local.msk_cluster]
  }

  statement {
    sid = "TopicOrders"
    actions = [
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:WriteData",
    ]
    resources = [local.msk_topic]
  }
}

# ---------------------------------------------------------------------------
# Firehose: lee el topic orders de MSK y deja los pedidos en s3://.../landing/orders/.
# ---------------------------------------------------------------------------

resource "aws_iam_role" "firehose" {
  name               = "${var.project}-firehose"
  assume_role_policy = data.aws_iam_policy_document.firehose_trust.json
}

data "aws_iam_policy_document" "firehose_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role_policy" "firehose" {
  name   = "msk-a-s3-landing"
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose.json
}

data "aws_iam_policy_document" "firehose" {
  statement {
    sid = "MskCluster"
    actions = [
      "kafka:GetBootstrapBrokers",
      "kafka:DescribeCluster",
      "kafka:DescribeClusterV2",
      "kafka-cluster:Connect",
    ]
    resources = [local.msk_cluster]
  }

  statement {
    sid = "MskTopic"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:DescribeTopicDynamicConfiguration",
      "kafka-cluster:ReadData",
    ]
    resources = [local.msk_topic]
  }

  statement {
    sid = "MskGroup"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = [local.msk_group]
  }

  statement {
    sid = "S3Bucket"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads",
    ]
    resources = [aws_s3_bucket.lake.arn]
  }

  statement {
    sid = "S3Landing"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:GetObject",
      "s3:PutObject",
    ]
    # landing/errors/ recibe los registros que Firehose no pudo entregar.
    resources = [
      "${aws_s3_bucket.lake.arn}/landing/orders/*",
      "${aws_s3_bucket.lake.arn}/landing/errors/*",
    ]
  }

  statement {
    sid = "KmsLake"
    actions = [
      "kms:Decrypt",
      "kms:GenerateDataKey",
    ]
    resources = [aws_kms_key.lake.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.amazonaws.com"]
    }
  }

  statement {
    sid       = "Logs"
    actions   = ["logs:PutLogEvents"]
    resources = ["arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/kinesisfirehose/${var.project}*:*"]
  }
}

# ---------------------------------------------------------------------------
# Workflow de MWAA Serverless: invoca la Lambda del producer y espera que
# Firehose deje archivos en landing/orders/. Corre en la red de AWS (sin VPC),
# así que no necesita NAT para llamar a Lambda ni a S3.
# ---------------------------------------------------------------------------

resource "aws_iam_role" "workflow" {
  name               = "${var.project}-workflow"
  assume_role_policy = data.aws_iam_policy_document.workflow_trust.json
}

data "aws_iam_policy_document" "workflow_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["airflow-serverless.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role_policy" "workflow" {
  name   = "lambda-y-s3-landing"
  role   = aws_iam_role.workflow.id
  policy = data.aws_iam_policy_document.workflow.json
}

data "aws_iam_policy_document" "workflow" {
  statement {
    sid       = "InvocarProducer"
    actions   = ["lambda:InvokeFunction"]
    resources = ["arn:aws:lambda:${var.region}:${local.account_id}:function:${var.project}-producer"]
  }

  # La definición YAML (workflows/) y el sensor de landing/orders/.
  statement {
    sid       = "S3Listar"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["landing/orders/*", "workflows/*"]
    }
  }

  statement {
    sid     = "S3Leer"
    actions = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = [
      "${aws_s3_bucket.lake.arn}/landing/orders/*",
      "${aws_s3_bucket.lake.arn}/workflows/*",
    ]
  }

  statement {
    sid       = "KmsLake"
    actions   = ["kms:Decrypt"]
    resources = [aws_kms_key.lake.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.amazonaws.com"]
    }
  }

  statement {
    sid = "Logs"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/mwaa-serverless/${var.project}*:*"]
  }
}
