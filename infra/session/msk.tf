# MSK Serverless: cobra por hora de clúster y por partición mientras existe.
# Se destruye con `make kafka-down` apenas los pedidos están en S3.

resource "aws_msk_serverless_cluster" "main" {
  # El nombre debe coincidir con los permisos de IAM de infra/base (cluster/<project>/*).
  cluster_name = var.project

  vpc_config {
    subnet_ids         = local.base.private_subnet_ids
    security_group_ids = [local.base.kafka_security_group_id]
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}

# Firehose se conecta al clúster por conexión privada: el clúster debe permitirle
# crear esa conexión (CreateVpcConnection) y leer cómo llegar a los brokers.
resource "aws_msk_cluster_policy" "firehose" {
  cluster_arn = aws_msk_serverless_cluster.main.arn
  policy      = data.aws_iam_policy_document.msk_firehose.json
}

data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "msk_firehose" {
  statement {
    sid = "FirehoseConexionPrivada"
    actions = [
      "kafka:CreateVpcConnection",
      "kafka:GetBootstrapBrokers",
      "kafka:DescribeClusterV2",
    ]
    resources = [aws_msk_serverless_cluster.main.arn]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}
