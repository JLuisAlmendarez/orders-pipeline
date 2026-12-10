# Workflow de MWAA Serverless: cobra solo por el tiempo que corren sus tareas.
# El proveedor hashicorp/aws todavía no tiene este recurso; se usa hashicorp/awscc
# (Cloud Control API), que lo genera del tipo AWS::MWAAServerless::Workflow.

resource "aws_s3_object" "workflow_definition" {
  bucket       = local.base.lake_bucket
  key          = "workflows/orders_aws.yaml"
  content_type = "application/yaml"
  content = templatefile("${path.module}/workflows/orders_aws.yaml.tftpl", {
    function_name = aws_lambda_function.producer.function_name
    bucket        = local.base.lake_bucket
  })
}

resource "aws_cloudwatch_log_group" "workflow" {
  name              = "/aws/mwaa-serverless/${var.project}-orders"
  retention_in_days = 7
}

resource "awscc_mwaaserverless_workflow" "orders" {
  name        = "${var.project}-orders"
  description = "Lambda del producer y espera de archivos en landing/orders/"
  role_arn    = local.base.workflow_role_arn

  # La versión del objeto hace que un cambio en el YAML actualice el workflow.
  definition_s3_location = {
    bucket     = aws_s3_object.workflow_definition.bucket
    object_key = aws_s3_object.workflow_definition.key
    version_id = aws_s3_object.workflow_definition.version_id
  }

  logging_configuration = {
    log_group_name = aws_cloudwatch_log_group.workflow.name
  }
}
