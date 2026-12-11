# Acceso de Unity Catalog al bucket del lake.
#
# Databricks asume un rol IAM de tu cuenta para leer y escribir S3. El rol confía en
# Databricks con un external ID que solo se conoce al crear la storage credential;
# por eso la credential se crea primero con el ARN que tendrá el rol, y luego el rol.

resource "databricks_storage_credential" "lake" {
  name    = "${var.project}-lake"
  comment = "Rol IAM para leer y escribir s3://${local.base.lake_bucket}"

  aws_iam_role {
    role_arn = "arn:aws:iam::${local.account_id}:role/${local.role_name}"
  }
}

data "databricks_aws_unity_catalog_assume_role_policy" "lake" {
  aws_account_id        = local.account_id
  role_name             = local.role_name
  unity_catalog_iam_arn = databricks_storage_credential.lake.aws_iam_role[0].unity_catalog_iam_arn
  external_id           = databricks_storage_credential.lake.aws_iam_role[0].external_id
}

# Lectura y escritura del bucket, y uso de la llave KMS que lo cifra.
data "databricks_aws_unity_catalog_policy" "lake" {
  aws_account_id = local.account_id
  bucket_name    = local.base.lake_bucket
  role_name      = local.role_name
  kms_name       = local.base.lake_kms_key_arn
}

resource "aws_iam_role" "unity_catalog" {
  name               = local.role_name
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.lake.json
}

resource "aws_iam_role_policy" "unity_catalog" {
  name   = "lake-lectura-escritura"
  role   = aws_iam_role.unity_catalog.id
  policy = data.databricks_aws_unity_catalog_policy.lake.json
}

# IAM tarda unos segundos en propagar el rol nuevo.
resource "time_sleep" "iam" {
  depends_on      = [aws_iam_role_policy.unity_catalog]
  create_duration = "20s"
}

resource "databricks_external_location" "lake" {
  name            = "${var.project}-lake"
  url             = "${local.lake_url}/"
  credential_name = databricks_storage_credential.lake.name
  comment         = "Todo el bucket: landing/, checkpoints/ y las tablas del catálogo"

  # Unity Catalog guarda 7 días las tablas borradas (para UNDROP) y no deja borrar la ubicación
  # mientras existan. Al desmontar, sus archivos se van al vaciar el bucket.
  force_destroy = true

  depends_on = [time_sleep.iam]
}

resource "databricks_catalog" "orders" {
  name         = var.catalog
  comment      = "Pedidos: bronze (Auto Loader), silver y gold (dbt)"
  storage_root = "${local.lake_url}/unity/${var.catalog}"
  # Los datos son de prueba: al destruir el stack se borra el catálogo con sus tablas.
  force_destroy = true

  depends_on = [databricks_external_location.lake]
}
