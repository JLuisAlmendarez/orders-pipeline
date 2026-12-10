# infra/databricks: lo que Databricks necesita para leer y escribir el lake.
# Se aplica una vez, cuando ya existe el workspace (prueba por AWS Marketplace),
# y se queda: no cobra mientras el SQL warehouse esté apagado.
#
# El proveedor de Databricks lee DATABRICKS_HOST y DATABRICKS_TOKEN del entorno;
# el Makefile los carga de .env.

terraform {
  required_version = ">= 1.8.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.13"
    }
  }

  # Estado local (infra/databricks/terraform.tfstate, fuera de git), igual que los otros stacks.
}

provider "aws" {
  region = local.base.region

  default_tags {
    tags = {
      project = var.project
      stack   = "databricks"
    }
  }
}

provider "databricks" {}

data "terraform_remote_state" "base" {
  backend = "local"
  config = {
    path = "${path.module}/../base/terraform.tfstate"
  }
}

data "aws_caller_identity" "current" {}

locals {
  base       = data.terraform_remote_state.base.outputs
  account_id = data.aws_caller_identity.current.account_id
  role_name  = "${var.project}-databricks-uc"
  lake_url   = "s3://${local.base.lake_bucket}"
}
