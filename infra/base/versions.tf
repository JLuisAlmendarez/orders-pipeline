# infra/base: lo que se queda siempre y cuesta centavos al mes.
# Nada aquí cobra por hora: sin NAT Gateway, sin MSK, sin MWAA.
# Lo que cobra por hora vive en infra/session y se destruye al terminar cada sesión.

terraform {
  required_version = ">= 1.8.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Estado local (infra/base/terraform.tfstate, fuera de git). Es un proyecto de una sola
  # persona; si algún día lo trabajan varias, mover el estado a S3 con bloqueo.
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project = var.project
      stack   = "base"
    }
  }
}
