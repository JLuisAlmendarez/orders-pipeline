# infra/session: lo que cobra por hora. Se crea con `make aws-up` al empezar una sesión
# y se destruye con `make kafka-down` (MSK y Firehose) y `make aws-down` (todo).
# Lee de infra/base el bucket, la red y los roles.

terraform {
  required_version = ">= 1.8.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Estado local (infra/session/terraform.tfstate, fuera de git), igual que infra/base.
}

provider "aws" {
  region = local.base.region

  default_tags {
    tags = {
      project = var.project
      stack   = "session"
    }
  }
}

data "terraform_remote_state" "base" {
  backend = "local"
  config = {
    path = "${path.module}/../base/terraform.tfstate"
  }
}

locals {
  base = data.terraform_remote_state.base.outputs
}
