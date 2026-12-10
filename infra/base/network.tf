# VPC privada para MSK Serverless y la Lambda del producer.
# Sin Internet Gateway ni NAT Gateway: nada sale a internet y nada cobra por hora.
# La Lambda solo habla con MSK, que está dentro de la misma VPC.

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  # MSK Serverless pide subredes en al menos dos zonas; se usan tres.
  azs = slice(data.aws_availability_zones.available.names, 0, 3)
}

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = var.project
  }
}

resource "aws_subnet" "private" {
  count             = length(local.azs)
  vpc_id            = aws_vpc.main.id
  availability_zone = local.azs[count.index]
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, count.index)

  tags = {
    Name = "${var.project}-private-${local.azs[count.index]}"
  }
}

# Grupo compartido por MSK y la Lambda: solo se hablan entre ellos por el puerto de IAM (9098).
resource "aws_security_group" "kafka" {
  name        = "${var.project}-kafka"
  description = "MSK Serverless y clientes de Kafka del pipeline"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka_iam" {
  security_group_id            = aws_security_group.kafka.id
  description                  = "Kafka con autenticacion IAM entre miembros del grupo"
  referenced_security_group_id = aws_security_group.kafka.id
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
}

resource "aws_vpc_security_group_egress_rule" "kafka_iam" {
  security_group_id            = aws_security_group.kafka.id
  description                  = "Salida solo hacia Kafka con autenticacion IAM"
  referenced_security_group_id = aws_security_group.kafka.id
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
}

# El grupo por defecto de la VPC queda sin reglas, para que nada lo use por accidente.
resource "aws_default_security_group" "main" {
  vpc_id = aws_vpc.main.id
}
