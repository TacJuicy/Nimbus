terraform {
  required_version = "~> 1.13"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.28.0"
    }
  }
}
provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "Nimbus", Environment = "demo" }
  }
}
data "aws_availability_zones" "available" {
  state = "available"
}
data "aws_ssm_parameter" "ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}
locals {
  zones         = slice(data.aws_availability_zones.available.names, 0, 2)
  private_nodes = var.agent_count > 0 && var.private_agents
}
resource "aws_vpc" "nimbus" {
  cidr_block           = "10.28.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
}
resource "aws_internet_gateway" "nimbus" {
  vpc_id = aws_vpc.nimbus.id
}
resource "aws_subnet" "public" {
  count             = 2
  vpc_id            = aws_vpc.nimbus.id
  cidr_block        = cidrsubnet(aws_vpc.nimbus.cidr_block, 8, count.index)
  availability_zone = local.zones[count.index]
}
resource "aws_route_table" "public" {
  vpc_id = aws_vpc.nimbus.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.nimbus.id
  }
}
resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}
resource "aws_subnet" "private" {
  count             = local.private_nodes ? 2 : 0
  vpc_id            = aws_vpc.nimbus.id
  cidr_block        = cidrsubnet(aws_vpc.nimbus.cidr_block, 8, count.index + 10)
  availability_zone = local.zones[count.index]
}
resource "aws_eip" "nat" {
  count  = local.private_nodes ? 1 : 0
  domain = "vpc"
}
resource "aws_nat_gateway" "private" {
  count         = local.private_nodes ? 1 : 0
  subnet_id     = aws_subnet.public[0].id
  allocation_id = aws_eip.nat[0].id
  depends_on    = [aws_internet_gateway.nimbus]
}
resource "aws_route_table" "private" {
  count  = local.private_nodes ? 1 : 0
  vpc_id = aws_vpc.nimbus.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.private[0].id
  }
}
resource "aws_route_table_association" "private" {
  count          = local.private_nodes ? 2 : 0
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private[0].id
}
resource "aws_security_group" "nodes" {
  name_prefix = "nimbus-node-"
  description = "Nimbus EC2 nodes"
  vpc_id      = aws_vpc.nimbus.id
}
resource "aws_vpc_security_group_egress_rule" "nodes_outbound" {
  security_group_id = aws_security_group.nodes.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
resource "aws_vpc_security_group_ingress_rule" "cluster" {
  for_each = var.agent_count > 0 ? {
    supervisor = { protocol = "tcp", port = 6443 }
    vxlan      = { protocol = "udp", port = 8472 }
    kubelet    = { protocol = "tcp", port = 10250 }
  } : {}
  security_group_id            = aws_security_group.nodes.id
  referenced_security_group_id = aws_security_group.nodes.id
  ip_protocol                  = each.value.protocol
  from_port                    = each.value.port
  to_port                      = each.value.port
}
resource "aws_iam_role" "nodes" {
  name_prefix = "nimbus-node-"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}
resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.nodes.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}
resource "aws_iam_instance_profile" "nodes" {
  name_prefix = "nimbus-node-"
  role        = aws_iam_role.nodes.name
}
resource "aws_instance" "node" {
  count                       = var.agent_count + 1
  ami                         = data.aws_ssm_parameter.ami.value
  instance_type               = var.instance_type
  subnet_id                   = local.private_nodes && count.index > 0 ? aws_subnet.private[count.index % 2].id : aws_subnet.public[count.index % 2].id
  associate_public_ip_address = !local.private_nodes || count.index == 0
  vpc_security_group_ids      = [aws_security_group.nodes.id]
  iam_instance_profile        = aws_iam_instance_profile.nodes.name
  metadata_options {
    http_tokens = "required"
  }
  credit_specification {
    cpu_credits = "standard"
  }
  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gib
    encrypted             = true
    delete_on_termination = true
  }
  tags = { Name = count.index == 0 ? "nimbus-control" : "nimbus-agent-${count.index}" }
}
output "instance_ids" {
  value = aws_instance.node[*].id
}
output "private_addresses" {
  value = aws_instance.node[*].private_ip
}
