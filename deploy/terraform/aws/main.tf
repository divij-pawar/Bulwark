locals {
  profiles = {
    demo = {
      azs           = 2 # MSK needs at least two AZs
      node_type     = "t3.large"
      node_count    = 2
      msk_type      = "kafka.t3.small"
      msk_brokers   = 2
      msk_volume_gb = 20
      redis_type    = "cache.t4g.micro"
      db_class      = "db.t4g.micro"
      db_storage_gb = 20
      multi_az      = false
    }
    standard = {
      azs           = 3
      node_type     = "c6i.xlarge"
      node_count    = 6
      msk_type      = "kafka.m5.large"
      msk_brokers   = 3
      msk_volume_gb = 500
      redis_type    = "cache.r7g.large"
      db_class      = "db.r6g.large"
      db_storage_gb = 200
      multi_az      = true
    }
  }
  p = local.profiles[var.size]

  tags = merge(
    { project = var.name, managed_by = "terraform", size = var.size },
    var.expires_at == "" ? {} : { "bulwark-demo" = "true", expires_at = var.expires_at },
  )
}

data "aws_availability_zones" "available" {
  state = "available"
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.16"

  name            = var.name
  cidr            = "10.40.0.0/16"
  azs             = slice(data.aws_availability_zones.available.names, 0, local.p.azs)
  private_subnets = [for i in range(local.p.azs) : cidrsubnet("10.40.0.0/16", 4, i)]
  public_subnets  = [for i in range(local.p.azs) : cidrsubnet("10.40.0.0/16", 8, 200 + i)]

  enable_nat_gateway   = true
  single_nat_gateway   = var.size == "demo"
  enable_dns_hostnames = true

  private_subnet_tags = { "kubernetes.io/role/internal-elb" = 1 }
  public_subnet_tags  = { "kubernetes.io/role/elb" = 1 }
}

module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.31"

  cluster_name                             = var.name
  cluster_version                          = "1.31"
  cluster_endpoint_public_access           = true
  cluster_endpoint_public_access_cidrs     = var.eks_public_access_cidrs
  enable_cluster_creator_admin_permissions = true

  vpc_id     = module.vpc.vpc_id
  subnet_ids = module.vpc.private_subnets

  eks_managed_node_groups = {
    default = {
      instance_types = [local.p.node_type]
      min_size       = local.p.node_count
      max_size       = local.p.node_count * 2
      desired_size   = local.p.node_count
    }
  }
}

resource "aws_ecr_repository" "bulwark" {
  name                 = var.name
  image_tag_mutability = "MUTABLE"
  force_delete         = true
  image_scanning_configuration {
    scan_on_push = true
  }
}

# Data services accept traffic only from the EKS nodes.
resource "aws_security_group" "data" {
  name   = "${var.name}-data"
  vpc_id = module.vpc.vpc_id

  dynamic "ingress" {
    for_each = { kafka = 9092, postgres = 5432, redis = 6379 }
    content {
      description     = ingress.key
      from_port       = ingress.value
      to_port         = ingress.value
      protocol        = "tcp"
      security_groups = [module.eks.node_security_group_id]
    }
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
