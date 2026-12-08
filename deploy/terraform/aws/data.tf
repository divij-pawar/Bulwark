resource "aws_msk_configuration" "bulwark" {
  name              = var.name
  kafka_versions    = ["3.6.0"]
  server_properties = <<-PROPS
    auto.create.topics.enable=false
    default.replication.factor=${local.p.msk_brokers}
    min.insync.replicas=${local.p.msk_brokers - 1}
    num.partitions=12
  PROPS
}

resource "aws_msk_cluster" "bulwark" {
  cluster_name           = var.name
  kafka_version          = "3.6.0"
  number_of_broker_nodes = local.p.msk_brokers

  broker_node_group_info {
    instance_type   = local.p.msk_type
    client_subnets  = slice(module.vpc.private_subnets, 0, local.p.msk_brokers)
    security_groups = [aws_security_group.data.id]
    storage_info {
      ebs_storage_info {
        volume_size = local.p.msk_volume_gb
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.bulwark.arn
    revision = aws_msk_configuration.bulwark.latest_revision
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"
    }
  }
}

resource "aws_elasticache_subnet_group" "bulwark" {
  name       = var.name
  subnet_ids = module.vpc.private_subnets
}

resource "aws_elasticache_replication_group" "bulwark" {
  replication_group_id       = var.name
  description                = "Bulwark snapshot cache and rate-limit buckets"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = local.p.redis_type
  num_cache_clusters         = local.p.multi_az ? 2 : 1
  automatic_failover_enabled = local.p.multi_az
  subnet_group_name          = aws_elasticache_subnet_group.bulwark.name
  security_group_ids         = [aws_security_group.data.id]
  port                       = 6379
}

resource "random_password" "db" {
  length  = 32
  special = false
}

resource "aws_db_subnet_group" "bulwark" {
  name       = var.name
  subnet_ids = module.vpc.private_subnets
}

resource "aws_db_instance" "bulwark" {
  identifier              = var.name
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = local.p.db_class
  allocated_storage       = local.p.db_storage_gb
  db_name                 = "bulwark"
  username                = "bulwark"
  password                = random_password.db.result
  db_subnet_group_name    = aws_db_subnet_group.bulwark.name
  vpc_security_group_ids  = [aws_security_group.data.id]
  multi_az                = local.p.multi_az
  storage_encrypted       = true
  backup_retention_period = var.size == "demo" ? 0 : 7
  skip_final_snapshot     = var.size == "demo"
  deletion_protection     = var.size != "demo"
}
