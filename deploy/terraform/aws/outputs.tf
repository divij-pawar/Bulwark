output "cluster_name" {
  value = module.eks.cluster_name
}

output "ecr_repository_url" {
  value = aws_ecr_repository.bulwark.repository_url
}

output "kafka_brokers" {
  value = aws_msk_cluster.bulwark.bootstrap_brokers
}

output "redis_addr" {
  value = "${aws_elasticache_replication_group.bulwark.primary_endpoint_address}:6379"
}

output "postgres_dsn" {
  value     = "postgres://bulwark:${random_password.db.result}@${aws_db_instance.bulwark.endpoint}/bulwark?sslmode=require"
  sensitive = true
}

output "expires_at" {
  value = var.expires_at
}
