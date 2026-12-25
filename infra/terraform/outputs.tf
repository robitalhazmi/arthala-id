# =============================================================================
# Arthala ID — Terraform Outputs
# =============================================================================

output "r2_bucket_name" {
  description = "Cloudflare R2 Medallion Lakehouse bucket name."
  value       = cloudflare_r2_bucket.lakehouse.name
}

output "r2_bucket_location" {
  description = "Cloudflare R2 Lakehouse geographic region hint."
  value       = cloudflare_r2_bucket.lakehouse.location
}

output "neon_project_id" {
  description = "Neon Serverless Postgres project identifier."
  value       = neon_project.arthala.id
}

output "neon_database_host_direct" {
  description = "Direct (unpooled) Neon Postgres host for bulk ETL and DDL migrations."
  value       = neon_project.arthala.database_host
}

output "neon_database_host_pooled" {
  description = "PgBouncer-pooled Neon host for arthala-api and arthala-worker runtime pools."
  value       = neon_project.arthala.database_host_pooler
}

output "neon_staging_branch_id" {
  description = "Copy-on-write Neon staging branch identifier."
  value       = neon_branch.staging.id
}

output "neon_connection_uri_pooled" {
  description = "Pooled Neon Postgres connection URI (sensitive)."
  value       = neon_project.arthala.connection_uri_pooler
  sensitive   = true
}

output "neon_connection_uri_direct" {
  description = "Direct Neon Postgres connection URI for ETL syncs (sensitive)."
  value       = neon_project.arthala.connection_uri
  sensitive   = true
}

output "aiven_kafka_service_uri" {
  description = "Aiven Kafka bootstrap broker host:port for KAFKA_BOOTSTRAP_SERVERS."
  value       = aiven_kafka.arthala.service_uri
}

output "aiven_kafka_topics" {
  description = "Managed Kafka topic names provisioned in Aiven."
  value       = sort(keys(aiven_kafka_topic.arthala_topics))
}

output "aiven_kafka_access_cert" {
  description = "Aiven mTLS client certificate PEM for KAFKA_SSL_CERT (sensitive)."
  value       = aiven_kafka.arthala.kafka[0].access_cert
  sensitive   = true
}

output "aiven_kafka_access_key" {
  description = "Aiven mTLS client private key PEM for KAFKA_SSL_KEY (sensitive)."
  value       = aiven_kafka.arthala.kafka[0].access_key
  sensitive   = true
}
