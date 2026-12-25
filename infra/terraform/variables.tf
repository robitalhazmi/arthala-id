# =============================================================================
# Arthala ID — Terraform Input Variables
# All API credentials are marked sensitive and supplied via TF_VAR_* env vars.
# =============================================================================

variable "environment" {
  description = "Deployment environment label (prod, staging, dev)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["prod", "staging", "dev"], var.environment)
    error_message = "environment must be one of: prod, staging, dev."
  }
}

# --- Cloudflare R2 Medallion Lakehouse ---------------------------------------
variable "cloudflare_api_token" {
  description = "Scoped Cloudflare API token with Workers R2 Storage:Edit permission."
  type        = string
  sensitive   = true
}

variable "cloudflare_account_id" {
  description = "Cloudflare Account ID hosting the arthala-lakehouse R2 bucket."
  type        = string
}

variable "r2_bucket_name" {
  description = "S3-compatible Medallion Lakehouse & MLflow artifact bucket name."
  type        = string
  default     = "arthala-lakehouse"
}

variable "r2_location" {
  description = "Cloudflare R2 location hint (APAC minimizes latency for IDX & Singapore VPS)."
  type        = string
  default     = "APAC"

  validation {
    condition     = contains(["WNAM", "ENAM", "WEUR", "EEUR", "APAC", "OC"], var.r2_location)
    error_message = "r2_location must be a valid Cloudflare R2 location hint."
  }
}

# --- Neon Serverless Postgres (OLTP Serving & MLflow Tracking) ---------------
variable "neon_api_key" {
  description = "Neon API key (supplied via TF_VAR_neon_api_key)."
  type        = string
  sensitive   = true
}

variable "neon_project_name" {
  description = "Neon Serverless Postgres project name."
  type        = string
  default     = "arthala-id"
}

variable "neon_region_id" {
  description = "Neon AWS region ID closest to IDX & Coolify VPS (Singapore)."
  type        = string
  default     = "aws-ap-southeast-1"
}

variable "neon_pg_version" {
  description = "PostgreSQL major version matching infra/sql/ddl.sql."
  type        = number
  default     = 16
}

variable "neon_database_name" {
  description = "Primary OLTP serving database name."
  type        = string
  default     = "arthala"
}

variable "neon_role_name" {
  description = "Application Postgres role used by arthala-api, arthala-worker, and ETL."
  type        = string
  default     = "arthala_app"
}

variable "neon_autoscaling_min_cu" {
  description = "Minimum Neon compute units (0.25 CU keeps Free Tier compute budget lean)."
  type        = number
  default     = 0.25
}

variable "neon_autoscaling_max_cu" {
  description = "Maximum Neon compute units for burst ETL / screener reads."
  type        = number
  default     = 1.0
}

variable "neon_suspend_timeout_seconds" {
  description = "Scale-to-zero idle timeout in seconds (300s = 5 min)."
  type        = number
  default     = 300
}

# --- Aiven for Apache Kafka (Streaming Event Bus) ----------------------------
variable "aiven_api_token" {
  description = "Aiven Console API token (supplied via TF_VAR_aiven_api_token)."
  type        = string
  sensitive   = true
}

variable "aiven_project_name" {
  description = "Aiven project slug hosting arthala-kafka."
  type        = string
  default     = "arthala-id"
}

variable "aiven_cloud_name" {
  description = "Aiven cloud region (DigitalOcean Singapore aligns with Coolify VPS)."
  type        = string
  default     = "do-sgp"
}

variable "aiven_kafka_plan" {
  description = "Aiven Kafka service plan (e.g. free-0, startup-2)."
  type        = string
  default     = "startup-2"
}

variable "aiven_kafka_service_name" {
  description = "Aiven Kafka service name."
  type        = string
  default     = "arthala-kafka"
}

variable "kafka_topics" {
  description = "Managed Arthala ID Kafka topics with partition count and retention (hours)."
  type = map(object({
    partitions      = number
    replication     = number
    retention_hours = number
    cleanup_policy  = string
  }))
  default = {
    "idx.ticks.raw" = {
      partitions      = 2
      replication     = 2
      retention_hours = 72
      cleanup_policy  = "delete"
    }
    "idx.disclosures.raw" = {
      partitions      = 2
      replication     = 2
      retention_hours = 168
      cleanup_policy  = "delete"
    }
    "alerts.dispatch" = {
      partitions      = 2
      replication     = 2
      retention_hours = 168
      cleanup_policy  = "delete"
    }
    "user.subscription.updated" = {
      partitions      = 2
      replication     = 2
      retention_hours = 720
      cleanup_policy  = "delete"
    }
  }
}
