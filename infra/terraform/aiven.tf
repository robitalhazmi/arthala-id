# =============================================================================
# Arthala ID — Aiven for Apache Kafka (mTLS SSL Streaming Event Bus)
#
# Topics (each 2 partitions, keyed by normalized 4-letter IDX ticker or user_id):
#   1. idx.ticks.raw             — Replayed/live IDX OHLCV ticks
#   2. idx.disclosures.raw       — IDX corporate disclosures & Notasi Khusus events
#   3. alerts.dispatch           — Audit trail of dispatched/deferred Telegram alerts
#   4. user.subscription.updated — Mayar.id QRIS Pro subscription state transitions
# =============================================================================

resource "aiven_kafka" "arthala" {
  project                 = var.aiven_project_name
  cloud_name              = var.aiven_cloud_name
  plan                    = var.aiven_kafka_plan
  service_name            = "${var.aiven_kafka_service_name}-${var.environment}"
  maintenance_window_dow  = "sunday"
  maintenance_window_time = "19:00:00"
  termination_protection  = var.environment == "prod"

  kafka_user_config {
    kafka_version = "3.7"

    kafka_authentication_methods {
      certificate = true
      sasl        = false
    }

    kafka {
      auto_create_topics_enable  = false
      num_partitions             = 2
      default_replication_factor = 2
      min_insync_replicas        = 1
      compression_type           = "producer"
    }
  }
}

resource "aiven_kafka_topic" "arthala_topics" {
  for_each = var.kafka_topics

  project      = var.aiven_project_name
  service_name = aiven_kafka.arthala.service_name
  topic_name   = each.key
  partitions   = each.value.partitions
  replication  = each.value.replication

  config {
    cleanup_policy = each.value.cleanup_policy
    retention_ms   = tostring(each.value.retention_hours * 3600 * 1000)
  }
}
