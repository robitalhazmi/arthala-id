# Arthala ID — Grafana Cloud Free Observability Runbook (Task 5.2)

Zero-cost production SRE & MLOps observability for **Arthala ID** (*by Robit Al Hazmi*), engineered to run **Grafana Alloy** inside a strict **`100m` Coolify VPS memory cap** (`GOMEMLIMIT=75MiB`, zero Docker-socket privileges, zero extra exporters).

---

## 1. Telemetry Pipeline Architecture

| Source | Scrape Endpoint | Interval | Key Metrics Shipped to Grafana Cloud |
|---|---|---|---|
| `arthala-api` | `http://arthala-api:8000/metrics` | `30s` | `http_requests_total`, `http_request_duration_highr_seconds_bucket`, `http_request_duration_seconds_bucket`, `arthala_api_prediction_latency_seconds_bucket`, `arthala_api_predictions_total`, `arthala_api_active_model_info`, `arthala_api_quarantine_rows_latest`, `arthala_api_drift_detected`, `arthala_container_memory_{usage_bytes,limit_bytes,utilization_ratio}` |
| `arthala-worker` | `http://arthala-worker:9101/metrics` | `30s` | `worker_kafka_consumer_lag`, `worker_kafka_consumer_lag_total`, `worker_kafka_highwater_offset`, `worker_kafka_connected`, `worker_kafka_reconnects_total`, `worker_kafka_messages_consumed_total`, `worker_alerts_dispatched_total`, `worker_alerts_deferred_free_total`, `worker_telegram_commands_total`, `arthala_container_memory_{usage_bytes,limit_bytes,utilization_ratio}` |
| `grafana-alloy` | `prometheus.exporter.self` | `60s` | `process_resident_memory_bytes`, `go_memstats_alloc_bytes`, `prometheus_remote_write_samples_total`, `prometheus_remote_write_samples_failed_total`, `alloy_build_info`, plus internal `warn`/`error` JSON logs to Grafana Cloud Loki |

> **Cardinality & RAM Protection:** `infra/coolify/alloy/config.alloy` applies `prometheus.relabel` allowlists so active series stay at **~350–500 series** (< 5% of Grafana Cloud Free's 10,000-series quota) while Alloy stays under `~50 MiB / 100 MiB`.

---

## 2. Import the 1-Page SRE Dashboard into Grafana Cloud

1. Open your **Grafana Cloud Free** stack → **Dashboards → New → Import**.
2. Click **Upload dashboard JSON file** and select:
   `infra/coolify/grafana/arthala-sre-dashboard.json`
3. Select your Grafana Cloud Prometheus datasource (`grafanacloud-*-prom`) in the **Prometheus** dropdown and click **Import**.
4. Verify all 4 rows populate within ~60 seconds of `arthala-prod` running in Coolify:
   - **Row 1 (SLO Strip):** Services Up (`3`), API 5xx Error Rate, API p95 Latency, Kafka Consumer State (`CONNECTED`), Total Kafka Consumer Lag, Combined Arthala VPS RAM vs `800 MiB` cap.
   - **Row 2 (FastAPI):** Overall p50/p95/p99 + per-route p95 latency, throughput & `2xx`/`4xx`/`5xx` error rates.
   - **Row 3 (Kafka & `@ArthalaIDBot`):** Per-partition consumer lag (`idx.ticks.raw`, `idx.disclosures.raw`, `user.subscription.updated`), consumed events, PRO alerts dispatched vs. FREE digests deferred, and backoff reconnect count.
   - **Row 4 (2 GB VPS RAM & MLOps):** Linux cgroup v2 working-set RAM vs hard Docker caps (`450m` / `250m` / `100m`), online LightGBM+SHAP p95 inference latency, Pandera quarantine count, and Evidently AI drift badge.

---

## 3. Recommended Grafana Cloud Free Alert Rules

Configure these lightweight alert rules under **Alerting → Alert rules** (evaluated on Grafana Cloud with `0 MiB` VPS RAM overhead):

| Alert Name | PromQL Expression | Threshold | For | Severity |
|---|---|---|---|---|
| **Arthala Service Down** | `up{job=~"arthala-api\|arthala-worker\|grafana-alloy"} == 0` | `== 0` | `2m` | Critical |
| **API 5xx Error Spike** | `100 * sum(rate(http_requests_total{job="arthala-api",status=~"5.."}[5m])) / clamp_min(sum(rate(http_requests_total{job="arthala-api"}[5m])), 1e-9) > 5` | `> 5%` | `5m` | Critical |
| **API p95 Latency High** | `histogram_quantile(0.95, sum by (le) (rate(http_request_duration_highr_seconds_bucket{job="arthala-api"}[5m]))) > 1.0` | `> 1.0s` | `5m` | Warning |
| **Kafka Consumer Disconnected** | `max(worker_kafka_connected{job="arthala-worker"}) < 1` | `< 1` | `5m` | Warning |
| **Kafka Consumer Lag High** | `max(worker_kafka_consumer_lag_total{job="arthala-worker"}) > 200` | `> 200` | `5m` | Warning |
| **Container RAM Cap Risk** | `max by (service) (arthala_container_memory_utilization_ratio) > 0.85` | `> 85%` | `5m` | Critical |
| **ML Feature Drift Detected** | `max(arthala_api_drift_detected{job="arthala-api"}) > 0` | `> 0` | `1m` | Warning |
