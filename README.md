# Arthala ID — *by Robit Al Hazmi*

[![CI](https://github.com/robitalhazmi/arthala-id/actions/workflows/ci.yml/badge.svg)](https://github.com/robitalhazmi/arthala-id/actions/workflows/ci.yml)
[![Daily ETL](https://github.com/robitalhazmi/arthala-id/actions/workflows/etl_daily.yml/badge.svg)](https://github.com/robitalhazmi/arthala-id/actions/workflows/etl_daily.yml)
[![ML Retrain](https://github.com/robitalhazmi/arthala-id/actions/workflows/ml_retrain.yml/badge.svg)](https://github.com/robitalhazmi/arthala-id/actions/workflows/ml_retrain.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![DuckDB + dbt](https://img.shields.io/badge/Lakehouse-DuckDB_%2B_dbt-FFF000?logo=duckdb&logoColor=black)
![LightGBM + SHAP](https://img.shields.io/badge/MLOps-LightGBM_%2B_SHAP_%2B_MLflow-0194E2)
![Next.js on Cloudflare Workers](https://img.shields.io/badge/Frontend-Next.js_%2B_vinext_(EN%7CID)-F38020?logo=cloudflare&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

> **Open-Source, Zero-Cost-Cloud IDX Fundamental, Dividend & MLOps Intelligence Platform**  
> **Brand:** **Arthala ID** — *by Robit Al Hazmi* (`arthala-id` · Telegram: [`@ArthalaIDBot`](https://t.me/ArthalaIDBot))

---

## Live Production Links

| Surface | Live URL | Runtime & Footprint |
|---|---|---|
| **Bilingual Web App (`EN \| ID`)** | https://arthala-id.robitalhazmi.workers.dev | Next.js + `vinext` on **Cloudflare Workers Free** (`0 MiB` VPS RAM) |
| **Live System Health & MLOps Status** | https://arthala-id.robitalhazmi.workers.dev/status | Real-time ETL freshness, Pandera Quarantine, Kafka replay, MLflow & drift |
| **FastAPI REST API & OpenAPI Docs** | https://arthala-api.34.128.118.155.sslip.io/docs | Coolify VPS (`arthala-api`, Traefik HTTPS, live `arthala-distress-lgbm-v1`) |
| **Live Health & Status JSON** | [`/health`](https://arthala-api.34.128.118.155.sslip.io/health) · [`/v1/status`](https://arthala-api.34.128.118.155.sslip.io/v1/status) · [`/v1/screener`](https://arthala-api.34.128.118.155.sslip.io/v1/screener) | Neon Serverless Postgres + Backblaze B2 S3 bundle (`s3_bundle`) |
| **Real-Time Telegram Alert Bot** | https://t.me/ArthalaIDBot | Coolify VPS (`arthala-worker`, async `aiokafka` + `python-telegram-bot`) |
| **One-Click 24/7 Kafka Replay Demo** | [`replay_demo.yml`](https://github.com/robitalhazmi/arthala-id/actions/workflows/replay_demo.yml) | Streams historical IDX ticks & disclosures into Aiven Kafka on demand |

---

## 1. Product Demo & Screenshots

### Animated Walkthrough (`/` → `/ticker/BBCA` → `/watchlist` → `/status`)

![Arthala ID Product Walkthrough](docs/assets/arthala-id-demo.gif)

### Screen Gallery (Bilingual `EN | ID` + TradingView Lightweight Charts + SHAP)

| Public IDX Stock Screener (`/`) | Ticker Deep-Dive & SHAP Explainability (`/ticker/BBCA`) |
|---|---|
| ![Public IDX Stock Screener](docs/assets/screener-desktop.png) | ![BBCA Ticker Deep-Dive with Lightweight Charts and SHAP](docs/assets/ticker-bbca-desktop.png) |
| Filter by Sector, PER, PBV, ROE, DER, Yield & ML Risk Tier; sortable table + mobile cards | TradingView Lightweight Charts candlestick + volume, Altman Z / Beneish M, Top-3 LightGBM SHAP |

| Watchlist, Dividends & `@ArthalaIDBot` (`/watchlist`) | Public MLOps & Pipeline Health — Bahasa Indonesia (`/status`) |
|---|---|
| ![Watchlist and Telegram Bot Linking](docs/assets/watchlist-telegram-desktop.png) | ![System Health and Pipeline Status in Bahasa Indonesia](docs/assets/status-id-desktop.png) |
| Personal watchlist, dividend cum-date calendar & single-use 15-min `@ArthalaIDBot` linking | Instant `EN \| ID` toggle surfacing live ETL freshness, Pandera DLQ, Kafka heartbeat, MLflow & Evidently drift |

---

## 2. Executive Summary

**Arthala ID by Robit Al Hazmi** is a cloud-native Indonesian Stock Exchange (**IDX / BEI**) fundamental, dividend, and real-time risk intelligence platform built to satisfy three goals simultaneously:

1. **Personal IDX Investing Workflow:** Automated quarterly financial statement ingestion, annualized valuation ratios, dividend cum-date tracking, and real-time anomaly/disclosure alerts.
2. **Enterprise Data Engineering & MLOps Reference Architecture:** Production Medallion Lakehouse (**S3 Parquet + DuckDB + dbt-duckdb**), strict **Pandera** schema contracts with Quarantine/DLQ, real-time **Apache Kafka** streaming (**Aiven + `aiokafka`**), versioned & monitored MLOps (**LightGBM + bilingual SHAP + MLflow + Evidently AI**), **Grafana Cloud** observability, and portable **Terraform / Kubernetes (Helm & k3s) / Apache Airflow** blueprints — all running live within a strict **1 vCPU / 2 GB Coolify VPS** budget (`272.4 MiB` measured Arthala stack RAM).
3. **Indonesia-First Public Monetization:** A bilingual (`EN | ID`) **Freemium Next.js Web Dashboard** paired with a **Paid Real-Time Telegram Alert Bot (`@ArthalaIDBot`, Rp39.000/month via Mayar.id QRIS)**.

---

## 3. System Architecture

```mermaid
flowchart LR
    subgraph Sources["IDX & Market Sources"]
        IDX["IDX Filings / XBRL & Disclosures<br/>(curl_cffi + Playwright fallback)"]
        YF["yfinance (.JK)<br/>Daily OHLCV & Dividends"]
        REPLAY["24/7 Historical IDX<br/>Kafka Replay Producer"]
    end

    subgraph Batch["GitHub Actions (0 MiB VPS RAM)"]
        ING["Pandera Schema Contracts<br/>(Price / Financial / CorporateAction)"]
        DBT["DuckDB + dbt-duckdb<br/>Bronze -> Silver -> Gold"]
        ML["LightGBM + Bilingual SHAP + MLflow<br/>+ Evidently Drift Monitor"]
    end

    subgraph Lakehouse["S3 Medallion Lakehouse (Backblaze B2 / Cloudflare R2)"]
        BRONZE[("bronze/")]
        QUAR[("quarantine/ (DLQ)")]
        SILVER[("silver/")]
        GOLD[("gold/ & mlflow-artifacts/")]
    end

    subgraph Cloud["Managed Forever-Free Cloud Tiers"]
        NEON[("Neon Serverless Postgres<br/>(Serving Marts, Users, Watermarks)")]
        KAFKA[["Aiven Apache Kafka (mTLS SSL)<br/>(ticks, disclosures, alerts, subs)"]]
        MAYAR["Mayar.id QRIS<br/>(HMAC Webhooks)"]
        GRAFANA["Grafana Cloud Free<br/>(Prometheus + Loki + SRE Dashboard)"]
    end

    subgraph VPS["Coolify VPS (Strict 800m Stack Cap · 272 MiB Measured)"]
        API["arthala-api (450m cap)<br/>FastAPI + LightGBM/SHAP Inference"]
        WORKER["arthala-worker (250m cap)<br/>aiokafka + Lag + @ArthalaIDBot"]
        ALLOY["grafana-alloy (100m cap)<br/>Metrics & Log Shipper"]
    end

    subgraph Clients["User Channels"]
        WEB["Next.js Web App (EN | ID)<br/>Cloudflare Workers via vinext (0 MiB VPS)"]
        TG["Telegram Subscribers<br/>@ArthalaIDBot (Free EOD / Pro Real-Time)"]
    end

    IDX & YF --> ING
    ING -->|Valid rows| BRONZE
    ING -->|Malformed rows + metadata| QUAR
    BRONZE --> DBT --> SILVER --> GOLD
    GOLD --> ML --> GOLD
    GOLD -->|Idempotent bulk upsert| NEON

    REPLAY --> KAFKA
    MAYAR -->|POST /v1/webhooks/mayar| API
    API -->|user.subscription.updated| KAFKA
    NEON <--> API
    NEON <--> WORKER
    GOLD -->|Load @production bundle once at startup| API
    KAFKA --> WORKER --> TG
    API <--> WEB
    API & WORKER --> ALLOY --> GRAFANA
```

---

## 4. Enterprise Data Engineering & MLOps Traceability Matrix

| Engineering Capability | Arthala ID Implementation | Repository Location |
|---|---|---|
| **Scalable ETL/ELT & Streaming (Medallion, Kafka, Airflow)** | S3 Bronze/Silver/Gold via DuckDB + `dbt-duckdb` orchestrated on GitHub Actions with 1:1 portable Apache Airflow 2.10+ DAGs; real-time Aiven Kafka streaming (`aiokafka`) + 24/7 Historical Market Replay Producer. | [`pipelines/ingestion/`](pipelines/ingestion), [`pipelines/dbt/`](pipelines/dbt), [`pipelines/replay/`](pipelines/replay), [`pipelines/airflow/`](pipelines/airflow) |
| **Production ML Serving via Containerized Microservices** | Versioned LightGBM + bilingual TreeExplainer SHAP bundles loaded once at startup from S3 into a non-root slim FastAPI container (`POST /v1/predict/distress`, `GET /v1/tickers/{symbol}`). | [`apps/api/app/ml/`](apps/api/app/ml), [`apps/api/Dockerfile`](apps/api/Dockerfile) |
| **Credit/Distress Scoring & Real-Time Anomaly Detection** | **v1:** Financial Distress & Accounting Anomaly Score (Accruals Ratio, bank-aware Altman Z-Score, Beneish M-Score, Short-Term Debt Pressure) + real-time Kafka price/volume spike & Notasi Khusus alerting. | [`pipelines/ml/`](pipelines/ml), [`apps/worker/worker/`](apps/worker/worker) |
| **Monitored MLOps Lifecycle & Automated Retraining** | Causal ground-truth label builder (zero lookahead leakage), time-series CV, MLflow `@staging` → `@production` PR-AUC promotion gate, and Evidently AI quarterly drift monitoring opening GitHub Issues. | [`pipelines/ml/train.py`](pipelines/ml/train.py), [`pipelines/ml/promote.py`](pipelines/ml/promote.py), [`pipelines/ml/monitor.py`](pipelines/ml/monitor.py), [`.github/workflows/ml_retrain.yml`](.github/workflows/ml_retrain.yml) |
| **Cloud/Hybrid Architecture, IaC & Kubernetes Showcase** | Lean live production on Coolify + Cloudflare Workers paired with declarative Terraform (Cloudflare R2, Neon, Aiven Kafka) and Kubernetes Helm v2 + k3s manifests (HPA, PDB, ResourceQuota, UID 10001). | [`infra/terraform/`](infra/terraform), [`infra/k8s/`](infra/k8s), [`infra/coolify/`](infra/coolify) |
| **Query & Resource Optimization Under Strict Budgets** | Hive-partitioned Parquet (`dt=YYYY-MM-DD`, `fiscal_year=YYYY`), DuckDB predicate pushdown, Neon covering indexes, `MALLOC_ARENA_MAX=2`, `--workers 1`, and verified `272.4 MiB` total VPS stack RAM. | [`pipelines/dbt/models/`](pipelines/dbt/models), [`infra/sql/ddl.sql`](infra/sql/ddl.sql), [`infra/coolify/docker-compose.prod.yml`](infra/coolify/docker-compose.prod.yml) |
| **Data Quality Contracts & Full-Stack Observability** | Pandera contracts routing bad rows to S3 `quarantine/` DLQ, 103 dbt tests, zero-privilege cgroup container memory & Kafka lag Prometheus metrics, Grafana Alloy shipper, 1-page Grafana Cloud SRE dashboard, and public `/status`. | [`pipelines/ingestion/contracts.py`](pipelines/ingestion/contracts.py), [`apps/api/app/core/telemetry.py`](apps/api/app/core/telemetry.py), [`infra/coolify/grafana/`](infra/coolify/grafana) |
| **Software Engineering Rigor & CI/CD Governance** | Python 3.12 (`uv`), strict `ruff` + `mypy --strict` + `pytest --cov`, strict TypeScript + Vitest, pre-commit hooks, trunk-based PRs, Dependabot, and `gitleaks` secret scanning. | [`.github/workflows/ci.yml`](.github/workflows/ci.yml), [`pyproject.toml`](pyproject.toml), [`.pre-commit-config.yaml`](.pre-commit-config.yaml) |

---

## 5. Tech Stack & Measured Coolify VPS Resource Budget

### Zero-Cost Production Stack

| Layer | Technology | Hosting / Tier |
|---|---|---|
| **Frontend Web App** | Next.js (App Router, TypeScript, Tailwind CSS, TradingView Lightweight Charts, `EN \| ID`) | **Cloudflare Workers Free** via `vinext` (`0 MiB` VPS RAM) |
| **Backend API & ML Serving** | Python 3.12 (`uv`), FastAPI, Uvicorn (`--workers 1`), Pydantic v2, LightGBM, SHAP | **Coolify VPS** (`arthala-api`, `mem_limit: 450m`) |
| **Streaming & Alert Worker** | Aiven Apache Kafka (mTLS SSL) + `aiokafka` (exponential backoff + lag metrics) + `@ArthalaIDBot` | **Aiven** + **Coolify VPS** (`arthala-worker`, `mem_limit: 250m`) |
| **Lakehouse Storage** | S3-Compatible Parquet (`bronze/`, `silver/`, `gold/`, `quarantine/`, `mlflow-artifacts/`) | **Backblaze B2 Free** (10 GB, no card) / **Cloudflare R2** |
| **Batch Compute & Transform** | DuckDB + `dbt-duckdb` (103 schema & singular tests) + Pandera contracts | **GitHub Actions** (Mon–Fri 18:30 WIB Cron) |
| **Serving Database (OLTP)** | Neon Serverless Postgres 16 (serving marts, watchlists, auth, watermarks, MLflow tracking) | **Neon Free** |
| **MLOps & Drift Monitoring** | MLflow Model Registry + Evidently AI | **GitHub Actions** + S3 / Neon |
| **Observability** | Prometheus (`/metrics`), `structlog` JSON, cgroup RAM + Kafka lag → Grafana Alloy | **Grafana Cloud Free** + **Coolify VPS** (`grafana-alloy`, `mem_limit: 100m`) |
| **Payments (QRIS)** | Mayar.id Payment Links + HMAC-verified idempotent webhooks *(pending merchant KYC)* | **Mayar.id** |

### Strict 2 GB Coolify VPS Budget vs. Measured Live Footprint

| Container | Docker `mem_limit` | Measured Live RAM (`docker stats`) | Engineering Guardrails |
|---|---:|---:|---|
| `arthala-api` | `450m` | **`193.3 MiB`** (`43.0%`) | `--workers 1`, LightGBM + SHAP loaded once at startup, `OMP_NUM_THREADS=1` |
| `arthala-worker` | `250m` | **`34.2 MiB`** (`13.7%`) | Isolated `worker` dependency group (zero pandas/ML deps), async backoff loop |
| `grafana-alloy` | `100m` | **`45.0 MiB`** (`45.0%`) | `GOMEMLIMIT=75MiB`, series allowlist (`< 500` active series), zero Docker socket |
| **Total Arthala Stack** | **`800m`** | **`272.4 MiB`** | **0 JVM/Spark/Airflow/Kafka brokers on VPS**; frontend offloaded to Cloudflare Workers |

---

## 6. 3-Minute Live System Architecture Demo Script

Use this timed walkthrough during technical reviews or interviews (full verification runbook in [`docs/Walkthrough.md`](docs/Walkthrough.md)):

1. **The Systems Constraint (30s):** Open https://arthala-id.robitalhazmi.workers.dev and explain how **Arthala ID** runs a full Indonesian stock lakehouse, LightGBM+SHAP API, Kafka alert worker, and Grafana Cloud observability stack at **$0/month cloud burn** inside **`272.4 MiB` measured Coolify VPS RAM** (`800 MiB` hard cap).
2. **Medallion Lakehouse & Data Quality (45s):** Open [`/status`](https://arthala-id.robitalhazmi.workers.dev/status) (toggle `EN | ID`) and the latest green [`etl-daily`](https://github.com/robitalhazmi/arthala-id/actions/workflows/etl_daily.yml) run. Highlight **Pandera schema contracts + S3 Quarantine/DLQ** (malformed rows are never silently dropped), **103 `dbt-duckdb` Write-Audit-Publish tests**, and idempotent Neon sync watermarks.
3. **Production MLOps & Explainability (45s):** Open `/ticker/BBCA` (Safe, banking-adjusted) and `/ticker/WSKT` (High Risk, IDX Notasi Khusus `E, L, X`). Show **TradingView Lightweight Charts**, Altman Z / Beneish M cards, and **bilingual Top-3 SHAP explanations**, backed by [`ml-retrain`](https://github.com/robitalhazmi/arthala-id/actions/workflows/ml_retrain.yml) (time-series CV, MLflow `@staging → @production` PR-AUC gate, and Evidently AI drift monitoring).
4. **24/7 Real-Time Kafka Streaming & SRE Observability (45s):** Trigger [`replay_demo.yml`](https://github.com/robitalhazmi/arthala-id/actions/workflows/replay_demo.yml) on GitHub Actions to stream historical IDX ticks & demo anomalies into Aiven Kafka → `arthala-worker` → [`@ArthalaIDBot`](https://t.me/ArthalaIDBot), then open the 1-page **Grafana Cloud SRE Dashboard** ([`arthala-sre-dashboard.json`](infra/coolify/grafana/arthala-sre-dashboard.json)) showing FastAPI p95 latency, Kafka consumer lag, and container RAM vs caps.
5. **Enterprise Portability Bridge (15s):** Point to [`infra/terraform/`](infra/terraform), [`infra/k8s/`](infra/k8s), and [`pipelines/airflow/`](pipelines/airflow) — demonstrating how the exact same containers and CLI pipelines scale horizontally onto Kubernetes (HPA/PDB/ResourceQuota) and Apache Airflow without code changes.

---

## 7. Tiered Feature & Monetization Model

| Feature | Free Tier (Public Web + Basic Bot) | Pro Tier (Rp39.000/mo via Mayar.id QRIS) |
|---|---|---|
| Public IDX Screener (PER, PBV, ROE, DER, Yield) | Full access (EOD) | Full access + advanced forensic filters |
| Ticker Deep-Dive (Lightweight Charts + Fundamentals) | Full access | Full access + multi-year quarterly history |
| v1 ML Financial Distress & Anomaly Score | Traffic-light tier (`SAFE` / `WATCH` / `HIGH_RISK`) | Exact probability score + Top-3 SHAP reasons (`EN` / `ID`) |
| Personal Watchlist & Dividend Cum-Date Calendar | Up to 5 tickers | Unlimited tickers |
| Telegram Alerts (`@ArthalaIDBot`) | Daily EOD digest | Instant real-time Kafka-driven alerts |

---

## 8. Monorepo Structure

```text
arthala-id/
├── .agents/workflows/          # Antigravity slash workflows (/next-task, /verify-all, /run-etl-local, /pr-ready)
├── .github/workflows/          # ci.yml, etl_daily.yml, ml_retrain.yml, replay_demo.yml, deploy_web.yml
├── apps/
│   ├── api/                    # FastAPI REST API, LightGBM+SHAP online inference, cgroup /metrics
│   ├── worker/                 # Async Kafka consumer (backoff + lag metrics), anomaly rules, @ArthalaIDBot
│   └── web/                    # Next.js App Router + vinext (Cloudflare Workers), Lightweight Charts, EN/ID
├── pipelines/
│   ├── ingestion/              # IDX/yfinance collectors, Pandera contracts, S3 Quarantine/DLQ, Neon sync
│   ├── dbt/                    # dbt-duckdb Bronze -> Silver -> Gold forensic feature stores (103 tests)
│   ├── ml/                     # Causal labels, LightGBM CV, MLflow registry, bilingual SHAP, Evidently drift
│   ├── replay/                 # 24/7 Historical IDX tick & disclosure Kafka Replay Producer
│   └── airflow/                # Portable Apache Airflow 2.10+ DAG mirrors (enterprise showcase)
├── infra/
│   ├── docker/                 # docker-compose.local.yml (offline Postgres 16, MinIO, Redpanda)
│   ├── coolify/                # docker-compose.prod.yml, Grafana Alloy config, 1-page SRE dashboard JSON
│   ├── k8s/                    # Helm v2 chart & k3s Kustomize manifests (HPA, PDB, ResourceQuota)
│   ├── terraform/              # Terraform IaC for Cloudflare R2, Neon Serverless Postgres & Aiven Kafka
│   └── sql/ddl.sql             # Idempotent Neon Postgres serving schema + covering indexes
├── docs/                       # Implementation_Plan.md, Task.md, Walkthrough.md, assets/ screenshots & GIF
├── tests/                      # Smoke, workflow, container, observability, CLI & enterprise infra suites
├── pyproject.toml              # Python 3.12 uv workspace, ruff, mypy --strict, pytest --cov
└── Justfile                    # Standardized local dev, sandbox, ETL & verification commands
```

---

## 9. Local Offline Development Quickstart

### Prerequisites
- Python **3.12+** & [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose v2
- [`just`](https://github.com/casey/just) (`uv tool install rust-just`)
- Node.js **22 LTS** (for `apps/web`)

### Run Completely Offline

```bash
# 1. Install locked Python dependencies, pre-commit hooks, and local .env
just bootstrap

# 2. Boot local Postgres 16 (5432), MinIO (9000/9001), and Redpanda (9092/8080)
#    Applies infra/sql/ddl.sql, creates bucket `arthala-lakehouse`, and initializes 4 Kafka topics
just up

# 3. Run the full Medallion ETL + dbt-duckdb + Neon sync locally
just etl-local

# 4. Run all Python, Compose, and security quality gates
just check

# 5. Start the web dashboard locally (EN/ID + Lightweight Charts)
cd apps/web && npm ci && npm run dev
```

---

## 10. Canonical Documentation

- [`AGENTS.md`](AGENTS.md) — Engineering standards, 2 GB VPS guardrails, and Antigravity IDE workflow.
- [`docs/Implementation_Plan.md`](docs/Implementation_Plan.md) — System architecture, Medallion Parquet layout, Neon DDL, and forensic ML formulas.
- [`docs/Task.md`](docs/Task.md) — Phased engineering backlog and active completion tracker.
- [`docs/Walkthrough.md`](docs/Walkthrough.md) — Local sandbox setup, cloud provisioning, Coolify deploy, and verification runbook.
- [`infra/coolify/grafana/README.md`](infra/coolify/grafana/README.md) — Grafana Cloud Free SRE dashboard import & alert rule runbook.

---

## License

MIT © **Robit Al Hazmi**
