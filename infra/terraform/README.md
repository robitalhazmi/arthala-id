# Arthala ID — Enterprise Terraform IaC (`infra/terraform/`)

Declarative Infrastructure-as-Code documenting **Arthala ID's** (*by Robit Al Hazmi*) cloud data and streaming backbone:

- **`r2.tf`:** Cloudflare R2 private Medallion Lakehouse bucket (`arthala-lakehouse`, `APAC`) hosting Bronze/Silver/Gold Hive-partitioned Parquet, Pandera Quarantine/DLQ, MLflow artifacts, and Evidently drift reports. *(Our live zero-card stack uses S3-compatible Backblaze B2 Free with the identical bucket and prefix contract.)*
- **`neon.tf`:** Neon Serverless Postgres 16 (`aws-ap-southeast-1`) with autoscaling (`0.25–1.0 CU`), scale-to-zero (`300s`), pooled & direct endpoints, and a copy-on-write `staging` branch.
- **`aiven.tf`:** Aiven for Apache Kafka (`do-sgp`) with mTLS SSL authentication, `auto_create_topics_enable = false`, and all 4 managed topics (`idx.ticks.raw`, `idx.disclosures.raw`, `alerts.dispatch`, `user.subscription.updated`) provisioned with 2 partitions each.

## Usage

```bash
cd infra/terraform

# Export provider tokens (never commit credentials to terraform.tfvars)
export TF_VAR_cloudflare_api_token="<scoped-r2-token>"
export TF_VAR_neon_api_key="<neon-api-key>"
export TF_VAR_aiven_api_token="<aiven-api-token>"

cp terraform.tfvars.example terraform.tfvars
terraform init
terraform fmt -check -recursive
terraform validate
terraform plan -out=tfplan
```

> **Safety Guardrail (`AGENTS.md §2.3`):** Never run `terraform destroy` or destructive updates against the live production Neon database or Lakehouse bucket.
