# =============================================================================
# Arthala ID — Neon Serverless Postgres (OLTP Serving + Branch-Per-Env)
#
# Matches infra/sql/ddl.sql (8 serving tables + covering screener indexes):
#   - Pooled endpoint (`-pooler`) -> arthala-api (max 5 conns) & arthala-worker (max 3 conns)
#   - Direct endpoint             -> GitHub Actions / Airflow bulk upserts & DDL migrations
#   - Staging branch              -> Isolated copy-on-write DB branch for safe migration testing
# =============================================================================

resource "neon_project" "arthala" {
  name                      = "${var.neon_project_name}-${var.environment}"
  region_id                 = var.neon_region_id
  pg_version                = var.neon_pg_version
  history_retention_seconds = 86400

  default_endpoint_settings {
    autoscaling_limit_min_cu = var.neon_autoscaling_min_cu
    autoscaling_limit_max_cu = var.neon_autoscaling_max_cu
    suspend_timeout_seconds  = var.neon_suspend_timeout_seconds
  }
}

resource "neon_role" "app" {
  project_id = neon_project.arthala.id
  branch_id  = neon_project.arthala.default_branch_id
  name       = var.neon_role_name
}

resource "neon_database" "arthala" {
  project_id = neon_project.arthala.id
  branch_id  = neon_project.arthala.default_branch_id
  name       = var.neon_database_name
  owner_name = neon_role.app.name
}

resource "neon_branch" "staging" {
  project_id = neon_project.arthala.id
  parent_id  = neon_project.arthala.default_branch_id
  name       = "staging"
}

resource "neon_endpoint" "staging_rw" {
  project_id               = neon_project.arthala.id
  branch_id                = neon_branch.staging.id
  type                     = "read_write"
  pooler_enabled           = true
  autoscaling_limit_min_cu = var.neon_autoscaling_min_cu
  autoscaling_limit_max_cu = var.neon_autoscaling_min_cu
  suspend_timeout_seconds  = var.neon_suspend_timeout_seconds
}
