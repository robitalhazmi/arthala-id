# =============================================================================
# Arthala ID — by Robit Al Hazmi
# Terraform Provider Constraints & Remote Backend Blueprint (Task 5.3)
# =============================================================================

terraform {
  required_version = ">= 1.8.0"

  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 4.45"
    }
    neon = {
      source  = "kislerdm/neon"
      version = "~> 0.6"
    }
    aiven = {
      source  = "aiven/aiven"
      version = "~> 4.30"
    }
  }

  # Optional S3-compatible remote state backend (Cloudflare R2 or Backblaze B2):
  # backend "s3" {
  #   bucket                      = "arthala-terraform-state"
  #   key                         = "prod/terraform.tfstate"
  #   region                      = "auto"
  #   skip_credentials_validation = true
  #   skip_metadata_api_check     = true
  #   skip_region_validation      = true
  #   skip_requesting_account_id  = true
  #   use_path_style              = true
  # }
}

provider "cloudflare" {
  api_token = var.cloudflare_api_token
}

provider "neon" {
  api_key = var.neon_api_key
}

provider "aiven" {
  api_token = var.aiven_api_token
}
