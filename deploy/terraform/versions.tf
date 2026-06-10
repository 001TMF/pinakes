# Provider + version pins. Re-check provider attribute schemas at apply time;
# both providers move fast and some resource attributes below may need a nudge.
terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 4.40"
    }
  }

  # Recommended for real use: a remote backend (GCS) so state isn't local-only.
  # Uncomment and set the bucket once the project exists.
  # backend "gcs" {
  #   bucket = "pinakes-tfstate"
  #   prefix = "deploy"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# The Cloudflare provider reads CLOUDFLARE_API_TOKEN from the environment.
# Token needs: R2 (edit) + Pages (edit) for the account in var.cloudflare_account_id.
provider "cloudflare" {}
