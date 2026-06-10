# Cloudflare: R2 (the snapshot store) + Pages (the static site + dashboard SPA).
# The provider reads CLOUDFLARE_API_TOKEN from the environment.

# R2 bucket backing engine/snapshot via ingest/r2. One bucket; the literature
# domain uses a KeyPrefix namespace ("lit/") within it (see ingest/r2/config.go),
# so it never co-mingles with biology snapshots even in one bucket.
resource "cloudflare_r2_bucket" "snapshots" {
  account_id = var.cloudflare_account_id
  name       = "pinakes-snapshots-${var.environment}"
  location   = var.r2_location
}

# Pages project for the static marketing/docs site and the human dashboard SPA.
# Connect a Git repo (or wrangler direct upload) after the repo remote exists.
resource "cloudflare_pages_project" "site" {
  account_id        = var.cloudflare_account_id
  name              = "pinakes-site"
  production_branch = "main"

  # Static output (plain HTML or a static-export build). Adjust if the dashboard
  # build emits to a subdir.
  build_config {
    build_command   = ""    # static; no build step for the marketing pages
    destination_dir = "web"
    root_dir        = ""
  }

  deployment_configs {
    production {
      # Public, non-secret config for the dashboard SPA. Firebase web API keys are
      # NOT secret (they identify the project, not authorize access).
      environment_variables = {
        PINAKES_ENV         = var.environment
        FIREBASE_PROJECT_ID = local.firebase_project_id
      }
    }
    preview {
      environment_variables = {
        PINAKES_ENV = "preview"
      }
    }
  }
}
