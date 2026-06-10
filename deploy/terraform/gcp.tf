locals {
  # Firebase can live in the same GCP project; default to it when unset.
  firebase_project_id = var.firebase_project_id != "" ? var.firebase_project_id : var.project_id
  labels = {
    app         = "pinakes"
    environment = var.environment
    managed-by  = "terraform"
  }
}

# ---- Enable the APIs we use --------------------------------------------------

resource "google_project_service" "services" {
  for_each = toset([
    "run.googleapis.com",
    "sqladmin.googleapis.com",
    "secretmanager.googleapis.com",
    "artifactregistry.googleapis.com",
    "iam.googleapis.com",
    "compute.googleapis.com", # Cloud SQL private IP / networking
    "firebase.googleapis.com",
    "identitytoolkit.googleapis.com", # Firebase Auth
  ])
  service            = each.value
  disable_on_destroy = false
}

# ---- Artifact Registry (container images for Cloud Run) ----------------------

resource "google_artifact_registry_repository" "containers" {
  location      = var.region
  repository_id = "pinakes"
  description   = "Pinakes service container images"
  format        = "DOCKER"
  labels        = local.labels
  depends_on    = [google_project_service.services]
}

# ---- Service account the API runs as -----------------------------------------

resource "google_service_account" "api" {
  account_id   = "pinakes-api"
  display_name = "Pinakes API (Cloud Run)"
  depends_on   = [google_project_service.services]
}

# Least privilege: the API reads its secrets and connects to Cloud SQL. It does
# NOT get project-wide roles.
resource "google_project_iam_member" "api_sql_client" {
  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.api.email}"
}

resource "google_project_iam_member" "api_secret_accessor" {
  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.api.email}"
}

# ---- Cloud SQL (Postgres) — the metadata DB ----------------------------------

resource "google_sql_database_instance" "main" {
  name             = "pinakes-pg"
  database_version = "POSTGRES_16"
  region           = var.region
  deletion_protection = var.db_deletion_protection
  depends_on          = [google_project_service.services]

  settings {
    tier              = var.db_tier
    availability_type = "ZONAL" # upgrade to REGIONAL for HA at Stage 4/5
    disk_autoresize   = true
    disk_type         = "PD_SSD"
    user_labels       = local.labels

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      start_time                     = "07:00" # UTC
    }

    ip_configuration {
      # v0: public IP + Cloud SQL connector from Cloud Run (the connector tunnels;
      # no broad network exposure). Move to private IP (VPC) at Stage 4/5.
      ipv4_enabled = true
    }
  }
}

resource "google_sql_database" "app" {
  name     = var.db_name
  instance = google_sql_database_instance.main.name
}

resource "google_sql_user" "app" {
  name     = var.db_user
  instance = google_sql_database_instance.main.name
  password = var.db_password
}

# ---- Secret Manager: hand the DB password + DSN to the API at runtime --------

resource "google_secret_manager_secret" "db_password" {
  secret_id  = "pinakes-db-password"
  labels     = local.labels
  replication { auto {} }
  depends_on = [google_project_service.services]
}

resource "google_secret_manager_secret_version" "db_password" {
  secret      = google_secret_manager_secret.db_password.id
  secret_data = var.db_password
}

# DSN over the Cloud SQL unix socket the Cloud Run connector mounts at /cloudsql.
resource "google_secret_manager_secret" "database_url" {
  secret_id  = "pinakes-database-url"
  labels     = local.labels
  replication { auto {} }
  depends_on = [google_project_service.services]
}

resource "google_secret_manager_secret_version" "database_url" {
  secret = google_secret_manager_secret.database_url.id
  secret_data = format(
    "postgres://%s:%s@/%s?host=/cloudsql/%s",
    var.db_user, var.db_password, var.db_name, google_sql_database_instance.main.connection_name,
  )
}

# ---- Cloud Run: the API / MCP / resolver service -----------------------------

resource "google_cloud_run_v2_service" "api" {
  name     = "pinakes-api"
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"
  labels   = local.labels

  template {
    service_account = google_service_account.api.email
    scaling {
      min_instance_count = var.api_min_instances
      max_instance_count = var.api_max_instances
    }

    # Mount the Cloud SQL instance so the app reaches Postgres over a unix socket.
    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [google_sql_database_instance.main.connection_name]
      }
    }

    containers {
      image = var.api_image

      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }

      env {
        name = "DATABASE_URL"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.database_url.secret_id
            version = "latest"
          }
        }
      }
      env {
        name  = "FIREBASE_PROJECT_ID"
        value = local.firebase_project_id
      }
      env {
        name  = "PINAKES_ENV"
        value = var.environment
      }
      # R2 wiring (the ingest/r2 backend) is injected as secrets when the bucket
      # token is provisioned — see PROVENIR_S3_* in ingest/r2/config.go.
    }
  }

  depends_on = [
    google_secret_manager_secret_version.database_url,
    google_project_iam_member.api_secret_accessor,
  ]
}

# The API authenticates callers itself (pk_live_ API keys), so the Cloud Run
# service allows unauthenticated invocation and does key validation in-app.
resource "google_cloud_run_v2_service_iam_member" "api_public" {
  name     = google_cloud_run_v2_service.api.name
  location = google_cloud_run_v2_service.api.location
  role     = "roles/run.invoker"
  member   = "allUsers"
}
