output "cloud_run_url" {
  description = "Public URL of the API/MCP service."
  value       = google_cloud_run_v2_service.api.uri
}

output "cloud_sql_connection_name" {
  description = "Cloud SQL connection name (project:region:instance) for the connector / cloud-sql-proxy."
  value       = google_sql_database_instance.main.connection_name
}

output "cloud_sql_public_ip" {
  description = "Cloud SQL public IP (for one-off psql loads of deploy/sql/*.sql via the proxy)."
  value       = google_sql_database_instance.main.public_ip_address
}

output "api_service_account" {
  description = "Service account the API runs as."
  value       = google_service_account.api.email
}

output "artifact_registry_repo" {
  description = "Docker repo to push the API image to."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.containers.repository_id}"
}

output "r2_bucket" {
  description = "R2 bucket backing the snapshot store (set as PROVENIR_S3_BUCKET)."
  value       = cloudflare_r2_bucket.snapshots.name
}

output "pages_project" {
  description = "Cloudflare Pages project name."
  value       = cloudflare_pages_project.site.name
}

output "pages_subdomain" {
  description = "Default Pages subdomain (prod serves on the custom domain instead)."
  value       = cloudflare_pages_project.site.subdomain
}
