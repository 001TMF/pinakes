# All inputs. Fill terraform.tfvars (copy terraform.tfvars.example); keep secrets
# out of version control (db_password comes from TF_VAR_db_password; the Cloudflare
# token from CLOUDFLARE_API_TOKEN).

variable "project_id" {
  type        = string
  description = "GCP project ID (the founder's existing account with credits)."
}

variable "region" {
  type        = string
  description = "GCP region for Cloud Run, Cloud SQL, Artifact Registry."
  default     = "us-east1" # co-locate near arXiv's S3 bulk bucket (us-east-1) for ingest.
}

variable "environment" {
  type        = string
  description = "Deployment environment label (dev|staging|prod)."
  default     = "prod"
}

# ---- Cloud SQL (Postgres) ----------------------------------------------------

variable "db_tier" {
  type        = string
  description = "Cloud SQL machine tier. db-f1-micro/db-g1-small are fine at v0."
  default     = "db-g1-small"
}

variable "db_name" {
  type        = string
  description = "Application database name."
  default     = "pinakes"
}

variable "db_user" {
  type        = string
  description = "Application database user."
  default     = "pinakes_app"
}

variable "db_password" {
  type        = string
  description = "Application DB user password. Provide via TF_VAR_db_password; never commit."
  sensitive   = true
}

variable "db_deletion_protection" {
  type        = string
  description = "Guard against accidental Cloud SQL instance deletion."
  default     = true
}

# ---- Cloud Run (the API/MCP binary — core's api/, not built yet) -------------

variable "api_image" {
  type        = string
  description = "Container image for the API service. Placeholder until core's api/ binary ships."
  default     = "us-docker.pkg.dev/cloudrun/container/hello"
}

variable "api_min_instances" {
  type        = number
  description = "Min Cloud Run instances. 0 = scale to zero (no idle cost)."
  default     = 0
}

variable "api_max_instances" {
  type        = number
  description = "Max Cloud Run instances."
  default     = 4
}

# ---- Cloudflare --------------------------------------------------------------

variable "cloudflare_account_id" {
  type        = string
  description = "Cloudflare account ID that owns R2 + Pages."
}

variable "r2_location" {
  type        = string
  description = "R2 bucket location hint (e.g. ENAM = eastern North America, near us-east1)."
  default     = "ENAM"
}

variable "site_domain" {
  type        = string
  description = "Public site domain (Pages custom domain). Never a *.pages.dev URL in prod."
  default     = "pinakes.ai"
}

# ---- Firebase (human dashboard auth) -----------------------------------------

variable "firebase_project_id" {
  type        = string
  description = "Firebase project for human dashboard auth. Defaults to the GCP project (Firebase can live in the same project)."
  default     = ""
}
