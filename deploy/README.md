# Pinakes — Cloud / Hosting (Stream B)

The hosting plan, as reviewable infrastructure-as-code. Owned by the **ingest-cloud**
stream (`WORK_DESIGNATION.md`). Stack is **all-GCP + Cloudflare** — **no Supabase,
no Vercel** (those are explicitly dropped in `DECISIONS.md` X7 and the PRD §8.3
banner). Stripe is deferred to monetization (Stage 4).

## Topology

```
                          ┌──────────────────────── Cloudflare ────────────────────────┐
   agents / CLI / MCP ───▶│  pinakes.ai  ──▶  Pages (static site + dashboard SPA)        │
   (machine API keys)     │  R2 (snapshot store: paper records + figure CAS, ZERO egress)│
                          └───────────────┬─────────────────────────────────────────────┘
                                          │ (the API reads/writes R2 via ingest/r2)
   humans (dashboard) ──Firebase Auth──▶  │
                          ┌───────────────▼──────────────── GCP ───────────────────────┐
                          │  Cloud Run  (API · MCP · resolver · workers; scales to zero) │
                          │      │  validates pk_live_ API keys (hash lookup)            │
                          │  Cloud SQL (Postgres): accounts · api_keys · usage · …       │
                          │  Artifact Registry (container images) · Secret Manager        │
                          └─────────────────────────────────────────────────────────────┘
```

- **Cloudflare R2** — the content-addressed snapshot store (`engine/snapshot.Backend`
  implemented by `ingest/r2`). Zero egress is the whole reason R2 is here: agents read
  markdown + figures effectively free to serve.
- **Cloudflare Pages** — the static marketing/docs site **and** the human dashboard SPA,
  on the real domain `pinakes.ai` (never a `*.pages.dev` URL).
- **GCP Cloud Run** — the Go API/MCP binary (core's `api/`, not built yet), the resolver,
  and ingest workers. Scales to zero; bootstraps on the founder's existing GCP credits.
- **GCP Cloud SQL (Postgres)** — the metadata DB. This repo owns the **hosted-service
  auth/metering** tables (`deploy/sql/0001_accounts.sql`: plans, accounts, api_keys,
  usage_events). The **engine-data** tables (manifest index, connector registry,
  identifier graph) are the core stream's lane and are NOT defined here.
- **Auth** — two distinct planes:
  - **Machine auth (primary):** in-house API keys, prefix `pk_live_`, only the SHA-256
    **hash** stored (never the key). Validated in the Cloud Run API middleware (core's lane).
  - **Human dashboard auth:** **Firebase Auth** (email/OAuth/magic-link). The dashboard
    sends the Firebase ID token to the API, which maps `firebase_uid → accounts.id`.
- **No GPU here.** GPU is needed only for the arXiv PDF→OCR conversion fallback (~10–15%
  of papers, batch, off the serving path, Stage 6) and is deferred until the converter
  exists and we choose CPU vs hosted vision-LLM vs self-hosted spot-GPU. The serving
  product is deliberately GPU-free (PRD margin thesis).

## What the founder must provide (then this applies cleanly)

Needed NOW (the dashboard / accounts / payments layer runs on GCP only):

| Input | Where it goes | Status |
|---|---|---|
| **GCP project ID** | untracked `terraform.tfvars` / `TF_VAR_project_id` (kept out of the repo) | ✅ have it |
| **Firebase** (enable in the same GCP project; choose login methods) | `firebase_project_id` (defaults to `project_id`) | ⏳ confirm |

Needed LATER (only when we serve data to agents — the R2/Cloudflare layer is the
data-serving warehouse, NOT required for the dashboard):

| Input | Where it goes | Status |
|---|---|---|
| **Cloudflare account ID** + R2/Pages API token | `cloudflare_account_id`, `CLOUDFLARE_API_TOKEN` env | ⏳ later |
| Domain `pinakes.ai` delegated to Cloudflare (FOUNDER_ACTIONS §1) | DNS / Pages custom domain | ⏳ later |

None of these block local development or the static site preview. Note: `terraform
apply` also needs the Terraform + gcloud CLIs and `gcloud auth` — applying real
(billable) infra is a deliberate step done together, not run unattended.

## Provisioning runbook

> Requires the Terraform CLI and `gcloud` (not installed in the dev box yet). The config
> below is complete and reviewable; provider attribute schemas should be re-checked at
> apply time (providers move fast).

```bash
cd deploy/terraform
cp terraform.tfvars.example terraform.tfvars     # fill in project_id, cloudflare_account_id, region
export CLOUDFLARE_API_TOKEN=...                   # R2 + Pages permissions; never commit it
export TF_VAR_db_password=...                     # Cloud SQL app-user password (sensitive)

gcloud auth application-default login             # GCP creds for the provider
terraform init
terraform plan                                    # review
terraform apply

# Then load the accounts schema into the new Cloud SQL instance:
#   cloud-sql-proxy <connection-name> &           (or use the public IP + authorized network)
#   psql "$DATABASE_URL" -f ../sql/0001_accounts.sql
```

Cloud Run deploys an image from Artifact Registry; until core's `api/` binary exists, the
service is created with a placeholder image (`var.api_image`, default a hello-world) and
min instances 0, so it costs nothing. Swap `api_image` to the real image when it lands.

## Cost (v0)

~$80–150/month at v0 scale (Cloud Run scale-to-zero + a small Cloud SQL instance +
Artifact Registry + Secret Manager), comfortably inside the existing GCP credit. R2 has
zero egress; Pages and Firebase Auth (Spark tier) are free at this scale. See
`ARXIV.md §6` and PRD §10 for the data-layer numbers.

## Files

```
deploy/
  README.md                 # this file
  terraform/
    versions.tf             # providers + version pins
    variables.tf            # all inputs (project, region, db, cloudflare, firebase, image)
    gcp.tf                  # API enablement, service accounts/IAM, Cloud SQL, Cloud Run, Artifact Registry, Secret Manager
    cloudflare.tf           # R2 buckets + Pages project
    outputs.tf              # connection strings, URLs, service-account emails
    terraform.tfvars.example
  sql/
    0001_accounts.sql       # hosted-service auth/metering schema (this stream's lane)
```
