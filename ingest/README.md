# Stream B — Ingestion & Cloud

Owner: the **ingest-cloud** agent (`WORK_DESIGNATION.md`). Everything that runs
*outside* the engine binary: getting data in (arXiv) and standing the service up
(GCP + Cloudflare). Coordinates with Stream A (core) through exactly two frozen
seam contracts: `snapshot.Backend` and `literature.PaperRecord`.

Branch: `feat/ingest-cloud` (worktree at `../provenir-ingest`). Opens PRs to `main`.
Directory ownership (CI-enforced): Stream B owns `ingest/**`, `deploy/**`, the R2/S3
backend package, and cloud config. It does **not** edit `engine/** connectors/**
cli/ mcp/ api/ idl/** schema/** literature/doc.go`.

## Status

### ✅ #1 — R2/S3 snapshot backend (`ingest/r2`) — DONE, verified
Content-addressed `snapshot.Backend` for Cloudflare R2 / any S3-compatible store
(MinIO, …). A drop-in for `snapshot.FSBackend`.

- AWS SDK v2 isolated behind a 5-method `objectAPI` seam → hermetic unit tests over
  an in-memory fake (no network, no Docker, race-clean).
- Behavioral + **OpStats accounting parity proven against `FSBackend`** via one
  shared conformance suite run on both backends.
- Content-addressing enforced loudly (Put verifies hash before upload; Get
  re-verifies after download → `ErrCorrupt`). `ErrNotFound` mapping; `NoSuchBucket`
  is NOT mistaken for a missing object. `List` pagination terminates and is loud on
  any inconsistency (never hangs, never silently partial). Bounded sharded per-key
  write lock keeps concurrent same-key Put accounting identical to FSBackend.
- Adversarially verified (5 independent skeptics, isolated worktrees, runnable
  probes); all findings fixed with regression tests. See commits `beacb55`, `2af5824`.

Test: `go test ./ingest/r2/... -race -count=1 -timeout 60s` (hermetic, always green).

Integration (real store, opt-in — NOT in the default run):
```
docker run -d --name provenir-minio -p 9000:9000 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin minio/minio server /data
PROVENIR_S3_ENDPOINT=http://localhost:9000 PROVENIR_S3_REGION=us-east-1 \
PROVENIR_S3_BUCKET=provenir-itest PROVENIR_S3_ACCESS_KEY=minioadmin \
PROVENIR_S3_SECRET_KEY=minioadmin PROVENIR_S3_PATH_STYLE=1 \
  go test -tags integration -race -count=1 -timeout 120s ./ingest/r2/...
```
(Targets real Cloudflare R2 too: set the account endpoint, `REGION=auto`, R2 token creds.)

### ⏳ #2 — arXiv converter prototype — NOT STARTED
One paper (LaTeX e-print source preferred ~90%; PDF+OCR fallback ~10%) →
`literature.PaperRecord`: version-pinned `arxiv:ID@vN`, markdown body, ordered
`[]FigureRef` (each figure stored at `sha256(bytes)` in a `snapshot.Backend`,
referenced by hash), per-paper license/attribution, pinned `ConverterVersion`.
Must be byte-stable (same paper in → identical markdown + identical figure hashes).
Ships LAST (Stage 6) but buildable now in parallel.

### ⏳ #3 — Cloud / deploy scaffolding — NOT STARTED (partly gated)
All-GCP (Cloud Run + Cloud SQL/Postgres, no Supabase) + Cloudflare (R2 + Pages).
Stripe deferred. Needs the founder's **GCP project ID**; landing host = Cloudflare
Pages by default.

## Open founder inputs (none block #1)
- Start Docker Desktop → run the MinIO integration test in-session.
- GitHub username → add remote + push `feat/ingest-cloud` (FOUNDER_ACTIONS X2).
- GCP project ID → required for #3 live provisioning.
