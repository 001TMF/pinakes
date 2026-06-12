# Cloud Review — `ingest-cloud` (R2 backend + deploy + web)

**Reviewer:** cloud-evaluator (team `cloud-review`)
**Date:** 2026-06-10
**Branch evaluated:** `feat/ingest-cloud` @ `ab13c25` (worktree `/Users/tristanfarmer/Projects/provenir-ingest`)
**Target for merge:** `main` @ `d9297fe`
**Method:** read-only review of every cloud file + ran the hermetic suite (`go test ./ingest/... -race -count=1`), `go build`, `go vet`, and the full branch diff vs the merge-base.

---

## Executive summary

**Verdict: SOLID — ship after a rebase and one real-store integration run.**

The R2/S3 backend is the strongest part of the work and is genuinely correctness-grade. It faithfully implements `snapshot.Backend`, **enforces the content-addressing invariant loudly on both Put and Get** (the single most important property), maps not-found correctly without swallowing a missing-bucket as an empty store, accounts `OpStats` bug-for-bug identically to `FSBackend` (proven by one shared conformance suite run against *both* backends), and is concurrency-safe under `-race`. The test suite is real, not tautological: it has corruption, not-found, idempotency, pagination-termination, transport-error, and concurrent-same-key parity tests, plus an opt-in integration suite against MinIO/R2. `go build`, `go vet`, and `go test -race` are all green.

**Directory-ownership: fully compliant.** The branch touches only `ingest/**`, `deploy/**`, `web/**`, and `go.mod`/`go.sum`. It edits **no** `engine/**`, `idl/**`, `schema/**`, `literature/doc.go`, or frozen-contract path. The apparent "idgraph deleted / governor changed" is **branch divergence only** (confirmed below), not an ownership violation.

**The web landing page is on-brand "Pinakes"** with no "operon"/"provenir" leakage. Terraform is sane, secrets are kept out of VCS, and IAM is least-privilege.

**The two things to fix before/at merge are not in the Go logic:** (1) rebase the branch onto current `main` so it carries core's `idgraph`/`governor` commits; (2) run the integration test against a real R2 bucket once, because the AWS SDK v2 default request-checksum behavior is exactly the kind of S3-gateway-compatibility issue the hermetic fake cannot catch. Plus a handful of low-severity polish items (the `provenir` codename lingering in the operator-facing `PROVENIR_S3_*` env var names; a doc claim about the credential chain that is slightly stronger than the code).

---

## 1. R2 backend correctness vs the seam

**Severity of section: no critical/high defects found.** Evidence: `ingest/r2/backend.go`, cross-checked against `engine/snapshot/backend.go`, `fsbackend.go`, `membackend_test.go`.

### What is correct (the load-bearing invariants)

- **Content-addressing enforced on Put, before any network call.** `backend.go:135-137` computes `hashKey(content)` and returns `snapshot.ErrCorrupt` on mismatch *before* the HEAD/PUT. Matches `FSBackend.Put` (`fsbackend.go:81-83`). A caller cannot store bytes under the wrong key.
- **Content-addressing re-verified on Get, after download.** `backend.go:199-201` re-hashes the downloaded bytes and returns `ErrCorrupt` on mismatch. This is the critical guarantee: **even if R2 hands back the wrong bytes (bit-rot, tampering, a buggy gateway), Get fails loudly and never returns wrong data.** Proven by `TestGetDetectsStoreCorruption` (`backend_test.go:48-64`, poisons the stored bytes) and the real-store `RealCorruptionDetected` subtest (`integration_test.go:76-96`).
- **Not-found mapping is correct and *narrow*.** `isNotFound` (`backend.go:314-353`) treats `NoSuchKey`/`NotFound` and bodyless HTTP 404 as absent, **but deliberately does NOT treat `NoSuchBucket` (also served as 404) as not-found** (`backend.go:336-338`). This is the right call — swallowing a missing bucket as "empty store" would be a silent-failure data-loss trap. Locked in by `TestIsNotFound_404Classification` and `TestGet_NoSuchBucket_IsLoudNotErrNotFound` (`regression_test.go:98-144`).
- **Put idempotency / `alreadyExisted`.** HEAD-then-PUT under a per-key lock (`backend.go:143-166`); a present object returns `(true, nil)` and writes nothing. Conformance `PutIsIdempotentDedup` asserts the second Put reports `alreadyExisted=true` and bills exactly 1 write + 2 existence checks.
- **`OpStats` parity with `FSBackend`.** Put bills one Exists unconditionally + one Put only on an actual write; a not-found or corrupt Get bills **zero** Gets; List bills exactly one op even across pagination. The same `runBackendConformance` suite asserts these counts against **both** `FSBackend` and the R2 backend (`backend_test.go:14-41`) — that cross-backend parity is the strongest possible evidence the accounting matches.
- **List semantics.** Ascending sort (`backend.go:270`), prefix-strip so keys are bare 64-hex (`backend.go:244`), filters stray non-content-key objects (`TestListFiltersStrayObjects`), and follows continuation tokens. Crucially, the pagination loop is **loud, not silently-partial, on a misbehaving gateway**: it errors on truncated-without-token, empty token, and a non-advancing (stuck) token instead of dropping keys or hanging (`backend.go:251-268`; `regression_test.go:24-76`). This is better than the AWS paginator's own silent stop and is exactly right for a correctness-critical layer.
- **Delete idempotency** — absent key is not an error (`backend.go:276-289`), matching `FSBackend` and the GC re-run contract.
- **Concurrency** — fixed 256-shard per-key mutex (`backend.go:35,121-124`) gives bounded memory (vs `FSBackend`'s grow-forever map) while serializing same-key writes so N racing Puts of one new key bill exactly one write. `TestConformance_*` runs under `-race`; `ConcurrentPutSameKeyAccountingParity` asserts `total.Puts==1` across 16 goroutines.
- **Degenerate-response safety** — a 200 with a nil `Body` is surfaced as an error, never a panic (`backend.go:188-193`; `TestGet_NilBody_ReturnsErrorNotPanic`). `FSBackend.Get` has no crash path and neither does this.

### Could it silently corrupt or lose data?
No path found. Every read and write is hash-gated; every "absent" decision is narrowed to true object-absence; every list inconsistency is an error. The cross-process write race is correctly reasoned about in `doc.go:62-67` (a double-write stores *identical* bytes, so it is harmless to data; it only over-counts cost).

### Finding 1.1 — MEDIUM — AWS SDK v2 default request checksum may break some S3 gateways (only an integration run can confirm)
`PutObject` (`backend.go:156-161`) sets no checksum options, so it inherits the SDK default. With `service/s3 v1.103.3` (`go.mod`), the default `RequestChecksumCalculation` is `WHEN_SUPPORTED`, which makes the SDK attach a `x-amz-checksum-crc32` (and, in newer combos, send `PutObject` bodies aws-chunked/`STREAMING-...-TRAILER`). Cloudflare R2 supports this today, but **some S3-compatible gateways and older MinIO builds reject the trailer/checksum header**, and the *hermetic fake cannot catch it* because the fake never sees real signing/headers (`fake_test.go` just reads `in.Body`). This is precisely the "thin SDK wiring (signing, headers, error shapes)" that `doc.go:30-33` says is "proven by the integration test" — but the integration test has **not been run** (Docker not up; `ingest/README.md:57-58` lists it as an open founder action). **Recommendation:** run `go test -tags integration` against a real R2 bucket (not just MinIO) once before relying on this in prod; if a gateway rejects the checksum, pin `RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired` (and/or `ResponseChecksumValidation`) in `New`'s `s3.Options`. This is the single highest-value verification still outstanding. Not a code defect — a coverage gap on the one layer the design itself says needs a live store.

### Finding 1.2 — LOW — `New` doc overstates credential isolation
`backend.go:76-77` comments "never consults the ambient AWS credential chain," and `config.go:28-29` repeats it. The code uses `config.LoadDefaultConfig` with a `StaticCredentialsProvider` (`backend.go:85-90`). Static creds **do** win for signing, so the security intent holds — but `LoadDefaultConfig` still reads ambient/default config for *other* settings (region resolution, shared-config files, endpoint env). The claim is marginally stronger than the behavior. **Recommendation:** either soften the comment to "credentials are always the static pair; the ambient chain cannot override them," or construct `aws.Config{}` directly without `LoadDefaultConfig`. Cosmetic; no functional risk.

### Finding 1.3 — LOW — `ContentLength` is set explicitly; harmless but redundant
`backend.go:160` sets `ContentLength` from a `bytes.Reader`, which the SDK can already infer. Harmless and arguably good (avoids chunked encoding for a seekable body). No action needed; noted only for completeness.

---

## 2. Test quality

**Severity of section: strong; no defect.** The suite genuinely exercises the invariants and runs fully hermetic (no creds, no Docker, no network) via the in-memory `fakeS3`.

- **The invariants are actually tested, not asserted tautologically.** Corruption (`TestGetDetectsStoreCorruption` poisons real stored bytes), not-found *and* its op-accounting (`GetMissing` checks `ErrNotFound` AND `Gets==0`), idempotency (`PutIsIdempotentDedup`), malformed-key rejection across all five methods (`RejectsMalformedKeys`, incl. `sha256:`-prefix, traversal, 65-char, non-hex), pagination termination on three distinct gateway pathologies (`regression_test.go`), transport-error propagation that must NOT be mistaken for `ErrNotFound`/`ErrCorrupt` (`TestTransportErrorsPropagate`), and concurrent same-key parity under `-race`.
- **Parity is proven structurally.** `runBackendConformance` runs the *identical* assertions against `snapshot.FSBackend` and the R2 backend (`backend_test.go:14-41`), so any behavioral or accounting drift between the two fails a test. This is the right way to prove a drop-in replacement.
- **The fake is honest.** `fakeS3` reproduces the S3 semantics the backend depends on (NoSuchKey on Get-miss, NotFound on Head-miss, idempotent Delete, prefix+pagination on List) and *deliberately does not* verify hashes, so `poison()` can prove the backend — not the fake — catches corruption (`fake_test.go:17-31,153-157`). Injectable per-op error fields drive the adversarial transport tests. Full per-op override funcs (`getFn`/`listFn`) drive the pathological-response tests.
- **Run result:** `go test ./ingest/... -race -count=1 -timeout 120s` → `ok  github.com/pinakes/pinakes/ingest/r2  1.6s`. `go build` and `go vet` clean. **Zero skips** in the default run (`t.Skip` only appears in the `//go:build integration` file when creds are absent, which is correct — that file is excluded from the default build).

### Finding 2.1 — LOW — the integration suite has never been executed
Covered functionally under Finding 1.1. As a *test-quality* matter: the integration file is well-built (unique per-run key prefixes, `t.Cleanup` sweep, runs the same conformance suite + a real on-store corruption check) but is unproven because it has not been run. The hermetic suite cannot substitute for it on the signing/checksum/error-shape layer. **Recommendation:** run it once against real R2 and record the result before merge.

---

## 3. Directory-ownership compliance

**Severity of section: COMPLIANT — no violation.**

`git diff --name-status main...feat/ingest-cloud` (three-dot, i.e. *only what this branch added* relative to the merge-base `99ec5ad`) shows additions confined to:
`deploy/README.md`, `deploy/sql/0001_accounts.sql`, `deploy/terraform/*.tf` (+ `.gitignore`, `.tfvars.example`), `ingest/README.md`, `ingest/r2/*.go`, `web/_headers`, `web/_redirects`, `web/index.html`, and `M go.mod`/`go.sum`.

A targeted grep for `engine/|idl/|schema/|literature/` in that diff returns **NONE**. The branch edits no Stream-A or FROZEN path. `go.mod` only *adds* the AWS SDK deps and **preserves** `golang.org/x/text v0.38.0`.

**On the "idgraph deleted / governor changed" alarm — confirmed to be pure divergence, NOT a deletion by this agent.** `git log feat/ingest-cloud..main` shows the five commits the branch lacks because it was cut from an older `main`:
```
d9297fe fix(idgraph): address adversarial-review findings …
4f60031 feat(engine): identifier graph … (engine/idgraph)
cd4fd79 test(governor): faithful grant-rate stress assertion …
a762e06 docs(resume): Governor done …
a57f20a test(governor): close reserve-verification gaps …
```
A two-dot `git diff main feat/ingest-cloud` shows `engine/idgraph/**` as "deleted" *only because the branch predates those commits* — the branch never touched `engine/`. **Do not report a deletion.** See §6 for the merge mechanics that preserve this core work.

---

## 4. Terraform / deploy soundness

**Severity of section: sound; one LOW + advisories.** Files reviewed: `versions.tf`, `variables.tf`, `gcp.tf`, `cloudflare.tf`, `outputs.tf`, `terraform.tfvars.example`, `.gitignore`, `deploy/sql/0001_accounts.sql`.

**Strong points:**
- **Secrets are not committed.** `db_password` is `sensitive` and sourced from `TF_VAR_db_password`; the Cloudflare token from `CLOUDFLARE_API_TOKEN`; `terraform.tfvars` + `*.tfstate` + `.terraform/` are git-ignored (`deploy/terraform/.gitignore`). `terraform.tfvars.example` carries only `REPLACE_WITH_*` placeholders. The DB password also flows into Secret Manager and the Cloud Run env via `secret_key_ref`, not plaintext env.
- **Least-privilege IAM.** The API service account gets only `roles/cloudsql.client` + `roles/secretmanager.secretAccessor` (`gcp.tf:49-59`), no project-wide roles. Comment explicitly notes this.
- **Sane defaults:** scale-to-zero Cloud Run (`api_min_instances=0` → no idle cost), placeholder `api_image` (hello-world) until core's `api/` ships, Cloud SQL deletion protection on, PITR + daily backups, region `us-east1` co-located with arXiv's S3 and R2 `ENAM`. Provider versions pinned (`google ~> 6.0`, `cloudflare ~> 4.40`, TF `>= 1.6`).
- **`versions.tf` is honest** about needing a remote (GCS) state backend before real use (currently commented out) and that provider attribute schemas should be re-checked at apply time.

**Finding 4.1 — LOW — Cloud SQL uses public IP with no authorized-networks restriction at v0.** `gcp.tf:83-87` sets `ipv4_enabled = true` and relies on the Cloud Run connector (unix socket) for app access, which is fine, but the instance still has a public IP and the config sets no `authorized_networks`. The `cloud_sql_public_ip` output (`outputs.tf:11-14`) exists for one-off `psql` schema loads. Default Cloud SQL still requires auth + SSL, so this is not open-by-default, but it is broader exposure than necessary. The code already flags "move to private IP (VPC) at Stage 4/5." **Recommendation:** acceptable for v0; before any real data lands, move to private IP or add `authorized_networks`. Advisory, not a blocker.

**Finding 4.2 — LOW — `cloudflare ~> 4.40` provider; resource schemas may have moved.** The Cloudflare TF provider's R2/Pages resource attributes changed across v4→v5. `versions.tf:1-2` and `deploy/README.md:69-72` already warn to re-check schemas at apply time, so this is acknowledged, not hidden. **Recommendation:** validate `cloudflare_r2_bucket` / `cloudflare_pages_project` attributes against the pinned provider at first `terraform plan`. No committed-state risk since nothing has been applied.

**Advisory — none of this is applied yet.** No `*.tfstate` exists; this is reviewable IaC, not running infra. `terraform apply` is correctly described as a deliberate, attended step (`deploy/README.md:63-65`).

**SQL schema (`deploy/sql/0001_accounts.sql`) is clean:** API keys store **only** a SHA-256 hash (`key_hash`, raw key never persisted — `:10-13,55-71`), partial index on active keys for the auth hot path, `ON DELETE CASCADE`/`SET NULL` are sensible, `citext` for case-insensitive email, idempotent (`IF NOT EXISTS`, `ON CONFLICT DO NOTHING`), wrapped in a transaction. Correctly scoped to the commercial/auth layer and explicitly *excludes* the engine-data tables (core's lane).

---

## 5. Web landing page

**Severity of section: on-brand; one LOW.** Files: `web/index.html`, `web/_headers`, `web/_redirects`.

- **Brand is correct: "Pinakes" throughout**, including the `<title>`, OG tags, nav mark, footer, and the Library-of-Alexandria provenance line (`index.html:113`). The command is `pinakes`, the domain `pinakes.ai`, the API key prefix `pk_live_`. **No "operon" and no "provenir"** appear anywhere in `web/`. The copy is consistent with the product thesis (deterministic, complete-or-fail, agent-native MCP).
- **`_headers` is a sound CSP** for a static page: `default-src 'self'`, `frame-ancestors 'none'`, `base-uri 'none'`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, sensible `Permissions-Policy`. The `'unsafe-inline'` for script/style is justified inline (tiny inline copy-button/year script, no user input) and the file explicitly defers a stricter, path-scoped CSP to the future `/app/*` dashboard.
- **`_redirects`** routes `/github` → the founder's repo (302) and leaves `/install` commented until the core-owned installer artifact exists. Correct — it does not point `/install` at a placeholder that would 404 or, worse, serve a wrong script.

**Finding 5.1 — LOW — the page advertises routes that don't exist yet.** Nav/footer link to `/docs`, `/catalog`, `/pricing`, `/signup`, `/status`, and the hero shows `curl https://pinakes.ai/install | sh`, but `_redirects` only wires `/github` (and `/install` is commented out). On deploy these would 404. This is expected pre-launch scaffolding, but **before the site goes live**, either stub those routes or gate the page. Advisory.

---

## 6. Merge / divergence risk and the path to land on `main`

**Severity: MEDIUM (process, not code) — must rebase before merge.**

The branch was cut from `99ec5ad`, which predates core's `idgraph` package and the governor hardening/review (the five commits in §3). Merging naively risks confusion (and a bad squash/merge tool could "resurrect" the pre-idgraph tree). Concretely:

1. **Rebase `feat/ingest-cloud` onto `main` @ `d9297fe`** (or merge `main` into the branch). Because the branch touches **zero** `engine/**` files, this rebase should apply cleanly with **no `engine/` conflicts** — the only overlap surface is `go.mod`/`go.sum`.
2. **Expect a `go.mod` / `go.sum` conflict** if `main` has changed its requires since `99ec5ad`. Resolve by keeping `golang.org/x/text` (present on both) and **adding** the AWS SDK block this branch introduces; then run `go mod tidy` and re-run `go build ./... && go test ./... -race`.
3. **Verify after rebase that `engine/idgraph/**` and the hardened `engine/governor/**` are present** in the working tree (they come from `main`; the branch must not shadow them). A quick `ls engine/idgraph` + `go test ./engine/... -race` post-rebase confirms core's work survived.
4. **CI ownership gate:** the branch passes the directory-ownership rule (§3), so the only merge gate it must clear is the rebase + a green full-repo `go test -race`.
5. **Before trusting the R2 backend in prod**, close Finding 1.1 (one real-store integration run).

There is **no evidence the ingest-cloud agent deleted or edited any core work.** The divergence is entirely "branch lacks newer `main` commits," which rebase fixes.

---

## Findings index (by severity)

| # | Sev | Area | One-line | Action |
|---|-----|------|----------|--------|
| 6 | **MED (process)** | Merge | Branch predates `idgraph`/governor commits on `main` | Rebase onto `d9297fe`; expect only `go.mod`/`go.sum` conflict; verify `engine/**` preserved |
| 1.1 | **MED** | R2/SDK | SDK v2 default request-checksum may break some S3 gateways; only the (un-run) integration test catches it | Run `-tags integration` vs real R2 once; pin `RequestChecksumCalculationWhenRequired` if it fails |
| 4.1 | LOW | Deploy | Cloud SQL public IP, no `authorized_networks` at v0 | Acceptable v0; private IP / authorized nets before real data |
| 4.2 | LOW | Deploy | Cloudflare provider `~> 4.40` schemas may have moved | Validate R2/Pages attrs at first `plan` (already flagged in code) |
| 5.1 | LOW | Web | Page links to routes not yet wired in `_redirects` | Stub routes before go-live |
| 1.2 | LOW | R2 | `New` comment overstates "never consults ambient chain" | Soften comment or drop `LoadDefaultConfig` |
| 2.1 | LOW | Tests | Integration suite well-built but never executed | Run once, record result (same as 1.1) |
| — | NIT | Naming | Operator-facing env vars are `PROVENIR_S3_*` (old codename) while brand is `Pinakes` | Rename to `PINAKES_S3_*` (config.go, integration_test.go, README, terraform comments) before the env names become a published contract |
| 1.3 | NIT | R2 | Explicit `ContentLength` redundant (harmless) | None |

**Bottom line:** the correctness-critical core — the R2 backend's content-addressing, error mapping, accounting parity, and concurrency — is done right and well-tested. Nothing here can silently corrupt or lose data. Land it after a clean rebase onto `d9297fe` and one real-store integration run; address the LOW/NIT items (especially the `PROVENIR_S3_*` → `PINAKES_S3_*` rename) before the names and routes become public contracts.
