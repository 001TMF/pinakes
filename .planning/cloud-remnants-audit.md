# Cloud-Remnant Audit — operon (downloadable engine repo)

**Audit premise:** this repo ships as the DOWNLOADABLE ENGINE ONLY (Go library + the CLI/MCP/REST
surfaces a user runs locally + connectors + frozen IDL + manifest schema). A SEPARATE "ingest-cloud"
repo owns the hosted web frontend, deployment/infra, the cloud storage backend (R2/S3/GCS), and the
data-ingestion pipelines. This audit inventories remnants of that hosted/cloud lane on `main` so they
can be removed, relocated, or split. **READ-ONLY: nothing was deleted or edited.**

Authoritative tracked set: `git ls-files` (verified 2026-06-10). Build env: `export PATH="$PATH:/opt/homebrew/bin"`.

Synthesized from three scans: **paths-and-assets**, **docs**, **code-and-deps-and-coupling**. Items
appearing in more than one scan are deduped to a single row; disagreements are reconciled in the
Rationale column.

---

## 1. Removal inventory (deduped, reconciled)

| Path | Category | What it is | Recommendation | Confidence | Rationale (incl. cross-scan reconciliation) |
|---|---|---|---|---|---|
| `web/index.html` | web-frontend | Hosted marketing/landing page for the SaaS: wordmark, `/catalog /pricing /signup /status` nav, `curl … https://operon.bio/install \| sh`, `OPERON_API_KEY`/`op_live_` signup CTA, free-tier req/min + GB-export limits. Self-contained static site; top comment marks it STALE / "rebuild in Stage 2b". | **RELOCATE-to-ingest-repo** | high | All three scans agree (high). Pure hosted-service frontend (signup, pricing, API-key issuance, install host). `WORK_DESIGNATION.md` + `BUILD_ROADMAP.md` Stage 2b put the site/Pages deploy in the ingest-cloud lane; `.planning/.continue-here.md` says verbatim "web/ … on main = their lane to relocate (don't touch)." No Go code; imported by nothing. |
| `coverage.html` | build-artifact | Generated `go tool cover -html` report (~30 KB / 635 lines). Build/test output, not source. | **GITIGNORE-and-untrack** | high | All three scans agree (high). `.gitignore` already covers `*.out` (so `coverage.out` is untracked) but NOT `*.html`, so this slipped in. Add `coverage.html` to `.gitignore` and `git rm --cached`. Not cloud-specific — a tracked artifact to purge. |
| `outreach/README.md` | cloud-doc | Index of the outreach drafts; maps the two pooled-key permission emails + counsel brief to `DECISIONS.md` X3/X4/X5/X6; lists verified recipients/sources. | **RELOCATE-to-ingest-repo** | medium | Organizes the hosted-service legal/permission track only. Move the whole `outreach/` dir as a unit. See ASK-USER §4 — founder may prefer a private ops repo over the ingest-cloud code repo. |
| `outreach/counsel-brief.md` | cloud-doc | Attorney brief: (1) copyleft/derivative-DB co-metering of ChEMBL/gnomAD, (2) biosecurity/dual-use + export-control for serving viral genomic data, (3) DUA/HIPAA for BYO-cloud controlled-access pass-through. Frames Pinakes as "a single HOSTED engine … that … METERS a hosted service." | **RELOCATE-to-ingest-repo** | medium | Gates the HOSTED/metered service go-live, not the locally-run engine (a local user supplies own keys; no pooled broker, no rehosting). Legal/business outreach, so "cloud lane" is a loose fit — see ASK-USER §4. |
| `outreach/email-ncbi.md` | cloud-doc | Ready-to-send email to NCBI E-utilities asking to confirm pooled-key vs per-user-key brokering for a HOSTED aggregator + an enhanced rate limit for a caching aggregator. | **RELOCATE-to-ingest-repo** | medium | Entirely about operating a hosted pooled-key broker — the hosted-service/cloud-ingest lane, not the downloadable engine. |
| `outreach/email-ebi.md` | cloud-doc | Ready-to-send email to EMBL-EBI/Ensembl asking permission for a hosted caching aggregator to broker Ensembl REST + UniProt/EBI Proteins data for many users, plus bulk-access + rate-limit questions. | **RELOCATE-to-ingest-repo** | medium | Same posture as email-ncbi: hosted brokering / re-serving cached responses. Relocate with the rest of `outreach/`. |
| `REHOSTING.md` | cloud-doc | Per-source licensing matrix answering "May Pinakes snapshot each public dataset onto its OWN object storage (R2/S3) and SERVE it?" — HostServe/CopyleftIsolated/IndexProxy/GatedPassThrough verdicts, AWS Open Data Sponsorship path, parallel-distribution duties. | **RELOCATE-to-ingest-repo** *(or EDIT-to-stub)* | medium | **Reconciled:** scans split — paths-and-assets said ASK-USER (low), docs and code said RELOCATE (medium/high). The doc's premise (rehost onto Pinakes-owned R2/S3 + serve from the hosted backend) is squarely the cloud-storage lane, and `WORK_DESIGNATION.md` marks it "shared read; B maintains … sections." **Tension:** §6 maps every verdict to the engine's local `LicensePosture` gate (`engine/contract/license.go`), which the downloadable engine enforces. Net call: RELOCATE the policy doc to the ingest repo and leave a short engine-side pointer (or EDIT-to-stub keeping only the LicensePosture rationale). Surfaced in ASK-USER §4 because it is genuinely dual-purpose. |
| `ARXIV.md` | ingestion | Design + cost model for the literature/arXiv domain. §1–2/§4 = engine-side domain decision (own literature domain, reuses snapshot store + verify, per-paper `LicensePosture`, `PaperRecord`). §3 = ingest pipeline (arXiv S3 requester-pays pull, LaTeX→md + PDF→OCR workers, figures→R2). §6 = host-the-corpus cost model (~$10–25k one-time, ~$200–400/mo R2). | **EDIT-strip-cloud-sections** | medium | All scans agree it is MIXED. Per `WORK_DESIGNATION.md`: "ARXIV.md (design): shared read; B maintains arXiv cost/ingest sections." Strip/relocate §3 (ingest pipeline) + §6 (cost-to-host) to the ingest repo; KEEP the engine literature-domain decision (§1–2/§4) that underpins `literature/doc.go`. Whole-doc relocate + a short engine note is the defensible alternative — see ASK-USER §4. |
| `Operon_PRD.md` | engine-doc (mixed) | Product requirements doc. Bulk = engine design (access model, maturity L0–L3, reproducibility/determinism §6, connector factory §7, resolver/governor/idgraph §8.1, API/IDL/verbs §9, security/biosecurity §12, licensing §13, moat §17, agent-first §18). Top banner: PARTIALLY SUPERSEDED by `DECISIONS.md`. | **EDIT-strip-cloud-sections** | medium | KEEP the engine design. Strip/relocate the hosted-backend sections: §10 "Hosting, infrastructure & cost" (Cloudflare+cloud-compute hybrid, $760k vs $2,250/mo model, cloud credits), §11 "Pricing & rates" (tiers), §14 "Web presence, accounts & auth" (landing page, Firebase/Supabase auth, GCP-credit hosting), §15 "Metering & billing" (Stripe), and the hosting rows of §8.3 (metadata DB, object storage, queue/workers, observability). EDIT not RELOCATE — the determinism/connector/API/security/maturity/license parts are core. |
| `Operon_Build_Handoff.md` | engine-doc (mixed) | Engineering entry-point: name/identity table, canonical DESIGN SYSTEM (§4), WEBSITE/pages spec (§5), tech stack (§6.1), repo layout (§6.2), build order (§6.3), accounts/auth (§6.4), acceptance criteria (§7). Banner: PARTIALLY SUPERSEDED. | **EDIT-strip-cloud-sections** | medium | KEEP build order (§6.3 steps 1–5,8), invariants (§3), repo layout (§6.2), verify/determinism acceptance. Strip/relocate the hosted-frontend sections: §4 design system + §5 website spec (the marketing/catalog/pricing/signup/status site — it governs `web/index.html`, so §4/§5 travel with the frontend), §6.3 step 7 "Deploy … to Cloudflare Pages" (doc itself: "Deployment is owned by the ingest-cloud agent"), §6.4 accounts/auth (Firebase/Cloud SQL/Stripe), §6.1 hosting row. |
| `BUILD_ROADMAP.md` | engine-doc (mixed) | Core/build-agent staged plan (Stage −1..6), ordering rule (contract-freeze before fan-out; author≠verifier), breadth waves, founder/counsel gates. | **EDIT-strip-cloud-sections** | high | Predominantly the ENGINE build plan (KEEP Stages 0,1,2,2c,3 + ordering doctrine). Strip/relocate the already-fenced cloud rows: Stage "2b Catalog + site + signed release" (Cloudflare Pages deploy, /pricing /signup /status), Stage "4 Hosted service + revenue" (GCP Cloud SQL, Firebase Auth, metering, tiers), and §5 first bullet "Operon_Cost_Model.xlsx … Now the ingest-cloud agent's lane." The §4 banner already fences all cloud/hosting/deploy + arXiv ingestion as the other agent's lane, so this is surgical (convert rows to one-line pointers). |
| `FOUNDER_ACTIONS.md` | cloud-dep (mixed) | Founder action pack: register `pinakes.ai` (Porkbun/Cloudflare DNS), claim PyPI/npm, create GitHub repo + Homebrew tap, set up Cloudflare (R2+Pages) + GCP accounts, AWS Open Data Sponsorship, hire biomedical QA owner. | **EDIT-strip-cloud-sections** | medium | **Reconciled:** scans split — paths-and-assets said ASK-USER (low), docs said EDIT (medium), code said RELOCATE (medium). EDIT is the synthesis: KEEP the engine-distribution actions (PyPI/npm name claim §2/§3, GitHub repo §4, Homebrew tap §5, L1-promotion QA gate §7 — these ship/validate the downloadable CLI); strip the hosted-service provisioning (§6 Cloudflare R2+Pages / GCP Cloud Run+Cloud SQL / AWS Open Data, the §1 "prepare Cloudflare Pages + R2 bindings" + DNS-delegation-for-Pages clauses). Doc self-flags §6 as the ingest-cloud lane; `RECONCILIATION.md` residual #3 flags line ~67's Pages/R2 prep as an internal contradiction. Where founder-ops should ultimately live is in ASK-USER §4. |
| `RECONCILIATION.md` | meta/ops (ambiguous) | One-off cross-check reconciling all other docs against `DECISIONS.md` current truth; lists residual contradictions (stale `operon.bio` deploy domain, Times New Roman, etc.). Audits `web/index.html`, `outreach/`, `REHOSTING`, `ARXIV` cost/ingest. | **ASK-USER** | low | **Reconciled:** docs scan leaned KEEP-engine (medium), paths/code leaned ASK-USER (low). It is project-PM hygiene (doc consistency), not a cloud remnant, but its subject is heavily the soon-to-relocate cloud docs. Not engine-core. Defer to user whether a transient reconciliation note ships in the engine repo; if the cloud docs it reconciles move, its sections need updating. |
| `.planning/HANDOFF.json` | build-scratch (not cloud) | Core-build agent session handoff state (Governor/idgraph/resolver progress, in-flight workflow run IDs, the `feat/ingest-cloud` rebase blocker, a note that a `cloud-evaluator` team was deployed → `.planning/CLOUD-REVIEW.md`). | **GITIGNORE-and-untrack** | medium | Engine-build orchestration scratch, **NOT** a cloud remnant. `.continue-here.md` declares ".planning/ is untracked scratch … not committed," yet all 3 `.planning/` files ARE tracked — contradicts the agent's own intent. Gitignore `.planning/` and untrack. Flagged separately from the cloud audit (build-process scratch). |
| `.planning/.continue-here.md` | build-scratch (not cloud) | Core-build agent "continue here" resume note for the Stage 1 connector fan-out; also the in-tree source confirming "This repo = downloadable engine ONLY" and that web/ + coverage artifacts are the ingest-cloud lane to relocate. | **GITIGNORE-and-untrack** | medium | Same as HANDOFF.json: the file itself declares `.planning/` untracked scratch but it is tracked. Engine handover (KEEP-class content) but should not ship — untrack the whole dir. Not a cloud remnant. |
| `.planning/wf-resolver-design.js` | build-scratch (not cloud) | Workflow orchestration script (design panel for `engine/resolver`); agent build automation; references repo paths + frozen contract files. | **GITIGNORE-and-untrack** | medium | `.continue-here.md` lists "wf-*.js workflow scripts" as untracked `.planning` scratch. Tracked by mistake; untrack. Not a cloud remnant. |

### Items appearing in scans but explicitly KEPT (no action — they ARE the engine / its own engineering docs)

These were flagged in one or more scans only to be classified **KEEP**, recorded here so the orchestrator
knows they were reviewed, not missed:

| Path | Why KEEP-engine |
|---|---|
| `README.md` | Engine front-door (Go engine + CLI/MCP/REST + frozen contract). No hosting/ingest content. |
| `DECISIONS.md` | Authoritative decision log F1–F11 / X1–X9; references cloud only to EXCLUDE it (X7). |
| `CONTRACTS.md` | Frozen-contract + canonical-serialization digest spec — determinism heart of the engine. Zero cloud content. |
| `RESUME.md` | Core-engine build handover; delegates cloud/ingest to the other agent rather than documenting it. |
| `WORK_DESIGNATION.md` | The two-agent split charter — the engine repo's map of the seam; the audit's own ground truth. Defines the two Go seams (`snapshot.Backend`, `literature.PaperRecord`). |
| `go.mod` / `go.sum` | Module `github.com/pinakes/pinakes`, go 1.26; sole external dep `golang.org/x/text v0.38.0` (canon). Zero cloud SDKs. |
| `engine/snapshot/backend.go` + `doc.go` | The storage SEAM (Put/Get/Has/List/Delete on SHA-256 keys). Comment line 7: "This package NEVER calls a cloud API." Only shipped impl is local `fsbackend.go`. R2/S3 is a future drop-in in the separate repo. Removing it would break the engine. |
| `engine/snapshot/fsbackend.go` | Local FS backend — the engine's only shipped storage impl. |
| `connectors/uniprot/uniprot.go`, `connectors/pdb/pdb.go` (+ specs, testdata) | Engine connectors acting as HTTP **clients** against public source APIs. No hosted server, no cloud upload. |
| `literature/doc.go` | Engine-side `PaperRecord`/`FigureRef` record types (Stream A). The ingestion that fills them lives in the separate repo. |
| `cli/doc.go`, `mcp/doc.go`, `api/doc.go`, `idl/**`, `schema/manifest.schema.json`, `bench/doc.go`, `engine/**` (canon/contract/governor/idgraph/resolver/snapshot) | The engine and its own locally-run surfaces. KEEP. |

---

## 2. BUILD-SAFETY verdict

**SAFE TO REMOVE/RELOCATE.** Verified this session:

- `go build ./...` → **exit 0** (green).
- **No engine package depends on any flagged item.** `grep -rn "pinakes/pinakes/web|pinakes/pinakes/outreach" --include=*.go` → **none**. `web/` and `outreach/` contain **no Go code** and are imported by nothing.
- **No hosted HTTP server in-tree:** `grep -rn "ListenAndServe|http.Server{"` → **none**. The only `net/http` usage is HTTP **clients** in `connectors/uniprot` and `connectors/pdb` fetching public data APIs (engine connector layer — KEEP).
- **No cloud dependencies:** `grep -niE "aws-sdk|cloud.google.com|cloudflare|minio|azure" go.mod go.sum` → **none**. The full external dependency set is `golang.org/x/text v0.38.0` (Unicode normalization for `engine/canon`); `go.sum` holds only its 2 hashes. No `cloud.google.com/*`, no AWS SDK, no R2/S3/GCS/backblaze client anywhere in the transitive graph.
- The single intentional decoupling point, `engine/snapshot/backend.go`, is a pure interface that **never calls a cloud API**; the R2/S3 implementation lives in the separate ingest-cloud repo and is correctly ABSENT here.

**Nothing flagged for REMOVE/RELOCATE/GITIGNORE is depended on by engine code — there is no blocker.**
`go test ./...` is therefore unaffected: the REMOVE+RELOCATE+GITIGNORE targets are all non-Go assets
(`web/index.html`, `coverage.html`, `outreach/*.md`, the cloud docs, and `.planning/` scratch). The
EDIT-strip targets are docs only — editing them changes no Go source. No terraform / Dockerfile /
docker-compose / k8s / wrangler / `.github` deploy workflow / storage-backend source is tracked on
`main` at all (the ingest-cloud agent works in a separate `feat/ingest-cloud` branch + repo).

---

## 3. Ordered removal plan

Run from repo root with `export PATH="$PATH:/opt/homebrew/bin"`. Re-run `go build ./...` after each
group (expected: exit 0 throughout — no group touches Go source).

### Group A — HIGH confidence (do now; unambiguous)
1. **Untrack the tracked build artifact.** Add `coverage.html` (or `coverage.*`) to `.gitignore`, then:
   `git rm --cached coverage.html`
2. **Relocate the hosted web frontend** to the ingest-cloud repo, then untrack here:
   `git rm web/index.html` (after copying to the ingest repo).
3. **EDIT-strip already-fenced cloud rows from `BUILD_ROADMAP.md`** (high-confidence edit): remove/relocate Stage 2b, Stage 4, and the §5 `Operon_Cost_Model.xlsx` bullet (the §4 banner already tags them as the other agent's lane). Convert to one-line pointers.

### Group B — MEDIUM confidence (do after A; mechanical but worth a glance)
4. **Untrack engine-build scratch.** Add `.planning/` to `.gitignore`, then:
   `git rm --cached -r .planning/` (keeps files on disk as the agent intends; removes them from the shipped tree). NOTE: this also untracks **this audit file** — relocate/copy it first if it must persist in history.
5. **Relocate the `outreach/` directory as a unit** to the ingest/ops repo (4 files: `README.md`, `counsel-brief.md`, `email-ncbi.md`, `email-ebi.md`), then `git rm -r outreach/`. *(Subject to ASK-USER §4 on destination repo.)*
6. **EDIT-strip cloud sections from the mixed engine docs** (keep engine design, relocate/stub the hosted-backend parts):
   - `Operon_PRD.md`: §10, §11, §14, §15, hosting rows of §8.3.
   - `Operon_Build_Handoff.md`: §4, §5, §6.3 step 7, §6.4, §6.1 hosting row.
   - `FOUNDER_ACTIONS.md`: §6 cloud-provisioning + the §1 Pages/R2 + DNS-delegation clauses (keep PyPI/npm/GitHub/Homebrew/QA-gate actions).
   - `ARXIV.md`: strip/relocate §3 (ingest pipeline) + §6 (cost-to-host); keep §1–2/§4 engine domain decision.
7. **Relocate or stub `REHOSTING.md`** to the ingest repo, leaving a short engine-side pointer for the `LicensePosture` rationale (§6). *(Subject to ASK-USER §4.)*

### Group C — LOW confidence (do only after user answers §4)
8. `RECONCILIATION.md` — keep, relocate, or delete per user decision.
9. Destination of `outreach/` and `FOUNDER_ACTIONS.md` founder-ops material (ingest-cloud code repo vs a private ops/business repo).
10. Whether `REHOSTING.md` / `ARXIV.md` are split (engine-side decision stays) vs relocated whole.

> Note on `.planning/CLOUD-REVIEW.md`: referenced by `HANDOFF.json` but **not** in `git ls-files`
> (untracked or never written) — nothing to remove now. If it ever gets tracked, it is cloud-evaluator
> review material and follows the same untrack-`.planning/` treatment.

---

## 4. ASK THE USER (genuinely ambiguous)

1. **`outreach/` (4 files — README, counsel-brief, email-ncbi, email-ebi).** All are hosted-service
   launch ops (pooled-key brokering permission, rehosting/biosecurity/DUA counsel). Not engine source.
   **Q:** Relocate to the **ingest-cloud code repo**, or to a **private founder/ops/business repo**
   (since it's legal/permission ops rather than code)? Move as a unit either way.

2. **`REHOSTING.md`.** Dual-purpose: its premise (rehost onto Pinakes-owned R2/S3 + serve) is the
   cloud-storage lane, but §6 drives the engine's local `LicensePosture` gate in
   `engine/contract/license.go`. **Q:** RELOCATE the whole doc to the ingest repo (leaving an engine-side
   pointer), or EDIT-to-stub it (keep only the per-source LicensePosture rationale here, move the
   rehost-strategy/R2-serving parts)?

3. **`ARXIV.md`.** Shared-ownership doc. **Q:** EDIT-strip §3 (ingest pipeline) + §6 (cost-to-host) and
   keep the engine literature-domain decision here — **or** relocate the whole doc to the ingest repo and
   keep a short engine-domain note in `literature/`? (Default recommendation: EDIT-strip.)

4. **`FOUNDER_ACTIONS.md`.** Mixed engine-distribution (PyPI/npm/GitHub/Homebrew/QA-gate) +
   hosted-service provisioning (§6 Cloudflare/GCP/AWS, Pages/R2 prep). **Q:** EDIT-strip §6 + the Pages/R2
   clauses and keep the distribution actions here — or move the entire founder-ops doc to a private
   founder/ops repo and keep nothing in the engine repo?

5. **`RECONCILIATION.md`.** Transient one-off PM reconciliation spanning engine + cloud docs; not
   engine-core. **Q:** Keep as engine-repo engineering history, relocate with the cloud docs it
   reconciles, or delete once the doc set is split?

6. **`.planning/` scratch (HANDOFF.json, .continue-here.md, wf-resolver-design.js).** The agent's own
   note says `.planning/` is untracked scratch, yet the 3 files ARE tracked. **Q:** Confirm we should
   gitignore + `git rm --cached -r .planning/` so the shipped engine doesn't carry build-process state.
   (Not a cloud remnant — flagged for the tracking inconsistency. Note: this audit file lives under
   `.planning/` too.)
