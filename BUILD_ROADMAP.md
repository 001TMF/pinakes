# Build Roadmap — Final State

> **Brand/domain: REOPENED — provisional, must be DOMAIN-NEUTRAL.** Working placeholder only: **Provenir** (was "Operon"). Everything name-derived is PROVISIONAL and may change — the `.bio` TLD, the CLI/package name, any `provenir-bio`/`operon-bio` GitHub org, the `-bio` package suffix, `PROVENIR_API_KEY`, the `prv_live_` key prefix. Reason reopened: the product is now **multi-domain** (biology + literature), so a bio-flavored name is wrong. Final name TBD by the founder from collision-clean finalists; never treat any name/domain here as final. This document drives the build of the **entire** PRD vision to final state, not a lean MVP.
>
> **Mandate (founder, this session):** reach final state; all primary databases; quality-first, no shortcuts; viral initial product.
>
> **North star:** Anthropic, *Paving the way for agents in biology* — agents need a deterministic execution layer; the layer beneath agent creativity *"has to be boringly reliable."* The viral launch demo is reproducing their Ebolavirus result (identical query → 106/15/5 sequences → outbreak origin 1922–2014; correct: Jan 2014) **deterministically, with a manifest `verify()` proves.**

## 0. What "final state" means here

The complete PRD §19 arc — P0 Foundations → P1 Reference+API → P2 Breadth+Revenue → P3 Enterprise+Depth — delivered as a working product: one Go engine behind CLI + MCP + REST, all primary databases reachable (depth set at L3 with byte-exact `verify()`), hosted/metered service, controlled-access + biosecurity + compliance live.

**Nothing in the PRD is being cut.** What follows is the dependency order, plus an honest separation of *what agents can build now* from *what only you or counsel can supply*. Where the PRD said "v0 cuts X," we instead say "X is sequenced later **and** its enforcement architecture is built into the engine from day one so it activates the moment its external input lands."

## 1. The non-negotiable ordering rule

The product's entire value is determinism-correctness. Two rules govern the whole build:

1. **Contract-freeze before fan-out.** The shared contracts — manifest JSON Schema, `Connector` Go interface + `NormalizedQuery`/`RecordSet`/`Plan`/`SemanticsSpec` types, the IDL, the canonical-serialization digest spec — are authored once by a single *platform* agent, committed **read-only and hash-pinned**, and CI rejects any connector PR that edits `engine/` or `idl/`. This is the gate that turns "all primary databases" from a sequential slog into a safe parallel fan-out.
2. **Author ≠ verifier.** No agent that authors a connector authors its own ground truth. A separate red-team agent in an isolated worktree captures UI ground truth and manufactures attacks (pagination truncation, mid-walk source mutation, off-by-one count injection) and asserts the engine **fails loudly**. A connector merges only when its own BioRetrievalBench suite **and** the independent attack suite are green.

## 2. Stage map (each stage → orchestration primitive)

| Stage | Goal | Primitive | Parallelism / gate |
|---|---|---|---|
| **−1 Setup & decisions** | Lock founder decisions → `DECISIONS.md`; finalize the (domain-neutral) name and reserve it on PyPI/npm in the founder's **personal GitHub** (no org — transfer later if it grows); resolve domain; start NCBI/EBI key + counsel outreach; regenerate missing `docs.html`. *(Cost model is now the ingest-cloud agent's lane — see §5 and `WORK_DESIGNATION.md`.)* | manual-human + 1 agent | No code-producing stage starts until `DECISIONS.md` has no open *founder* items |
| **0 Platform spine** | Author + **freeze** contracts; build canonical serializer + logical-record hasher (exhaustive property tests); snapshot store (content-defined chunking, retention, R2/S3); resolver (complete-or-fail + count reconciliation); Governor (static budgets **+ adaptive 429/Retry-After mode** + per-tenant fair-queuing); identifier graph (versioned, snapshot-aware, hybrid authority); manifest service + `verify()` | **Workflow** (strictly sequential, single trunk, NO worktrees) | Serializer property suite 100% green; Governor passes 10× synthetic load + 429-storm sim; contracts committed read-only. **This gate unlocks all parallelism.** |
| **1 Reference connectors (depth-first)** | First wave of **5** — **NCBI Virus + PDB + AlphaFold + Ensembl + UniProt** — at L2–L3 with golden manifests; prove the differentiator (viral Ebola demo + structural byte-identical L3 proof + genomics cross-identifier). (DECISIONS F4.) | **worktree fan-out** | 5 author worktrees, each paired with an independent adversarial verifier. **Hard gate: Stage 1 done only when one source (PDB) verifies byte-identical on a 2nd run** (Handoff §7) |
| **2 Surfaces** | CLI + MCP + REST generated from one IDL; eight verbs; typed did-you-mean errors; cursor/pagination | single-agent (sequential) | `make test-parity` regenerates all three surfaces and diffs golden fixtures; MCP integration-tested via the Anthropic SDK |
| **2b Catalog + site + signed release** | Generate `/catalog` from specs (no drift); rebuild `docs.html`; build `/pricing` `/signup` `/status`; deploy to Cloudflare Pages; Sigstore + SBOM + auto-update-OFF + `curl\|sh` installer; bioconda/pip/brew | **background-agent** (parallel, touches `web/`+`release/` only) | Design system intact (no neon/gradients/Times New Roman); release signed; auto-update OFF |
| **2c Adversarial regression harness** | Nightly re-run all golden manifests, git-bisect any hash drift; semantic canaries on a cadence with our-regression-vs-source-changed triage | **background-agent (cron)** | Injected serializer change is caught + bisected within one run; simulated upstream count change trips the canary |
| **3 Breadth connector factory** | **All remaining primary databases**, usage-prioritized, L1→L2→L3; biosecurity-fenced | **TeamCreate** (standing connector-factory + canary + bench teams) | Each PR passes bench + attack suite; dispatcher refuses biosecurity-deny-list sources until the IBBIS screening unit exists + passes pattern tests |
| **4 Hosted service + revenue** | Accounts on **GCP Cloud SQL (Postgres)** with **Firebase Auth or in-house** for the human dashboard; **in-house machine API-key auth (the primary auth)**, metering, Free/Developer/Team tiers, partial-failure + async jobs + idempotency hardened. **NO Stripe until monetization** (this stage); no Supabase anywhere. | Workflow → background-agents | Tier limits enforced; metering events emitted; breakeven path live |
| **5 Enterprise + compliance** | Controlled-access BYO-cloud gated pass-through; biosecurity content screening live; SSO/RBAC/SCIM; SOC 2; tamper-evident WORM audit log; continue L2→L3 by usage | TeamCreate + manual-human (counsel/auditor) | Controlled payload never in cache/log/manifest (code-enforced); SOC 2 control matrix attested |
| **6 Literature domain (arXiv) — THE FINAL STAGE** | Whole-corpus arXiv → markdown + content-addressed figures as the `literature` domain (own `PaperRecord` type; reuses the engine spine + Stage-2 surfaces, **not** the biology connector contract). Full-corpus rehost, licenses secured (F11/X9). | core (record type + engine wiring) + **ingest-cloud agent** (conversion + hosting) | Built **last**, after every biology stage, so it never dilutes the biology mandate; `get(arxiv:ID)`/`asset(sha256)` verify byte-identical; per-paper attribution embedded |

## 3. All primary databases (the breadth target)

Driven through the Stage 3 factory after the depth proof. Grouped by access pattern (PRD §7.5):

- **Wave 0 — first wave (reference, Stage 1):** **NCBI Virus, PDB, AlphaFold, Ensembl, UniProt** (5). The viral Ebola demo + structural byte-identical L3 proof + genomics cross-identifier. (DECISIONS F4.) *(PubChem → Wave 1; see DECISIONS.)*
- **Wave 1 — REST genomics/structures/drugs:** NCBI E-utilities/datasets (general, beyond Virus), PubChem, ChEMBL¹, OpenFDA, ClinicalTrials.gov, cBioPortal.
- **Wave 2 — bulk-file + ontology:** GTEx, DepMap, Reactome, Gene Ontology, HPO, MSigDB, JASPAR.
- **Wave 3 — graph / KG:** Open Targets, Monarch, STRING, PrimeKG, Human Protein Atlas.
- **Wave 4a — bulk-throughput proxy (L1):** SRA, GEO, gnomAD¹ (bulk), PRIDE, EMDB.
- **Wave 4b — array-native single-cell (L1):** CZI CELLxGENE Census, HCA (SOMA/TileDB). *(Avoid competing — be a backend.)*
- **Wave 4c — controlled-access (gated, Stage 5):** TCGA controlled, dbGaP-backed.

¹ **ChEMBL (CC-BY-SA)** and **gnomAD (ODbL)** are copyleft — built into the copyleft-isolated namespace, never co-metered, **pending counsel ruling** (DECISIONS).

### 3b. Literature domain (arXiv) — separate spine-tip, not a biology connector

arXiv is **not** a primary biological database and does **not** go through the biology connector
contract. It is a separate **`literature` domain** — the whole of arXiv converted to markdown with
content-addressed figures (agents read cheap markdown, fetch an image by `sha256` only when needed) —
that **reuses the engine spine** (the Stage-0 content-addressed snapshot store, the manifest/`verify`
service, the Governor, and the Stage-2 IDL→CLI/MCP/REST surfaces) but defines its own document-shaped
record type. Decision, architecture, per-paper license posture, and cost model: [`ARXIV.md`](./ARXIV.md)
(DECISIONS F11 / X9). **Sequencing: the FINAL stage (Stage 6)** — built after **all** biology stages
complete, so it never dilutes the biology mandate. No early slice. arXiv per-version immutability still
makes it the cleanest possible `verify()` showcase — it's just saved for last. *(The ingest-cloud agent
may prototype the converter + R2 backend in parallel earlier — see `WORK_DESIGNATION.md` — but the
literature domain ships last.)*

## 4. What only YOU or counsel can supply (the real "gates")

These are *not* cut — the engine is built right up to each boundary and fenced so it activates when the input arrives. None of them block Stage 0 or Stage 1.

> **Two-agent split (`WORK_DESIGNATION.md`).** This roadmap is the **core/build** agent's plan. **All cloud / hosting / deploy and the arXiv ingestion+conversion pipeline are owned by a SEPARATE "ingest-cloud" agent, NOT this build.** The founder already has a **GCP account with credits**. The only coupling points are two frozen Go contracts: `snapshot.Backend` (`engine/snapshot/backend.go`) and `literature.PaperRecord` (`literature/doc.go`). Anywhere this doc names cloud accounts, the R2/S3 backend, GCP hosting, or arXiv ingestion as work, read it as the ingest-cloud agent's lane.

| Input | Owner | Blocks | Agent builds in the meantime |
|---|---|---|---|
| Core language = Go confirm | founder | everything (30-sec call) | — |
| Brand name + domain | founder | package publish, site, URLs | centralized module path (cheap rename) |
| Copyleft derivative ruling (ChEMBL/gnomAD) | counsel | co-metering those 2 sources | license-gate + isolated-namespace enforcement |
| Biosecurity posture + IBBIS screening spec/patterns | counsel/IBBIS | sensitive-source go-live | screening *hooks* + deny-list dispatcher fence |
| Controlled-access DUA/HIPAA scope | counsel | TCGA/dbGaP go-live (Stage 5) | gated-source cache/log/manifest hard-block |
| NCBI/EBI written pooled-key permission | founder (email) | sensitive-source go-live | per-tenant attribution code |
| Cloud (all-**GCP** Cloud Run/Cloud SQL + **Cloudflare** R2/Pages — founder already has GCP credits), SOC 2 auditor | founder + **ingest-cloud agent** (hosting/deploy) | hosting, attestation | all code that consumes them (core); hosting itself is ingest-cloud's lane |
| Stripe / billing integration | founder | **billing only — Stage 4 monetization, not before** | metering + tier code (billing wires in at Stage 4) |
| Domain purchase + bioconda/PyPI/npm publish creds | founder | distribution | installer + packaging |
| Biomedical QA owner (ground-truth sign-off) | founder (hire/contract) | flipping any source above L1 | UI-capture harness + candidate ground truth |

## 5. Missing artifacts to regenerate (from the docs, by agents)

- `Operon_Cost_Model.xlsx` (filename predates the name reopening) — still missing; rebuild from documented figures (50.7 PB raw, 5.4 TB single-copy, 13.7 TB w/ retention+cache, ≈$2,250/mo MVP, ≈$9,150/mo growth) to set snapshot-retention budgets against R2 per-op billing. **Now the ingest-cloud agent's lane** (it owns cloud/cost — `WORK_DESIGNATION.md`), not this build agent's.
- `docs.html` — rebuild to the `index.html` design tokens (Stage 2b).
- Manifest JSON Schema, `Connector` interface + types, the IDL, the canonical-serialization spec, golden reproducibility fixtures, BioRetrievalBench v0 suites, the Ensembl assembly/liftover matrix — all produced in Stage 0/1.
