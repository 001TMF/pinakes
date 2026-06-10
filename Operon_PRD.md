> ⚠️ **PARTIALLY SUPERSEDED — historical product spec.** This PRD predates several founder decisions. **`DECISIONS.md` (F1–F11, X1–X9) is authoritative;** where this doc conflicts, DECISIONS.md and the items below win. Specifically:
>
> - **Name/brand → TBD, domain-neutral.** "Operon" is dead; "**Provenir**" is a *provisional placeholder only* and may change. Treat everything name-derived as provisional and non-final: the `.bio` TLD, any `*-bio` GitHub org, the `-bio` package suffix, the API-key env var, and the key prefix. Do not read the "name lockup" line or `operon.bio` / `operon-bio` references below as final.
> - **Scope → multi-domain, not "biological data only."** Provenir is a **deterministic data layer for AI agents across domains.** Biology is the *beachhead* (~60 connector sources behind the frozen Connector contract); **literature** is a second domain (arXiv → markdown + content-addressed figures) with its own `literature.PaperRecord` type — NOT the biology connector contract. One engine → 3 surfaces (CLI, MCP, REST; one IDL) → 2 domains. Read "biological data / bio databases" framing below as "the biology beachhead."
> - **Stack → all-GCP + Cloudflare; NO Supabase.** Use GCP **Cloud SQL (Postgres)** for the metadata DB, **Firebase Auth or in-house** for the human dashboard, and **in-house machine API-key auth** (the primary auth). Ignore every "Supabase Auth / Supabase Postgres" recommendation below (§8.3, §14.3, §14.4). **No Stripe until monetization (Stage 4)** — early-Stripe framing is stale.
> - **Hosting + arXiv ingestion → a separate "ingest-cloud" agent,** NOT the core/build agent. The founder already has a GCP account with credits. See `WORK_DESIGNATION.md`. Any text implying the core/build agent (or "Claude") provisions cloud/hosting/ingest is stale.
> - **GitHub → the founder's PERSONAL account** (no org yet; transfer to an org later if it grows). Any "create the operon-bio / provenir-bio org" instruction is stale → personal repo.
> - **First connector wave → 5 sources: NCBI Virus + PDB + AlphaFold + Ensembl + UniProt** (viral Ebola demo + structural L3 byte-identical proof + genomics cross-identifier). The "Wave 0 = Ensembl + UniProt + PubChem (3)" set below (§7.5, §19) is superseded → use the 5.
>
> Doctrine is unchanged and still holds: contract-freeze before fan-out; author ≠ verifier for correctness-critical code; complete-or-fail-loudly; snapshot-pinned reproducibility; manifest + `verify()`; per-source LicensePosture gate; agent-only traffic is not a redistribution basis (`REHOSTING.md`). The body below is retained as historical context; only the items above and `DECISIONS.md` reflect current truth.

---

# Operon — Product Requirements Document

**Deterministic biological data for agents — CLI · MCP · API**

**Version 0.3 · Draft for build · Confidential**

**Name lockup:** ⚠️ *superseded — see banner.* The brand/domain/command/package are **TBD and domain-neutral**; "Operon" is retired and "Provenir" is only a provisional placeholder. Positioning is now *"the deterministic data layer for AI agents"* (multi-domain, not bio-only).

> **Scope.** Defines the product, the machine-first (headless) access model, the plan to make all 60 target datasets reachable, the migration pipeline, the backend architecture, hosting and its real cost, the API and rate-limiting design, security, licensing, the web/account surface, pricing, the moat/distribution/bootstrapping strategy, and what makes Operon agent-first.
>
> **No timelines.** This document contains no dates, durations, or schedules. Sequencing is expressed only as ordered phases and dependencies.
>
> **Why "Operon".** In genetics an operon is a cluster of genes accessed and regulated through a single control point. That is the product: dozens of databases behind one interface.

---

## 0. Revision note

This document has been through three passes:

- **v0.1** — initial PRD.
- **v0.2** — revised after a five-person technical review (security, backend, data/connectors, API/DX, product/licensing). The review forced the reproducibility model, the honest L1 relabel, the controlled-access redesign, the biosecurity content-screening requirement, the licensing corrections, and the API additions.
- **v0.3 (this version)** — renamed OneSource to **Operon**; removed all tilde shorthand; and folded in the hosting cost model, the data-vs-compute boundary, pricing and rates, the moat/distribution/bootstrapping strategy, the cloud-credit funding path, and the web/accounts/auth decisions.

Full review traceability is in Appendix D.

---

## 1. Overview, goals & non-goals

Operon is a **deterministic retrieval layer for AI agents across domains** that lets agents and pipelines query through one interface and get the same correct, reproducible result, with a provenance manifest. ⚠️ *Per the banner, scope is multi-domain:* **biology is the beachhead** (the world's major biological databases, described throughout this doc), and **literature** is a second domain (arXiv → markdown + content-addressed figures, with its own `PaperRecord` type, not the biology connector contract). It ships as three surfaces over one engine — a **CLI**, an **MCP server**, and a **REST API** — and is explicitly **headless**: there is no interactive web data portal for humans to click through.

### 1.1 Goals

- **Determinism and reproducibility (correctly scoped):** for materialized (L3) data, an identical query against a pinned snapshot yields byte-identical normalized records plus manifest; completeness is reconciled against an authoritative count or explicitly downgraded.
- **Breadth of reach:** every one of the 60 target databases is reachable through the one interface, each at a declared, honest integration maturity level (§5).
- **Agent-native:** MCP is a first-class surface; the catalog is machine-discoverable so agents plan queries without scraping.
- **Cost-efficient:** host the index, cache, and snapshots on egress-free storage; proxy heavy raw data from already-free mirrors (§10).
- **Trustworthy:** auditable provenance, controlled-access compliance, and biosecurity gating built in (§12).

### 1.2 Non-goals (v1)

- No interactive human data-browsing UI — no genome browser, no record-exploration app, no dashboards over the data. (A read-only verification surface that renders a manifest plus a small record sample is in scope — §2.2.)
- No re-hosting of petabyte-scale raw archives (full SRA, full GEO/gnomAD) — index and proxy instead (§10).
- **No heavy bio-compute** — Operon does not run sequence search, alignment, or structure prediction. It retrieves and standardizes data; it feeds pipelines, it is not one (§4).
- No redistribution of controlled-access data — gated, customer-boundary pass-through only (§12.2).

### 1.3 Success metrics

| Metric | Target |
|---|---|
| Retrieval accuracy (BioRetrievalBench) | Above 95% on L2+ sources. The accuracy SLO does not apply to L1; L1 coverage is reported separately as "reachable, semantics unverified." |
| Reproducibility | 100% byte-identical re-runs of an L3 manifest against its pinned snapshot (explicitly not promised for `latest` or L1). |
| Breadth | All 60 sources reachable at L1 or higher; a focused set at L3 with the full determinism guarantee. |
| Adoption | CLI installs · weekly-active API keys · MCP installs · public-catalog traffic. |
| Reliability | API availability at or above 99.9%; p95 cached/snapshot query under 400 ms; a defined cold-path latency or async-job threshold. |

---

## 2. The access model — headless by design

The data plane is machine-only. No browsable data portal. All data access happens through the CLI, MCP server, and API. This is consistent with the whole thesis: agents are the primary user. Benefits: a far smaller and cheaper surface, a much smaller attack surface, and differentiation from every database that already has a portal.

### 2.1 Three planes plus a verification surface

"Not human-readable" applies to the **data plane** only. Three thin human/agent surfaces are mandatory, or no one can adopt or trust the product.

| Plane | Who / what | Human-facing? |
|---|---|---|
| **Data plane** | Agents, pipelines, the CLI/MCP/API | No UI. Programmatic only. Outputs are dual-readable files plus manifests. |
| **Catalog / docs plane** | Humans evaluating, agents planning queries | Yes — a static, read-only reference of what exists and how to query it. **Public** (for discovery/SEO). Not a data browser. |
| **Marketing plane** | Prospects, sign-ups | Yes — one static landing page: value prop, install commands, pricing, sign-up, status (§14). |
| **Verification surface** | An evaluator checking correctness | Yes — a minimal read-only render of a manifest plus a small sample of returned records. A trust tool, not a data-exploration UI. |

> **The line that matters:** the data isn't human-browsable, but the catalog, the outputs, and a result's manifest-plus-sample are. The verification surface closes the headless-adoption gap: reproducibly wrong is still wrong, so users need a cheap way to spot-check correctness, not just reproducibility.

### 2.2 Can people download the datasets?

Yes — as programmatic, provenance-stamped exports, not browser clicks, and within license and tier limits.

- **How:** `operon export` / `POST /v1/export` returns standardized files (Parquet, FASTA, VCF, JSON) plus a manifest. The CLI is the download tool.
- **Serve vs. proxy:** small and medium normalized datasets and cached slices are served from our store; heavy raw archives are streamed or redirected from source (or AWS Open Data) — we provide the resolved, complete object list plus manifest, not a re-hosted petabyte copy.
- **License gates:** redistribution-restricted and copyleft sources are handled per §13; controlled-access data is never downloadable through us — it is a gated pass-through inside the customer's own boundary (§12.2).
- **Tier gates:** export volume and concurrency are metered per tier, split by serving mode (§11).
- **Embedded attribution:** per-source license and attribution travel inside the exported artifact, not only the sidecar manifest.

---

## 3. Users & personas

| Persona | Need from Operon |
|---|---|
| AI research agent | A typed, deterministic MCP tool to fetch correct datasets mid-workflow without scraping portals — with per-source schema introspection so it forms valid queries. |
| Bioinformatics pipeline / CI | Scriptable CLI with pinned snapshots so a pipeline is reproducible across runs. |
| Computational biologist | One grammar instead of 60 bespoke APIs; fast lookups; trustworthy provenance; a way to spot-check a result. |
| Biotech / pharma platform team | API and SDK to build internal tools; private snapshots; SLAs; the upstream governor so they never get IP-banned; compliance. |
| Regulated / clinical org | Controlled-access compliance inside their own cloud, audit trails, SSO, BYO-cloud. |

---

## 4. Scope: data, not compute

This is the single most important boundary in the product, and it protects the unit economics.

**Operon is a data and index layer. It does not run heavy bio-compute.**

- **In scope (cheap, bounded, deterministic):** retrieve records and datasets, and look up / filter over indexes we host. This is the determinism layer the field needs — the bottleneck is retrieval, not compute.
- **Out of scope (where margins die):** running mmseqs2, BLAST, Foldseek, multiple-sequence alignment, or structure prediction. **Operon never runs mmseqs on Cloud Run.** When an agent needs a sequence or structure *search*, Operon proxies to the upstream's existing search service (NCBI BLAST, EBI search) under the governor, or does not offer it.

**Why this is the right call:** data costs are bounded and predictable (about $2,250/month at MVP, §10). Compute — especially GPU for folding or all-versus-all CPU search — is unbounded and hard to meter cleanly; it is where data startups bleed. A pure data/retrieval product is viable and is the smarter business.

**The honest caveat:** proxied search is not deterministic the way hosted data is (an upstream BLAST result can change). Search is therefore a clearly-labeled "best-effort, proxied" capability, never part of the core determinism promise. If a specific search ever becomes core and the upstream is unreliable, it becomes a deliberate premium managed add-on — not the default, and not v1.

---

## 5. "All datasets" via integration maturity

Making all 60 sources reachable is feasible if reachability is separated from depth — but the labels must be honest. A single connector framework makes every source reachable; each declares an integration maturity level.

### 5.1 Integration maturity levels

| Level | Name | What the user gets | Determinism claim |
|---|---|---|---|
| **L0** | Registered | Catalog entry only. Not yet queryable. | None |
| **L1** | **Proxied (best-effort, semantics unverified)** | Queryable via CLI/MCP/API, paginated as completely as the source's API allows, with a manifest that flags semantics as unverified. Proxied live to the source. | **None.** Explicitly not reproducible and not guaranteed to match the source's web-UI filter semantics. |
| **L2** | Normalized | Cross-source identifier mapping, unified schema (source-native record preserved), web-UI filter semantics encoded and benchmark-verified, result caching bound to a source snapshot version. | Accuracy SLO applies; reproducible against the bound snapshot version. |
| **L3** | Materialized | Versioned offline snapshots, byte-exact reproducibility of normalized records, cross-version diff. | **Full guarantee** against a pinned snapshot plus pinned connector code. |

### 5.2 What "all datasets in Phase 1" means precisely

- Every source is reachable at L1 or higher — so from a user's standpoint, all datasets work.
- The maturity level is a first-class catalog field, so expectations are explicit. An L1 source advertises "live proxy, semantics not yet verified, not reproducible." L1 must not wear the word "deterministic."
- A focused set of high-value sources is driven to L3 with the full guarantee. **Marketing leads with this depth, not the 60-source count** — the count is a reach metric, not the determinism claim.
- Sources climb L1 to L2 to L3 continuously, prioritized by usage telemetry.

---

## 6. Reproducibility & determinism model

The guarantee is **snapshot-pinned**, not query-pinned.

### 6.1 What "reproducible" means

- Reproducibility is a property of `verify(manifest)` run against a content-addressed snapshot ID — never of re-issuing the original query against a live source. Live sources reorder results (NCBI Entrez orders by "an arbitrary measure of relevance") and mutate.
- The reproducibility anchor is a hash of the normalized logical record set (a canonical, sorted Arrow/NDJSON digest), not the Parquet bytes. Parquet is not byte-stable across writer versions or codecs, so the exported file is a derived artifact.
- Every manifest pins: engine version, connector-spec version, a hash of the connector's local filter-semantics logic, the serializer/codec parameters, and the source snapshot version(s). `verify` executes against vendored, pinned connector code.
- **`latest` is explicitly non-reproducible** — a manifest produced against `latest` carries `reproducible: false`.

### 6.2 Completeness invariant

- The engine never emits `complete: true` without reconciling the retrieved count against the source's authoritative total. If they differ, it fails explicitly.
- Where no trustworthy total exists, the manifest downgrades to `completeness: best-effort` with the reason.
- A per-pagination-style algorithm (page/offset/cursor/token) is specified per connector, including start/end count capture so mid-walk source mutation is flagged.

### 6.3 Freshness stamping

Because the governor may serve cache on upstream pressure (§9), every response carries a `served_from` stamp: `snapshot@<version>` | `cache(fresh)` | `cache(stale)` | `live`, plus the source version. Determinism is only ever claimed for `snapshot@<version>`.

---

## 7. Dataset migration & onboarding factory

A repeatable factory: a declarative connector spec for the uniform part plus a typed plugin for the part that is genuinely code, gated by a benchmark.

### 7.1 The connector model: config plus typed plugin

```yaml
# connectors/ensembl.yaml  — the declarative part (auth, limits, license)
id: ensembl
domain: genomics
maturity: L2
endpoints: { rest: https://rest.ensembl.org }
auth: none
upstream_limit: { rps: 15, burst: 20, on_429: backoff }
identifiers: [ensembl_gene, ensembl_transcript, hgnc, refseq]
license: { spdx: "Apache-2.0", redistribute: true, snapshot: true, copyleft: false }
pagination: { style: page, reconcile_count: true }
outputs: [parquet, json, fasta]
manifest: { source_version_field: release, hash: sha256 }
plugin: connectors/ensembl_plugin.go     # the coded part (query, retrieval, semantics)
```

```
type Connector interface {
    Plan(q NormalizedQuery) (Plan, error)
    Retrieve(p Plan, gov *Governor) (RecordSet, Completeness, error)
    Normalize(rs RecordSet) (NormalizedRecords, error)
    FilterSemantics() SemanticsSpec     // web-UI-only logic, versioned + hashed
}
```

Graph/KG sources (OpenTargets GraphQL, Monarch, STRING, PrimeKG), SOMA/TileDB single-cell, bulk-file parsing, and controlled-access brokering are mostly plugin code, not config. The framework's value is the runtime, governor, manifest, and benchmark plumbing — not pretending connectors are purely declarative.

### 7.2 The onboarding pipeline (per source)

1. **Discovery** — APIs, bulk endpoints, identifiers, filters, licensing (SPDX plus copyleft flag), rate limits.
2. **Schema mapping** — map source fields to the normalized domain schema; preserve the source-native record alongside the normalized view.
3. **Identifier registration** — register ID types into the versioned identifier graph, with validity windows and confidence per edge.
4. **Filter-semantics encoding** — reproduce the web-UI behavior the API doesn't expose, captured as versioned, hashed logic.
5. **Retrieval logic** — complete pagination with count reconciliation; batching; backoff against the governor.
6. **Index and cache build** — ingest normalized metadata; cache keyed by `{canonical_query, connector_version, snapshot_version, serializer_version}` (collision-tested).
7. **Snapshot and version** — pin source versions; materialize content-addressed snapshots (L3) with a chunking/delta strategy.
8. **Provenance wiring** — emit manifests with source version plus record IDs plus logical-record hash plus license/attribution.
9. **Validate and benchmark** — the source's BioRetrievalBench suite must pass before it flips live.

### 7.3 Two standing operations (not one-time steps)

- **Semantic canary (continuous):** pinned reference queries per source, re-executed on a schedule against the live source/UI, alarming on count/hash divergence. Without this, sources silently rot after onboarding.
- **Benchmark ground-truth provenance:** ground truth is `(source-version-pinned, UI-captured, expert-reviewed)` tuples, versioned per source release, with a failure taxonomy that distinguishes "our regression" from "the source changed." Authored/reviewed by someone other than the connector author.

### 7.4 Normalization, identifiers, and the data-corruption risk

- The normalized schema carries mandatory assembly / ontology-version / unit / ambiguity fields (GRCh37 vs GRCh38 vs T2T-CHM13; Ensembl vs RefSeq vs GENCODE). Liftover and ID mapping are explicit, provenance-stamped transforms.
- The identifier graph is versioned and snapshot-aware: edges carry source plus source-version plus confidence plus validity window; IDs resolve as-of the snapshot; conflicting many-to-many mappings are surfaced in the manifest. A documented authority policy decides who wins when sources disagree.

### 7.5 Migration waves (grouped by access pattern, sequenced)

| Wave | Sources | Why grouped | Target |
|---|---|---|---|
| 0 | ⚠️ *Superseded — see banner.* Framework plus the **5-connector first wave: NCBI Virus + PDB + AlphaFold + Ensembl + UniProt** (was "Ensembl, UniProt, PubChem") | Validate spec, pipeline, governor, manifest; deliver the viral Ebola demo + structural L3 byte-identical proof + genomics cross-identifier | L2–L3 |
| 1 | REST genomics/structures/drugs (NCBI, PDB, AlphaFold, ChEMBL, OpenFDA, ClinicalTrials, cBioPortal) | Shared retrieval pattern | L1 → L2 |
| 2 | Bulk-file and ontology (GTEx, DepMap, Reactome, GO, HPO, MSigDB, JASPAR) | Parsing-heavy; snapshot-friendly; license-checked | L1 → L3 |
| 3 | Graph / KG (OpenTargets, Monarch, STRING, PrimeKG, HPA) | Plugin code, not config | L1 → L2 |
| 4a | Bulk-throughput proxy (SRA, gnomAD bulk, PRIDE, EMDB) | Petabyte → index plus proxy | L1 (proxy) |
| 4b | Array-native single-cell (CZI Census, HCA via SOMA/TileDB) | A distinct connector type | L1 (array) |
| 4c | Controlled-access (TCGA controlled, dbGaP-backed) | A from-scratch compliance subsystem (§12.2) | Gated |

### 7.6 Data mechanics and freshness

- **Initial load:** ETL to normalized Parquet plus metadata index; large sources stay index plus proxy.
- **Source-version pinning:** queries target `latest` (non-reproducible, flagged) or a pinned version (reproducible).
- **Incremental sync:** scheduled re-crawl per source at a cadence matched to update frequency.
- **Snapshot store policy:** content-defined chunking / columnar delta to avoid near-duplicate full snapshots on frequently-updating sources (ClinVar, ClinicalTrials); a retention policy (keep N versions plus release boundaries, garbage-collect the rest); a per-operation cost budget (object stores charge per operation). Cross-version diff is an L3-only feature keyed on stable accession.

---

## 8. Backend architecture

### 8.1 Services

| Service | Responsibility |
|---|---|
| API gateway / edge | TLS, auth, per-key rate limiting, routing, WAF/DDoS (Cloudflare in front). |
| Resolver engine | Core. Parses a normalized query, plans source calls, applies encoded filter semantics, enforces complete-or-fail with count reconciliation, assembles result plus manifest. Shared as a library by CLI/MCP/API (§8.4). |
| Connector runtime | Executes per-source spec plus typed plugin; talks to upstreams via the governor. |
| Upstream governor | Global per-source rate budgets with per-tenant weighted-fair-queuing. |
| Identifier graph | Versioned, snapshot-aware cross-source ID resolution; ambiguity surfaced. |
| Index and search | Normalized metadata search plus columnar slices. |
| Cache and snapshot store | Snapshot-bound result cache plus content-addressed versioned snapshots (chunked) on egress-free storage. |
| Provenance service | Emits/stores manifests; powers `verify`, audit, compliance. |
| Job queue plus workers | Async retrieval/export jobs with a job lifecycle (§9). |
| Auth / accounts / billing | API keys, OIDC SSO, RBAC, scoped tokens, usage metering, Stripe. |
| Catalog service | Serves the machine-readable catalog plus per-source JSON Schema; generates the public static docs. |

### 8.2 Request lifecycle

1. Client (CLI/MCP/API) sends a normalized query plus credential.
2. Gateway authenticates, applies the caller's tier limit, routes to the resolver.
3. Resolver checks cache/snapshot. Hit → return with `served_from` stamp (fast path).
4. Miss → plan source calls; resolve identifiers as-of snapshot; submit to the connector runtime.
5. Connector runtime calls upstreams through the governor (per-tenant fair share), paginating to completion with count reconciliation.
6. Resolver normalizes, applies non-API filter semantics, builds result plus manifest, writes snapshot-bound cache.
7. Result returned (sync for small; async job for large); usage event emitted to metering.

### 8.3 Recommended stack

| Layer | Recommendation |
|---|---|
| Core engine plus CLI | **Go** — single static binary, strong concurrency for the governor. Engine is a shared library; the hosted API and the CLI both link it. |
| Connectors | Declarative YAML plus typed Go plugins; Python workers for heavy parsing, emitting canonical Arrow/NDJSON across a clean serialization boundary. |
| Metadata DB | ⚠️ *Per banner: use **GCP Cloud SQL (Postgres)**.* (Original text read "Postgres (Neon/Aurora, or Supabase Postgres)"; Supabase is dropped.) Holds accounts, keys, connector registry, manifest index, billing, identifier graph. |
| Object storage | Cloudflare R2 (egress-free) for cache/snapshots/binaries; S3 mirror for AWS-Open-Data locality. |
| Search / columnar | Typesense/OpenSearch for metadata text; DuckDB plus Parquet on object storage for analytical slices. |
| Cache / counters | Redis / Cloudflare KV for hot metadata plus rate-limit token buckets. |
| Queue / workers | SQS/NATS plus autoscaling Fargate (or Cloud Run) workers. |
| Observability | OpenTelemetry → Prometheus/Grafana/Loki/Tempo (or Datadog). |

### 8.4 The real scaling bottleneck

Not compute or storage — the shared upstream rate budget (NCBI 10 rps with key, Ensembl 15 rps). A single large "complete pagination" job can monopolize a per-source budget. **The L3 snapshot/materialization layer is therefore the core scaling mechanism, not a post-GA nicety** — querying our snapshot bypasses the upstream ceiling entirely. We pursue NCBI enhanced-key and EBI bulk-access agreements early.

### 8.5 CLI architecture

The engine is a shared Go library. In hosted mode the CLI/MCP are thin clients over the REST API. For `verify` (offline) and BYO-cloud, the same engine compiled into the binary runs against snapshots. Every manifest pins the engine version so a client/server mismatch is detectable.

---

## 9. API design, developer experience & rate limiting

### 9.1 One engine, three surfaces — one IDL

CLI flags, MCP tool schemas, and the OpenAPI spec are all generated from one source-of-truth IDL, with a parity conformance test in CI.

### 9.2 Verb set

```
operon catalog                     # compact index of sources (public)
operon catalog <source>            # full per-source JSON Schema: fields, filters, enums
operon search  <source> --filter … [--count] [--limit N] [--cursor …]
operon get     <source> --ids …    # batch get; identifier-graph resolution opt-in
operon resolve <id> --to <ns>      # cross-source identifier mapping
operon estimate <source> --filter … # dry-run: record count, bytes, source calls, quota
operon export  <source> --filter … -o out.parquet [--async] [--idempotency-key K]
operon jobs    <job_id>            # queued→running→succeeded/failed/partial; + cancel
operon verify  <manifest.json>     # re-run against pinned snapshot + pinned connector code
# DX flags everywhere: --preview, --dry-run, --validate-only, --limit, --format

REST:  GET /v1/catalog · GET /v1/catalog/{source} · POST /v1/search · GET /v1/records
       POST /v1/export · GET /v1/jobs/{id} · POST /v1/resolve · POST /v1/verify
MCP:   tools = { catalog, search, get, resolve, estimate, export, jobs, verify }
```

### 9.3 Agent ergonomics

- Per-source JSON Schema (types, enums, required combinations, operators) lets an agent validate locally before calling.
- The catalog is tiered: compact index by default; full per-source schema on demand, so 60 sources' grammars don't flood the model's context.
- Typed validation errors (`INVALID_FILTER`, `UNKNOWN_FIELD`, `BAD_ENUM`) return the offending field plus allowed values, so an agent self-corrects without a human.

### 9.4 Authentication

- API keys (hashed at rest, prefixed `op_live_`, rotatable). For the CLI/MCP, prefer short-lived tokens / OAuth device flow over a static key in a config file; support OS-keychain references; redact secrets in all output.
- OAuth2 / OIDC SSO plus SCIM for corporate.
- Scoped tokens — per-source and per-action; controlled-access and sensitive-source scopes are default-deny, named-approver, expiring, audited on grant.

### 9.5 Rate limiting — two layers, with fairness

- **Downstream (per caller):** token bucket per API key by tier (§11).
- **Upstream governor (per source, global):** caps our aggregate call rate to each provider, with per-tenant weighted-fair-queuing and a reserved slice for paid tiers, so a free user crawling NCBI cannot stall paying customers. Interactive traffic is prioritized over batch. On 429/outage we queue or serve cache with a `cache(stale)` stamp — never silently as fresh.

Upstream limits the governor enforces: NCBI E-utilities 3 rps (10 with key); Ensembl REST about 15 rps (55k/hour); UniProt about 200 rps; bulk/S3 stream from AWS Open Data.

### 9.6 Errors, idempotency, partial failure, versioning

- Typed error classes: `RETRYABLE` vs `TERMINAL`.
- Idempotency keys on `POST /v1/export`.
- Partial-failure is a first-class state: a multi-source query where one upstream fails returns `partial` with a per-source breakdown and a resumable cursor; default join policy is fail-closed.
- Versioning: `/v1` plus dated capability flags; a manifest reproduces only against vendored pinned connector code plus pinned snapshot; a stated snapshot retention/immutability policy.

---

## 10. Hosting, infrastructure & cost

### 10.1 Who runs it, and where

**We host it** (managed SaaS) on a **Cloudflare plus cloud-compute hybrid**, chosen to optimize the two costs that matter: egress and data locality.

- **Cloudflare (edge):** DNS, WAF, DDoS, CDN, the static landing page (Pages), CLI binary downloads, the public catalog, and **R2** object storage for cache/snapshots (egress-free).
- **Cloud compute (AWS us-east-1 at scale, or GCP Cloud Run while bootstrapping — §14.4):** the API, resolver, connectors, and workers, co-located with AWS Open Data mirrors so proxying heavy raw data incurs little egress.
- Managed Postgres plus Redis.

### 10.2 The cost model (grounded in real dataset sizes)

The 60 sources total about **50.7 PB** of raw data — but most of it is a handful of giants (SRA about 49 PB, PRIDE about 1 PB, ENCODE, AlphaFold 23 TB, gnomAD 18 TB), while the long tail is tiny (PDB about 1 TB, ChEMBL about 35 GB, most sources MBs to GBs). This produces two wildly different costs:

| Approach | What you store | Monthly cost | Verdict |
|---|---|---|---|
| **Re-host everything raw** | About 50.7 PB | About **$760,000/month** storage, plus about $2.5M one-time to copy it out of AWS | Non-viable |
| **Index plus materialize (the plan)** | About 5.4 TB single-copy, about 13.7 TB with retention plus cache | About **$2,250/month** all-in at MVP (storage, ops, compute, proxy); about $9,150/month at growth scale | The plan |

That is about **340x cheaper** on storage, and it is the entire architectural argument in one number. The mechanism: small sources are hosted; medium sources are materialized as normalized slices; the giants are never held — we index their metadata and proxy the raw bytes from AWS Open Data, caching hot objects on egress-free R2. A full adjustable model lives in `Operon_Cost_Model.xlsx`.

### 10.3 Cloud credits — storage is effectively free to start

For a public-scientific-data product, the best deal is not a startup credit; it is the **open-data hosting programs**, which are permanent free hosting rather than expiring credits.

- **AWS Open Data Sponsorship Program** covers the full cost of storing and sharing public, cloud-optimized datasets permanently. It is why the petabytes we proxy are already free — they are hosted by AWS for the data providers. Operon's own normalized open datasets can also qualify, which doubles as distribution (a Registry of Open Data listing is a discovery surface). Public, open-licensed data only — the proprietary metered layer cannot live there.
- **Startup credits for the proprietary layer:** AWS Activate ($1K Founders, up to $200K Portfolio); Google Cloud for Startups ($2K Bootstrap, up to $100K Scale); Microsoft for Startups (up to $150K Azure); Cloudflare for Startups (R2 covered up to $10K within the tier; R2 is already egress-free).
- **Net effect:** with the proprietary layer at about 13.7 TB and an open-data program covering the petabytes, storage cost to start is effectively zero.

---

## 11. Pricing & rates

Because the data is free and public, Operon charges for the **service** — reliability (the governor that means you never get IP-banned), private snapshots, higher limits, and compliance.

| Tier | Price | Includes | Overage / metered | Req/min | Concurrent | Controlled-access |
|---|---|---|---|---|---|---|
| **Free** | $0 | 10 GB served export/month, public catalog, community sources | — | 60 | 2 | No |
| **Developer** | $29/month | 100 GB export, 50 GB private snapshots, priority lane | $0.05/GB export, $0.03/GB-month storage | 600 | 10 | No |
| **Team / High-volume** | $99/month plus usage | 1 TB export, metered queries, SSO | $1 per 1,000 queries, $0.05/GB, $0.03/GB-month | 600+ burst | 25 | No |
| **Corporate** | from $50K/year | dedicated upstream pool, BYO-cloud, audit, controlled-access | negotiated | dedicated | custom | Yes (own DUA) |

**Why each tier pays:** Free buys distribution and is sustainable because a free user's marginal cost is about $0.19/month (egress-free serving). Developer and Team monetize reliability and scale at about 90% gross margin. Corporate monetizes trust and compliance — the highest-margin, least-forkable revenue. Export quotas are split by serving mode (served vs proxied vs gated) because their cost profiles differ by orders of magnitude. **Breakeven on MVP infrastructure is about 86 Developer subscriptions, or a couple of corporate accounts.**

---

## 12. Security

Several items below are pre-build blockers, not deferrable product choices.

### 12.1 AuthN / AuthZ / RBAC

Hashed API keys; OIDC SSO plus SCIM; least-privilege scoped tokens; org → team → role hierarchy. Sensitive and controlled scopes are default-deny, named-approver, expiring, audited on grant.

### 12.2 Controlled-access data (dbGaP / TCGA) — redesigned

**Hard rules:**

- Raw controlled, individually-genotypic data never transits Operon multi-tenant infrastructure. The gated path runs only inside the customer's own VPC / BYO-cloud, never in our cloud. The multi-tenant SaaS broker model for controlled data is out of v1.
- We never store the user's dbGaP/DUA credentials server-side. Authorization uses short-lived, user-initiated token exchange within the customer boundary.
- No controlled payload in cache, logs, or manifests. `license: gated` hard-disables cache writes and disk spill in code; manifests record query plus access event plus non-reversible digest only — never per-record genotypic identifiers.
- Counsel reviews the design against the actual DUA text; brokering PHI-adjacent data may make us a HIPAA Business Associate — another reason it stays in the customer's cloud.

### 12.3 Biosecurity / dual-use — content screening, not just identity

- Sequence-of-concern content screening at the connector layer for pathogen/toxin sources (the IBBIS Common Mechanism approach) — gate on what is retrieved, not only who asks.
- Cross-key cumulative aggregation tracking per verified identity, to defeat the low-and-slow reassembly of a select-agent genome across many small queries. Determinism helps such an attacker stitch pieces, so this is essential.
- Export-control / select-agent policy: capture destination/end-use.
- Deny-by-default holds: flagged patterns are automatically held pending review with a defined reviewer, SLA, and escalation.

### 12.4 Data protection

TLS 1.3 in transit; AES-256 at rest; KMS-managed keys; secrets in a vault; no secrets in the client/CLI; tenant isolation with tenant-scoped cache/snapshot keys; configurable data residency for corporate.

### 12.5 Upstream key attribution

Pooling one shared NCBI/EBI key plus IP across all tenants creates a shared-ban blast radius, ToS misattribution, and identity-laundering of biosecurity-sensitive queries. Do not pool for sensitive or attribution-bearing sources — pass per-tenant attribution or require the tenant's own upstream key; obtain written confirmation from NCBI/EBI that pooled brokering is permitted.

### 12.6 Supply chain — a tool agents auto-install

- Auto-update defaults OFF for the MCP server; MCP config pins by digest; releases use staged rollout plus a published revocation mechanism.
- Keyless (Sigstore) or HSM-backed signing, SBOM per release, SLSA build L3, reproducible builds, and a documented key-rotation/compromise runbook.
- Reserve package names across PyPI/Homebrew/npm (⚠️ *name TBD per banner — `operon-bio` is dead and the `-bio` suffix is provisional; reserve under the final domain-neutral name once chosen*); pin transitive deps; publish one canonical install source with checksums.

### 12.7 Threat model additions

- Agent-as-confused-deputy / prompt injection: treat all upstream record/catalog content as untrusted data, never instructions; keep sensitive scopes off the default agent token.
- SSRF / open-redirect in the proxy model: allowlist upstream egress per connector, validate redirect targets, enforce IMDSv2 plus an egress firewall.
- Cross-tenant DoS via the shared governor: per-tenant sub-budgets within each upstream cap.

### 12.8 Audit, compliance & abuse

- Tamper-evident audit log: append-only WORM plus hash-chained/signed entries plus offsite write-once replication. Mandatory fields include caller identity (real, not pooled), source, query parameters, sequence-of-concern result, scope used, decision (allow/deny/hold), and result digest — blocked attempts are logged, not just successes.
- License posture changes require review/sign-off and are audited.
- Targets: SOC 2 Type II; GDPR/CCPA for account data; explicit HIPAA/BAA scope decision.
- Abuse: anomaly detection, per-key quotas, circuit breakers.

---

## 13. Licensing & redistribution policy

Each connector declares an SPDX license plus a copyleft flag; the engine enforces it. Counsel must confirm before architecting the unified schema.

| Posture | Meaning | Examples |
|---|---|---|
| **Host plus serve (permissive)** | Open license permits redistribution with attribution → snapshot and serve. | PDB (CC0), AlphaFold (CC-BY-4.0), UniProt (CC-BY-4.0), Reactome (CC0/CC-BY-4.0), Gene Ontology (CC-BY-4.0), Ensembl |
| **Copyleft-isolated (share-alike)** | Share-alike attaches to derivative databases → must be isolated from any metered proprietary bundle. | **ChEMBL (CC-BY-SA 3.0)**, **gnomAD (ODbL)** |
| **Index plus proxy** | Free but heavy / submitter-IP-encumbered → index metadata, stream/redirect raw from source (prefer redirect-not-cache). | SRA, GEO, PRIDE, EMDB, NCBI-sourced records |
| **Gated pass-through** | Controlled-access / DUA → user's own authorization, in their cloud; never re-served (§12.2). | TCGA controlled, dbGaP-backed |

**Must-fixes:** ChEMBL's CC-BY-SA and gnomAD's ODbL mean a blended output that includes them may inherit share-alike — do not co-mingle copyleft sources into a proprietary unified blob you meter as your own. Attribution must be embedded inside exported artifacts, per-source. For NCBI-sourced data, prefer redirect, not cache.

---

## 14. Web presence, accounts & auth

The website is purely for humans — agents use the MCP server and machine catalog, never a webpage. It is three small surfaces plus the verification surface (§2.1).

### 14.1 The landing page

A single static site on Cloudflare Pages (free). Sections: hero plus the determinism promise; install commands above the fold; a three-command quickstart that returns a real result plus manifest; links to the public catalog, pricing, sign-up, and status. The design is deliberately **anti-"vibe-coded"**: near-monochrome, **no Times New Roman** (use the system sans stack per the Build Handoff design system, which is the visual-design authority), no gradients, no emoji, no identical feature-card grid, real working commands, proper meta tags, and a real custom domain (TBD/domain-neutral; not `operon.bio`) — never a `*.pages.dev` subdomain. Scaffolded in `index.html`.

### 14.2 Accounts — deferred until there is something to gate

For the OSS v0 proxying public data, there is nothing to meter or bill, so it launches with no accounts: a static site plus the CLI on bioconda/pip. Accounts become necessary only when the hosted service turns on — to issue API keys, enforce per-tenant rate limits, and bill. Sequence: v0 has no accounts; v1 (hosted/paid) adds them.

### 14.3 Auth — two different auths

- **Human dashboard login** (a person managing keys/usage/billing) → ⚠️ *Per banner: **Firebase Auth or in-house**, NOT Supabase Auth.* (Original text recommended "Supabase Auth"; dropped.) Handles email, OAuth, magic links. The accounts/metadata DB is **GCP Cloud SQL Postgres**, not Supabase Postgres.
- **Machine auth** (the API key the CLI/MCP/agents send) → built in-house: generate a key, store a hash in Postgres, validate in the API middleware. This is the **primary auth**, since agents are the main users, and is roughly fifty lines, not a framework.
- **Billing** → ⚠️ *Per banner: **no Stripe until monetization (Stage 4)**.* Stripe (metered) is the eventual choice but is deferred, not part of the early build.

### 14.4 The GCP-credit path

⚠️ *Per banner: hosting/provisioning is owned by the separate **ingest-cloud** agent (see `WORK_DESIGNATION.md`), not the core/build agent; the founder already has a GCP account with credits. The decision is **all-GCP** — Cloud SQL plus Firebase Auth (or in-house), **no Supabase**.* The available Google Cloud credit funds the v0 cleanly: **Cloud Run** (API/MCP, scales to zero), **Cloud SQL** Postgres, a **Cloud Storage** bucket for two or three materialized sources, and **BigQuery** to prototype against public datasets (1 TB/month of queries free). At true v0 scale this is roughly $80–150/month, so the credit is roughly a year of runway. Keep heavy data-serving off Cloud Storage to the internet (GCP egress is about $0.12/GB) — move serving to egress-free R2 when traffic grows. (Original text floated Supabase's free tier for auth; that option is dropped — go all-GCP with Cloud SQL plus Firebase Auth.)

---

## 15. Metering & billing

- Usage events: every query/export emits a metered event (caller, source, serving mode, bytes, compute).
- Billing: Stripe metered billing (or Orb/Metronome).
- Quotas split by serving mode (served vs proxied vs gated); soft caps throttle, hard caps block or convert to overage; usage visible via `operon usage`.

---

## 16. Observability, SRE & non-functional requirements

- Telemetry: OpenTelemetry traces across gateway → resolver → connector → upstream; per-source dashboards; semantic-canary divergence alarms.
- SLOs: API availability at or above 99.9%; p95 cached/snapshot query under 400 ms; a defined cold-path latency target or async-job threshold; complete-retrieval correctness is a hard, alarmed invariant.
- Upstream health: monitor every source; auto-degrade to cache/snapshot (stamped `cache(stale)`) when a provider is down.
- On-call and incidents: paging, runbooks, public status page, post-mortems.
- Scalability: stateless API/resolver autoscale; workers scale on queue depth; the L3 snapshot layer is the primary throughput lever against fixed upstream ceilings.

---

## 17. Moat, distribution & bootstrapping

### 17.1 Moat — honest version

There is no classic IP moat: the data is public and the determinism engine is forkable. But the defensible, compounding advantages are real (the same shape as HuggingFace, MongoDB, Stripe — accumulation plus default-status plus trust), ranked by strength:

1. **The "never get IP-banned" reliability moat.** A fork still hits NCBI at 10 rps. Operon absorbs that at scale via enhanced keys, pooling, caching, and L3 snapshots that bypass upstream entirely. Operational, compounding, and the thing people pay to avoid.
2. **Controlled-access plus compliance.** dbGaP/TCGA brokering, BYO-cloud, SOC 2, audit — a nonprofit won't build it and a fork legally can't. Gates the buyers with budget.
3. **The manifest as a standard.** If "a reproducible bio dataset is an Operon manifest" becomes how people cite and share data, switching cost becomes structural.
4. **Default-tool habit plus the identifier/normalization corpus**, plus the unglamorous moat of keeping 60 connectors green.

Not a moat: determinism-as-a-feature, the CLI, the raw data. The real threat is CZI giving much of this away free — which is exactly why the defensible ground is the commercial/reliability/compliance layer they structurally won't touch. **Open-core boundary:** the engine, CLI, and connector framework are open (distribution wedge); hosted snapshots, the governor pool, controlled-access brokering, compliance, and SLAs are closed.

### 17.2 Distribution — the agent is the channel

- MCP registries and agent ecosystems — list the server everywhere agents discover tools.
- Bioconda plus pip/brew — bioconda is the install channel for bioinformatics.
- The OSS CLI as the wedge — free to install, becomes the default, hosted service monetizes heavy users.
- Be the data backend for other agent frameworks (Biomni, ToolUniverse) rather than competing.
- A public benchmark (BioRetrievalBench) as marketing and credibility.
- Bottom-up: labs → teams → pharma.
- Public catalog for SEO. Provider partnerships (gget virus was built with NCBI).

### 17.3 Bootstrapping — cheap to start

MVP infrastructure is about $2,250/month, a free user costs about $0.19, and AWS Open Data is free to read in-region. Sequence so each step funds the next:

1. Ship an OSS CLI plus MCP over two or three genomics sources, no hosting (manifests are tiny, `verify` runs locally). This is the differentiating wedge at near-zero cost.
2. Get adoption plus the benchmark out via bioconda, MCP registries, and one sharp post.
3. Add hosting only when materializing — still a few hundred dollars a month, covered by the open-data program plus startup credits.
4. Monetize the first reliability pain (no IP bans, a private snapshot). About 86 Developer subscriptions or one corporate pilot breaks even.
5. Raise from traction, not for it.

Product-market signal is reachable for under $5,000 total. The scarce resource is the engineering taste to get determinism right and the discipline to keep connectors from rotting — not capital.

---

## 18. What makes Operon agent-first

1. **MCP-native:** the primary interface is a typed tool the model calls, not a website it scrapes.
2. **No human UI at all:** the data plane literally cannot be operated by clicking — only a program or agent can use it.
3. **Machine-readable catalog plus per-source JSON Schema:** agents discover sources and validate queries programmatically.
4. **Determinism plus manifests plus `verify`:** agents are nondeterministic and need a deterministic substrate; humans rarely need byte-exact reproduction — agents always do.
5. **Complete-or-explicit-failure:** an agent can't eyeball a truncated result, so the API guarantees it.
6. **Typed errors with did-you-mean:** agents self-correct without a human.
7. **Structured outputs (Parquet/JSON plus manifest)** feed the next agent step directly — no rendered pages to parse.

---

## 19. Roadmap (sequenced phases — no timelines)

| Phase | Goal | Scope | Depends on |
|---|---|---|---|
| **P0 — Foundations** | The factory plus the guarantees | Connector framework (config plus plugin), resolver, versioned identifier graph, governor with per-tenant fairness, manifest plus serialization spec, auth, edge plus R2, snapshot store with chunking/retention. | — |
| **P1 — Reference plus API** | Prove the guarantee end-to-end | Wave-0 connectors at L2–L3 (⚠️ *now the **5-source first wave**: NCBI Virus + PDB + AlphaFold + Ensembl + UniProt — see banner/§7.5*); REST plus CLI plus MCP from one IDL; per-source JSON Schema; semantic-canary; public catalog plus landing page; BioRetrievalBench with documented ground-truth provenance. | P0 |
| **P2 — Breadth plus revenue** | All sources reachable; first paid usage | Waves 1–3 reachable (L1 or higher, honestly labeled); priority sources driven to L3; metering plus Free/Developer/Team tiers; partial-failure plus async jobs plus idempotency hardened; a minimal controlled-access pass-through plus one BYO-cloud design partner (the fundability proof point). | P1 |
| **P3 — Enterprise plus depth** | The defensible motion | Controlled-access gating at scale; biosecurity content screening live; SSO/RBAC; SOC 2; continue L2 → L3 by usage. | P2 |

**Definition of "reach complete" (the Phase-1 ask):** all 60 sources reachable via CLI/MCP/API at L1 or higher, each with an honest maturity label and a manifest; a focused set at L3 with byte-exact reproducibility; static landing plus public machine-readable catalog plus signed CLI/MCP distribution live; Free and Developer/Team tiers metered; controlled-access gated and never redistributed.

---

## 20. Open decisions

Pre-build (highest liability):

1. **Biosecurity posture:** which sensitive sources are gated / sequence-of-concern-screened / KYC'd at launch vs. open? Default conservative.
2. **Controlled-access in v1:** ship the BYO-cloud gated pass-through as the enterprise proof point in P2, or defer?

Remaining:

3. **Core language:** Go (recommended) vs. Rust vs. Python-first.
4. **Bootstrap cloud:** GCP Cloud Run (uses the available credit) for v0, migrating serving to R2 at scale — confirm.
5. **Free-tier export ceilings** per serving mode.
6. **Catalog openness:** public (recommended) vs. behind sign-up.
7. **Copyleft handling:** counsel decision on whether normalized outputs including ChEMBL/gnomAD are "derivative," and the resulting isolation architecture.
8. **Beachhead domain:** genomics vs. structures (avoid single-cell — CZI turf).

---

## Appendix A — Connector model

See §7.1. Declarative YAML covers auth, endpoints, upstream limits, identifiers, license (SPDX plus copyleft), pagination policy, outputs, and manifest fields. The typed plugin implements `Plan / Retrieve / Normalize / FilterSemantics`. A source is "done" only when its BioRetrievalBench suite passes and its semantic-canary is live.

## Appendix B — Example interactions

```
# Discover (public, machine-readable)
$ operon catalog genomics
ensembl   L2  filters: species,biotype,region   license: permissive(Apache-2.0)
gnomad    L1  filters: gene,af_max              license: copyleft(ODbL)  served_from: proxy
tcga      gated  controlled-access — BYO-cloud + your DUA required

# Estimate before a metered export
$ operon estimate ncbi-virus --taxid 3052462 --host human --region Africa \
    --collected-after 2014-01-01 --collected-before 2014-06-20 --min-len 15200
→ est. 266 records · about 38 MB · 9 source calls · within Free quota · completeness: reconcilable

# Deterministic export plus provenance (L3 source)
$ operon export pdb --uniprot P0DTC2 --format mmcif -o spike.zip
→ 38 records  served_from: snapshot@v7  manifest: spike.zip.manifest.json
   (engine v0.3.1 · connector v4 · filter-logic sha 1a3f · logical-record sha 9f2c…)

# Prove reproducibility
$ operon verify spike.zip.manifest.json
→ reproduced 38/38 · logical-record hash match ✓  reproducible: true

# Agent (MCP) — same engine
tool: operon.export   args: { source: "gnomad", filter: { gene: "BRCA1", af_max: 0.01 } }
→ { records: 1204, served_from: "proxy", completeness: "best-effort",
    license: "ODbL (copyleft — attribution embedded)", reproducible: false }
```

## Appendix C — Upstream limits & licensing reference

| Source | Upstream limit | License (SPDX) | Posture |
|---|---|---|---|
| NCBI E-utilities | 3 rps (10 with key) | Public-domain (submitter IP may attach) | Index plus proxy (redirect-not-cache) |
| Ensembl REST | About 15 rps | Apache-2.0 | Host plus serve |
| UniProt | About 200 rps | CC-BY-4.0 | Host plus serve (attribution embedded) |
| PDB | file-bound | CC0 | Host plus serve |
| AlphaFold DB | file-bound | CC-BY-4.0 | Host plus serve (attribution embedded) |
| Reactome | API/file | CC0 / CC-BY-4.0 | Host plus serve |
| Gene Ontology | API/file | CC-BY-4.0 | Host plus serve (attribution embedded) |
| ChEMBL | API/bulk | CC-BY-SA 3.0 | Copyleft-isolated |
| gnomAD | bulk/API | ODbL | Copyleft-isolated / proxy |
| SRA, GEO, PRIDE, EMDB | throughput | varies / submitter | Index plus proxy |
| TCGA controlled / dbGaP | n/a | Controlled-access DUA | Gated pass-through (BYO-cloud) |

## Appendix D — Review must-fix traceability

| Reviewer must-fix | Addressed in |
|---|---|
| Reproducibility snapshot-pinned; L1 not reproducible; fix DoD | §1.3, §5.1, §6.1, §19 |
| Canonical serialization; hash logical records, not Parquet | §6.1 |
| Completeness via count reconciliation; best-effort state | §6.2 |
| Cache key total plus snapshot-bound plus collision-tested | §7.2, §8.2 |
| Versioned, snapshot-aware identifier graph; ambiguity surfaced | §7.4, §8.1 |
| CLI thin-client vs embedded engine resolved | §8.5 |
| Governor per-tenant fairness; L3 as scaling mechanism | §8.4, §9.5 |
| Snapshot retention/chunking/per-op cost; diff L3-only | §7.6 |
| Connector config plus typed plugin | §7.1 |
| Semantic-drift regression as standing ops | §7.3 |
| BioRetrievalBench ground-truth provenance | §7.3 |
| Normalized schema carries assembly/ontology/unit/ambiguity | §7.4 |
| Controlled-access never in multi-tenant infra | §12.2 |
| Biosecurity content screening plus aggregation plus export control | §12.3, §20 |
| Supply chain: auto-update off, signing/rotation, name reservation | §12.6 |
| Shared upstream key attribution / no pooling for sensitive | §12.5 |
| Tamper-evident WORM audit log; log denied attempts | §12.8 |
| Confused-deputy / SSRF threat model | §12.7 |
| API: async jobs, dry-run/estimate, count, cursor/limit, schema, resolve, idempotency, partial-failure, preview | §9.2–§9.6 |
| Serve-cache vs determinism reconciled (`served_from`) | §6.3, §9.5 |
| Licensing: ChEMBL/gnomAD copyleft; embedded attribution; redirect-not-cache | §13 |
| Moat named plus open-core boundary; bootstrap; CZI positioning | §17 |
| Public catalog for discovery | §2.1, §14.1 |
| Verification surface to de-risk headless adoption | §2.1 |

---

## Sources

- Determinism thesis: [Anthropic — Paving the way for agents in biology](https://www.anthropic.com/research/agents-in-biology); preprint Nasri et al., arXiv:2606.06749.
- Upstream limits: [NCBI E-utilities](https://www.ncbi.nlm.nih.gov/books/NBK25497/); [Ensembl REST rate limits](https://github.com/Ensembl/ensembl-rest/wiki/Rate-Limits); [EBI Proteins API](https://www.ebi.ac.uk/proteins/api/doc/).
- Dataset sizes: [AlphaFold DB (23 TB, 214M structures)](https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10767828/); [SRA (about 49 PB)](https://dpcpsi.nih.gov/council/sradwg); [gnomAD v4 (18 TB VDS)](https://gnomad.broadinstitute.org/news/2023-11-gnomad-v4-0/); PDB about 1 TB; ChEMBL about 35 GB.
- Hosting & credits: [Cloudflare R2 pricing](https://developers.cloudflare.com/r2/pricing/); [AWS Open Data Sponsorship Program](https://aws.amazon.com/opendata/open-data-sponsorship-program/); [AWS Activate](https://aws.amazon.com/startups/credits/); [Google Cloud for Startups](https://cloud.google.com/startup/benefits).
- Controlled access: [TCGA / dbGaP DUC](https://www.cancer.gov/ccg/research/structural-genomics/tcga/history/policies/tcga-data-use-certification-agreement.pdf). Biosecurity: [IBBIS Common Mechanism](https://ibbis.bio/our-work/common-mechanism/).
- Licensing: [ChEMBL CC-BY-SA 3.0](http://chembl.github.io/chembl-licensing/); [gnomAD ODbL](https://gnomad.broadinstitute.org/policies); [UniProt CC-BY-4.0](https://www.uniprot.org/help/license); [RCSB PDB CC0](https://www.rcsb.org/pages/usage-policy).
