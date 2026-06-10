> ⚠️ **PARTIALLY SUPERSEDED** — historical build handoff. Reconcile to `DECISIONS.md` (F1–F11, X1–X9) and `WORK_DESIGNATION.md`, which are authoritative where they conflict. Key changes since this was written:
> - **Name/brand is RE-OPENED and must be DOMAIN-NEUTRAL.** "Operon" is gone; "Provenir" is a working placeholder only. Everything name-derived is PROVISIONAL and may change — the `.bio` TLD, any GitHub org slug, the package suffix, the API-key env var, and the key prefix. Final name is TBD by the founder. Never present any name/domain as final.
> - **Scope is now a deterministic data layer for AI AGENTS across domains**, not "biological data" only. Two domains: **biology** (beachhead; ~60 connector sources behind the frozen Connector contract) and **literature** (arXiv → markdown + content-addressed figures; its own `PaperRecord` type, not the biology connector contract).
> - **Stack is all-GCP + Cloudflare. NO Supabase.** Metadata DB = GCP Cloud SQL (Postgres); human dashboard auth = Firebase or in-house; machine API-key auth = in-house (the primary auth). **NO Stripe until monetization (Stage 4).**
> - **Hosting + arXiv ingestion are owned by a separate "ingest-cloud" agent**, not the core/build agent. The founder already has a GCP account with credits. See `WORK_DESIGNATION.md`.
> - **GitHub = the founder's PERSONAL account** (no org; transfer later if it grows).
> - **First connector wave (Stage 1, depth-first) is 5 sources: NCBI Virus + PDB + AlphaFold + Ensembl + UniProt** — not "Ensembl + UniProt + PubChem/PDB" (3).
>
> The design system (§4), the hard invariants (§3), and the doctrine remain intact. Targeted fixes below; consult `DECISIONS.md` for anything not patched.

---

# Operon — Build Handoff

**A single entry point for the engineering agent.** Read this first, then the canonical PRD. This document carries the name and lockup, the design system, the website spec, the tech stack, and the build order. Depth lives in `Operon_PRD.md`.

---

## 0. The name

> **SUPERSEDED — name is RE-OPENED and TBD.** "Operon" was the original pick; it is now retired. "Provenir" is a working placeholder only. The brand must be **domain-neutral** (the product is now multi-domain — biology + literature — so a bio-flavored name is wrong). Every value in the table below is **PROVISIONAL** and likely to change; treat nothing here as final. The final name will be chosen by the founder from collision-clean finalists. Do not register `.bio`, claim a `-bio` org/package, or hard-code `op_live_`/`OPERON_API_KEY` as if final.

| Field | Value (PROVISIONAL — placeholder only) |
|---|---|
| Brand | "Provenir" (working placeholder; was **Operon**) — final TBD |
| Tagline | Deterministic data for agents. (was "biological data") |
| Positioning | The deterministic data layer for AI agents across domains. |
| Domain | TBD/domain-neutral (the `.bio` TLD is name-derived and provisional — do NOT register) |
| CLI command | TBD (was `operon`) |
| Package name | TBD; the `-bio` suffix is provisional and may change |
| GitHub | Founder's **personal account** (no org; transfer to an org later if it grows) |
| API key prefix | provisional (was `op_live_`; truth references `prv_live_` — still name-derived, not final) |
| Env var | provisional (was `OPERON_API_KEY`; `PROVENIR_API_KEY` is name-derived, not final) |

Original rationale (historical): in genetics an operon is a cluster of genes accessed and regulated through a single control point — which mirrored the product, dozens of databases behind one interface. This rationale no longer holds because the product now spans biology AND literature; a bio-flavored name is wrong and the name search was reopened on that basis.

---

## 1. Read-first file manifest

Hand the whole folder to the agent. Files, in priority order:

1. **`Operon_Build_Handoff.md`** (this file) — the how: design system, site spec, stack, build order.
2. **`Operon_PRD.md`** — the canonical product spec: problem, access model, scope, reproducibility model, migration/connector factory, backend architecture, API, security, licensing, pricing, moat. **Single source of truth for product behaviour.**
3. **`Operon_Cost_Model.xlsx`** — hosting economics and unit economics (adjustable).
4. **`index.html`** — the approved production landing page (design reference).
5. **`docs.html`** — the documentation page (design reference).

If the PRD and this handoff ever disagree on *product behaviour*, the PRD wins. On *visual design*, this handoff and the two HTML files win.

---

## 2. Product in one page

The product is a **deterministic data layer for AI agents across domains** (not biology-only). One engine → 3 surfaces (CLI, MCP, REST; one IDL) → 2 domains: **biology** (the beachhead — a deterministic retrieval layer over ~60 biological sources behind the frozen Connector contract; see PRD Appendix C) and **literature** (arXiv → markdown + content-addressed figures, with its own `PaperRecord` type, not the biology connector contract). Three surfaces, one engine:

- **CLI** (`operon`) — a single signed Go binary.
- **MCP server** (`operon mcp`) — the same engine exposed to agents as typed tools.
- **REST API** (`/v1`) — the substrate the CLI and MCP are thin clients over.

It is **headless**: there is no web data browser. Humans get a marketing site, a public catalog/docs, and an account dashboard; agents get the MCP server and the machine catalog. The core promise: the same query returns the **same bytes every time**, retrieval is **complete or it fails loudly**, and every result ships with a **manifest** that can be re-run to prove it.

It is a **data layer, not a compute platform** — it retrieves and standardizes data; it never runs mmseqs/BLAST/folding (those are proxied to upstream search services, clearly labelled best-effort). See PRD §4.

---

## 3. Hard invariants (do not violate)

These are non-negotiable. Treat any code that breaks them as a bug.

1. **Reproducibility is snapshot-pinned, never query-pinned.** `verify(manifest)` runs against a content-addressed snapshot plus vendored pinned connector code. A result against `latest` is `reproducible: false`. L1 sources are **never** marked deterministic or reproducible. (PRD §6.1, §5.1)
2. **Hash the normalized logical record set, not the file bytes.** Parquet is a derived artifact. (PRD §6.1)
3. **Complete or explicit failure.** Never emit `complete: true` without reconciling against the source's authoritative count; otherwise downgrade to `best-effort`. No silent truncation. (PRD §6.2)
4. **Controlled-access data (dbGaP/TCGA) never transits multi-tenant infrastructure.** Gated, in-customer-VPC only; no stored user credentials; no controlled payload in cache, logs, or manifests. (PRD §12.2)
5. **CLI/MCP auto-update defaults OFF; binaries are signed (Sigstore) with an SBOM; MCP pinned by digest.** (PRD §12.6)
6. **The catalog is the contract.** Every source advertises its maturity level, filters (as JSON Schema), license posture, and `served_from`. Agents plan against the catalog; never require scraping.
7. **Design: clean, never vibe-coded.** No neon, no gradients, no glassmorphism, no emoji, no purple, no three-identical-icon-card grids, no fake testimonials. (See §4.)

---

## 4. Design system (canonical)

The look is **clean, light, near-monochrome, with one muted evergreen accent**. It was chosen against the "vibe-coded" defaults. Times New Roman and neon-on-dark were both tried and **rejected** — do not reintroduce them.

### 4.1 Color tokens

```css
--paper:    #faf9f6;   /* warm off-white page background */
--ink:      #16160f;   /* headings */
--ink2:     #1a1a18;   /* body text, solid buttons */
--muted:    #6b6e66;   /* secondary text */
--soft:     #9a9c92;   /* tertiary text, footers */
--accent:   #2f5d50;   /* muted evergreen — used SPARINGLY only */
--hair:     #e4e3dd;   /* hairline borders */
/* dark code blocks */
--code:     #1b1b18;   /* code block background */
--codeink:  #edece4;   /* code text */
--codemuted:#83857c;   /* code comments / output */
--prompt:   #7e9b8d;   /* muted sage prompt ($) — NOT neon */
```

The accent appears only on: the wordmark square, terminal prompts, and an occasional emphasized word. Everything else is ink/muted/soft on paper. If a page looks colorful, it is wrong.

### 4.2 Typography

- **UI / marketing / docs:** system sans stack — `-apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif`.
- **Code / labels / keys:** `ui-monospace, SFMono-Regular, Menlo, Consolas, monospace`.
- Headings: weight 600, tight letter-spacing (`-.02em` on large). Body 15.5–16px, line-height about 1.6. Eyebrow labels: 11px, uppercase, letter-spacing `.1em`, color `--soft`.
- **No Times New Roman.**

### 4.3 Components

- **Code/terminal block:** dark (`--code`), radius 9–10px, monospace 13px, a subtle `COPY` button top-right (JS clipboard). Prompt `$` in `--prompt`, output/comments in `--codemuted`.
- **Buttons:** solid `--ink2` background, paper text, radius 8px (primary). No gradients.
- **Tables:** hairline `--hair` bottom borders only; uppercase `--soft` headers; monospace in cells where it's code.
- **Layout:** left-aligned, generous whitespace, a centered content column (max-width about 660px for marketing, about 980px for docs with a sidebar).
- **Prop row:** three minimal columns separated by a top hairline — bold label, muted one-liner. No card chrome, no icons.

---

## 5. Website / pages spec

Static site, hosted on **Cloudflare Pages**, on the final custom domain (never a `*.pages.dev` URL). Humans-only; no data browser. Build with plain static HTML or Astro/Next static export — but match the design system exactly. *(The domain shown elsewhere as `operon.bio` is name-derived and provisional — see §0; the real domain is TBD and must be domain-neutral. Deployment is owned by the ingest-cloud agent — `WORK_DESIGNATION.md`.)*

| Route | Status | Purpose / content |
|---|---|---|
| `/` | **Built** (`index.html`) | Hero (headline + sub), install terminal, three props (Deterministic / Complete / Agent-native), MCP-connect block, "Get a key" CTA, footer. |
| `/docs` | **Built** (`docs.html`) | Sidebar nav + reference: overview, install, auth, quickstart, all eight commands, MCP, the manifest, maturity levels, rate limits, formats, errors. |
| `/catalog` | To build | A generated table of all 60 sources: name, domain, maturity (L0–L3), filters, license posture. **Generated from the connector specs** so it never drifts. Also served as machine JSON at `GET /v1/catalog`. |
| `/pricing` | To build | The four tiers (Free / Developer $29 / Team $99+usage / Corporate from $50K), lifted from PRD §11. |
| `/signup` | To build | Account creation + "get your API key." Wired to the accounts backend when it exists (§6.4). |
| `/status` | To build | Public status page (uptime + per-source upstream health). |

Landing copy is final in `index.html`. Reuse the exact palette and components on every new page.

---

## 6. Engineering

### 6.1 Stack (from PRD §8.3)

| Layer | Choice |
|---|---|
| Core engine + CLI | **Go** — single static binary; concurrency for the upstream governor. The engine is a shared library; the API and CLI both link it. |
| MCP server | `operon mcp` — wraps the same engine. |
| Connectors | Declarative YAML spec + typed Go plugin per source. Python workers only where heavy parsing needs it (emit canonical Arrow/NDJSON). |
| Metadata DB | **GCP Cloud SQL (Postgres). NO Supabase.** Auth is separate, not bundled with the DB — see §6.4. |
| Object storage | Cloudflare R2 (egress-free) for cache, snapshots, binaries. |
| Search / columnar | Typesense/OpenSearch for metadata; DuckDB + Parquet on object storage for analytical slices. |
| Cache / counters | Redis (or Cloudflare KV) for hot metadata and rate-limit token buckets. |
| Compute (bootstrap) | **all-GCP + Cloudflare** — GCP Cloud Run + Cloud SQL + Cloud Storage + BigQuery on the founder's existing GCP credits; migrate serving to R2 at scale (GCP egress is expensive). Note: hosting/deployment is owned by the separate **ingest-cloud** agent, not the core/build agent (see `WORK_DESIGNATION.md`). |

### 6.2 Suggested repo (monorepo)

```
operon/
  engine/        # Go: resolver, governor, identifier graph, manifest, snapshot store
  cli/           # Go: `operon` command (thin over engine)
  mcp/           # Go: MCP server (thin over engine)
  connectors/    # <source>.yaml + <source>_plugin.go, one per source
  api/           # REST /v1 (thin over engine), generated from the IDL
  idl/           # one source-of-truth schema → CLI flags, MCP tools, OpenAPI
  bench/         # BioRetrievalBench: ground-truth suites + semantic canaries
  web/           # static site (index.html, docs.html, catalog, pricing, signup)
  web/install/   # the `curl … | sh` installer that fetches the signed binary
```

### 6.3 Build order (sequenced, no timelines)

1. **Connector framework + manifest spec + snapshot store.** Define the YAML spec, the `Connector` Go interface (`Plan / Retrieve / Normalize / FilterSemantics`), and the manifest format (PRD §6, §7.1).
2. **First connector wave (Stage 1, depth-first): the 5 sources — NCBI Virus + PDB + AlphaFold + Ensembl + UniProt** (the viral Ebola demo + structural L3 byte-identical proof + genomics cross-identifier). *(Superseded: this previously named only three reference connectors — Ensembl, UniProt, PubChem; use the 5 per `DECISIONS.md`.)*
3. **Resolver + determinism:** snapshot pinning, logical-record hashing, complete-or-fail with count reconciliation, `served_from` stamping.
4. **CLI** over the first wave: `catalog`, `search`, `get`, `export`, `verify` (plus `estimate`, `resolve`, `jobs`).
5. **MCP server** wrapping the same engine; publish per-source JSON Schema in the catalog.
6. **Generate the public `/catalog`** (human page + `GET /v1/catalog`) from the specs.
7. **Deploy the static site** (landing + docs already built) to Cloudflare Pages on the final domain (TBD/domain-neutral; not `operon.bio`). *(Deployment is owned by the ingest-cloud agent — `WORK_DESIGNATION.md`.)*
8. **BioRetrievalBench v0** + semantic canaries as the gate for flipping any source live.
9. **Accounts, metering, tiers** — only when turning on the hosted/paid service (§6.4).

### 6.4 Accounts and auth (deferred until monetizing)

The OSS v0 proxying public data needs **no accounts**. Add them only when issuing API keys / metering / billing:

- **Human dashboard login** → **Firebase Auth or in-house. NO Supabase Auth.**
- **Machine auth** (the API key agents send) → build in-house: generate, store a hash in **GCP Cloud SQL (Postgres)**, validate in API middleware. Roughly fifty lines. **This is the primary auth.**
- **Billing** → **NO Stripe until monetization (Stage 4).** When that stage arrives, Stripe (metered) is the intended choice; do not wire it in early.

---

## 7. First milestone — acceptance criteria

The first build is done when all of these hold:

- A user runs `get ensembl …` (or ncbi-virus/pdb/alphafold/uniprot — the 5-source first wave) and receives a complete result plus a manifest. *(CLI command name is TBD/provisional — was `operon`.)*
- `operon verify <manifest>` reproduces the exact normalized record set (hash match) against the pinned snapshot; a second run is byte-identical.
- An L1 source's manifest is correctly flagged `reproducible: false`; an L3 source's is `true`.
- A cache-miss that can't reconcile against an authoritative count fails or returns `best-effort` — never a false `complete`.
- The MCP server exposes `catalog/search/get/export/verify`; an agent can fetch a source's JSON Schema and form a valid query without scraping.
- `/` and `/docs` deploy on the final domain (TBD/domain-neutral; not `operon.bio`) with the design system intact (no neon, no gradients, no Times New Roman); code blocks have working copy buttons.
- CLI release is Sigstore-signed with an SBOM; auto-update defaults off.

---

## 8. Open decisions to confirm before coding

From PRD §20 — resolve these with the founder first:

1. **Biosecurity posture at launch** — which sensitive (pathogen/toxin) sources are gated / sequence-of-concern-screened / KYC'd vs. open. Default conservative. (Pre-build.)
2. **Controlled-access in v1** — ship the minimal BYO-cloud gated pass-through as the enterprise proof point, or defer. (Pre-build.)
3. **Beachhead domain** — genomics vs. structures for the first deep (L3) push. Recommend genomics; avoid single-cell (CZI's turf).
4. **Catalog openness** — public (recommended, for discovery/SEO) vs. behind sign-up.
5. **Copyleft handling** — counsel decision on whether normalized outputs including ChEMBL (CC-BY-SA) / gnomAD (ODbL) are "derivative," and the resulting isolation architecture.
6. ~~**Register now:** `operon.bio`, and the `operon-bio` handles on PyPI/npm and the `operon-bio` GitHub org.~~ **SUPERSEDED — do NOT register anything name-derived yet.** The name/brand is reopened and TBD (must be domain-neutral); GitHub is the founder's personal account, not an org. Registering `.bio` / `-bio` handles / an `operon-bio` or `provenir-bio` org would lock in a name that is explicitly provisional. Defer all registration until the founder finalizes a collision-clean name.
