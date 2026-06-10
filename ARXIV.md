# ARXIV — A literature domain for Provenir (arXiv → markdown, images by hash)

> **Name note:** "Provenir" is a **provisional working placeholder** (the brand is re-opened and TBD — see [`DECISIONS.md`](./DECISIONS.md) F3). This product is now **multi-domain** (biology beachhead **+** this literature/arXiv domain), so the final name must be **domain-neutral**; the `.bio` domain, any `provenir-bio` org/`-bio` package suffix, and `provenir`-derived identifiers are all provisional and name-independent — every decision in this doc turns on architecture and source licensing, not on the name.

**Question under test:** Should converting the whole of arXiv to markdown — with every figure stored
content-addressed by hash, agents reading cheap markdown by default and fetching an image only when
needed — be **the same as Provenir or a separate thing**, and **what would it cost to host**?

**Status:** Decision + design + cost model. Grounded in this repo's existing doctrine
([`REHOSTING.md`](./REHOSTING.md), [`CONTRACTS.md`](./CONTRACTS.md), [`BUILD_ROADMAP.md`](./BUILD_ROADMAP.md))
and in arXiv's bulk-access shape and licensing as verified at authoring time. Founder choice on record:
**full-corpus rehost**, with **permission obtained from arXiv** (scope to be characterized in writing —
see §5).

---

## 1. Bottom line

Build it **integrated at the infrastructure layer, separate at the domain layer**: same repository,
same engine primitives and the same brand promise (re-runnable provenance manifest + `verify()`), but
its **own `literature` domain, its own record type, and its own storage namespace** — *not* forced
through the biology connector contract. The content-addressed image-by-hash store, the
markdown-over-PDF economics, the per-source license gate, and the determinism/manifest/`verify`
machinery are all things Provenir is already building; arXiv reuses them. The biology-specific
normalized-record contract (assembly / ontology-version / units / ambiguities / liftover / count
reconciliation) is the part it should **not** reuse, because a paper exercises almost none of it.

Hosting the full corpus is cheap relative to the biology layer: **one-time conversion ≈ $10k–25k**,
**ongoing ≈ $200–400/month** (R2 storage with zero egress + a small incremental-ingest worker), PDFs
proxied rather than stored. The single gating item is **legal, not technical**: characterize exactly
what the arXiv permission grants (author-copyright redistribution vs operational/bulk access only),
because for default-licensed papers arXiv itself holds only a non-exclusive license and generally
cannot transfer the authors' copyright.

---

## 2. Same or separate? — the decision

**Recommendation: integrated spine, separate spine-tip.** The two extremes are both wrong:

- *A plain biology connector* (`connectors/arxiv.yaml` behind the frozen `contract.Connector`) is wrong
  — the `Plan/Retrieve/Normalize` interface and the `NormalizedRecord` shape
  (`assembly`/`ontology_version`/`units`/`ambiguities`, count reconciliation, the identifier graph) are
  biology-shaped. A paper uses ~none of them, and cramming it in would put pressure on a frozen contract
  ([`CONTRACTS.md`](./CONTRACTS.md) §A).
- *A fully separate repo/service* is wrong — it would duplicate the manifest + `verify()` +
  content-addressed snapshot store + Governor + signed-binary + IDL→surface codegen, which is precisely
  Provenir's moat and transfers as-is.

So arXiv becomes a **sibling `literature` domain** that imports the reusable engine packages and adds
its own document-shaped record and conversion pipeline.

| Force | Pulls toward… | Verdict |
|---|---|---|
| Content-addressed image-by-hash = the planned snapshot store (content-defined chunking, R2) | reuse | reuse it |
| Manifest + `verify()` + signed binary + IDL→surface codegen = Provenir's moat | reuse | reuse it |
| Determinism story: arXiv IDs are **immutable per version** (`2401.12345v2`) — a cleaner "byte-identical every run, `verify()` proves it" demo than live biology APIs | reuse | reuse it |
| Per-source `LicensePosture` gate (`HostServe`/`IndexProxy`/`CopyleftIsolated`) | reuse | reuse it |
| `Connector` interface + `NormalizedRecord` are biology-shaped | separate | do **not** force a paper through it |
| Founder mandate is biology, all primary *biological* databases, the Ebola viral demo | separate | keep literature out of the biology contract |
| Conversion pipeline (LaTeX/PDF→md, OCR, figure extraction) shares nothing with API connectors | separate | its own subsystem |

---

## 3. Architecture

```mermaid
flowchart TD
    subgraph Ingest["one-time + monthly ingest (in us-east-1)"]
        S3["arXiv S3 requester-pays bucket<br/>(source 2.9TB + pdf, ~9.2TB total)"]
        CONV["converter workers<br/>LaTeX&rarr;md (CPU, ~90%)<br/>PDF&rarr;md OCR fallback (GPU, ~10%)"]
        S3 --> CONV
        CONV --> MD["markdown blob<br/>(images replaced by hash refs)"]
        CONV --> IMG["figures &rarr; sha256(bytes)"]
    end
    subgraph Store["Provenir snapshot store (R2, content-addressed, zero egress)"]
        MD --> CAS_MD["paper records:<br/>arxiv:ID@version &rarr; md + per-paper license/attribution"]
        IMG --> CAS_IMG["image CAS:<br/>sha256 &rarr; image bytes (deduped)"]
    end
    subgraph Serve["agent surfaces (reuse IDL&rarr;CLI/MCP/REST)"]
        GET_MD["get(arxiv:ID) &rarr; markdown + manifest"]
        GET_IMG["asset(sha256) &rarr; image bytes (on demand)"]
        VERIFY["verify(manifest) &rarr; byte-identical proof"]
    end
    CAS_MD --> GET_MD
    CAS_IMG --> GET_IMG
    CAS_MD --> VERIFY
    GET_MD -. "agent reads cheap md;<br/>only fetches a figure it needs" .-> GET_IMG
```

- **Record = one arXiv paper version.** Key `arxiv:<id>@v<n>` (immutable). The record carries the
  markdown body, the ordered figure list (each a `sha256:...` reference, **not** bytes), and a per-paper
  license + attribution field.
- **Image-by-hash = content addressing.** Each figure is stored once at `sha256(bytes)`; markdown
  references the hash. This is the snapshot store's content-defined-chunking / content-address design
  ([`BUILD_ROADMAP.md`](./BUILD_ROADMAP.md) Stage 0). Cross-paper dedup (shared logos, reused figures)
  is free. The agent surface gains one verb: `asset(sha256) → bytes`.
- **Markdown-over-PDF economics.** Agents call `get(arxiv:ID)` → small markdown (tens of KB) + a
  manifest listing figure hashes and captions, and fetch an image blob only when a figure is actually
  needed. Original PDFs are **proxied/redirected** from arXiv's bucket (`IndexProxy` style), not stored,
  avoiding ~9.2TB of redundant storage.
- **Determinism reuses `engine/canon`.** The logical-record hash is computed over the canonical form of
  the paper record (markdown + ordered figure-hash list + metadata) with the existing SHA-256 NDJSON
  hasher, pinned in a manifest; `verify()` re-proves byte-identical output. arXiv per-version
  immutability makes this the strongest possible determinism demo.

---

## 4. Per-paper license posture (required even with blanket permission)

arXiv is mixed-license **per paper**. Even under a blanket arXiv permission, per-paper license metadata
must be recorded, because CC attribution and share-alike obligations run to the **author**, not to
arXiv, and must be embedded in the served artifact (mirrors [`REHOSTING.md`](./REHOSTING.md) §3.3 and
the `requiresAttribution` logic in [`connectors/spec.go`](./connectors/spec.go)).

| Paper license | Posture token | What the gate does |
|---|---|---|
| CC0 1.0 | `HostServe` | rehost md + figures; provenance stamped, no attribution legally required |
| CC-BY-4.0 | `HostServe` | rehost md + figures; **embed author attribution + CC-BY notice** in the export |
| CC-BY-SA-4.0 | `CopyleftIsolated` | rehost only from an isolated namespace; never co-metered into a proprietary bundle |
| arXiv default (perpetual, non-exclusive) | `IndexProxy` (fallback) | index metadata; redirect to arXiv for the PDF; do not serve a stored rehosted copy |

**Full-corpus mode (founder choice):** with permission, the *served scope* is the whole corpus, but the
table's postures are retained as metadata so that (a) CC attribution is embedded, (b) CC-BY-SA stays
copyleft-isolated from any future metered bundle, and (c) **if the permission is later found to be
operational-only, the system degrades to "open subset served + default-license papers index-and-proxy"
with no architecture change — only a gate flip.**

---

## 5. The one gating item (legal, not technical)

Per [`REHOSTING.md`](./REHOSTING.md) §1, a rehosting right comes only from the source license **or an
explicit provider data-sharing agreement** — never from "agent-only access" or "we reduce their
traffic." The arXiv permission is the provider-agreement path, **but arXiv-the-operator holds only a
non-exclusive license for default-licensed papers and generally cannot grant downstream the authors'
copyright.** So the permission must be characterized in writing — does it cover author-copyright
redistribution of derivatives (the markdown is a derivative), or only operational/bulk access? This is
tracked as `DECISIONS.md` **X9** and gates the full-corpus served scope, exactly as **X6** (NCBI
pooled-key permission) gates NCBI-sourced data. The architecture in §3 works either way.

---

## 6. Cost to host (full corpus)

Ingest in `us-east-1` so reads from the requester-pays bucket incur request fees but no same-region
transfer; serve from R2 (zero egress) so agent reads of markdown + images are effectively free to serve.
Corpus shape at authoring time: ~9.2 TB total files (PDF + source), ~2.9 TB of source, ~100 GB/month
growth, ~2.6M papers.

| Item | Estimate | Notes |
|---|---|---|
| One-time: source pull | ~$0–850 | $0 transfer if compute is co-located in us-east-1; ~$830 if egressing 9.2TB out |
| One-time: LaTeX→md (~90% have source) | ~$2k–5k | CPU spot, embarrassingly parallel (pandoc/LaTeXML) |
| One-time: PDF→md OCR fallback (~10–15%) | ~$8k–20k | GPU spot (Marker/Nougat-class); the cost driver, scales with quality bar |
| **One-time conversion total** | **~$10k–25k** | compressible by lowering OCR quality / cheaper models |
| Ongoing: storage — markdown | ~$3/mo | ~2.6M × ~40–80KB ≈ 150–200GB on R2 @ $0.015/GB |
| Ongoing: storage — images (content-addressed, deduped) | ~$90–180/mo | ~6–12TB on R2; PDFs **not** stored (proxied) |
| Ongoing: serving | ~tens of $/mo | R2 zero egress; markdown-first keeps reads tiny |
| Ongoing: incremental ingest | ~$50–150/mo | ~100GB / few-thousand papers per month, small worker |
| **Ongoing total** | **~$200–400/month** | same order as Provenir's biology snapshot layer (~$2,250/mo for the far larger bio corpus) |

Optional cost reducer: register the openly-licensed subset with the **AWS Open Data Sponsorship
Program** ([`REHOSTING.md`](./REHOSTING.md) §4) — AWS pays its storage and it doubles as a discovery/SEO
surface.

---

## 7. Sequencing

The engine runtime (resolver, snapshot store, Governor) does not exist yet — Provenir is at Stage 0,
with only the frozen contract (`engine/contract/`) and the canonical serializer (`engine/canon/`) built
([`BUILD_ROADMAP.md`](./BUILD_ROADMAP.md)). The `literature` domain therefore **reuses the Stage-0
snapshot store and the Stage-2 surfaces** and is sequenced as **the FINAL stage (Stage 6), after ALL
biology stages complete**, so it never dilutes the founder's biology mandate. There is **no early
slice** — arXiv per-version immutability remains the cleanest possible `verify()` demo, but it is saved
for last. (The ingest-cloud agent may prototype the converter + R2 backend in parallel earlier per
[`WORK_DESIGNATION.md`](./WORK_DESIGNATION.md), but the literature domain ships last.)

The buildable-now artifacts (this document, the `DECISIONS.md`/`BUILD_ROADMAP.md` entries, and the
`literature/` skeleton) capture the decision and the design without touching any frozen path
(`engine/`, `idl/`, `schema/manifest.schema.json`).
