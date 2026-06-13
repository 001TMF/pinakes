# Manifest, completeness, and the reproducible truth table

The manifest is the product: "a reproducible biomedical dataset *is* a Pinakes
manifest." It ships with every `search` / `get` / `resolve` / `export` result and
is the single artifact `verify` re-derives offline. Read it; never infer
correctness from the record list.

---

## The completeness decision table

`completeness.state` is one of three values. The engine **never** emits
`complete` without first reconciling the retrieved count against the source's
authoritative total — that reconciliation is the whole point.

| State | Meaning | Fields it carries | What you may claim |
|-------|---------|-------------------|--------------------|
| `complete` | Retrieved count was reconciled against the source's authoritative total and they **match** (`reconciled_count == authoritative_count`) | `reconciled_count`, `authoritative_count` | "The whole answer, N/N reconciled." |
| `best_effort` | **No trustworthy authoritative total** exists for the query, so completeness cannot be proven. An honest downgrade — **not** a failure, **not** a silent truncation | `reconciled_count`, mandatory non-empty `reason` | "A best-effort set; completeness is unproven (reason: …)." Never "all". |
| `partial` | A multi-source query where **≥1 upstream failed** (fail-closed by default; partial is the survivable case) | `reconciled_count`, `reason`, `resume_cursor`, `per_source[]` | "Partial; some upstream failed — resumable via cursor." |

**Reconciliation is the bar for `complete`.** `Completeness.Reconciled()` is true
only when `state == complete` AND `reconciled_count == authoritative_count`. The
reproducible flag uses `Reconciled()`, not merely `IsComplete()`, as hardening:
a hand-built or tampered "complete" whose counts disagree can never claim
reproducibility.

### The limit footgun

A `limit` below the source's authoritative total means the engine **cannot
reconcile** the capped set against the total, so it downgrades to **`best_effort`**.
Consequences:

- The result is **not** `complete`, so it is **not** `reproducible` (truth-table
  row 2 fails).
- Reporting a `limit`-capped set as "all matching records" is wrong.

To get a `complete`, reproducible answer: **omit `limit`** and let complete-or-fail
reconcile. Use `limit` only for a deliberate, explicitly-labeled sample.

---

## The reproducible truth table

A manifest's `reproducible` flag is computed by the engine's `SetReproducible` —
it is the **single authority**; you cannot set it directly, and you cannot bypass
any condition. It is `true` **only when ALL of the following hold** (it is a
logical AND — any one false ⇒ `reproducible:false`):

| # | Condition | Predicate | Failure example |
|---|-----------|-----------|-----------------|
| 1 | Result served from a **pinned snapshot** | `ServedFrom.DeterminismClaimable()` — `served_from` kind is `snapshot` with a non-empty version | Served `live` or `cache` ⇒ false |
| 2 | Completeness is **`complete`** and reconciled | `Completeness.Reconciled()` — state `complete` AND `reconciled_count == authoritative_count` | `best_effort` / `partial` / `limit`-capped ⇒ false |
| 3 | **≥1 source**, and **every** source is **L2+** | `MaturityLevel.DeterminismClaimable()` per source (L2/L3 only) | Any L0/L1 source ⇒ false |
| 4 | **Every** source pins a concrete snapshot — not empty, not `latest` | per-source `snapshot_version` ∉ {`""`, `"latest"`} | Any source on `latest` ⇒ false |

The four serving kinds and their determinism status (`served_from`):

| `served_from` | Rendered | Deterministic? |
|---------------|----------|----------------|
| snapshot | `snapshot@<version>` | **Yes** — the only determinism-claimable kind |
| cache (fresh) | `cache(fresh)` | No — a cache entry can be evicted/rebuilt |
| cache (stale) | `cache(stale)` | No — served under upstream pressure; never silently shown as fresh |
| live | `live` | No — live sources reorder and mutate |

**Practical corollary.** The overwhelmingly common reason for an unexpected
`reproducible:false` is rows 1/4 — **you forgot to pass `snapshot_version`**, so
the engine served `latest`. Fix: pass a concrete `sha256:…` pin. The second most
common is row 2 — a `limit` downgraded you to `best_effort`. The structural one is
ChEMBL (a copyleft / share-alike source served live by construction — see
`references/sources.md`).

---

## Manifest fields worth citing

From `engine/contract/manifest.go` (`Manifest` + `SourceProvenance` +
`SerializerCodec`):

| Field | Why it matters in a citation |
|-------|------------------------------|
| `manifest_schema_version` | The frozen manifest contract version (`1.0.0`); a schema bump is detectable |
| `engine_version` | The engine that produced the result; a client/server mismatch is detectable |
| `connector_spec_version` | The exact, vendored connector code `verify` re-runs against |
| per-source `snapshot_version` | The content-addressed pin — the reproducibility anchor's source of truth |
| per-source `maturity` | L2/L3 gate for determinism claimability |
| per-source `license` | SPDX + posture + attribution; carry attribution strings verbatim |
| `logical_record_hash` | **The anchor** — SHA-256 over canonical NDJSON (`sha256:<hex>`), NOT over export bytes |
| `schema_version` | Normalized domain-schema version; a schema change is detectable |
| `completeness` | `state` + `reconciled_count` (+ `authoritative_count` for complete) |
| `served_from` | `snapshot@…` / `cache(...)` / `live` — gates determinism |
| `reproducible` | The single computed boolean — read it, do not recompute it |

A complete citation = `source_id` + `snapshot_version` + `logical_record_hash` +
`completeness.state` (with the N/N counts) + per-source `license`/attribution,
and the offline-verifiability claim (`pinakes verify --manifest @manifest.json`,
exit 0 ⇒ reproduces).

The serializer codec is frozen: canonical form `ndjson`, digest `sha256`, Unicode
normalization `NFC`. The logical-record hash reproduces only under these exact
parameters — which is why `verify` pins them and refuses `SERIALIZER_DRIFT`.
