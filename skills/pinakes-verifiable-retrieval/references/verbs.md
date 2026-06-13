# The 8 verbs — chaining, gotchas, MCP ↔ CLI mapping

Pinakes exposes exactly **8 verbs**, generated once from a frozen registry and
emitted identically on three surfaces. The verb *name* is the stable identity;
the MCP tool name is namespaced `pinakes_<verb>`, the CLI subcommand is the bare
verb, the REST route is `/v1/<verb>`.

| Verb | MCP tool | CLI | REST | One-line role |
|------|----------|-----|------|---------------|
| `catalog` | `pinakes_catalog` | `pinakes catalog` | `GET /v1/catalog` | List sources (id, maturity, license); scope to one for its filter schema |
| `search` | `pinakes_search` | `pinakes search` | `POST /v1/search` | Filter-driven query against one source; returns records + manifest (complete-or-fail) |
| `get` | `pinakes_get` | `pinakes get` | `POST /v1/get` | Fetch explicit records by identifier; returns records + manifest |
| `resolve` | `pinakes_resolve` | `pinakes resolve` | `POST /v1/resolve` | Map identifiers into a target namespace via the versioned identifier graph |
| `estimate` | `pinakes_estimate` | `pinakes estimate` | `POST /v1/estimate` | Dry run: record/byte/source-call estimates, **no retrieval** |
| `export` | `pinakes_export` | `pinakes export` | `POST /v1/export` | Materialize a result to parquet/json/fasta/vcf/mmcif; returns locator + manifest |
| `jobs` | `pinakes_jobs` | `pinakes jobs` | `GET /v1/jobs` | Status of an async job (long export / large search) |
| `verify` | `pinakes_verify` | `pinakes verify` | `POST /v1/verify` | Prove a manifest reproduces by re-deriving it from the pinned snapshot — offline |

**The MCP-or-CLI rule:** call the `pinakes_<verb>` MCP tool if it is in your
tools; otherwise shell out to the identical `pinakes <verb>` CLI with the same
arguments. The contract (field names, error codes) is identical across surfaces,
so anything below applies to both.

---

## Per-verb request shape (what you pass)

Field names are exact (from `idl/requests.go`). The catalog carries the full,
live schema — this is the orientation layer.

- **`catalog`** — `source_id` (optional). Empty ⇒ list all sources (metadata
  only). Set ⇒ that source's filter schema. The **only** verb that never coerces
  to a query and never calls Resolve/Verify.
- **`search`** — `source_id`, `filters` (ordered `[{field, operator, value}]`),
  `snapshot_version` (**pin this**), optional `requested_assembly` (GRCh37 /
  GRCh38 / T2T-CHM13), `limit`, `cursor`. Filter-driven, no IDs.
- **`get`** — `source_id`, `ids`, optional `as_of_snapshot` (bool — opt-in
  identifier-graph resolution as-of the pin), `snapshot_version`,
  `requested_assembly`. Id-driven, no filters.
- **`resolve`** — `source_id`, `ids`, `resolve_to` (target namespace, e.g.
  `hgnc`, `refseq`), optional `as_of_snapshot`, `snapshot_version`.
- **`estimate`** — `source_id`, `filters`, optional `snapshot_version`. Returns
  `estimated_records` / `estimated_bytes` / `estimated_source_calls`.
- **`export`** — `source_id`, `filters` **or** `ids` (mutually exclusive),
  `output_format` (`parquet`/`json`/`fasta`/`vcf`/`mmcif`), `snapshot_version`,
  `requested_assembly`. Returns `location` + `manifest` (+ `job_id` if async).
- **`jobs`** — `job_id`, optional `cancel` (bool). Returns `state` + `location`.
- **`verify`** — `manifest` (the JSON manifest bytes; CLI: `--manifest
  @manifest.json`). Returns `verified` (bool) + the refusal `error` when false.

`search`, `get`, `resolve`, `estimate`, `export` all carry a `snapshot_version`
because they all coerce to a normalized query that can be pinned. `catalog`,
`jobs`, `verify` do not pin — `catalog`/`jobs` are control/introspection, and
`verify`'s input *is* a manifest (the pin lives inside it).

---

## What you get back

- `search` / `get` / `resolve` / `export` return a **`manifest`** — the
  re-runnable provenance record. Keep it; it is what you cite and what `verify`
  consumes. `search`/`get`/`resolve` also return `records`; `export` returns a
  `location` instead of inlining bytes.
- `estimate` returns counts only (a dry run) — **never** a manifest, **never** a
  completeness claim.
- `verify` returns `verified:true` (the snapshot re-derives the exact records and
  the entire derived manifest, offline) or `verified:false` + a stable refusal
  code.

---

## Chaining patterns

1. **Plan → query → prove (the core loop):**
   `catalog` (read schema) → `search`/`get` with a pinned `snapshot_version` →
   read manifest completeness/`reproducible` → `verify` → cite the manifest.
2. **Cost-check first:** `catalog` → `estimate` → if affordable, `search` with
   the same filters + pin. The estimate is a preview only.
3. **Materialize a file:** `search` → `export` (`output_format`) → `verify` the
   manifest. The reproducibility anchor is the canonical NDJSON
   `logical_record_hash`, **not** the export bytes.
4. **Cross-namespace IDs:** `resolve` (`source_id`, `ids`, `resolve_to`) →
   inspect `ambiguities` on any many-to-many mapping (surfaced, not silently
   resolved) → `get` the resolved IDs.
5. **Verify a handed-over manifest:** `verify` directly on the manifest — no
   query needed; the pin and query live inside it.

---

## Gotchas

- **`estimate` is not a count.** It is the connector's dry-run guess; the real
  count comes from `search` with complete-or-fail reconciliation.
- **`limit` downgrades completeness.** A `limit` below the authoritative total
  yields `best_effort`, not `complete`. Omit `limit` for a complete answer.
- **`get` vs `search`.** `get` is id-driven and cannot raise filter-validation
  codes; `search` is filter-driven. Picking the wrong one wastes a round trip.
- **`resolve` ambiguities are first-class.** A many-to-many mapping appears in
  `ambiguities`, not as an error — read it, don't treat it as failure.
- **`export` bytes are derived.** Re-running an export can produce different bytes
  (e.g. parquet) while the logical record set is byte-identical — the hash over
  NDJSON is the anchor, the export is not.
- **`verify` is the gate, not a formality.** It re-derives the result offline; a
  drift refusal means the result does not reproduce. Always run it before citing.
- **Multi-source `verify` is deferred** → `MULTI_SOURCE_UNSUPPORTED`. Verify
  single-source manifests; split a multi-source query.
