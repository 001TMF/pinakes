# Recipes B–F — each ends in cite-the-manifest

Recipe A (Ebola, the flagship) is inline in SKILL.md with verbatim values. These
are additional patterns, each in **both** MCP and CLI form and each ending in a
manifest citation. Field names are exact; **values other than Recipe A's are
illustrative placeholders** — read the live schema from `catalog` and pin a real
`snapshot_version` from the catalog/case study. Every recipe assumes the
MCP-or-CLI rule: call `pinakes_<verb>` if present, else `pinakes <verb>`.

The non-negotiable last step in every recipe: **read the manifest
(`completeness.state`, `reproducible`), run `verify`, then cite** `source_id` +
`snapshot_version` + `logical_record_hash` + completeness + license/attribution.

---

## Recipe B — A reproducible cited fact (UniProt `get`)

Goal: a reviewer-checkable citation for one reviewed protein record.

**MCP:**
```json
{
  "name": "pinakes_get",
  "arguments": {
    "source_id": "uniprot",
    "ids": ["P69905"],
    "snapshot_version": "sha256:<pin-from-catalog>"
  }
}
```

**CLI:**
```sh
pinakes get --source-id uniprot \
  --ids P69905 \
  --snapshot-version "sha256:<pin-from-catalog>"
pinakes verify --manifest @manifest.json
```

Then: confirm `reproducible: true` and read the per-source `license` — UniProt is
**Creative Commons Attribution 4.0**, so carry its attribution string verbatim.
Cite: "UniProt P69905 (reviewed), snapshot `sha256:…`, `logical_record_hash
sha256:…`, Complete (1/1), Creative Commons Attribution 4.0; verified offline."

---

## Recipe C — A reproducible filtered count (gnomAD `search`, no `limit`)

Goal: a complete, reproducible count for a narrow, satisfiable filter.

**MCP:**
```json
{
  "name": "pinakes_search",
  "arguments": {
    "source_id": "gnomad",
    "filters": [
      { "field": "<field-from-catalog>", "operator": "eq", "value": "<value>" }
    ],
    "snapshot_version": "sha256:<pin-from-catalog>"
  }
}
```

**CLI:**
```sh
pinakes search --source-id gnomad \
  --filters <field-from-catalog>:eq:<value> \
  --snapshot-version "sha256:<pin-from-catalog>"
pinakes verify --manifest @manifest.json
```

**Omit `limit`** — a cap below the authoritative total downgrades to
`best_effort`. Confirm `completeness.state == complete` and `reconciled_count ==
authoritative_count`, then cite the N/N with the pin and hash. If the connector
returns `UNSATISFIABLE_QUERY` (e.g. an oversize region window), read the message
and **narrow the query** — never resubmit it unchanged.

---

## Recipe D — Cross-namespace identifiers (`resolve`)

Goal: map source identifiers into a target namespace, surfacing ambiguities.

**MCP:**
```json
{
  "name": "pinakes_resolve",
  "arguments": {
    "source_id": "ensembl",
    "ids": ["ENSG00000139618"],
    "resolve_to": "hgnc",
    "as_of_snapshot": true,
    "snapshot_version": "sha256:<pin-from-catalog>"
  }
}
```

**CLI:**
```sh
pinakes resolve --source-id ensembl \
  --ids ENSG00000139618 \
  --resolve-to hgnc \
  --as-of-snapshot \
  --snapshot-version "sha256:<pin-from-catalog>"
pinakes verify --manifest @manifest.json
```

A many-to-many mapping appears in each record's `ambiguities` (candidates,
sources, confidence, the authority that won) — it is **surfaced on purpose, not
an error**. The manifest pins the `identifier_graph_version` used. Cite the
mapping with that graph version + the snapshot + the hash; note any ambiguity you
relied on.

---

## Recipe E — Materialize a file (`export`)

Goal: a downloadable artifact whose provenance is still verifiable.

**MCP:**
```json
{
  "name": "pinakes_export",
  "arguments": {
    "source_id": "ncbi-virus",
    "filters": [
      { "field": "organism_taxon_id", "operator": "eq", "value": "186538" },
      { "field": "complete_only",     "operator": "eq", "value": "true" }
    ],
    "output_format": "fasta",
    "snapshot_version": "sha256:b1983c09cd5c70137db4724494d2efaf263baa88c795b4ff1a457ba82fe72f90"
  }
}
```

**CLI:**
```sh
pinakes export --source-id ncbi-virus \
  --filters organism_taxon_id:eq:186538 \
  --filters complete_only:eq:true \
  --output-format fasta \
  --snapshot-version "sha256:b1983c09cd5c70137db4724494d2efaf263baa88c795b4ff1a457ba82fe72f90"
pinakes verify --manifest @manifest.json
```

The response carries a `location` (locator) + the `manifest`. **The
reproducibility anchor is the canonical NDJSON `logical_record_hash`, NOT the
export bytes** — a parquet/fasta re-render can differ byte-wise while the logical
set is identical. Cite the hash and the pin, not the file's bytes.

---

## Recipe F — Verify a handed-over manifest (`verify` only)

Goal: confirm a colleague's manifest reproduces before building on it.

**MCP:**
```json
{
  "name": "pinakes_verify",
  "arguments": { "manifest": "<the manifest JSON>" }
}
```

**CLI:**
```sh
pinakes verify --manifest @manifest.json
# {"verified": true}  → exit 0, reproduces offline
```

Branch on the result:

- **`verified: true`** → the pinned snapshot re-derives the exact records and the
  entire derived manifest offline. Now you may cite it.
- **`verified: false`** → report the **exact** refusal code (`HASH_MISMATCH`,
  `COMPLETENESS_DRIFT`, `SPEC_DRIFT`, `NOT_REPRODUCIBLE`, …) and **refuse to
  cite**. A drift refusal caught a real problem; it is not a bug to retry around.

No query is needed — the pin and query live inside the manifest. This is the
fastest path and the one to run on **any** manifest you did not produce yourself.

---

## The shared closing move

Every recipe ends the same way: read `completeness.state` + `reproducible`, run
`verify`, then emit the citation from the manifest fields. A number or fact
without that closing move is not a Pinakes result — it is just an API echo.
