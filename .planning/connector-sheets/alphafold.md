# AlphaFold connector — build sheet (key-lookup archetype, two-host)

AlphaFold DB (EMBL-EBI). The L2 connector over the AlphaFold Protein Structure DB.
Archetype: **key-lookup with an external index for search/total**. It exercises one axis
neither PDB nor UniProt did: the **per-key fetch endpoint has NO search/list/count of its own**,
so the authoritative total + the accession list come from a **second host** (EBI Search index),
while the byte-stable record comes from the AlphaFold prediction host. CC-BY-4.0 (attribution),
HostServe + materializable — same license posture as UniProt.

Clone `connectors/pdb/pdb.go` + its three test files structurally; this is closest to PDB's
search-to-list-then-per-entry-fetch shape, with the search host swapped for EBI Search.

## Verified live-API facts (probed 2026-06-11)

### Fetch host — `https://alphafold.ebi.ac.uk` (the byte-stable record)
- Per-entry: `GET /api/prediction/{uniprot}` → **`200` with a JSON ARRAY** (NOT a single object).
  - One element per model fragment. Single-fragment proteins → 1-element array (P69905, A0A0C5B5G6).
    **Multi-fragment proteins → N elements** (P00520 → 4 elements:
    `AF-P00520-F1, AF-P00520-4-F1, AF-P00520-3-F1, AF-P00520-2-F1`).
  - Element keys (stable, data-derived): `entryId, modelEntityId, uniprotAccession, uniprotId,
    gene, uniprotDescription, organismScientificName, taxId, sequence, uniprotSequence,
    sequenceStart, sequenceEnd, sequenceChecksum, globalMetricValue, fractionPlddt{VeryLow,Low,
    Confident,VeryHigh}, modelCreatedDate, sequenceVersionDate, latestVersion, allVersions,
    isUniProt*, cifUrl/bcifUrl/pdbUrl/paeDocUrl/...` (URLs embed `_v{latestVersion}`).
  - `modelCreatedDate` = `2025-08-01T00:00:00Z`; `latestVersion` = `6`; `allVersions` = `[1..6]`
    (current model release). `sequenceChecksum` = UniProt CRC64.
  - Two back-to-back fetches returned **byte-identical** bodies, and fragment order was identical
    across fetches. **No request-echo, no clock field in the body.** (Volatile fields live only in
    response headers: `date`, `x-cloud-trace-context`.)
- **No-model case**: valid-format accession with no prediction → **`404` with body `{}`**
  (A0A8I5KUL5). Treat exactly like PDB's 404: skip the id, downgrade to BestEffort.
- **Bad-format case**: malformed accession → **`400`** `{"error":"Invalid identifier format..."}`.
  This is a caller error, not a downgrade — surface it loudly (do not silently skip).
- **`?version=N` is IGNORED**: `GET /api/prediction/P69905?version=4` returns the SAME body as
  latest (cifUrl still `_v6`, latestVersion still 6). Do NOT rely on it; the API only serves latest.
- No `429` observed in probing, but keep PDB's Retry-After/throttle handling (Google Frontend may
  rate-limit). No license header on the API.

### Index host — `https://www.ebi.ac.uk/ebisearch/ws/rest/alphafold` (search + authoritative total)
The AlphaFold `/api` host has **no usable search/list/count** (`/api/search` 422/500s on every `type`;
treat as nonexistent). The EBI Search `alphafold` domain is the real index.
- `GET .../rest/alphafold?query=<q>&format=json&size=<n>&start=<o>&fields=acc,id`
  - Body: `{"hitCount":<int>, "entries":[{"acc":"M5C319","id":"AF-M5C319-F1","source":"alphafold",
    "fields":{...}}, ...], "facets":[]}`.
  - **Authoritative total**: body `hitCount` AND header **`X-EBI-Search-Total-Results`** (both `146`
    for `query=gene:HBA1`; both `4619102` for `query=kinase`). Use the header (mirrors UniProt).
  - Pagination: **offset** via `start` + `size`. **`size` cap = 1000** (size=1000 returns 1000).
    Header **`X-EBI-Search-RetrievableHits: 1000000`** is a HARD paging ceiling — you cannot page
    past 1,000,000 hits even though hitCount can be larger. (Whole-DB ≈ 214M, per domain metadata.)
  - **`X-EBI-Search-Version`** (e.g. `76.40`) = the index release; **`last-modified`** (e.g.
    `Mon, 2 Dec 2024 03:09:02 GMT`) = the alphafold index build date.
  - **NO server-side sort**: every `sort=<field>` (acc/id/name/created_date) is rejected
    (`"field 'X' is not allowed for sorting"`). Default order is relevance/index order — stable
    across two immediate calls but NOT a guaranteed deterministic sort across index rebuilds.

## Declarative spec — `connectors/alphafold.yaml`
```yaml
id: alphafold
domain: structures
maturity: L2
endpoints:
  rest: https://alphafold.ebi.ac.uk        # per-entry prediction fetch (the RawRecord source)
  search: https://www.ebi.ac.uk            # EBI Search index host (ebisearch/ws/rest/alphafold)
auth: none
upstream_limit:
  rps: 10
  burst: 20
  on_429: backoff
identifiers:
  - uniprot          # uniprotAccession, e.g. P69905 (the lookup key)
  - alphafold        # entryId, e.g. AF-P69905-F1 (the per-fragment model id)
license:
  # AlphaFold DB is CC-BY-4.0. copyleft:false + redistribute:true => HostServe => materializable.
  # CC-BY REQUIRES a non-empty attribution string (spec.Validate enforces requiresAttribution).
  spdx: CC-BY-4.0
  redistribute: true
  snapshot: true
  copyleft: false
  attribution: "AlphaFold DB (https://alphafold.ebi.ac.uk), EMBL-EBI/Google DeepMind, CC BY 4.0."
pagination:
  style: offset            # EBI Search start+size; ParsePaginationStyle accepts offset
  reconcile_count: true
  page_size: 1000          # EBI Search size cap
outputs:
  - json
  - mmcif
manifest:
  source_version_field: release   # composite: AF model release + EBI index version (see below)
  hash: sha256
plugin: connectors/alphafold/alphafold.go
```
Passes `Spec.Validate()`: HostServe posture, CC-BY attribution present, sha256, offset style,
both endpoints https. (Posture() → HostServe since copyleft:false && redistribute:true.)

## Retrieval model (Plan / Retrieve / Normalize)
1. **Plan**
   - `get`/`resolve`: store the explicit UniProt accession list (authoritative total = len).
   - `search`: translate filters → an EBI Search query string via an ORDERED rule table
     (e.g. `gene:{v}`, `organism scientific_name:"{v}"`, `taxid:{v}`). Store the index query +
     forced `format=json&fields=acc&size=1000`. **There is no server sort to force** — record
     that the deterministic order is imposed CLIENT-SIDE in Retrieve.
2. **Retrieve (search path)**: GET the EBI Search URL under a Governor permit; read
   `X-EBI-Search-Total-Results` (authoritative total) and `X-EBI-Search-Version` (index version);
   collect `entries[].acc`; page by `start += size` until collected == total OR `start` reaches the
   `X-EBI-Search-RetrievableHits` ceiling (1e6 → if total > ceiling, force BestEffort: the DB is
   un-walkable to completion via this index). **Then sort the collected accession list
   lexicographically client-side** — this is the determinism keystone (EBI gives no stable order).
3. **Per-entry fetch (both paths)**: for each accession in sorted order, GET
   `/api/prediction/{acc}` under a Governor permit. `RawRecord.Raw` = the **verbatim array body
   bytes**. `404 {}` → skip (downgrade, never a false Complete). `400` → hard error (bad caller id).
   `SourceAccession` = the UniProt accession (the lookup key, stable), NOT entryId.
4. **SourceVersion**: composite, data-derived from the stored Raw + the index version header.
   Primary anchor = `max(modelCreatedDate)` over all fetched Raw elements (pure function of bytes,
   mirrors PDB's max initial_release_date). Suffix the EBI `X-EBI-Search-Version` so an index
   rebuild that changes the walked set is attested. Stamp on `RecordSet.SourceVersion`; the resolver
   bakes it into the content-addressed snapshot → Verify re-derives the model-release part from the
   bytes. If the index version or total changed across the walk, downgrade to BestEffort.
5. **Normalize — 1:1 per RawRecord (record-count-preserving)**: each Raw is an ARRAY of fragments
   but maps to ONE NormalizedRecord (LogicalID `alphafold:{accession}`). Decode with
   `UseNumber()` into a typed struct over STABLE element paths; **sort the fragment slice by a
   Raw-derived key** (e.g. `sequenceStart` then `entryId`) before projecting — the API's fragment
   order (`F1, 4-F1, 3-F1, 2-F1`) is NOT sorted and must be normalized. Stable projection per
   record: `uniprot_accession, uniprot_id, gene, organism_scientific_name, taxon_id,
   sequence_length (uniprotEnd-uniprotStart+1), sequence_checksum, latest_version, model_created_date,
   fragments:[{entry_id, model_entity_id, global_plddt, sequence_start, sequence_end}] (sorted)`.
   `Units{"global_plddt":"pLDDT"}`. Numerics via `json.Number`; non-finite → loud canon refusal.
6. **Completeness (complete-or-fail)**: `NewComplete(fetched,total)` ONLY when
   `reconcile_count && startTotal==endTotal && indexVersion stable && fetched==total && total<=ceiling`.
   Else `NewBestEffort`. NewComplete PANICS on count!=authoritative — guard is load-bearing.

## Determinism non-negotiables (specialized)
1. Hash + snapshot version depend ONLY on `RawRecord.Raw` (verbatim `/api/prediction/{acc}` array bodies).
2. **Client-side lexicographic sort of the accession list** → reproducible walk order (EBI Search
   exposes NO server sort and only a soft-stable default; this replaces PDB's forced `sort_by`).
3. **Per-record fragment slice is sorted by a Raw-derived key in Normalize** (API order is unsorted).
4. EBI Search `hitCount` / `X-EBI-Search-*` headers / `start` offset NEVER enter a RawRecord or the hash.
5. SourceVersion = `max(modelCreatedDate)` (data-derived) + `X-EBI-Search-Version` suffix; stamped on
   the RecordSet, baked into the snapshot → attested by Verify.
6. Normalize is 1:1: one NormalizedRecord per accession even though Raw is a multi-element array.
7. Complete-or-fail: reconcile vs `X-EBI-Search-Total-Results`; downgrade on 404/total-mutation/
   index-drift/total-exceeds-1e6-ceiling. `?version=N` is ignored by the server — never claim a
   pinned-version fetch.
8. No wall-clock, no Go map order, anywhere on the hash path. (`date`/`x-cloud-trace-context` response
   headers are volatile and discarded.)

## Fixture plan
- `testdata/`: REAL captured `/api/prediction/{acc}` bodies for: **P69905** (1 fragment, small,
  142 aa), **A0A0C5B5G6** (1 fragment, 16 aa), **P00520** (4-fragment, exercises the array-sort path).
  Capture the `404 {}` no-model body (A0A8I5KUL5) and a `400` bad-format body as fixtures.
- SYNTHETIC EBI Search page body listing exactly those accessions, with the header set on the fake
  (`X-EBI-Search-Total-Results`, `X-EBI-Search-Version`, `X-EBI-Search-RetrievableHits`).
  Both fake doers MUST be header-aware (total + version live in headers, like UniProt's e2e doer).
- `expected_hash.txt` golden. e2e asserts: Complete search → materialized + Reproducible + Verify;
  Resolve-twice determinism; multi-fragment array → single record with sorted fragments;
  one accession 404s → BestEffort (not materialized); poison → ErrCorrupt; attribution re-derived
  (CC-BY string, ErrLicenseDrift on tamper); total>1e6 ceiling → BestEffort.

## Confidence / uncertainties
- **High**: prediction body shape, array/multi-fragment, 404-no-model vs 400-bad-format, body
  byte-stability, `?version` ignored, EBI Search total (header+body) and offset paging, the 1e6
  retrievable ceiling, no server sort, CC-BY-4.0 license/posture.
- **Medium**: the exact EBI Search query syntax for filters (gene:/taxid:/organism) — probed
  `gene:HBA1` (146 hits) works; full field set for the rule table needs a follow-up sweep of the
  domain `fieldInfos`. The `X-EBI-Search-Version` semantics (whether it bumps per alphafold-index
  rebuild vs platform-wide) — the alphafold-specific `last-modified`/`indexInfos.Last modification
  date` (Dec 2024) is a more targeted index anchor; consider using it instead of/with the platform
  version. Flagged for the implementer to choose the most stable, data-attested anchor.
- **Low/none**: no evidence of GraphQL, XML, or request-echo anywhere — both hosts are plain JSON.
