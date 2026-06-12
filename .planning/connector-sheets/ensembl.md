# Ensembl connector — build sheet

Ensembl REST (`rest.ensembl.org`) is **lookup-oriented, not search-oriented**: there is no
`/search` endpoint, no `total_count` body field, and no count header anywhere. The connector's
"search→list→per-entry" shape is built on `/overlap/region` (genomic-region enumeration) and the
authoritative total is `len(overlap-list)` for the requested region — a count we derive ourselves,
not one the server hands us. SourceVersion is the integer **release** from `/info/data`.

The ONE thing that makes Ensembl different from PDB/UniProt and is the whole reason this sheet
exists: **the raw JSON body is NOT byte-stable.** Ensembl is Perl/Catalyst with hash-key
randomization, so the SAME logical record comes back with **different JSON key order on every
request** (verified below). We CANNOT hash verbatim `RawRecord.Raw` bytes like PDB does. The Raw we
store must be **canonicalized** (decode → re-serialize with sorted keys) so the hash is stable.
This is the single biggest deviation from the PDB pattern.

## Verified live-API facts (probed 2026-06-11, release 116, REST 15.12)

- **Release / SourceVersion**: `GET /info/data/?content-type=application/json` → `{"releases":[116]}`.
  Byte-stable across runs. (`/info/software` → `{"release":116}` agrees; `/info/rest` is the REST
  server version `15.12`, NOT the data release — do not use it.) **No version response header exists.**
- **Per-entry (gene)**: `GET /lookup/id/{id}?content-type=application/json` → flat JSON object:
  `id, version, display_name, biotype, object_type, db_type, species, assembly_name,
  seq_region_name, start, end, strand, source, logic_name, canonical_transcript, description`.
  Add `expand=1` for nested `Transcript[]`. `version` is the per-gene data version (int), distinct
  from the release.
- **KEY-ORDER CHURN (the hazard)**: 3 identical `GET /lookup/id/ENSG00000139618` calls produced 3
  DIFFERENT raw-body sha256 (`10a0d5ec…`, `7d4b74d6…`, `f9f10a96…`). After
  `json.dumps(…, sort_keys=True, separators=(",",":"))` all 3 → IDENTICAL sha256 `45037d1e…`.
  Canonicalization fixes it completely.
- **Region list / authoritative set**: `GET /overlap/region/{species}/{region}?feature=gene&content-type=application/json`
  → JSON ARRAY of gene objects. **Hard cap: region length ≤ 5,000,000 bp** (a 248 Mb request 400s:
  `"… is greater than the maximum allowed length of 5000000. Request smaller regions of sequence"`).
  Use `&` separators, not `;`. Array element ORDER is **stable run-to-run** (3 identical runs, same
  sequence) but is NOT a documented/monotonic sort — so we MUST impose our own sort (by `id`).
- **No authoritative total mechanism**: no `total_count`, no `X-Total-*`/`Link`/count header — only
  `x-ratelimit-*` headers. Authoritative total for a region = number of elements in the overlap
  array (after our forced sort + de-dup). For a `get`/`resolve` by id-list, total = `len(ids)`.
- **Batch lookup (POST)**: `POST /lookup/id` body `{"ids":[…]}` → object keyed by id; `POST
  /lookup/symbol/{species}` body `{"symbols":[…]}`. Same key-order churn → canonicalize each value.
- **Rate limit**: `x-ratelimit-limit: 55000`, `x-ratelimit-period: 3600` (per hour), plus
  `x-ratelimit-remaining`/`x-ratelimit-reset`. 429s carry `Retry-After`; honor it (Governor backoff).
- **Outputs**: `/sequence/id/{id}?content-type=text/x-fasta` confirms FASTA capability.

## License

Ensembl **data** is unrestricted/no-restrictions — the legal page states "Ensembl imposes no
restrictions on access to, or use of, the data" and requires **no attribution** (effectively
CC0-equivalent, permissive, NOT copyleft). Ensembl **code** is Apache-2.0. The existing stub
declares `spdx: Apache-2.0` with no attribution; Apache-2.0 does NOT trip `requiresAttribution()`
(only CC-BY*/ODbL do), so it passes `Validate()` and yields the same posture as CC0 would.

- copyleft: **false**, redistribute: **true** → `Posture() = HostServe` → **materializable** (the
  only posture that can become an L3 snapshot). attribution: not required.
- Confidence: license-as-Apache-2.0 = **medium** (data is more precisely "no restrictions"/CC0-1.0;
  Apache-2.0 strictly covers code). Both map to HostServe with no attribution, so the engine
  behavior is identical. **Recommendation: keep `Apache-2.0` to match the stub + PRD §7.1 example;
  `CC0-1.0` is the more honest data SPDX and validates identically.** Caveat: some third-party
  imported tracks carry their own constraints — out of scope for gene/transcript core records.

## Declarative spec — `connectors/ensembl.yaml` (already exists; passes `Spec.Validate()`)

```yaml
id: ensembl
domain: genomics
maturity: L2
endpoints:
  rest: https://rest.ensembl.org
auth: none
upstream_limit:
  rps: 15            # 55000/hour ≈ 15.3/s sustained; keep conservative
  burst: 20
  on_429: backoff
identifiers:
  - ensembl_gene
  - ensembl_transcript
  - hgnc
  - refseq
license:
  spdx: Apache-2.0   # data is "no restrictions" (CC0-equiv); Apache-2.0 covers code & matches stub.
  redistribute: true #   copyleft:false + redistribute:true => HostServe => materializable.
  snapshot: true     #   no attribution required (Apache-2.0 does not trip requiresAttribution).
  copyleft: false
pagination:
  style: page              # region-window walk; "page" is the closest ParsePaginationStyle value
  reconcile_count: true    # total = len(deduped overlap list); reconciled vs fetched
  page_size: 1000          # POST /lookup/id batch size for per-entry hydration
outputs:
  - parquet
  - json
  - fasta
manifest:
  source_version_field: release   # integer from /info/data {"releases":[N]}
  hash: sha256
plugin: connectors/ensembl/ensembl.go   # NOTE: stub says ensembl_plugin.go; move to package dir
```

## Retrieval model (Plan / Retrieve / Normalize)

**Plan** (no I/O). Two operations:
- `get`/`resolve`: `planSteps.IDs = q.IDs` (authoritative total = `len(IDs)`).
- `search`: translate filters → a region + species via the ORDERED rule table. The canonical
  filter is **`region` (eq, e.g. `13:32000000-32600000`) + `species` (eq)**; optionally
  `feature=gene|transcript`. Reject any region whose span > 5,000,000 bp at Plan time (hard error —
  never silently truncate). Store species/region/feature in `planSteps`. There is no upstream sort
  param, so the forced sort is applied in-connector after fetch (see below).

**Retrieve** (Governor permit on EVERY call):
1. `GET /info/data` once → release int → `SourceVersion = "ensembl-" + strconv(release)` (or bare
   int string). Capture at start AND re-check at end; a change mid-walk → BestEffort.
2. For `search`: `GET /overlap/region/{species}/{region}?feature={feature}&content-type=application/json`.
   De-duplicate by `id`, then **`sort.Slice` by gene `id` ascending** — this forced sort is the
   walk-order determinism keystone (the raw array order is stable but undocumented). The sorted,
   de-duped id list is the authoritative set; `authoritativeTotal = len(list)`.
   For `get`/`resolve`: the id list IS the authoritative set (sort it too).
3. Hydrate each id via `POST /lookup/id` in batches of ≤1000 (or per-id `GET /lookup/id/{id}`). For
   each returned object: **canonicalize** (`decode → json.Marshal of a sorted-key form`) and store
   the canonical bytes as `RawRecord.Raw`. An id absent from the lookup response (or a `null` value)
   is skipped → `fetched < authoritative` → downgrades to BestEffort (never a false Complete).
4. `SourceVersion` stamped on the RecordSet (baked into the content-addressed snapshot → attested by
   Verify, exactly like UniProt's release).
5. **Complete-or-fail**: `NewComplete(fetched, total)` ONLY when `reconcile_count && release stable
   && fetched == authoritativeTotal`. Otherwise `NewBestEffort`.

**Normalize** — pure function of `RawRecord.Raw` (the canonicalized bytes). Decode with
`json.Decoder.UseNumber` into a TYPED struct over stable paths; project:
`ensembl_gene_id (id), gene_version (version), display_name, biotype, object_type, species,
assembly_name, seq_region_name (chromosome), start, end, strand, source, logic_name,
canonical_transcript, description`. `LogicalID = "ensembl:" + id`. Numerics (`start/end/strand/
version`) via `json.Number`. Coordinates carry `Units{"start":"bp","end":"bp"}`. 1:1
record-count-preserving (`checkedNormalize` enforces). NO clock, NO map order on the hash path.

**FilterSemantics** — ORDERED, hashed rule slice (never a Go map): `species (eq)`, `region (eq)`,
`feature (eq, enum: gene|transcript)`, `symbol (eq → /lookup/symbol path)`, `gene_id (in)`.
Unknown field / bad operator → hard error. `Version:"1.0.0"`, `BenchmarkVerified:false`.

## Determinism non-negotiables (specialized to Ensembl)

1. **Hash depends ONLY on canonicalized `RawRecord.Raw`** — NOT the verbatim lookup body (its key
   order randomizes per request). Canonicalize (sorted-key re-serialize) at fetch time; that
   canonical form is the Raw. This is the load-bearing deviation from PDB.
2. **Forced in-connector sort by gene `id` ascending** after the overlap fetch → reproducible walk
   order (upstream returns no sort param and an undocumented order).
3. **SourceVersion = integer release from `/info/data`**, stamped on the RecordSet and baked into
   the snapshot (attested by Verify). Re-check at walk end; drift → BestEffort.
4. **Authoritative total is derived, not served**: `len(deduped+sorted overlap list)` for region
   search, `len(ids)` for get/resolve. No count header/field exists — reconcile fetched-vs-derived.
5. **Region 5 Mb cap** enforced at Plan (hard error on oversize), so a single overlap call is the
   complete authoritative set for its window (no hidden truncation that would fake a Complete).
6. Normalize is 1:1 record-count-preserving; drops happen only in Retrieve (missing id) → BestEffort.
7. **Volatile fields kept OFF the hash path**: `date` response header (wall clock), all
   `x-ratelimit-*` headers, REST server version (`/info/rest` 15.12), and original JSON key order.
8. Governor `AcquireWithOutcome` on every upstream call; 429 `Retry-After` → Governor backoff, not
   the transport.

## Determinism hazards (concrete)

- **JSON key-order randomization** (Perl hash) — proven: 3 raw bodies, 3 different sha256; the
  PRIMARY hazard. Mitigation: canonical re-serialization before hashing.
- `date` response header = per-request wall clock — never read it.
- `x-ratelimit-remaining`/`reset`/`x-runtime` change every call — never read on the hash path.
- Overlap array order is stable run-to-run but undocumented → impose our own id-sort anyway.
- No GraphQL / no XML in this design (JSON only), so XML-attribute-order and GraphQL
  non-determinism hazards do not apply.
- `/info/rest` (REST server version) is a request-echo-style trap — looks like a version but
  changes independently of the data release; use `/info/data` only.

## Fixture plan (`connectors/ensembl/testdata/`)

- REAL captured `/lookup/id/{id}` bodies for 2–3 small genes (e.g. `ENSG00000139618` BRCA2,
  `ENSG00000157764` BRAF) — store BOTH a captured raw body AND the canonicalized form so a test
  asserts canonicalization collapses key-order churn to one hash.
- SYNTHETIC `/overlap/region` array body listing exactly those gene ids (so authoritative total is
  known and small), with a SECOND ordering of the same array to prove the forced id-sort makes the
  walk order identical regardless of upstream order.
- Captured `/info/data` → `{"releases":[116]}` for SourceVersion; a SECOND fixture `{"releases":[117]}`
  to drive the mid-walk release-drift → BestEffort path.
- `expected_hash.txt` golden (env-gated regen, e.g. `ENSEMBL_UPDATE_GOLDEN=1`).
- Test the header-aware fake doer is unnecessary here (total/version live in BODIES, not headers) —
  but the 429 `Retry-After` header path still needs coverage.
- e2e (clone PDB's harness): fresh Complete region-search → materialized snapshot, Reproducible,
  pinned `SnapshotVersion`, Verify passes; Resolve-twice identical `LogicalRecordHash` AND
  `SnapshotVersion` (this is the test that would FAIL if we hashed raw bytes — the canonicalization
  proof); tamper (`be.poison()`) → `ErrCorrupt`; one id missing from lookup → BestEffort, not
  materialized; GetByID path; release-drift → BestEffort.

## Open uncertainties (confidence)

- License SPDX: **medium** — data is "no restrictions" (CC0-equivalent); Apache-2.0 matches the
  stub/PRD and validates identically. Either is HostServe + no attribution.
- "Search" shape: **medium-high** — `/overlap/region` is the only enumerable list with a derivable
  total; symbol/id lookups are point queries. If a use case needs "all genes for a species" it must
  walk regions from `/info/assembly` `top_level_region` lengths in ≤5 Mb windows (chunked, each a
  reconcilable sub-total) — feasible but a larger plan; flagged, not specified here.
- Per-gene `version` int vs release int: **high** — distinct, both projected; release is SourceVersion.
