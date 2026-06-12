# NCBI Virus connector — build sheet (clone the PDB archetype)

NCBI Virus rides the **NCBI Datasets v2 REST API** (`api.ncbi.nlm.nih.gov/datasets/v2/virus/...`).
Archetype = **token-cursor REST list + per-accession fetch**, structurally the PDB pattern
(search-to-list → per-id fetch). The hard twist vs PDB/UniProt: **the source exposes NO sort
parameter on the virus report**, so walk order is server-chosen (release-date desc, newest first)
and therefore NOT reproducible across time. Determinism must be *imposed by us in Normalize/sort*,
not requested from the API. Read `connectors/pdb/pdb.go` + its 3 test files first; clone them.

## Verified live-API facts (probed 2026-06-11, `x-datasets-version: 18.30.1`)

- **List by taxon** (the search path):
  `GET /datasets/v2/virus/taxon/{taxon}/dataset_report?page_size=1000&filter.refseq_only=&page_token=`
  - Body: `{"reports":[{...per-record...}], "total_count":<int>, "next_page_token":"<opaque>"}`.
  - Headers: **`x-ncbi-total-count: <int>`** (authoritative total; equals body `total_count`),
    **`x-ncbi-next-page-token: <opaque>`** (equals body `next_page_token`; ABSENT/empty on last page),
    **`x-datasets-version: 18.30.1`** (the SourceVersion field), `x-ratelimit-limit: 5`,
    `x-ratelimit-remaining`. `{taxon}` accepts a tax-id (2697049) or a name (SARS-CoV-2).
  - **page_size default 20, max 1000.** Pagination is a continuation token, NOT offset.
  - Filters live under `filter.*`: `refseq_only`, `annotated_only`, `released_since`,
    `updated_since`, `host`, `pangolin_classification`, `geo_location`, `usa_state`, `complete_only`.
  - **`sort.field`/`sort.direction` are NOT accepted on this path** (they exist on genome/gene paths,
    not virus dataset_report). Brute-tested every enum spelling — first record is always the same
    server-ordered record (`release_date` desc). **Order is volatile**: confirmed reproducible within
    a single short window, but `total_count` grows continuously (SARS-CoV-2 ~9.2M and climbing as
    GenBank ingests), so order shifts across days. CONFIDENCE: high (tested directly).
- **Per-accession fetch** (the per-entry path; the byte-stable Raw source):
  `GET /datasets/v2/virus/accession/{acc1,acc2,...}/dataset_report` with **`Accept: application/x-ndjson`**
  → one bare report JSON object per line (no `reports[]` wrapper). **Byte-identical across repeated
  fetches** (sha256 stable; verified twice). Without the ndjson header it returns the
  `{"reports":[...],"total_count":N}` wrapper. **The server REORDERS multi-accession requests**
  (asked `MN908947.3,NC_045512.2` → got `NC_045512.2` first) → we MUST re-sort by accession; never
  trust response order even on get/resolve.
- **Count-only endpoint** (cheap total, no records):
  `GET /datasets/v2/virus/taxon/{taxon}/genome?refseq_only=` → `{"record_count":<int>, ...}`. NOTE its
  `record_count` (9,207,056) ≠ dataset_report `total_count` (9,207,112) — different counters; **reconcile
  ONLY against `x-ncbi-total-count` from the same dataset_report query**, never against `/genome`.
- Per-record `report` keys (stable projection targets): `accession, source_database` (RefSeq|GenBank),
  `is_annotated, isolate{name,collection_date}, protein_count, host{tax_id,organism_name},
  virus{tax_id,organism_name,pangolin_classification,lineage[]}, bioprojects[], location{...},
  update_date, release_date, completeness` (COMPLETE|PARTIAL), `length, nucleotide{sequence_hash},
  submitter{names[],affiliation,country}, segment`. `sequence_hash` is a stable per-sequence digest.
- **429**: rate limit is ~5 rps unauthenticated (`x-ratelimit-limit: 5`); an `api_key` query param raises
  it. Honor `Retry-After` if present (mirror PDB backoff). CONFIDENCE: med on exact 429 body shape (not
  triggered during probe; treat like PDB's throttle path).
- **License**: NCBI data is **U.S. Government public domain** ("Public domain information ... may be
  freely distributed and copied. However, it is requested that ... NLM be given appropriate
  acknowledgment."). Acknowledgment is *requested*, not a license obligation → **CC0-1.0**, NOT copyleft,
  NO mandatory attribution. Maps to **HostServe** (materializable), exactly like PDB. CONFIDENCE: high.

## Declarative spec — `connectors/ncbi-virus.yaml`

```yaml
id: ncbi-virus
domain: viruses
maturity: L2
endpoints:
  rest: https://api.ncbi.nlm.nih.gov
auth: none                      # api_key optional (raises rps); not required
upstream_limit:
  rps: 5                         # unauthenticated ceiling per x-ratelimit-limit
  burst: 5
  on_429: backoff
identifiers:
  - ncbi_nucleotide              # GenBank/RefSeq nucleotide accession, e.g. NC_045512.2
  - taxon                        # NCBI Taxonomy id, e.g. 2697049
license:
  # NCBI = US-Gov public domain → CC0-1.0. copyleft:false + redistribute:true => HostServe =>
  # materializable. requiresAttribution(CC0)=false, so no attribution string needed (Validate passes).
  spdx: CC0-1.0
  redistribute: true
  snapshot: true
  copyleft: false
pagination:
  style: token                   # continuation token (page_token/next_page_token); 'token' is valid
  reconcile_count: true          # x-ncbi-total-count is authoritative
  page_size: 1000                # API max
outputs:
  - json
  - fasta
manifest:
  source_version_field: datasets_version   # the x-datasets-version header value
  hash: sha256
plugin: connectors/ncbi-virus/ncbi-virus.go
```
Passes `Spec.Validate`: https endpoint, rps>0 & burst>=rps, `token` ∈ pagination styles, CC0 needs no
attribution, sha256 hash, non-empty `source_version_field`. `Posture()`→`HostServe`.

## Retrieval model (Plan / Retrieve / Normalize)

1. **Plan** — `planSteps` (JSON, opaque in `Plan.Steps`):
   - `search`: translate normalized filters → an ORDERED rule table → `filter.*` query params
     (e.g. `organism_taxon_id`→`/taxon/{id}` path; `refseq_only`,`host`,`pangolin_classification`,
     `released_since`,`completeness`→`filter.*`). Store the taxon + frozen filter query string.
     **There is no sort to force** — record the page_size + a note that walk order is server-defined.
   - `get`/`resolve`: store the explicit accession list (authoritative total = `len(IDs)`).
   - `Plan.Pagination.Style = PaginateToken`.
2. **Retrieve (search path)**: GET the dataset_report with `Accept: application/x-ndjson`,
   `page_size=1000`, under a Governor permit. Read **`x-ncbi-total-count`** (startCount on page 1,
   endCount on last). Collect each ndjson line's `accession`; follow **`x-ncbi-next-page-token`** as
   `&page_token=` until absent. The token is transient — NEVER stored in a Raw, NEVER hashed.
   Capture `x-datasets-version`. Record start vs end total to detect mid-walk mutation.
   - Then **per-accession fetch** in **accession-sorted order** (`sort.Strings(ids)` first): GET
     `/virus/accession/{acc}/dataset_report` with `Accept: application/x-ndjson`. `RawRecord.Raw` =
     **the verbatim single-line ndjson report bytes**. A 404 / missing line → skip the id (downgrades
     to BestEffort, never a false Complete). (Batching multiple accessions per call is allowed for rps,
     but split the response into per-accession Raw lines and re-sort — the server reorders.)
   - `get`/`resolve` path: skip the list step; sort the IDs; per-accession fetch the same way;
     `startCount=endCount=authority=len(IDs)`.
3. **SourceVersion** = `x-datasets-version` (e.g. `18.30.1`). Stamp on `RecordSet.SourceVersion`; the
   resolver bakes it into the content-addressed snapshot, so Verify re-derives it — attested, not merely
   recorded. If the version OR `x-ncbi-total-count` changed across the walk → BestEffort with a reason.
4. **Completeness (complete-or-fail)**: `NewComplete(fetched, authority)` ONLY when
   `reconcile && startCount==endCount && datasets_version stable && fetched==authority`. Else
   `NewBestEffort(fetched, reason)`. `NewComplete` PANICS on count!=authoritative — guard is load-bearing.
   Because the live total mutates fast for big taxa, **Complete is realistically reached only for small
   filtered queries** (e.g. `refseq_only=true`) or `get`/`resolve`; large unfiltered taxa will honestly
   downgrade to BestEffort. That is correct behavior, not a bug.

### Normalize — pure function of `RawRecord.Raw`
Decode each ndjson report line with `json.NewDecoder(...).UseNumber()` into a TYPED struct over STABLE
paths only (never a blind map). Suggested stable projection:
`accession, source_database, is_annotated, organism_taxon_id (virus.tax_id),
organism_name (virus.organism_name), pangolin_classification, host_taxon_id, host_organism_name,
isolate_name, collection_date, geo_location (location.geographic_location), release_date, update_date,
completeness, length, protein_count, sequence_hash (nucleotide.sequence_hash), bioprojects (sorted),
segment`. Sort every emitted slice (bioprojects, lineage if projected, submitter names) by a Raw-derived
key. `LogicalID = "ncbi-virus:" + accession`; `SourceNative = rr.Raw`;
`Units{"length":"nt"}` (length is a nucleotide count). Numerics via `json.Number`. **1:1
record-count-preserving** — `checkedNormalize` enforces it; a drop here is a hard resolver error.

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))` (never a Go map). `Version:"1.0.0"`,
`BenchmarkVerified:false`. Suggested frozen rules:
`organism_taxon_id (eq → path /taxon/{v})`, `refseq_only (eq → filter.refseq_only)`,
`annotated_only (eq → filter.annotated_only)`, `host (eq → filter.host)`,
`pangolin_classification (eq → filter.pangolin_classification)`,
`released_since (gte → filter.released_since)`, `complete_only (eq → filter.complete_only)`,
`geo_location (eq → filter.geo_location)`. Unknown field / wrong operator → HARD error.

## Determinism non-negotiables (specialized)
1. Hash + snapshot version depend ONLY on `RawRecord.Raw` (the verbatim per-accession ndjson report line).
2. **No server sort exists → we IMPOSE order**: per-accession fetch is driven by an
   `sort.Strings(accessions)` list, and Normalize sorts every emitted slice. The server's
   release-date-desc list order and its multi-accession reordering are discarded before anything is hashed.
3. `page_token`/`next_page_token`/`x-ncbi-next-page-token`/`x-ncbi-total-count` NEVER enter a Raw or the hash.
4. SourceVersion = `x-datasets-version`, stamped on the RecordSet (baked into snapshot → attested by Verify).
   Downgrade to BestEffort if version OR total mutates mid-walk.
5. Normalize is record-count-preserving (1:1).
6. Complete-or-fail: reconcile ONLY vs `x-ncbi-total-count` from the dataset_report query (NOT `/genome`'s
   `record_count`). 404/missing-line/total-mutation/version-drift → BestEffort.
7. Governor exercised on every upstream call (list pages + each accession fetch); rate limiting stays in
   the Governor, not the transport.
8. No wall-clock, no Go map order, anywhere on the hash path.

### Determinism hazards (concrete)
- **Volatile total + volatile order**: `total_count` grows continuously; default list order is
  release-date desc → newest record changes constantly. (Mitigated by #2/#6 above.)
- **Server reorders multi-accession responses** → re-sort mandatory even on get/resolve.
- **Two different counters** (`/genome` `record_count` vs dataset_report `total_count`) → reconcile against
  the right one only.
- **Format-dependent shape**: default JSON wraps `reports[]`+`total_count`; ndjson is bare per-line. Pick
  ndjson for per-accession Raw so the Raw unit is exactly one record with no envelope churn.
- **No XML / no GraphQL** here (pure REST/JSON), so those hazard classes don't apply; the EUtils/efetch XML
  path (an alternative NCBI route) is explicitly NOT used to avoid XML attribute-order non-determinism.
- Request-echo: response does not echo the request, so no echo-in-body hazard (unlike some APIs).

## Fixture plan
- **Complete-path fixtures (stable small queries)**: RefSeq-only single-genome taxa verified live —
  Ebola `taxon 186538 → NC_002549.1`, Measles `taxon 11234 → NC_001498.1`, SARS-CoV-2 refseq
  `taxon 2697049 → NC_045512.2`. `filter.refseq_only=true` gives `x-ncbi-total-count: 1` (stable).
- `testdata/`: REAL captured per-accession **ndjson** report lines for NC_045512.2 + NC_002549.1 (+ one
  more) via `curl -H 'Accept: application/x-ndjson' .../accession/{acc}/dataset_report`; a SYNTHETIC
  dataset_report list page (ndjson lines + `x-ncbi-total-count`/`x-ncbi-next-page-token` headers on the
  fake doer) listing exactly those accessions; `expected_hash.txt`.
- **Header-aware fakes in BOTH test files** (like UniProt, unlike PDB's e2e doer): the total, token, and
  version all live in response headers (`x-ncbi-total-count`, `x-ncbi-next-page-token`, `x-datasets-version`).
- e2e (clone PDB's harness): Complete keystone (refseq single-record → materialized, Reproducible, Verify
  passes, pinned read no re-hit); determinism (Resolve twice → identical LogicalRecordHash + SnapshotVersion);
  token walk (2-page list: page1 has next-token, page2 empty → all records collected, re-sorted);
  tamper (`be.poison()` → `ErrCorrupt`); BestEffort (`x-ncbi-total-count:3` but one accession 404s →
  BestEffort, not materialized, `Verify`→`ErrNotReproducible`); GetByID; total-mutation mid-walk → BestEffort.

## Self-verify before returning
`go build ./...` clean; `go test ./connectors/ncbi-virus/... -race -count=1` green; `go vet` clean; `gofmt`
clean. ADD only `connectors/ncbi-virus.yaml` + `connectors/ncbi-virus/*`. Do NOT edit frozen packages.

### Open uncertainties (marked)
- Exact 429 body/`Retry-After` presence: not triggered during probe (CONFIDENCE med) — treat like PDB.
- Whether `released_since`/`updated_since` make a large-taxon query small *and stable* enough to reach
  Complete in practice: plausible but unverified at scale (CONFIDENCE med).
- `id` "ncbi-virus" contains a hyphen — `idPattern ^[a-z][a-z0-9_-]*$` ALLOWS hyphens, so it validates;
  confirm the resolver Source-key map uses the same string (CONFIDENCE high it's fine).
