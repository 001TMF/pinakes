# ClinVar connector — build sheet

ClinVar is reached through **NCBI E-utilities** (`eutils.ncbi.nlm.nih.gov`), not a bespoke REST
service. The retrieval shape is the E-utilities **two-step**: `esearch` (db=clinvar) yields the
authoritative `count` plus a list of integer **VariationID**s; `efetch` (rettype=vcv,
retmode=xml, `is_variationid`) yields the per-record **VCV XML** (`<VariationArchive>`). The VCV
XML is the byte-stable RawRecord — and crucially it is the SAME schema (`ClinVar_VCV_2.6.xsd`)
the weekly bulk release file emits, so we never need the bulk file at retrieve time.

The ONE thing that makes ClinVar different from PDB/UniProt and is the reason this sheet exists:
**the source imposes NO usable server-side sort and its default `esearch` order is descending
VariationID (newest-first), which mutates as new variants land.** We CANNOT trust upstream order.
The determinism keystone is therefore a **client-side numeric sort of the VariationID list
(ascending)** before fetching — this is the analog of PDB's forced `sort_by rcsb_id asc`, but we
do it ourselves because `esearch` rejects every `sort=` value (verified below). Plus a second
deviation: **XML, not JSON** — so Normalize parses XML (attribute order is a hazard) and
SourceVersion is the release date stamped on the bulk file, not present in the efetch body.

## Verified live-API facts (probed 2026-06-11; ClinVar weekly ReleaseDate 2026-05-30)

- **esearch (count + id list, the authoritative total)**:
  `GET https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi?db=clinvar&term=<q>&retmode=json&retmax=<n>&retstart=<s>`
  → `{"esearchresult":{"count":"15897","retmax":"...","retstart":"...","idlist":["4852577","4851990",…]}}`.
  `count` is the **authoritative total** for the query (body field, string-typed int). `idlist`
  elements are integer **VariationID**s (NOT VCV accessions — the VCV string is `VCV` + zero-padded
  VariationID, e.g. VariationID `4851990` → `VCV004851990`).
- **Default order is descending VariationID** (verified: `4852577,4851990,4851779,…` is strictly
  descending). This is newest-first and therefore **mutation-prone mid-walk** as submissions arrive.
- **`sort=` is unusable**: `&sort=Location` returned `"Unknown sort schema 'location' ignored"`
  in `warninglist.outputmessages` and the order was unchanged. `einfo` for db=clinvar reports
  **zero `issortable=Y` fields**. ⇒ no server-side deterministic sort exists; we MUST sort client-side.
- **retmax / large walks**: a single `esearch` returned 20000 ids when `retmax=20000` (legacy 10k
  cap not enforced here), but the robust large-walk pattern is `usehistory=y` → response carries
  `webenv` (e.g. `MCID_6a2ac7a5…`) + `querykey`, then page with `retstart`/`retmax` against
  `WebEnv`/`query_key`. WebEnv is a **volatile, per-request token — NEVER hashed, NEVER stored**.
- **efetch (the RawRecord)**:
  `GET …/efetch.fcgi?db=clinvar&id=<id[,id…]>&rettype=vcv&is_variationid&retmode=xml`
  → one `<ClinVarResult-Set>` root wrapping N `<VariationArchive …>` children, in **request order**
  (efetch echoes the order we send → another reason to sort ids first). Per-record framing = split on
  `<VariationArchive>`. Root open/close verified balanced; record count == id count.
- **`<VariationArchive>` stable attrs** (the RawRecord identity): `VariationID`, `Accession`
  (`VCV004851990`), `Version` (`1`), `VariationType`, `RecordType`. **Volatile/clock-ish attrs to
  project away in Normalize**: `DateLastUpdated`, `DateCreated`, `MostRecentSubmission`,
  `NumberOfSubmissions`, `NumberOfSubmitters` (data-derived but per-record and churny).
- **SourceVersion (release)**: the efetch `<ClinVarResult-Set>` root carries **NO** release/date
  attribute (verified — bare `<ClinVarResult-Set>`). The release date lives on the **bulk file root**:
  `GET https://ftp.ncbi.nlm.nih.gov/pub/clinvar/xml/ClinVarVCVRelease_00-latest.xml.gz` →
  `<ClinVarVariationRelease … ReleaseDate="2026-05-30">`. The per-`VariationArchive` block in that
  bulk file is byte-identical in schema to efetch's. ⇒ derive SourceVersion from a **cheap one-shot
  HTTP range read of the bulk-file header** (`Range: bytes=0-200000`, gunzip, read `ReleaseDate`), or
  from `ClinVarVCVRelease_00-latest.xml.gz.md5` (a content hash that changes every release;
  `3e8bf59d…` today). See SourceVersion section for the decision.
- **Rate limit**: response headers `x-ratelimit-limit: 3`, `x-ratelimit-remaining: …` (3 rps without
  an API key; 10 rps with `&api_key=`). 429s carry `Retry-After` → Governor backoff, do NOT trip the
  breaker. Auth stays `none` (API key optional, not required).

## License

ClinVar / NCBI data is **US Government work → public domain** (NLM policy: "Public domain
information on the NLM Web pages may be freely distributed and copied"). No share-alike, **no
attribution obligation**. SPDX: **`CC0-1.0`** (the standard public-domain SPDX; does NOT trip
`requiresAttribution()` — only `CC-BY*`/`ODbL` do). copyleft:false + redistribute:true →
`Posture()=HostServe` → **materializable** (only HostServe can become an L3 snapshot). A courtesy
citation of ClinVar is customary but NOT license-mandated, so `attribution` may be omitted.
Confidence: **high** (public-domain status), medium on exact SPDX token (`CC0-1.0` vs a bare
"public-domain" label — both validate identically and yield HostServe with no attribution).

## Declarative spec — `connectors/clinvar.yaml` (must pass `Spec.Validate()`)

```yaml
id: clinvar
domain: variants
maturity: L2
endpoints:
  eutils: https://eutils.ncbi.nlm.nih.gov   # esearch/efetch (https — passes Validate)
  ftp: https://ftp.ncbi.nlm.nih.gov         # release-header read for SourceVersion (https-fronted)
auth: none                                  # api_key optional (raises 3→10 rps); not required
upstream_limit:
  rps: 3                                     # 3 without api_key; raise to 10 if a key is wired
  burst: 5
  on_429: backoff                            # honor Retry-After
identifiers:
  - clinvar_vcv                              # VCV accession, e.g. VCV004851990
  - clinvar_variationid                      # integer VariationID, e.g. 4851990
license:
  spdx: CC0-1.0                              # NCBI data = US-Gov public domain; no attribution
  redistribute: true
  snapshot: true
  copyleft: false                            # copyleft:false + redistribute:true => HostServe
pagination:
  style: offset                              # retstart/retmax over the esearch id list (or WebEnv)
  reconcile_count: true                      # esearchresult.count is the authoritative total
  page_size: 500                             # ids per esearch page; efetch batches ids per call
outputs:
  - json
  - xml                                      # VCV XML is the native record form
manifest:
  source_version_field: release              # the ClinVar ReleaseDate (e.g. 2026-05-30)
  hash: sha256
plugin: connectors/clinvar/clinvar.go
```

`offset` is an accepted `ParsePaginationStyle` value; `CC0-1.0` passes `validateLicense`
(no attribution required); both endpoints are `https://` so the SSRF/egress check passes.

## Retrieval model (Plan / Retrieve / Normalize sketch — clone PDB structurally)

1. **Plan** — never retrieves.
   - `search`: translate normalized filters → an Entrez `term` via an ORDERED rule table (e.g.
     `gene→<v>[gene]`, `clinical_significance→<v>[clinical significance]`,
     `variation_type→<v>[type of variation]`, `review_status→…[review status]`). Store the term +
     forced `db=clinvar&retmode=json` in `planSteps`. Unknown field / bad operator = HARD error.
   - `get`/`resolve`: store the explicit VariationID list (authoritative total = len). Accept either
     a VCV accession or a bare VariationID; normalize VCV→VariationID by stripping `VCV` + leading
     zeros (efetch needs `is_variationid` + the integer).
2. **Retrieve (search path)**: `esearch` under a Governor permit → read `count` (authoritative
   total) and `idlist`; page with `retstart` (or `usehistory=y`+WebEnv for big counts) until
   `len(collected) >= count` or an empty page. Capture `count` at first and last page to detect
   **mid-walk mutation** (ClinVar's newest-first churn makes this real). **Then sort the full
   VariationID list ASCENDING numerically** — the determinism keystone.
3. **efetch (both paths)**: for the sorted ids, `efetch …&rettype=vcv&is_variationid&retmode=xml`
   in batches (e.g. ≤50 ids/call to bound body size; one `<ClinVarResult-Set>` per call). Split the
   body into per-record `<VariationArchive>…</VariationArchive>` byte slices; each slice (verbatim,
   un-re-serialized) is one `RawRecord.Raw`, keyed by VCV accession. An id absent from the response
   (no matching `<VariationArchive>`) is skipped → downgrades to BestEffort, never a false Complete.
4. **SourceVersion** = the ClinVar `ReleaseDate` (e.g. `2026-05-30`). Fetch ONCE per Retrieve via a
   `Range: bytes=0-200000` GET of `ClinVarVCVRelease_00-latest.xml.gz`, gunzip, regex the root
   `ReleaseDate="…"`. Stamp on `RecordSet.SourceVersion`; the resolver bakes it into the
   content-addressed snapshot, so Verify re-derives it from stored bytes → ATTESTED. (Fallback /
   cross-check: the `.md5` of the latest release is a content handle that changes per release.)
5. **Completeness (complete-or-fail)**: `NewComplete(fetched,total)` ONLY when
   `reconcile_count && startCount==endCount && fetched==count`. Else `NewBestEffort(fetched,reason)`
   (count mutated mid-walk / some ids missing). `NewComplete` PANICS on mismatch — guard is load-bearing.

### Normalize — pure function of `RawRecord.Raw` (XML)
Parse each `<VariationArchive>` Raw with `encoding/xml` into a TYPED struct over STABLE paths ONLY
(NOT a generic node tree — and **never compare raw attribute byte-order**, which XML does not
guarantee). Suggested stable projection: `variation_id, vcv_accession, version, variation_type,
record_type, gene_symbols (sorted), gene_ids (sorted), molecular_consequences (sorted),
germline_classification (description+review_status), oncogenicity_classification,
clinical_impact_classification, sequence_locations[{assembly, chr, start, stop, ref, alt}] (sorted
by assembly), canonical_spdi, trait_names (sorted), rcv_accessions (sorted), scv_accessions
(sorted)`. PROJECT AWAY the volatile attrs (`DateLastUpdated`, `DateCreated`, `MostRecentSubmission`,
`NumberOfSubmissions`, `NumberOfSubmitters`). `LogicalID = "clinvar:" + vcv_accession`;
`SourceNative = rr.Raw`. 1:1 record-count-preserving (`checkedNormalize` enforces it). No clock,
no map order. Numerics (start/stop) via typed ints or `json.Number`-equivalent string handling so
canon's int/float distinction is preserved and a malformed coordinate is refused LOUDLY.

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))` (never a Go map). `Version:"1.0.0"`,
`BenchmarkVerified:false`. Rules map normalized fields → Entrez `[field]` tags
(`gene`, `clinical significance`, `type of variation`, `review status`, `molecular consequence`).

## Determinism non-negotiables (specialized to ClinVar)
1. Hash + snapshot version depend ONLY on `RawRecord.Raw` (verbatim per-record `<VariationArchive>` bytes).
2. **Forced CLIENT-SIDE numeric ascending sort of the VariationID list** → reproducible walk order
   (server has no usable sort; default newest-first order is explicitly rejected as a hash input).
3. `esearch` `count`, `idlist`, WebEnv/query_key tokens, and `ncbi-sid`/`ncbi-phid` response headers
   NEVER enter a RawRecord or the hash.
4. SourceVersion = ClinVar `ReleaseDate` (from the bulk-file root, one cheap range read), stamped on
   the RecordSet → baked into the snapshot → attested by Verify. If `count` mutates across the walk
   (newest-first churn), downgrade to BestEffort.
5. Normalize parses a TYPED subset of the XML — **XML attribute order and element-sibling order are
   NOT byte-stable guarantees**, so never hash a re-serialized tree; sort every emitted slice by a
   Raw-derived key.
6. Normalize is record-count-preserving (1:1); drops happen only in Retrieve (missing id) reconciled
   against `esearchresult.count`.
7. Governor exercised on every upstream call (esearch, each efetch batch, the release-header read).
8. No wall-clock, no Go map order anywhere on the hash path. `Retry-After` sleep is the only
   time-dependent call and never influences the hash.

## Fixture plan (clone PDB's three test files; header-aware not required, but XML-aware is)
- `clinvar_test.go` (in-package): Plan forces `db=clinvar`; term-building from filters
  (+ unknown-field/bad-operator hard errors); VCV↔VariationID coercion; **client-side ascending sort
  asserted**; esearch `count`/`idlist` decode; Normalize stable XML projection + slice sorting +
  volatile-attr exclusion; efetch multi-record split on `<VariationArchive>`; 429(Retry-After)/404/
  empty-result handling; semantics hash stability; mid-walk `count` mutation → BestEffort.
- `e2e_test.go` (external pkg): clone PDB's resolver/memBackend/testGovernor wiring. Assert:
  fresh Complete search → materialized snapshot, `Reproducible`, pinned `SnapshotVersion` =
  ReleaseDate, `Verify` passes; Resolve twice → identical `LogicalRecordHash` + `SnapshotVersion`;
  pinned read does not re-hit upstream; golden `testdata/expected_hash.txt`; `be.poison()` → Verify
  `ErrCorrupt`; a 3-id query where one id is missing from efetch → BestEffort, not materialized,
  `Verify` → `ErrNotReproducible`; `get` by VCV accession → Complete.
- `testdata/`: REAL captured efetch VCV XML for 2–3 SMALL variants (e.g. VariationID `4851990` /
  VCV004851990, a single SNV; and one short indel) via curl; a SYNTHETIC esearch JSON body listing
  exactly those VariationIDs with `count` set; a synthetic `ClinVarVCVRelease` root snippet carrying
  `ReleaseDate="2026-05-30"` for the version-read fake; `expected_hash.txt`.

## Open uncertainties (confidence flags)
- SPDX token `CC0-1.0` vs a "public-domain" label: **medium** — both validate identically / HostServe.
- SourceVersion via bulk-file range-read couples the API path to FTP; an alternative is to treat the
  **max per-record `DateLastUpdated` across the fetched set** as a data-derived version (PDB-style),
  which avoids the FTP dependency entirely but is a per-query watermark, not the named release.
  **Recommendation: use ReleaseDate (named, snapshot-wide, matches `source_version_field: release`);
  confidence medium.** Decide at build time.
- efetch batch size cap (ids per call) not exhaustively probed; 2-id and single-id verified. Use a
  conservative batch (≤50) and rely on the count reconcile to catch any silent truncation. **low** on
  the exact safe maximum.
