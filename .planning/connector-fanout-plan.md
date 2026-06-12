# Connector fan-out plan — Pinakes Stage 1

Synthesized from the 8 per-source build sheets in `.planning/connector-sheets/`, the UniProt
design brief (`.planning/uniprot-design.md`), and the PDB reference connector
(`connectors/pdb/pdb.go`). Grounded against the frozen `connectors/spec.go`
(`Posture()`, `requiresAttribution`, `validateLicense`) and `engine/resolver/resolver.go`
(`materializable` at line 385).

Universe of 10 sources: **PDB** (done, reference), **UniProt** (in-build, second reference),
plus the 8 fan-out sources: ncbi-eutils, ncbi-virus, clinvar, alphafold, ensembl, pubchem,
chembl, gnomad.

The single invariant every connector shares (do not relitigate per source): the
logical-record hash + snapshot version depend ONLY on `RawRecord.Raw` (the verbatim per-entry
body) — never on a total/cursor/version that lives in a header, never on a request-echo token,
never on wall-clock, never on Go map order. Every divergence below is about *where the total,
cursor, and version come from* and *what makes Raw byte-stable*, not about that invariant.

---

## 1. Archetype groups (by retrieval shape) + reference to clone

Six archetypes. Each names the ONE connector to clone and what differs.

### A. `offset-json` — search→body-total→per-entry JSON fetch (the PDB shape)
**Reference to clone: `pdb` (verbatim).** Total is a JSON **body** field; pagination is offset;
per-entry fetch body is byte-stable JSON; fake doer is **body-only** (no response headers needed).

| Source | Total (body field) | Pagination | Version | What differs from PDB |
|---|---|---|---|---|
| **pubchem** | `IdentifierList.Size` in the listkey search response | offset (`listkey_start`/`listkey_count`) | **data-derived digest** (no upstream release field) | NO server sort → force numeric-ascending CID sort; throttle is **HTTP 503, no Retry-After** (not 429); ListKey expires (transient, never hashed) |
| **chembl** | `page_meta.total_count` on `/molecule.json` | offset (`limit`+`offset`; `page_meta.next` is a request-echo, NOT a cursor) | `/status.json` `chembl_db_version` (UniProt-style side-call) | **License fence — see §3** (CopyleftIsolated, never materialized); force `order_by=molecule_chembl_id`; drop `molfile` blob from Normalize |

These two are the cleanest PDB clones: total + pagination both live in the body, so the PDB
body-only `fakeDoer` and `e2eDoer` carry over unchanged. PubChem's only structural novelty is
the 503-throttle and the data-derived version (shared with gnomad/pdb).

### B. `cursor-header` — search→header-total→header-cursor→per-entry fetch (the UniProt shape)
**Reference to clone: `uniprot` (the in-build second reference).** Total, cursor, AND version
all live in **response headers**, so both fake doers MUST be **header-aware** (UniProt already
builds this; it is the reason UniProt exists before the fan-out).

| Source | Total (header) | Cursor/page | Version (header) | What differs from UniProt |
|---|---|---|---|---|
| **ncbi-virus** | `x-ncbi-total-count` | **token** (`x-ncbi-next-page-token` → `&page_token=`) | `x-datasets-version` | NO server sort at all → impose `sort.Strings(accessions)`; server **reorders** multi-accession responses → re-sort even on get/resolve; Raw is one **ndjson line** (`Accept: application/x-ndjson` strips the envelope); reconcile against `x-ncbi-total-count`, NOT `/genome record_count` |
| **alphafold** | `X-EBI-Search-Total-Results` | **offset** (`start`+`size`, cap 1000) | composite: `max(modelCreatedDate)` (data-derived) **+** `X-EBI-Search-Version` (header) | **Two-host**: search/total from `www.ebi.ac.uk/ebisearch`, record from `alphafold.ebi.ac.uk/api/prediction` → spec needs `endpoints.rest` AND `endpoints.search`; no server sort → client lex-sort; Raw is a **JSON array** of fragments → 1:1 record with fragment slice sorted in Normalize; **1e6 retrievable ceiling** forces BestEffort on broad queries; CC-BY attribution (like UniProt); 400-bad-id is a hard error, 404-no-model is a skip |

UniProt is the right base for these because the header-derived total/cursor/version is the
load-bearing seam, and UniProt is the only reference that already exercises header-aware fakes.
ncbi-virus differs on pagination *style* (token vs cursor) but the header-plumbing is identical;
alphafold reverts to offset paging but adds the two-host split.

### C. `eutils-xml-twostep` — esearch(count+idlist) → efetch(per-uid XML) (NCBI E-utilities)
**Reference to clone: `ncbi-eutils` (build this FIRST as the shared base — see §2).** Two CGI
endpoints on `eutils.ncbi.nlm.nih.gov`: `esearch.fcgi` (authoritative `<Count>`/`count` + sorted
uid list) → `efetch.fcgi` (byte-stable per-uid XML = Raw). Version is a **third** endpoint
(`einfo.fcgi dbbuild`). Closest to PDB of the NCBI set, with four twists baked into the base.

| Source | Total | Version | What differs from the ncbi-eutils base |
|---|---|---|---|
| **ncbi-eutils** | esearch `<Count>` (`retmax=0` cheap probe) | `einfo dbbuild` (per-db side-call) | THE BASE. `db`-parameterized; first cut targets `db=protein` (GBSeq XML). Missing id = **HTTP 200 + empty `<GBSet>`** (detect by absence of `<GBSeq>`, not 404). Force `sort=accession`. |
| **clinvar** | esearch `count` (db=clinvar) | **ClinVar `ReleaseDate`** via a `Range: bytes=0-200000` read of the bulk `.xml.gz` root (NOT in the efetch body) | Same esearch/efetch base BUT: server has **NO usable sort** (every `sort=` rejected) → force **client-side ascending numeric VariationID sort**; Raw is `<VariationArchive>` (rettype=vcv); version comes from FTP range-read, not `einfo`; VariationID≠VCV accession (coercion care) |

Both are XML-Normalize (typed `encoding/xml` struct over named paths; never hash a re-serialized
tree). ncbi-eutils and clinvar share the esearch/efetch HTTP machinery (§2); clinvar layers on
the client-side sort and the FTP version-read.

### D. `key-lookup` — no search on the record host; index/total from elsewhere
**Reference to clone: `pdb` for the Plan/Retrieve/Normalize skeleton, but the search step is
replaced.** Currently a one-member group (alphafold is filed under B because its index is a
header-cursor source). Listed separately as a *named shape* so future "fetch-host has no list"
sources (e.g. raw key-value APIs) have a home. **alphafold** is the canonical instance: per-key
fetch is unpaginated `GET /api/prediction/{uniprot}`; the entire search/total/list capability is
delegated to a second host. Build it from the UniProt base (§B) since its index is header-driven.

### E. `region-overlap + canonicalized-lookup` — derived total, NOT byte-stable Raw (Ensembl)
**Reference to clone: `pdb` skeleton, but with the single biggest deviation in the whole
fan-out.** Ensembl REST is lookup-oriented: **no `/search`, no total field, no count header.**

| Source | Total | Version | What differs (load-bearing) |
|---|---|---|---|
| **ensembl** | **DERIVED** = `len(deduped + id-sorted /overlap/region array)`; for get/resolve = `len(ids)` | integer release from `/info/data` body | **Raw is NOT byte-stable** — Perl/Catalyst hash randomization returns the same record with different JSON key order every request (proven: 3 GETs, 3 sha256). Raw MUST be **canonicalized** (decode → sorted-key re-serialize) before hashing. `/overlap/region` has a hard **5 Mb cap** (enforce at Plan). `style: page` (no real server pagination). License Apache-2.0 (data is CC0-equivalent). |

Ensembl is its own archetype because canonicalize-before-hash breaks PDB's verbatim-bytes
assumption. Nothing else in the set shares it; do not try to share a base — clone the PDB
skeleton and swap in the canonicalization + region-window logic.

### F. `graphql` — single POST, frozen query, no pagination (gnomAD)
**Reference to clone: `pdb` skeleton for resolver wiring, but transport + determinism keystone
are GraphQL-specific.** One `POST https://gnomad.broadinstitute.org/api`.

| Source | Total | Version | What differs (load-bearing) |
|---|---|---|---|
| **gnomad** | **NONE server-side**; only `short_tandem_repeats(dataset)` returns a whole bounded list → total = `len(list)` (77 for r4). Everything else is keyed/BestEffort. | the `dataset` enum string (`gnomad_r4`) — data-derived, no header/field exists | `style: none` (single-shot list, no mid-walk mutation possible — a structural win); **determinism keystone = FROZEN compile-time query strings** (GraphQL response key order == query field order); Raw = inner `data.<field>` object only (strip the `{data}/{errors}` envelope); **not-found = HTTP 200 + `data:null`+`errors`**, read the payload not the status; project away SpliceAI (CC-BY-NC) if the variant path is ever built. License CC0 (HostServe). |

gnomAD is its own archetype (no offset/cursor/header machinery to share). The fake doer keys
fixtures by **GraphQL query body** (single URL), not by URL or headers.

---

## 2. Shared retrieval bases — build once, fan out

**Base 1 — `eutils` esearch/efetch core (HIGHEST shared value).** ncbi-eutils, clinvar (and any
future NCBI db connector) all speak the same two-step CGI on `eutils.ncbi.nlm.nih.gov`:
`esearch.fcgi` (count + sorted uid list, JSON) → `efetch.fcgi` (per-uid/per-record body, XML) →
`einfo.fcgi` (dbbuild) plus the shared 3-rps / 429-`Retry-After:2` Governor policy and the
WebEnv/query_key "never hash" rule. **Build ncbi-eutils first; factor the esearch-page loop,
the efetch-batch-and-split, the missing-record-by-body-inspection, and the Retry-After parse so
clinvar reuses them.** Clinvar's deltas are purely: client-side ascending VariationID sort, the
FTP range-read version, and XML record framing on `<VariationArchive>` instead of `<GBSeq>`.
ncbi-virus does NOT share this base — it deliberately avoids the EUtils XML route and rides the
**Datasets v2 REST/ndjson** API instead (to dodge XML attribute-order non-determinism).

**Base 2 — header-aware fake doers + header-derived total/cursor/version walk (UniProt).** UniProt,
ncbi-virus, and alphafold all read the authoritative total and the source version from **response
headers** and follow a header- or offset-cursor. The header-aware `fakeDoer`/`e2eDoer` that
UniProt must build (PDB's e2e doer is header-blind) is reusable shape for all three. Build UniProt
first (already the plan); ncbi-virus and alphafold clone its header-aware test harness. (PDB's
body-only fakes suffice for the §A offset-json group — pubchem, chembl — and for ensembl/gnomad
whose totals/versions live in the body.)

**Base 3 — the data-derived-SourceVersion helper (PDB `deterministicSourceVersion`).** pdb,
pubchem, gnomad (and alphafold's model-release half) all derive the version from the Raw bytes
rather than a header/field. PDB's `deterministicSourceVersion` (max `initial_release_date`) is the
template: pubchem = sha256 over sorted CIDs + Raw digests; gnomad = the `dataset` enum; alphafold =
`max(modelCreatedDate)` suffixed with the index header. No code package to share (it's ~15 lines)
but it IS one reviewed pattern — keep them consistent.

Everything else (Governor `AcquireWithOutcome` on every call, `planSteps` opaque JSON in
`Plan.Steps`, ordered-rule-table FilterSemantics hashed via `canon.HashBytes(json.Marshal(rules))`,
1:1 record-count-preserving Normalize, complete-or-fail with `NewComplete` panicking on
count≠authoritative) is identical across all 10 and comes straight from the PDB/UniProt skeleton.

---

## 3. License-constrained sources (engine REFUSES to materialize)

The resolver's `materializable(l)` (resolver.go:385) requires `Redistribute && Snapshot &&
Posture==HostServe`. `Spec.Posture()` (spec.go:263) returns `CopyleftIsolated` when `copyleft:true`,
`IndexProxy` when `!redistribute`, else `HostServe`. So the license fence is engine-enforced, not
advisory.

**The ONLY license-constrained source in this fan-out is ChEMBL.**

- **chembl — CC-BY-SA-3.0, share-alike → `CopyleftIsolated`.** This is the FIRST connector whose
  purpose is to exercise the license fence. `validateLicense` (spec.go:246) **rejects
  `copyleft:true + redistribute:true`**, so the yaml MUST set `copyleft:true`, `redistribute:false`,
  `snapshot:false`. `Posture()` → `CopyleftIsolated`; `materializable()` returns **false** →
  **every result is served LIVE**, never snapshotted. The e2e keystone is the **NEGATIVE** of
  PDB/UniProt: assert that even a `Complete` result is NOT materialized, comes back
  `Reproducible:false` / `ServedLive`, and that no snapshot is written. CC-BY-SA still trips
  `requiresAttribution()` → a non-empty `attribution` string is mandatory. Full determinism
  discipline (forced `order_by`, `total_count` reconcile, status-derived version) still applies —
  it just never reaches the store. `BenchmarkVerified` is orthogonal (stays false until live bench).

**Correction to the orchestration hint (important):** the gnomAD orientation hint said
"ODbL/copyleft/IndexProxy/attribution-required." **That is WRONG — verified against the gnomAD
policies page: primary data is CC0-1.0, copyleft:false, redistribute:true → HostServe →
materializable, same posture as PDB.** gnomAD is NOT license-constrained. (The AWS "MIT" tag refers
to the `gnomad_methods` code repo, not the data.) The one carve-out: SpliceAI fields under
`variant.in_silico_predictors` are CC-BY-NC-4.0 (Illumina) and MUST be projected away IF a variant
path is built — the v1 STR-only path has no SpliceAI fields and is cleanly CC0.

No source in this set is `IndexProxy` (`!redistribute` with `copyleft:false`). All others
(ncbi-eutils, ncbi-virus, clinvar, alphafold, ensembl, pubchem, gnomad) are **HostServe /
materializable** — CC0-1.0 except alphafold (CC-BY-4.0, attribution required, still HostServe) and
ensembl (Apache-2.0, no attribution, HostServe).

---

## 4. Recommended build order + parallelization

**Sequential prerequisites first, then fan out in worktrees.**

**Wave 0 (must finish first — they ARE the bases):**
1. **UniProt** (already in-build) — establishes the header-aware fake doer + header-derived
   total/cursor/version walk (Base 2). Blocks ncbi-virus and alphafold.
2. **ncbi-eutils** (`db=protein`) — establishes the esearch/efetch/einfo core + XML Normalize +
   missing-record-by-body + Retry-After (Base 1). Blocks clinvar.

**Wave 1 (parallel worktrees — each depends only on a Wave-0 base, no cross-dependencies):**
- **clinvar** ← ncbi-eutils base (add client-side VariationID sort + FTP range-read version +
  `<VariationArchive>` framing).
- **ncbi-virus** ← UniProt header-aware base (token cursor + ndjson Raw + impose-sort).
- **alphafold** ← UniProt header-aware base (two-host + JSON-array Raw + 1e6 ceiling + CC-BY).
- **pubchem** ← PDB body-only base (offset-json + 503 throttle + data-derived digest).
- **ensembl** ← PDB skeleton (canonicalize-before-hash + region 5 Mb cap; an existing
  `connectors/ensembl.yaml` stub already validates — move plugin to `connectors/ensembl/`).
- **gnomad** ← PDB skeleton (GraphQL POST + frozen queries + single-shot list).

All six of Wave 1 are independent of each other and can run as parallel worktree agents the moment
their one base lands. clinvar can only start after ncbi-eutils; ncbi-virus and alphafold can only
start after UniProt. pubchem, ensembl, gnomad depend only on the already-frozen PDB and can start
immediately in parallel with Wave 0 if agent capacity allows (they don't touch the new bases).

**Wave 2 (gated / deferred):**
- **chembl** — build last among the materializable-pattern clones so the team has a settled
  offset-json pattern (it clones pubchem/PDB) before inverting the e2e assertion to the
  served-live/non-materialized keystone. It is the deliberate license-fence prover.
- gnomAD v2 (gene/variant keyed paths, SpliceAI projected away) and ensembl whole-species
  region-chunking are explicitly out of scope for the first cut.

Hard constraint on every agent: ADD `connectors/<id>.yaml` + `connectors/<id>/*` ONLY; do NOT edit
the frozen packages (`engine/contract`, `engine/resolver`, `engine/snapshot`, `idl`,
`connectors/spec.go`). Self-verify gate per connector: `go build ./...`, `go test
./connectors/<id>/... -race -count=1`, `go vet`, `gofmt` all clean.

---

## 5. Top cross-cutting RISK flags

1. **XML determinism (clinvar, ncbi-eutils).** XML attribute/sibling order is NOT a byte-stability
   guarantee. Mitigation is identical for both: decode a TYPED `encoding/xml` struct over named
   paths, NEVER hash a re-serialized tree; sort every emitted set-valued slice by a Raw-derived key;
   keep verbatim bytes as Raw. clinvar additionally must project away churny attrs
   (`DateLastUpdated`, `NumberOfSubmissions`, …).

2. **GraphQL determinism (gnomad).** GraphQL response key order == query field order, so the query
   strings MUST be compile-time-frozen constants — a query edit reorders Raw bytes and changes the
   hash. Plus: not-found is HTTP 200 + `data:null`+`errors`, so missing-record detection reads the
   payload, not the status; Raw must be the inner `data.<field>` only (strip the envelope).

3. **JSON key-order randomization (ensembl).** The one source where verbatim Raw is NOT byte-stable
   (Perl hash randomization). MUST canonicalize (sorted-key re-serialize) before hashing — the
   load-bearing deviation from the PDB verbatim-bytes pattern. A test must prove canonicalization
   collapses 3 differently-ordered raw bodies to one hash.

4. **No-server-sort → impose-our-own (ncbi-virus, alphafold, pubchem, clinvar, gnomad).** Five of
   eight sources have NO usable server sort. Each must impose a deterministic order client-side
   (`sort.Strings`/numeric sort of the id list) before per-entry fetch, or the walk is
   irreproducible. ncbi-virus is worst: the server also **reorders multi-accession responses**, so
   re-sort even on get/resolve.

5. **License fence / served-live-only (chembl).** CopyleftIsolated → the engine refuses to
   materialize; `Reproducible:false`/`ServedLive` is the EXPECTED, correct behavior and the e2e test
   must assert the negative (no snapshot). Risk is a copy-paste of the PDB/UniProt "assert
   materialized" keystone, which would be wrong here. (Also flag: the gnomAD orientation hint's
   "ODbL/copyleft" was wrong — gnomAD is CC0/HostServe; don't fence it.)

6. **Throttle-shape divergence (pubchem; NCBI sources).** pubchem signals overload with **HTTP 503
   and NO Retry-After** (not 429) → map 503 → OutcomeThrottled + capped backoff explicitly. NCBI
   sources (ncbi-eutils, clinvar, ncbi-virus) are **3–5 rps** with 429 + Retry-After — low limits,
   honor Retry-After in the Governor, don't trip the breaker. All "auth: none" but an optional NCBI
   api_key raises 3→10 rps (kept off the hash path / out of spec).

7. **Honest-BestEffort at scale (ncbi-virus, alphafold).** Two sources cannot reach `Complete` for
   broad queries by construction: ncbi-virus `total_count` grows continuously (Complete only for
   small `refseq_only`/get queries); alphafold has a hard **1,000,000 retrievable-hits ceiling** on
   the EBI index (total>1e6 → forced BestEffort). This is correct behavior — the risk is a reviewer
   mistaking the honest downgrade for a bug.

8. **Two-host / multi-endpoint plumbing (alphafold; clinvar).** alphafold needs `endpoints.rest`
   (record) AND `endpoints.search` (index) on different hosts; clinvar needs `endpoints.eutils` AND
   `endpoints.ftp` (version range-read). Both still pass `Validate`'s https/SSRF check, but the
   Governor must permit and rate-limit each host's calls.

9. **Transient tokens never on the hash path (all NCBI + pubchem).** WebEnv/query_key (eutils,
   clinvar), `page_token`/`next_page_token` (ncbi-virus), ListKey/EntrezWebEnv (pubchem) are all
   per-request, expiring, request-echo tokens — used inside Retrieve only, NEVER stored in a Raw,
   NEVER hashed. Easy to leak accidentally into `planSteps` or Raw.

---

## Summary (for the orchestrator)

**Six archetypes.** `offset-json` (clone **pdb**, body-only fakes): **pubchem, chembl**.
`cursor-header` (clone **uniprot**, header-aware fakes): **ncbi-virus** (token cursor),
**alphafold** (offset + two-host). `eutils-xml-twostep` (clone **ncbi-eutils**): **ncbi-eutils**
(base), **clinvar**. `key-lookup` (named shape; alphafold is the instance, built off the uniprot
base). `region-overlap + canonicalized-lookup` (clone **pdb** skeleton, canonicalize-before-hash):
**ensembl**. `graphql` (clone **pdb** skeleton, frozen queries): **gnomad**.

**Shared bases, built once:** (1) the **eutils esearch/efetch/einfo core** behind ncbi-eutils,
reused by clinvar; (2) the **header-aware fake doer + header-derived total/cursor/version walk**
behind uniprot, reused by ncbi-virus and alphafold; (3) the **data-derived-SourceVersion** pattern
(pdb → pubchem, gnomad, alphafold's model-release half).

**License-constrained set = {chembl}** only: CC-BY-SA-3.0 → CopyleftIsolated → the engine REFUSES
to materialize it (`materializable()` false); it is **served live, `Reproducible:false`,
no snapshot** by design, and its e2e keystone asserts that negative. Mandatory attribution string.
**gnomAD is NOT constrained** — the "ODbL/copyleft" hint was wrong; it is CC0-1.0/HostServe like
PDB (SpliceAI carve-out only if a variant path is built). No source is IndexProxy. All others are
HostServe/materializable (CC0, except alphafold CC-BY-4.0 with attribution, ensembl Apache-2.0).

**Build order:** Wave 0 sequential — finish **uniprot** (header base) and **ncbi-eutils** (eutils
base) first. Wave 1 parallel worktrees, each on one settled base, no cross-deps: **clinvar**
(←eutils), **ncbi-virus** + **alphafold** (←uniprot), and **pubchem** + **ensembl** + **gnomad**
(←frozen pdb, may start immediately). Wave 2: **chembl** last (license-fence prover), gnomAD-v2 and
ensembl whole-species chunking deferred. Every agent ADDs `connectors/<id>.yaml` + `connectors/<id>/*`
only; never edits frozen packages.

---

## 6. Connector review-hardening checklist (distilled from the UniProt dual+cross-model review)

Every connector's adversarial reviewer MUST check these — they are the real defects the
UniProt review caught (Claude dual review + two GPT-5.5 rounds) that 31 green tests missed.
The cursor-header clones (ncbi-virus, alphafold) inherit ALL of them; the offset-json clones
(pubchem, chembl) inherit the completeness/dedup/total ones.

1. **Bounded walk (liveness).** Any pagination loop driven by an upstream-supplied cursor/next
   MUST be bounded on EVERY path: a cycle guard (visited-URL set), a total-derived page budget
   computed overflow-safely (guard on the quotient before adding a margin; clamp page size), an
   absolute hard-cap backstop, AND the distinct-count bound (`distinct >= authority`). A
   perpetual/self-referential cursor must downgrade to BestEffort, never hang.
2. **Dedup + no false Complete on re-list.** Accessions/ids collected across pages MUST be
   deduplicated (first-seen order, preserving the forced-sort order) so a re-listed id is neither
   counted toward reconciliation nor fetched twice (canon rejects a duplicate `(logical_id,
   accession)` end-to-end). A search-path re-list is an unstable-enumeration signal → BestEffort;
   a caller-supplied duplicate on get/resolve is BENIGN → dedupe silently, stay Complete.
3. **Unknown total ≠ zero.** If the authoritative total is absent/unparseable, it is UNKNOWN, not
   `0`. Track a `totalKnown` flag; never emit `Complete(0,0)` on an unknown total. (Parse helpers
   should return `(value, ok)`, not collapse to 0.)
4. **Per-page drift, not first-vs-last.** Compare EVERY page's total/version against page 0, so an
   `A->B->A` mid-walk mutation (that returns to the original on the final page) is still caught.
5. **Version authority + attestation.** SourceVersion derivation must have a clear authority
   (search-page header on the search path; first record on the keyed path) with a correct fallback
   when the primary source omits it, and any incoherence (records disagreeing among themselves)
   downgrades. SourceVersion is set-level provenance baked into the content-addressed snapshot
   (attested by Verify), NOT part of the per-record logical hash.
6. **Honor the plan, not live config.** Retrieve must read the plan-snapshotted policy
   (`planSteps.PageSize/Reconcile`), not the connector's current fields, so a stored plan executes
   as planned. Don't leave snapshotted plan fields decoded-but-unused.
7. **Hash-invariant precision.** State the invariant accurately: the logical hash depends on the
   content-addressed RecordSet (verbatim Raw bytes + the deterministic per-record accession), never
   on a cursor token, a total/version header, wall-clock, or Go map order. Don't overstate "only
   Raw bytes" if the accession identifier also feeds LogicalID (it does, and it's attested).
8. **Filter rendering correctness.** A multi-value `in`/`OR` must render valid upstream syntax
   (e.g. `(field:a OR field:b)`), not a single malformed term; single values stay bare. This is
   query-build logic (does NOT change the ordered-rule semantics hash).
