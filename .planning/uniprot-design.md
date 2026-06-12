# UniProt connector — design brief (Stage 1 generalization-prover)

This is the implementation contract for the **UniProt (UniProtKB) L2 connector**, the
SECOND reference connector after PDB. Its job is to **prove the PDB pattern generalizes**
to a source with a fundamentally different retrieval shape, so the remaining fan-out can
clone whichever archetype fits. It deliberately exercises THREE axes PDB does not:

| Axis | PDB | UniProt (this connector) |
|---|---|---|
| Authoritative total | JSON body `total_count` | **`X-Total-Results` response header** |
| Pagination | offset (`paginate.start`) | **opaque cursor in `Link: …; rel="next"` header** |
| SourceVersion | data-derived (max `initial_release_date`) | **`X-UniProt-Release` response header** (e.g. `2026_02`) |
| License | CC0 (no attribution) | **CC-BY-4.0 (attribution REQUIRED, still HostServe+materializable)** |

The single non-negotiable correctness rule is unchanged: **the logical-record hash and the
snapshot version must depend ONLY on `RawRecord.Raw` bytes** (the verbatim per-entry
`/uniprotkb/{accession}.json` body) — never on a cursor token, a `Link`/`X-Total-Results`/
`X-UniProt-Release` header, wall-clock, or Go map iteration order.

Clone `connectors/pdb/pdb.go` + its three test files structurally. Read those first.

## Verified live-API facts (probed 2026-06-11, release 2026_02)

- Search: `GET https://rest.uniprot.org/uniprotkb/search?query=<q>&sort=accession asc&fields=accession&format=json&size=<n>`
  - Response headers: `X-Total-Results: <int>` (authoritative total), `X-UniProt-Release: 2026_02`,
    `Link: <next-url-with-&cursor=…>; rel="next"` (ABSENT on the last page).
  - Body: `{"results":[{"primaryAccession":"P69905"}, …]}` (we request `fields=accession`, so each result is just the accession).
- Per-entry: `GET https://rest.uniprot.org/uniprotkb/{accession}.json`
  - Response headers include `X-UniProt-Release: 2026_02`.
  - Body top-level keys: `primaryAccession, uniProtkbId, entryType, organism, proteinDescription,
    sequence, entryAudit, genes, comments, features, keywords, references, …`.
  - `entryAudit = {firstPublicDate, lastAnnotationUpdateDate, lastSequenceUpdateDate, entryVersion, sequenceVersion}` — all data-derived, stable within a release.
  - `sequence = {value, length, molWeight, crc64, md5}`.
- `429` carries `Retry-After`; honor it (OutcomeThrottled + capped backoff), do NOT trip the breaker.

## Declarative spec — `connectors/uniprot.yaml`

```yaml
id: uniprot
domain: proteins
maturity: L2
endpoints:
  rest: https://rest.uniprot.org
auth: none
upstream_limit:
  rps: 10
  burst: 20
  on_429: backoff
identifiers:
  - uniprot          # primaryAccession, e.g. P69905
license:
  # UniProt is CC BY 4.0 (since 2022). copyleft:false + redistribute:true => HostServe =>
  # materializable. CC-BY REQUIRES a non-empty attribution string (spec.Validate enforces
  # requiresAttribution). This is the attribution axis PDB (CC0) never exercised.
  spdx: CC-BY-4.0
  redistribute: true
  snapshot: true
  copyleft: false
  attribution: "Data from UniProt (https://www.uniprot.org), licensed CC BY 4.0."
pagination:
  style: cursor
  reconcile_count: true
  page_size: 500          # UniProt search size cap is 500
outputs:
  - json
  - fasta
manifest:
  source_version_field: release   # the X-UniProt-Release header value
  hash: sha256
plugin: connectors/uniprot/uniprot.go
```

Must pass `connectors.Spec.Validate()`. Confirm `cursor` is an accepted
`contract.ParsePaginationStyle` value (it is per the Spec doc set page/offset/cursor/token/none).

## Plugin — `connectors/uniprot/uniprot.go`

Same skeleton as PDB: an injected `httpDoer` seam; `New(spec, doer)`; a private
JSON-serialized `planSteps` carried opaquely in `contract.Plan.Steps`; rate limiting stays
in the Governor (`AcquireWithOutcome` on EVERY upstream call); compile-time
`var _ contract.Connector = (*Connector)(nil)`.

### Retrieval model — Option A (mirror PDB): search-to-list, then per-entry fetch
1. **Plan**
   - `search`: translate normalized filters → a UniProt query string via an ORDERED rule
     table (the FilterSemantics source of truth), FORCE `sort=accession asc`, `fields=accession`,
     `format=json`, `size=pageSize`. Store the fully-formed first-page search URL (or its
     query params) in `planSteps`. Forcing the sort is the determinism keystone for walk order.
   - `get`/`resolve`: store the explicit accession list (authoritative total = len).
2. **Retrieve (search)**: GET the first search URL under a Governor permit. Read
   `X-Total-Results` (authoritative total) and `X-UniProt-Release` from headers; append
   `results[].primaryAccession`; follow `Link rel="next"` (GET the exact next URL) until no
   `rel="next"`. Record first-page vs last-page `X-Total-Results` and release to detect a
   **mid-walk mutation**. The cursor token is transient — NEVER stored, NEVER hashed.
3. **Per-entry fetch (both paths)**: for each accession in sorted order, GET
   `/uniprotkb/{accession}.json` under a Governor permit. `RawRecord.Raw` = the **verbatim body
   bytes**. `404` → skip the id (downgrades to BestEffort, never a false Complete). Capture
   `X-UniProt-Release` from entry responses.
4. **SourceVersion** = the release string (`X-UniProt-Release`). Stamp on `RecordSet.SourceVersion`.
   The resolver bakes this into the content-addressed snapshot payload (`json.Marshal(rs)`), so
   Verify re-derives it from the stored bytes — it is ATTESTED, not merely recorded. If the
   release (or `X-Total-Results`) changed across the walk, downgrade to BestEffort with a reason.
5. **Completeness (complete-or-fail)**: `NewComplete(fetched, total)` ONLY when
   `reconcile_count && startTotal==endTotal && release stable && fetched==total`. Otherwise
   `NewBestEffort(fetched, reason)`. `NewComplete` PANICS on count!=authoritative — the guard is load-bearing.

### Normalize — pure function of `RawRecord.Raw`
Decode each Raw with `json.NewDecoder(...).UseNumber()` into a TYPED struct over STABLE paths
only (NOT a blind map — server byte-churn outside these paths must not move the hash). Project,
sort every emitted slice by a Raw-derived key, and emit one NormalizedRecord per raw record
(1:1, **record-count-preserving** — `checkedNormalize` enforces this; a drop here is a hard
resolver error). Suggested stable projection:
`primaryAccession, uniprotkb_id (uniProtkbId), entry_type, organism_scientific_name,
organism_taxon_id, recommended_protein_name (proteinDescription.recommendedName.fullName.value),
gene_names (sorted), sequence_length, sequence_mol_weight, sequence_crc64, sequence_md5,
first_public_date, last_sequence_update_date, sequence_version, entry_version`.
`LogicalID = "uniprot:" + accession`; `SourceNative = rr.Raw`; `Units{"sequence_mol_weight":"Da"}`.
Numerics via `json.Number` so the int/float distinction survives into canon. A non-finite or
malformed numeric must reach canon so it is refused LOUDLY (mirror PDB's resolution helper).

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))` (never a Go map). `Version:"1.0.0"`,
`BenchmarkVerified:false` (until live BioRetrievalBench, founder-gated). Suggested rules
(ordered, frozen): `organism_taxon_id (in → organism_id:{v})`, `reviewed (eq → reviewed:{true|false})`,
`gene (eq → gene:{v})`, `protein_name (contains → protein_name:{v})`. An unknown field or
disallowed operator is a HARD error (a caller's filter is never silently dropped).

## Tests — clone PDB's three files (header-aware)
PDB's `fakeDoer` already supports response headers; PDB's `e2eDoer` does NOT — **the UniProt e2e
doer MUST set response headers** (`X-Total-Results`, `X-UniProt-Release`, `Link`) since the total,
version, and cursor all live in headers. Build a header-aware fake in BOTH test files.

1. `uniprot_test.go` (in-package): Plan forces `sort=accession asc`+`fields=accession`; query
   building from filters (+ unknown-field/bad-operator hard errors); Normalize stable projection
   + slice sorting + json.Number; release/total capture from headers; cursor follow over a
   multi-page sequence; 204/404/429(Retry-After)/500 handling; semantics hash stability;
   coerceValue; mid-walk release/total mutation → BestEffort.
2. `e2e_test.go` (external `uniprot_test`): clone PDB's e2e harness (memBackend.poison,
   newMemStore, testGovernor, resolver wiring) and assert, over the REAL connector + a fake doer:
   - **Keystone**: fresh Complete search → materialized snapshot, `Reproducible`, `ServedSnapshot`,
     pinned concrete `SnapshotVersion`, `Verify` passes.
   - **Determinism**: Resolve twice → identical `LogicalRecordHash` AND `SnapshotVersion`; pinned
     read does NOT re-hit upstream; golden `testdata/expected_hash.txt` (UNIPROT_UPDATE_GOLDEN=1).
   - **Cursor walk**: a 2-page search (page1 has `Link rel=next`, page2 does not) collects all records.
   - **Tamper**: `be.poison()` → `Verify` returns `snapshot.ErrCorrupt`; pinned Resolve also refuses.
   - **BestEffort**: `X-Total-Results: 3` but one accession 404s → `BestEffort`, NOT materialized,
     `ServedLive`, `Verify` → `ErrNotReproducible`.
   - **GetByID**: `get` of present accessions → Complete + reproducible + Verify passes.
   - **Attribution**: assert the materialized manifest's `Sources[0].License.Attribution` is the
     CC-BY string and `Verify` re-derives it (license drift would be `ErrLicenseDrift`).
3. `testdata/`: REAL captured `/uniprotkb/{accession}.json` bodies for 2-3 SMALL entries
   (e.g. `A0A0C5B5G6` [16 aa] and `P69905` [142 aa]) via curl; SYNTHETIC search-page bodies
   listing exactly those accessions with the header set on the fake; `expected_hash.txt`.

## Self-verify before returning
`go build ./...` clean; `go test ./connectors/uniprot/... -race -count=1` green;
`go vet ./connectors/uniprot/...` clean; `gofmt` clean. Do NOT edit any frozen package
(engine/contract, engine/resolver, engine/snapshot, idl, connectors/spec.go) — only ADD
`connectors/uniprot.yaml` and `connectors/uniprot/*`.

## Determinism non-negotiables (confirm each explicitly in the return)
1. Hash + snapshot version depend ONLY on `RawRecord.Raw` (verbatim entry bodies).
2. Forced `sort=accession asc` → reproducible walk order.
3. Cursor token / `Link` / `X-Total-Results` NEVER enter a RawRecord or the hash.
4. SourceVersion = `X-UniProt-Release`, stamped on the RecordSet (baked into the snapshot → attested by Verify).
5. Normalize is record-count-preserving (1:1).
6. Complete-or-fail: reconcile vs `X-Total-Results`; downgrade on 404/total-mutation/release-drift.
7. Governor exercised on every upstream call; rate limiting stays in the Governor, not the transport.
8. No wall-clock, no Go map order, anywhere on the hash path.
