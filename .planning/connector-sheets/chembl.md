# ChEMBL connector — build sheet (drugs/bioactivity; COPYLEFT, non-materializable)

ChEMBL is the FIRST **CopyleftIsolated** connector. Its job is to prove the engine's
license fence: CC-BY-SA-3.0 is share-alike, so `redistribute MUST be false`, posture is
`CopyleftIsolated`, and `resolver.materializable()` (requires `Posture == HostServe`)
**refuses to snapshot it** — every result is served LIVE, `Reproducible:false`,
`ServedLive`. The determinism discipline (forced sort, count reconcile, Raw-only hash,
attestation via the content-addressed RecordSet) is still implemented in full; what
changes is only that the snapshot is never written. Archetype = **offset-json (PDB-like)**
on a Django Tastypie REST API. Clone `connectors/pdb/pdb.go` structurally (offset pagination,
per-entry fetch, typed Normalize).

## Verified live-API facts (probed 2026-06-11, ChEMBL_37, release 2026-05-01)

- **Base**: `https://www.ebi.ac.uk/chembl/api/data` (HTTPS; `auth: none`). Use `.json` suffix.
- **List/search**: `GET /molecule.json?limit=<n>&offset=<k>&order_by=molecule_chembl_id&only=molecule_chembl_id[&<filters>]`
  - Body: `{"page_meta":{"limit","offset","total_count","next","previous"}, "molecules":[…]}`.
  - **Authoritative total** = `page_meta.total_count` (body field; verified stable across a
    deep walk, e.g. `2921148` at offset 0 and at offset 1,000,000; filtered `max_phase=4` → `4225`).
  - **Pagination** = offset+limit. `page_meta.next` is a convenience URL that **echoes the
    request params** (offset/limit/order_by) — it is a request-echo, NOT an opaque cursor;
    drive the walk from `offset += limit` and reconcile against `total_count`, never hash `next`.
  - **Page size cap**: requesting `limit=1001` is silently clamped to `limit=1000` (meta echoes
    `"limit":1000`). Hard cap = **1000**.
  - **Forced order**: `order_by=molecule_chembl_id` gives deterministic ascending walk
    (`CHEMBL1, CHEMBL10, CHEMBL100…`); `-molecule_chembl_id` descends. Default order is
    insertion/unspecified — forcing `order_by` is the walk-order keystone (the PDB `sort_by` analogue).
- **Per-entry**: `GET /molecule/{chembl_id}.json` → one molecule object. `RawRecord.Raw` =
  verbatim body. Confirmed **byte-identical** on refetch (no embedded clock/retrieval-time in body).
  Missing id → **HTTP 404** (skip → downgrade, never false Complete). Sizes: CHEMBL1 ≈ 5.5 KB, CHEMBL25 ≈ 11.5 KB.
  - Top keys: `molecule_chembl_id, pref_name, max_phase, molecule_type, structure_type,
    molecule_structures{canonical_smiles,standard_inchi,standard_inchi_key,molfile},
    molecule_properties{full_mwt,mw_freebase,alogp,psa,hba,hbd,rtb,qed_weighted,num_ro5_violations,…},
    molecule_hierarchy, first_approval, withdrawn_flag, …`. Molecule body has **no per-record
    timestamp** → SourceVersion cannot be data-derived from a molecule; it comes from `/status`.
- **Version endpoint**: `GET /status.json` → `{"chembl_db_version":"ChEMBL_37",
  "chembl_release_date":"2026-05-01","status":"UP", …counts}`. Version string is stable within a
  release. (Counts in `/status` are aggregate stats; do NOT use them as the per-query total — use `page_meta.total_count`.)
- **Filtering**: Django/Tastypie field lookups, e.g. `max_phase=4`, `molecule_type=Small molecule`,
  `pref_name__iexact=ASPIRIN` (→ total 1, CHEMBL25), `molecule_properties__full_mwt__lte=200`
  (→ 42500). Every filtered list still returns a reconcilable `page_meta.total_count`.
- **License**: ChEMBL home states "Provided under a Creative Commons **Attribution-ShareAlike 3.0
  Unported**" → `creativecommons.org/licenses/by-sa/3.0/` → **SPDX `CC-BY-SA-3.0`**, copyleft (share-alike)
  AND attribution-bearing. Confidence **high** (read directly off the live site).
- **Response headers** (informational; NEVER on hash path): `x-chembl-retrieval-time` (per-request
  float, VOLATILE), `x-chembl-in-cache` (bool, volatile), `date`, `cache-control`. No total/version
  in headers — both live in the body. (No `429` observed under light probing; honor it if it appears.)

## Declarative spec — `connectors/chembl.yaml` (passes `Spec.Validate`)

```yaml
id: chembl
domain: drugs
maturity: L2
endpoints:
  rest: https://www.ebi.ac.uk/chembl/api/data
auth: none
upstream_limit:
  rps: 5            # EBI shared infra; stay polite
  burst: 10
  on_429: backoff
identifiers:
  - chembl          # molecule_chembl_id, e.g. CHEMBL25
license:
  # CC-BY-SA-3.0 is share-alike => copyleft:true. Spec.Validate REJECTS copyleft+redistribute,
  # so redistribute MUST be false. Posture() then returns CopyleftIsolated, and
  # resolver.materializable() (needs HostServe) refuses to snapshot it: served LIVE, Reproducible:false.
  # CC-BY* still requires a non-empty attribution string (requiresAttribution enforces it).
  spdx: CC-BY-SA-3.0
  redistribute: false
  snapshot: false
  copyleft: true
  attribution: "Data from ChEMBL (https://www.ebi.ac.uk/chembl), EMBL-EBI, licensed CC BY-SA 3.0."
pagination:
  style: offset
  reconcile_count: true
  page_size: 1000          # hard cap; >1000 is silently clamped
outputs:
  - json
manifest:
  source_version_field: chembl_db_version   # from /status.json
  hash: sha256
plugin: connectors/chembl/chembl.go
```

`Spec.Validate()` notes: `offset` is an accepted `ParsePaginationStyle` token; `copyleft:true` +
`redistribute:false` passes the copyleft fence; `CC-BY-SA-3.0` triggers `requiresAttribution` so the
non-empty attribution above is mandatory; `manifest.hash:sha256`, non-empty `source_version_field`,
https endpoint, `burst>=rps` all satisfied.

## Retrieval model (Plan / Retrieve / Normalize)

1. **Plan** — clone PDB. `get`/`resolve`: store explicit id list (total = len). `search`: translate
   normalized filters → an ORDERED rule table → Tastypie query params, FORCE `order_by=molecule_chembl_id`,
   `only=molecule_chembl_id`, `limit=pageSize`; store first-page URL/params in `planSteps`. Forcing
   `order_by` is the determinism keystone. `Pagination.Style = PaginateOffset`.
2. **Retrieve (search)** — GET list under a Governor permit; read `page_meta.total_count`
   (authoritative); collect `molecules[].molecule_chembl_id`; advance `offset += pageSize` until
   `collected >= total_count` or an empty page. Record start vs end `total_count` to detect mid-walk
   mutation. `page_meta.next` is request-echo — never stored, never hashed.
3. **SourceVersion** — GET `/status.json` ONCE under a permit; `SourceVersion = chembl_db_version`
   (`"ChEMBL_37"`). Stamp on `RecordSet.SourceVersion`. Because the resolver content-addresses the
   whole RecordSet, this is attested by Verify even though it is header-of-the-DB, not in each Raw
   (same pattern as UniProt's `X-UniProt-Release`). NOTE: for CopyleftIsolated the snapshot is NOT
   written, so attestation is latent — it activates if/when the isolated-namespace fence ships.
4. **Per-entry fetch** — for each id in sorted order, GET `/molecule/{id}.json`; `RawRecord.Raw` =
   verbatim body bytes; `404` → skip (downgrade). Governor permit on EVERY call.
5. **Completeness** — `NewComplete(fetched,total)` ONLY when `reconcile && startTotal==endTotal &&
   fetched==total`; else `NewBestEffort(fetched, reason)`. The resolver still refuses to materialize
   (posture), so even a Complete result is served live with `Reproducible:false` — that is correct and intended.

### Normalize — pure function of `RawRecord.Raw`
Decode each Raw with `json.NewDecoder(...).UseNumber()` into a TYPED struct over STABLE paths only.
**DROP `molecule_structures.molfile`** (a multi-line 2D-coordinate blob, large and churn-prone) from
the projection — keep `canonical_smiles`, `standard_inchi`, `standard_inchi_key`. Suggested stable
projection: `molecule_chembl_id, pref_name, molecule_type, structure_type, max_phase, first_approval,
withdrawn_flag, canonical_smiles, standard_inchi_key, full_mwt, alogp, psa, hba, hbd, rtb,
qed_weighted, num_ro5_violations`. Sort every emitted slice (e.g. synonyms, atc_classifications) by a
Raw-derived key. Numerics via `json.Number`; a non-finite/malformed numeric must reach canon to be
refused LOUDLY (mirror PDB's `resolutionsToAnySlice`). `LogicalID = "chembl:" + id`;
`SourceNative = rr.Raw`; `Units{"full_mwt":"Da","mw_freebase":"Da","psa":"angstrom^2"}`. 1:1,
record-count-preserving (`checkedNormalize` enforces).

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))`; `Version:"1.0.0"`, `BenchmarkVerified:false`. Suggested
frozen rules: `max_phase (eq → max_phase)`, `molecule_type (eq → molecule_type)`,
`pref_name (eq → pref_name__iexact)`, `molecular_weight (lte → molecule_properties__full_mwt__lte,
type number)`. Unknown field / disallowed operator = HARD error (never silently dropped).

## Determinism non-negotiables (specialized to ChEMBL)
1. Hash + (latent) snapshot version depend ONLY on `RawRecord.Raw` (verbatim `/molecule/{id}.json` bodies).
2. Forced `order_by=molecule_chembl_id` → reproducible offset walk order.
3. `page_meta.next`, `x-chembl-retrieval-time`, `x-chembl-in-cache`, `date` NEVER enter a RawRecord or the hash.
4. `SourceVersion = chembl_db_version` from `/status.json`, stamped on the RecordSet (attested via content-addressing).
5. Authoritative total = `page_meta.total_count` (body); reconcile; downgrade on 404 / mid-walk total mutation.
6. Normalize record-count-preserving (1:1); `molfile` dropped to avoid coordinate-blob churn moving the hash.
7. Governor exercised on every upstream call (list pages, status, per-entry); rate limiting stays in the Governor.
8. No wall-clock, no Go map order on the hash path.
9. **License fence**: `copyleft:true`/`redistribute:false` → `CopyleftIsolated` → `materializable()` false →
   resolver serves LIVE, `Reproducible:false`, `ServedLive`; snapshot is never written.

## Fixture plan (clone PDB's 3 files)
- `testdata/`: REAL captured `/molecule/{id}.json` bodies for 2–3 SMALL entries — **CHEMBL1** (~5.5 KB),
  **CHEMBL25** (aspirin, ~11.5 KB); SYNTHETIC `/molecule.json` list-page bodies carrying
  `page_meta.total_count` + those ids in sorted order; a captured `/status.json`; `expected_hash.txt`.
- `chembl_test.go` (in-package): Plan forces `order_by`+`only`; filter→param building (+ unknown-field/
  bad-operator hard errors); Normalize stable projection + molfile-drop + slice sort + json.Number;
  total_count capture from body; offset walk over multi-page sequence; 404/429/500 handling; semantics
  hash stability; mid-walk total mutation → BestEffort.
- `e2e_test.go` (external): clone PDB e2e harness. **Keystone for this connector is the NEGATIVE of
  PDB's**: a fresh Complete search/get is served LIVE — assert `Reproducible:false`, `ServedLive`, NO
  snapshot materialized (posture refusal), and that the manifest carries `Posture:CopyleftIsolated` +
  the CC-BY-SA attribution string. Also: determinism (Resolve twice → identical `LogicalRecordHash`),
  BestEffort on a 404, GetByID path.

## Confidence
- License `CC-BY-SA-3.0` / copyleft / attribution: **high** (live site text + by-sa/3.0 URL).
- Pagination/total/order/page-size-cap/404/byte-stability: **high** (directly probed).
- Engine refuses materialization for CopyleftIsolated: **high** (`resolver.materializable()` requires HostServe).
- SourceVersion from `/status.chembl_db_version`: **high** (molecule body carries no record timestamp; status is the only release watermark).
- `429`/Retry-After exact behavior: **low** (not observed under light probing) — implement defensively per PDB.
