# PubChem connector — build sheet (L2)

PubChem PUG-REST `compound`/CID connector. Archetype: **offset-into-sorted-ID-list, per-entry JSON
fetch** — closest to PDB (search→ID-list→per-entry fetch), NOT a header-cursor source like UniProt.
The decisive twists vs PDB: (1) the authoritative total comes from a **`Size` field in a `listkey`
search response** (a body field, like PDB's `total_count`, not a header); (2) **PubChem returns CIDs
in relevance order, not sorted** — we MUST force a numeric-ascending sort client-side (there is no
server-side `sort_by`); (3) **there is no per-record version and no release endpoint** — SourceVersion
must be a stable digest derived from the Raw bodies themselves (data-derived watermark, like PDB).

Clone `connectors/pdb/pdb.go` + its three test files structurally. Read those first.

## Verified live-API facts (probed 2026-06-11; base `https://pubchem.ncbi.nlm.nih.gov/rest/pug`)

- **Search → ID list + authoritative total (one call):**
  `GET /compound/fastformula/{formula}/cids/JSON?list_return=listkey` →
  `{"IdentifierList":{"ListKey":"7953…","Size":1244,"EntrezWebEnv":"MCID_…","EntrezQueryKey":1,"EntrezURL":"…"}}`.
  **`Size` is the authoritative total** (confirmed: `Size`=1244 == `…/cids/TXT` line count=1244).
  `ListKey`, `EntrezWebEnv`, `EntrezURL`, `EntrezQueryKey` are **per-request volatile** — request-echo
  hazards; NEVER hashed, NEVER an output.
- **Other search verbs** (same shape): `/compound/name/{name}/cids/JSON`, `/compound/smiles/{smi}/cids/JSON`,
  `/compound/inchikey/{key}/cids/JSON`, `/compound/xref/.../cids/JSON`,
  `/compound/fastsubstructure|fastsimilarity_2d/.../cids/JSON`. A direct `…/cids/JSON` (no `list_return`)
  returns the full `IdentifierList.CID` array inline; for large sets use `list_return=listkey`.
- **Listkey pagination:** `GET /compound/listkey/{ListKey}/cids/JSON?listkey_start={n}&listkey_count={k}`
  → `{"IdentifierList":{"CID":[…]}}`. Verified start=0/count=5 and start=5/count=5 return disjoint,
  contiguous slices. **Pagination is offset-style (`listkey_start`/`listkey_count`), not opaque cursor.**
  ⚠ ListKeys are Entrez-history-backed and **expire** (~minutes–hours); treat as transient.
- **Order is relevance, NOT sorted** (verified `name/aspirin` and `fastformula` return e.g.
  `[2244,689043,20392,979,66643,…]`). Stable across back-to-back calls, but relevance order can drift
  as the index changes ⇒ **we force `sort.Slice(cids ascending)` ourselves** — the determinism keystone.
- **Per-compound record (the RawRecord):** `GET /compound/cid/{cid}/record/JSON` →
  `{"PC_Compounds":[{"id":{"id":{"cid":2244}},"atoms":…,"bonds":…,"coords":…,"charge":…,"props":[…22…],"count":{…}}]}`.
  **Byte-stable across calls** (md5 identical on repeat). Multi-CID batch
  `/compound/cid/1983,2244,2519/record/JSON` **preserves request order exactly** ⇒ a sorted-CID batch
  fetch is deterministic. No date/version/release field anywhere in the record.
- **Property table (alt Raw / Normalize source):**
  `GET /compound/cid/{cid}/property/{Title,MolecularFormula,MolecularWeight,InChI,InChIKey,SMILES,ConnectivitySMILES,IUPACName,XLogP,TPSA,Charge,HBondDonorCount,HBondAcceptorCount}/JSON`
  → `{"PropertyTable":{"Properties":[{ "CID":2244, … }]}}`. Byte-stable; zero request-echo fields; batch
  preserves order. **Type caveat: `MolecularWeight` is a STRING `"180.16"`, `XLogP`/`TPSA` are floats,
  `Charge`/`CID` ints** — preserve verbatim via `json.Number`/string, never reparse-and-reformat.
- **Errors:** missing name → `HTTP 404` + `{"Fault":{"Code":"PUGREST.NotFound",…}}` (TXT/JSON).
  404 on a CID record ⇒ skip the id (downgrade, never false-Complete).
- **Throttling:** EVERY response carries `x-throttling-control: Request Count status: Green (n%), Request
  Time status: …, Service status: …`. This is **advisory** (no Retry-After observed). Overload returns
  **HTTP 503** (not 429). Documented limits: **≤5 req/s, ≤400 req/min, ≤300 s request-time/min** per user.
  Treat 503 as OutcomeThrottled + capped backoff (there is no Retry-After to honor); do NOT trip the breaker.
  CONFIDENCE medium on the exact numeric limits — docs are JS-rendered and could not be scraped live;
  the per-response header and 503 mechanism ARE confirmed.

## Declarative spec — `connectors/pubchem.yaml`

```yaml
id: pubchem
domain: compounds
maturity: L2
endpoints:
  rest: https://pubchem.ncbi.nlm.nih.gov/rest/pug
auth: none
upstream_limit:
  rps: 5            # PubChem hard cap is 5 req/s per user
  burst: 5          # Burst must be >= rps (Validate); keep == rps, PubChem is strict
  on_429: backoff   # mechanism is 503, not 429; we map 503 -> throttled backoff in the plugin
identifiers:
  - pubchem_cid     # PC_Compounds[0].id.id.cid, e.g. 2244
license:
  # PubChem records are produced by/for the US Government => PUBLIC DOMAIN (NCBI policy).
  # No copyleft, no legally-required attribution (NLM acknowledgment is "requested", not mandated).
  # => copyleft:false + redistribute:true => HostServe => materializable. SPDX has no clean
  # "US-Gov public-domain" id; CC0-1.0 is the engine-correct public-domain mapping (no attribution
  # obligation, so spec.Validate's requiresAttribution does NOT fire — matches PDB's CC0).
  spdx: CC0-1.0
  redistribute: true
  snapshot: true
  copyleft: false
pagination:
  style: offset           # listkey_start / listkey_count
  reconcile_count: true   # IdentifierList.Size is the authoritative total
  page_size: 10000        # PUG-REST handles large listkey slices; clamp generously
outputs:
  - json
manifest:
  source_version_field: data_digest   # see SourceVersion below (data-derived; no upstream release field)
  hash: sha256
plugin: connectors/pubchem/pubchem.go
```

Passes `Spec.Validate()`: `offset` ∈ ParsePaginationStyle; CC0-1.0 not attribution-bearing so no
attribution string required; copyleft:false ⇒ no copyleft+redistribute rejection; burst≥rps; https; sha256.
**Open call for the founder:** SPDX `CC0-1.0` is the pragmatic public-domain mapping (matches PDB).
If the engine later wants the NLM courtesy-acknowledgment embedded, add an `attribution:` string —
but note CC0 does NOT trigger `requiresAttribution`, so it would be optional metadata only.

## Retrieval model (Plan / Retrieve / Normalize)

1. **Plan** — `get`/`resolve`: CID list is authoritative (total = len). `search`: translate normalized
   filters → ONE PUG-REST search verb via an ORDERED rule table (FilterSemantics source of truth), e.g.
   `name eq → /name/{v}`, `molecular_formula eq → /fastformula/{v}`, `smiles eq → /smiles/{v}`,
   `inchikey eq → /inchikey/{v}`. Store the search URL (with `list_return=listkey`) in JSON `planSteps`
   (PDB-style opaque steps). Forcing the post-fetch numeric sort is recorded as policy, not a server param.
2. **Retrieve (search)** — GET the listkey search URL under a Governor permit. Read `IdentifierList.Size`
   = authoritative total and `ListKey`. Page the CIDs via
   `/compound/listkey/{ListKey}/cids/JSON?listkey_start=…&listkey_count=pageSize` until collected==Size or
   an empty page. **Then `sort.Slice` the full CID list ascending** (numeric) — the reproducible walk
   order. (Small result sets MAY skip listkey and read `IdentifierList.CID` inline, then sort.)
   ListKey/EntrezWebEnv are transient — never stored in a RawRecord, never hashed.
3. **Per-entry fetch** — for each CID in sorted order, GET `/compound/cid/{cid}/record/JSON`.
   `RawRecord.Raw` = the **verbatim single-compound body bytes** (wrap so Raw is one `PC_Compounds[i]`
   object, or the whole one-element envelope — pick one and FREEZE it; batch fetch is allowed since order
   is preserved, but Raw must be sliced to exactly one compound so the per-record hash is 1:1). 404 → skip
   (downgrade). Governor permit on EVERY call.
4. **SourceVersion (data-derived; no upstream release):** PubChem exposes no release/version field. Derive
   a deterministic watermark = `"sha256:" + canon.HashBytes(concat of sorted CIDs + each Raw digest)` — a
   pure function of the verbatim Raw set, order-stable. It is ATTESTED because the resolver
   content-addresses the whole RecordSet; Verify re-derives it from the stored bytes. (Alternative if a
   human-readable date is wanted: none is available per-record — do NOT invent one from wall-clock.)
   CONFIDENCE medium — this is the one axis with no clean upstream signal; flag for founder review.
5. **Completeness (complete-or-fail):** `NewComplete(fetched, Size)` ONLY when
   `reconcile_count && startSize==endSize && fetched==Size`. Else `NewBestEffort`. Re-read `Size` on the
   first and a final listkey page to detect mid-walk index mutation (PDB's start/end-count discipline).

### Normalize — pure function of `RawRecord.Raw`
Decode each Raw with `json.NewDecoder(...).UseNumber()` into a TYPED struct over STABLE paths only.
From `record/JSON`: `cid (id.id.cid)`, `charge`, `count.{heavy_atom,covalent_unit,atom_chiral,…}`, and a
projected `props[]` table keyed by `urn.label`/`urn.name` (e.g. Molecular Formula, Molecular Weight,
IUPAC Name, InChI, InChIKey, SMILES, XLogP3, TPSA, Topological Polar Surface Area). **Sort props by a
Raw-derived key** before emit. Numerics via `json.Number`; the STRING `MolecularWeight`/`molWeight` stays
a string verbatim. `LogicalID = "pubchem:" + cid`; `SourceNative = rr.Raw`;
`Units{"molecular_weight":"g/mol","tpsa":"Å²"}`. 1:1 record-count-preserving (`checkedNormalize` enforces).
**Exclude `coords` and `atoms.aid`/`bonds` from the projection** — they are large and structural; keep them
in the verbatim Raw (which is what's hashed) but DON'T re-emit them as normalized fields (byte-stable per
md5, so safe in Raw, but not useful normalized). Property-table JSON is the simpler Normalize source if the
full record is judged too heavy — but then `record/JSON` is still the Raw of record (one fetch shape).

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))`. `Version:"1.0.0"`, `BenchmarkVerified:false`. Suggested
frozen-ordered rules: `name (eq → /name/{v})`, `molecular_formula (eq → /fastformula/{v})`,
`smiles (eq → /smiles/{v})`, `inchikey (eq → /inchikey/{v})`. Unknown field / wrong operator = HARD error.

## Determinism non-negotiables (specialized)
1. Hash + SourceVersion depend ONLY on `RawRecord.Raw` (verbatim `/compound/cid/{cid}/record/JSON` bodies).
2. **Forced numeric-ascending CID sort** post-listkey → reproducible walk order (server has no sort param;
   relevance order is the hazard).
3. `ListKey`, `EntrezWebEnv`, `EntrezQueryKey`, `EntrezURL`, `Size`, `x-throttling-control`, `Date`,
   `ncbi-phid`/`ncbi-sid`/`set-cookie` NEVER enter a RawRecord or the hash (all volatile/request-echo).
4. SourceVersion = data-derived digest of the sorted Raw set (no upstream release) — baked into the
   snapshot ⇒ attested by Verify.
5. Normalize is 1:1 record-count-preserving; drops only in Retrieve (404), reconciled vs `Size`.
6. Complete-or-fail: reconcile fetched vs `IdentifierList.Size`; downgrade on 404 / Size-mutation.
7. Governor permit on EVERY upstream call; map **503 → OutcomeThrottled + capped backoff** (no Retry-After).
8. No wall-clock, no Go map order on the hash path. `MolecularWeight` string preserved verbatim (don't
   reparse a string number into a float — that would be a silent normalization that moves bytes).

## Fixture plan
- `testdata/`: REAL captured `/compound/cid/{cid}/record/JSON` for 2–3 SMALL CIDs (e.g. **2244** aspirin,
  **962** water, **2519** caffeine) via curl. SYNTHETIC listkey search-page bodies listing exactly those
  CIDs (with `Size` set on the body), plus a `listkey` envelope body. `expected_hash.txt`
  (`PUBCHEM_UPDATE_GOLDEN=1`).
- Tests (clone PDB's three files; **fake doer must serve JSON BODIES with `Size`/`ListKey` in-body** — PDB's
  body-only fake suffices here since total+pagination live in the BODY, not headers, unlike UniProt):
  Plan forces sort policy + maps filters→verb (unknown-field/bad-op hard errors); Retrieve reads `Size`,
  pages listkey, sorts CIDs ascending, fetches records; Normalize stable projection + json.Number +
  string-MW preserved; SourceVersion digest stability across two Resolves (identical hash + version);
  503→throttled backoff (no Retry-After), 404→skip→BestEffort, Size-mutation→BestEffort; tamper
  (`be.poison()`)→`ErrCorrupt`; GetByID Complete + Verify; semantics-hash stability.

## Self-verify before returning
`go build ./...` clean; `go test ./connectors/pubchem/... -race -count=1` green; `go vet` + `gofmt` clean.
Only ADD `connectors/pubchem.yaml` + `connectors/pubchem/*`; do NOT edit any frozen package.
