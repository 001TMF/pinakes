# NCBI E-utilities connector — build sheet

NCBI E-utilities (`eutils.ncbi.nlm.nih.gov`) is the **shared two-step base** for many NCBI resources
(protein, nuccore, pubmed, gene, taxonomy, …). The connector is parameterized by `db`. The retrieval
shape is the classic Pinakes "search→list→per-entry fetch", but split across **two different CGI
endpoints**: `esearch.fcgi` (authoritative `<Count>` + sorted uid list) and `efetch.fcgi` (the
byte-stable per-record body that becomes `RawRecord.Raw`). This is the closest archetype to PDB of
the three reference sources — a clean per-entry fetch body — with **four** source-specific twists.

The ONE rule is unchanged: the logical-record hash + snapshot version depend ONLY on
`RawRecord.Raw` (the verbatim `efetch` body for one uid) — never on the esearch `<Count>`/idlist
body, never on `WebEnv`/`query_key` (per-request tokens), never on the `date`/`ncbi-sid`/`ncbi-phid`/
`x-ratelimit-*` headers, never on wall-clock.

| Axis | PDB | NCBI E-utilities (this connector) |
|---|---|---|
| Authoritative total | JSON body `total_count` | **esearch `<Count>` / `count`** (own endpoint; `retmax=0` = cheap count) |
| Pagination | offset (`paginate.start`) | **`retstart`/`retmax` offset** over the sorted idlist (optionally via `WebEnv`+`query_key` history) |
| SourceVersion | data-derived (max release date) | **`einfo` `dbbuild`** (per-db, e.g. `Build260609-1051m.1`) — a side-call body field baked into the snapshot |
| Missing record | clean HTTP **404** | **HTTP 200 with an empty `<GBSet>`** carrying `Error: Failed to understand id` — must detect by absence of `<GBSeq>`, not by status |

## Verified live-API facts (probed 2026-06-11, db=protein, dbbuild Build260609-1051m.1)

- **Count / search**: `GET …/esearch.fcgi?db=protein&term=<q>&retmode=json&retmax=<n>&retstart=<s>&sort=accession`
  → `esearchresult.count` (authoritative total, string int), `idlist` (numeric **GIs/uids**), `retmax`,
  `retstart`. `retmax=0` returns count with an empty idlist (cheap authoritative-total probe). XML form
  (`esearch.fcgi` default / `&usehistory=y`) gives `<Count>`, `<IdList><Id>`, and `<WebEnv>`/`<QueryKey>`.
- **DETERMINISTIC SORT (keystone)**: with **no** `sort` param the idlist is **non-deterministic** —
  two identical requests returned two completely different idlists (relevance/recency churn). With
  `sort=accession` two identical requests returned **byte-identical idlists** (verified twice on two
  terms). Forcing `sort=accession` is the walk-order determinism keystone, exactly like PDB's `rcsb_id asc`
  vs default `score`. (idlist still returns GIs; `sort=accession` orders the result set, not the uid type.)
- **Pagination**: `retstart`+`retmax` offset over the sorted idlist. Deep `retstart=15000` works
  (no low ceiling on esearch idlist paging). `retmax` accepts large values (asked 200000, got 200000
  ids back) — practical batch ~10000. Alternatively `usehistory=y` returns `webenv`+`querykey` and
  efetch pages via `WebEnv=…&query_key=…&retstart=…&retmax=…` (verified end-to-end). **History is an
  optimization, not required** — the explicit sorted GI list + per-uid efetch is the simpler, more
  hermetic path and is preferred (WebEnv is a volatile token that must never touch the hash).
- **Per-entry (the RawRecord)**: `GET …/efetch.fcgi?db=protein&id=<uid>&retmode=xml` → one
  `<GBSet><GBSeq>…</GBSeq></GBSet>` (GBSeq XML). **Byte-stable across repeated calls** (sha256
  identical on two pulls; FASTA `rettype=fasta&retmode=text` likewise identical). Stable data-derived
  fields: `GBSeq_primary-accession`, `GBSeq_accession-version`, `GBSeq_locus`, `GBSeq_length`,
  `GBSeq_moltype`, `GBSeq_definition`, `GBSeq_organism`, `GBSeq_taxonomy`, `GBSeq_create-date`,
  `GBSeq_update-date` (these dates are **record metadata, not wall-clock**). efetch **preserves request
  id order** (verified: reversed id order → reversed record order).
- **Missing/invalid id**: efetch returns **HTTP 200** with an empty `<GBSet>` containing
  `Error: Failed to understand id` and **no `<GBSeq>`**. Detect a missing record by **absence of a
  `<GBSeq>` element**, NOT by HTTP status (this is the big deviation from PDB's clean 404).
- **SourceVersion**: `GET …/einfo.fcgi?db=protein&retmode=json` → `einforesult.dbinfo.dbbuild`
  (e.g. `Build260609-1051m.1`) + `lastupdate` (`2026/06/10 11:20`) + `count`. `dbbuild` is **stable
  across calls** and **per-db** (pubmed gave `Build-2026.06.11.07.14`). Use `dbbuild` as SourceVersion.
- **Rate limit / 429**: response header `x-ratelimit-limit: 3` (3 rps **without** API key; **10** with
  `&api_key=`). Exceeding it returns **HTTP 429 with `Retry-After: 2`** (reproduced live by firing >3
  rps). Honor `Retry-After` via the Governor (`OutcomeThrottled` + capped backoff); do not trip the breaker.
- **esummary** (`esummary.fcgi?…&retmode=json`) exists with `createdate`/`updatedate`/`slen`/`taxid`/
  `accessionversion` — a lighter alternative to efetch, but efetch's GBSeq is the richer, byte-stable
  per-record unit and is the chosen RawRecord.

## License

NCBI/NLM-generated data is **U.S. Government public domain** ("Public domain information on the NLM
Web pages may be freely distributed and copied. However, it is requested that … NLM be given
appropriate acknowledgment." — NLM copyright policy). The acknowledgment is a **courtesy request, not
a license obligation**, and there is no share-alike clause → **not copyleft, redistributable**.

- SPDX: **`CC0-1.0`** (the SPDX-listed identifier for a public-domain dedication; "US-Gov public
  domain" has no dedicated SPDX tag, and `CC0-1.0` is the honest, validating fit). `CC0-1.0` uppercases
  to `CC0-1.0`, which does **not** start with `CC-BY`, so `requiresAttribution()` is **false** → no
  attribution string required (unlike UniProt's CC-BY-4.0). Optionally still set a courtesy
  `attribution` string; it is allowed but not required.
- `copyleft:false` + `redistribute:true` → `Spec.Posture() = HostServe` → **materializable** (L3-able).
- **Caveat (medium confidence, scope-limited):** E-utilities is an aggregator. NLM-curated content
  (RefSeq, Taxonomy, the service layer) is unambiguously public domain. A minority of **submitter
  records** in GenBank/PRF/PDB-mirror dbs can carry depositor-specific terms. For the connector's
  default scope (RefSeq/NLM-curated protein/nuccore/pubmed/taxonomy), `CC0-1.0`/HostServe is correct.
  If a future db scope leans on submitter-encumbered content, revisit posture per-db.

## Declarative spec — `connectors/ncbi-eutils.yaml` (passes `Spec.Validate()`)

```yaml
id: ncbi-eutils
domain: sequences
maturity: L2
endpoints:
  rest: https://eutils.ncbi.nlm.nih.gov
auth: none                 # api_key is optional (raises 3→10 rps); "none" is the default mode.
upstream_limit:
  rps: 3                   # 3/s without an API key (live x-ratelimit-limit:3); 10 with a key.
  burst: 3                 # burst must be >= rps; NCBI's window is hard at 3, so keep equal.
  on_429: backoff          # 429 carries Retry-After: 2 — honor it.
identifiers:
  - ncbi_gi                # numeric uid (GI) returned in esearch idlist
  - ncbi_accession         # GBSeq_accession-version (e.g. NP_001401678.1)
license:
  spdx: CC0-1.0            # US-Gov public domain; CC0-1.0 is the validating SPDX fit.
  redistribute: true       #   copyleft:false + redistribute:true => HostServe => materializable.
  snapshot: true           #   CC0 does NOT trip requiresAttribution() (only CC-BY*/ODbL do).
  copyleft: false
pagination:
  style: offset            # retstart/retmax over the sorted idlist
  reconcile_count: true    # authoritative total = esearch <Count>
  page_size: 200           # esearch idlist page; efetch hydrates per-uid (or small id batches)
outputs:
  - json
  - fasta
manifest:
  source_version_field: dbbuild   # einfo einforesult.dbinfo.dbbuild, per db
  hash: sha256
plugin: connectors/ncbi-eutils/ncbi_eutils.go
```

`offset` is a valid `contract.ParsePaginationStyle` value (page/offset/cursor/token/none). `burst:3`
== `rps:3` satisfies `burst >= rps`. `CC0-1.0` is non-empty SPDX, non-copyleft, attribution-free → all
`validateLicense` checks pass. **Confirm `domain: "sequences"`** matches the catalog's domain vocabulary
(PDB uses `structures`, UniProt `proteins`); pick the team's canonical bucket for NCBI sequence dbs.

## Retrieval model (Plan / Retrieve / Normalize)

**Plan** (no I/O). `planSteps` carries `{Db, Term, IDs, Sort:"accession", RetMode:"xml", PageSize,
Reconcile}` JSON-serialized into `contract.Plan.Steps`.
- `get`/`resolve`: `planSteps.IDs = q.IDs` (authoritative total = `len(IDs)`); no esearch needed.
- `search`: translate normalized filters → an Entrez `term` string via the ORDERED rule table (the
  FilterSemantics source of truth — e.g. `organism_taxon_id → {v}[orgn]` or `txid{v}[Organism:exp]`,
  `accession → {v}[ACCN]`, `gene → {v}[GENE]`, free-text → `{v}[All Fields]`), AND-joined. **FORCE
  `sort=accession`, `retmode=json`** for esearch. Forcing the sort is the determinism keystone.
  `Plan.Pagination.Style = contract.PaginateOffset`.

**Retrieve** (Governor `AcquireWithOutcome` on EVERY upstream call):
1. **SourceVersion**: one `einfo.fcgi?db=<db>&retmode=json` → `dbbuild`. Capture at start AND re-read
   at end; a `dbbuild` change mid-walk → BestEffort (db rebuilt under us).
2. **search path**: page `esearch.fcgi?db&term&sort=accession&retmode=json&retstart&retmax` over
   `retstart += len(page)` until collected ≥ `count` (or an empty page). Record first-page vs last-page
   `count` to detect mid-walk mutation. Collect `idlist` GIs **in returned (sorted) order**.
   `authoritativeTotal = count`. (WebEnv/history is an allowed internal optimization but its tokens are
   NEVER stored or hashed.) **get/resolve path**: `ids = q.IDs`; `startCount=endCount=authority=len(ids)`.
3. **per-entry fetch**: for each uid in sorted order, `GET efetch.fcgi?db&id=<uid>&retmode=xml`.
   `RawRecord.Raw = verbatim efetch body bytes`; `SourceAccession =` the uid (and capture
   `GBSeq_accession-version` during Normalize). **Missing-record detection:** a 200 body with **no
   `<GBSeq>`** (the `Error: Failed to understand id` empty `<GBSet>`) → skip the uid (fetched <
   authoritative → BestEffort), exactly like PDB's 404 branch but triggered by body inspection, not status.
4. **SourceVersion** stamped on `RecordSet.SourceVersion = dbbuild`; baked into the content-addressed
   snapshot (`json.Marshal(rs)`) so Verify re-derives it from stored bytes — ATTESTED, not merely recorded.
5. **Complete-or-fail**: `NewComplete(fetched, authority)` ONLY when `reconcile_count && startCount==
   endCount && dbbuild stable && fetched==authority`. Otherwise `NewBestEffort(fetched, reason)`.
   `NewComplete` PANICS on count!=authoritative — the guard is load-bearing.

**Normalize** — PURE function of `RawRecord.Raw` (the efetch GBSeq XML). Decode each Raw with
`encoding/xml` into a TYPED struct over STABLE GBSeq paths only (never a blind generic walk — XML
attribute/element churn outside these paths must not move the hash). Project:
`accession_version (GBSeq_accession-version), primary_accession (GBSeq_primary-accession),
gi (uid), locus (GBSeq_locus), definition (GBSeq_definition), moltype (GBSeq_moltype),
length (GBSeq_length), organism (GBSeq_organism), taxonomy (GBSeq_taxonomy, split+sorted? NO — keep
source order, it is a lineage), create_date (GBSeq_create-date), update_date (GBSeq_update-date),
sequence (GBSeq_sequence)`. Sort every emitted *set-valued* slice (e.g. `GBSeq_other-seqids`,
`GBSeq_keywords`) by a Raw-derived key; keep inherently-ordered lists (taxonomy lineage) verbatim.
`LogicalID = "ncbi:" + db + ":" + accession_version` (or `:" + gi`); `SourceNative = rr.Raw`.
`length` via integer parse; `Units{"length":"aa"}` for protein (or `"bp"` for nuccore — db-dependent).
Emit one NormalizedRecord per raw record (1:1, record-count-preserving — `checkedNormalize` enforces;
a drop here is a hard resolver error). NO clock, NO Go map order, NO XML attribute-order dependence.

**FilterSemantics** — ORDERED, hashed rule slice (never a Go map): `canon.HashBytes(json.Marshal(
orderedRules))`. Suggested frozen rules: `organism_taxon_id (in → txid{v}[Organism:exp])`,
`accession (eq → {v}[ACCN])`, `gene (eq → {v}[GENE])`, `protein_name (contains → {v}[Protein Name])`,
`free_text (contains → {v}[All Fields])`. Unknown field / disallowed operator → HARD error. `Version:
"1.0.0"`, `BenchmarkVerified:false` (until live BioRetrievalBench, founder-gated).

## Determinism non-negotiables (specialized to NCBI E-utilities)

1. **Hash + snapshot version depend ONLY on `RawRecord.Raw`** (the verbatim per-uid efetch GBSeq XML,
   proven byte-stable across repeated pulls). The esearch body, WebEnv/query_key, and all headers are off-path.
2. **Forced `sort=accession`** on esearch → reproducible idlist/walk order (default sort is
   non-deterministic relevance/recency — proven by two divergent identical-request idlists).
3. **`WebEnv` / `query_key` are per-request transient tokens** — NEVER stored in a RawRecord, NEVER
   hashed. If history is used internally for paging, it stays inside Retrieve only.
4. **SourceVersion = `einfo` `dbbuild`** (per-db), stamped on the RecordSet and baked into the
   snapshot → attested by Verify. Re-read at walk end; drift → BestEffort.
5. **Missing-record = empty `<GBSet>` (no `<GBSeq>`), NOT HTTP 404** — efetch returns 200 for a bad id.
   Detect by body inspection; a skipped uid downgrades to BestEffort (never a false Complete).
6. Normalize is 1:1 record-count-preserving; drops happen only in Retrieve, reconciled vs esearch `<Count>`.
7. **Complete-or-fail**: reconcile fetched vs esearch `<Count>`; downgrade on missing-id / count-mutation
   / dbbuild-drift.
8. **Volatile fields kept OFF the hash path**: `date`, `ncbi-sid`, `ncbi-phid`, `set-cookie`,
   `x-ratelimit-*` headers (per-request); esearch `webenv`/`querykey`; esearch `errorlist`/`warninglist`/
   `translationstack`/`querytranslation` (request-echo); the GBSeq XML attribute/whitespace layout
   outside typed paths. (`GBSeq_create-date`/`GBSeq_update-date` ARE data-derived record metadata — they
   stay, but they are NOT the clock.)
9. Governor `AcquireWithOutcome` on every upstream call (einfo, every esearch page, every efetch);
   429 `Retry-After: 2` → Governor backoff, not the transport.

## Determinism hazards (concrete)

- **Non-deterministic default sort** (PRIMARY): omitting `sort=accession` returns a different idlist
  each call → would make the pagination walk irreproducible. Mitigation: force `sort=accession`.
- **efetch 200-on-bad-id**: an invalid uid yields a 200 + empty `<GBSet>` + `Error: …` text → a status
  check alone would treat a missing record as present. Mitigation: require a `<GBSeq>` element.
- **WebEnv/query_key churn**: `MCID_…` tokens are new every esearch call (`MCID_6a2ac701…`,
  `MCID_6a2ac781…` across two calls) — request-scoped; never persist/hash them.
- **Headers**: `date` (wall clock), `ncbi-sid`/`ncbi-phid`/`set-cookie` (per-session), `x-ratelimit-*`
  (per-request) — all volatile request-echo; never on the hash path.
- **esearch request-echo body fields**: `errorlist`, `warninglist`, `translationset`,
  `translationstack`, `querytranslation` mirror the input query — naturally excluded because the
  RawRecord is the efetch body, not the esearch body. (If esummary is ever used instead, its `header`
  block + `term` echo must be projected away.)
- **XML attribute order**: GBSeq XML is element-structured and observed stable, but to be safe Normalize
  decodes into a TYPED struct over named paths (attribute/element reordering outside typed paths can't
  move the hash). No GraphQL here → GraphQL non-determinism N/A.
- **No body version field**: there is no per-record `release` in efetch; SourceVersion must come from
  the `einfo` side-call `dbbuild`. This is the UniProt `X-UniProt-Release` analog (a snapshot-baked
  version) but sourced from a body field of a *separate* endpoint, not a header on the data response.

## Fixture plan (`connectors/ncbi-eutils/testdata/`)

- REAL captured single-uid `efetch.fcgi?db=protein&id=<uid>&retmode=xml` GBSeq bodies for 2–3 SMALL
  records (e.g. gi `223126` [0510475A, 30 aa] and `223160` [0601246A, 110 aa]) — these are the
  byte-stable RawRecords; assert two captures hash identically.
- SYNTHETIC `esearch.fcgi…&retmode=json` page bodies listing exactly those GIs in `idlist`, with a
  known small `count`, so the authoritative total is fixed; include a SECOND page body to exercise
  `retstart`/`retmax` multi-page walk, and a variant with a DIFFERENT `count` to drive mid-walk
  count-mutation → BestEffort.
- Captured `einfo.fcgi?db=protein&retmode=json` → `dbbuild Build…` for SourceVersion; a SECOND fixture
  with a different `dbbuild` to drive mid-walk db-rebuild drift → BestEffort.
- A SYNTHETIC efetch "bad id" body: empty `<GBSet>` with `Error: Failed to understand id` and **no
  `<GBSeq>`** → exercises the missing-record→skip→BestEffort path (the efetch-200-on-404 hazard).
- A 429 fixture with `Retry-After: 2` header → exercises the Governor throttle/backoff path (clone
  PDB's readBody Retry-After parse). The fake doer must be header-aware for this one case.
- e2e (clone PDB's harness — memBackend.poison, newMemStore, testGovernor, resolver wiring):
  fresh Complete search → materialized snapshot, Reproducible, ServedSnapshot, pinned concrete
  `SnapshotVersion`, Verify passes; Resolve-twice → identical `LogicalRecordHash` AND `SnapshotVersion`,
  pinned read does NOT re-hit upstream, golden `testdata/expected_hash.txt` (env-gated regen, e.g.
  `NCBI_EUTILS_UPDATE_GOLDEN=1`); multi-page walk collects all records; tamper (`be.poison()`) →
  `snapshot.ErrCorrupt`; one uid → empty-GBSet → BestEffort, NOT materialized, ServedLive, Verify →
  `ErrNotReproducible`; GetByID of present uids → Complete + reproducible + Verify passes;
  dbbuild-drift → BestEffort.

## Open uncertainties (confidence)

- **License SPDX `CC0-1.0`: medium-high.** US-Gov public domain has no formal SPDX tag; `CC0-1.0` is
  the standard validating stand-in and maps to HostServe + no attribution. Scope caveat: submitter-
  encumbered records in some dbs — default RefSeq/NLM scope is clean.
- **RawRecord = efetch GBSeq XML vs JSON: high.** efetch protein supports `retmode=xml` (GBSeq) and
  text FASTA; both byte-stable. GBSeq XML is the richest stable per-record unit. (Some dbs, e.g.
  pubmed, return different efetch DTDs — the connector is db-parameterized; per-db Normalize structs
  may be needed. For the first cut, target one db, e.g. `protein`.)
- **SourceVersion = `einfo` `dbbuild`: high.** Stable across calls, per-db, monotonic-looking build tag.
  `lastupdate` is an alternative but `dbbuild` is the more build-identity-like string.
- **`domain` bucket: medium** — pick the catalog's canonical name for NCBI sequence dbs (`sequences`
  is a placeholder; align with PDB `structures` / UniProt `proteins` conventions).
- **Pagination via history vs explicit idlist: high** — explicit sorted-idlist + per-uid efetch is the
  hermetic, hash-safe default; WebEnv history is an allowed internal optimization only.
