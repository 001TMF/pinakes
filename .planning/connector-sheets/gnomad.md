# gnomAD connector — build sheet (L2)

gnomAD (Genome Aggregation Database) GraphQL API. This connector breaks from the
PDB/UniProt REST archetype in three ways the implementer MUST internalize:

| Axis | PDB | gnomAD (this connector) |
|---|---|---|
| Transport | REST search + REST per-entry | **single GraphQL POST endpoint** `https://gnomad.broadinstitute.org/api` |
| Authoritative total | JSON body `total_count` | **NONE exists.** Only `short_tandem_repeats(dataset)` returns a *whole bounded list* → total = `len(list)`. Everything else is keyed lookup or region-scoped. |
| Pagination | offset | **none** (`PaginateNone`). Lists come back whole in one response; keyed lookups are single records. |
| SourceVersion | data-derived (max release date) | **data-derived from the chosen `dataset` enum** (e.g. `gnomad_r4`) — there is NO server version header/field anywhere. Baked into the snapshot, attested by content-addressing (PDB pattern, not the UniProt header pattern). |
| License | CC0 | **CC0-1.0 — same as PDB.** (Orientation hint said "ODbL/copyleft" — that is WRONG, verified below.) |

**THE SINGLE NON-NEGOTIABLE:** logical-record hash + snapshot version depend ONLY on
`RawRecord.Raw` bytes — the verbatim per-entity GraphQL `data.<field>` JSON object,
produced by a FROZEN query string (see hazards). Never on `etag`, `x-cached`, the
GraphQL response envelope, wall-clock, or Go map order.

## Verified live-API facts (probed 2026-06-11)

Endpoint: `POST https://gnomad.broadinstitute.org/api`, `Content-Type: application/json`,
body `{"query":"..."}`. Auth: **none**. No `Retry-After`/rate-limit headers seen, but
treat 429 as throttle (backoff) per house rule.

- **Top-level query fields** (introspected): `gene, region, transcript, clinvar_variant,
  mitochondrial_variant, multiNucleotideVariant, structural_variant, variant,
  copy_number_variant, gene_search, variant_search, liftover, variant_cooccurrence,
  short_tandem_repeat, short_tandem_repeats, meta`. **All are keyed/region-scoped EXCEPT
  `short_tandem_repeats(dataset)`** which is the only enumerable whole collection.
- **`DatasetId` enum** (the de-facto data version): `gnomad_r4, gnomad_r4_non_ukb,
  gnomad_r3, …, gnomad_r2_1, …, exac`. **`ReferenceGenomeId`**: `GRCh37, GRCh38`.
- **`meta { clinvar_release_date }`** → `"2026-06-06"` — the ONLY date field; relevant
  only to ClinVar-derived data, NOT a gnomAD data version.
- **Enumerable collection (the materializable primary path):**
  `{ short_tandem_repeats(dataset: gnomad_r4) { id gene{ensembl_id symbol region}
  reference_repeat_unit } }` → **77 records, already alphabetically sorted by `id`**,
  byte-identical across repeated calls. `short_tandem_repeat(id, dataset)` is the
  matching per-entry detail fetch.
- **Per-entity determinism (verified byte-identical across 2 calls):** `gene(gene_symbol,
  reference_genome)`, `variant(variantId, dataset)`. Responses do NOT echo the request,
  carry NO clock/server-version fields. `variant.genome.af` is a **float**
  (`0.004772721304587589`) → json.Number hazard (below).
- **Not-found = HTTP 200** with `data.<field>: null` + an `errors` array
  (`"Gene not found"`, `"Tandem repeat not found"`). **You must read the GraphQL payload,
  not the HTTP status, to detect a missing record** (the skip/downgrade signal).
- **GraphQL response key order follows the QUERY field order verbatim** (verified: a query
  ordering `stop, start, symbol, gene_id` returns keys in exactly that order). This is the
  determinism keystone — see hazard 1.

## License — CC0-1.0 (verified, NOT ODbL)

gnomAD policies page: *"primary data … available free of restrictions under the Creative
Commons Zero Public Domain Dedication … you can use it for any purpose without legally
having to give attribution"* (attribution is *requested* but not legally required).
→ `copyleft:false`, `redistribute:true`, attribution NOT enforced (CC0 ≠ CC-BY; the
`requiresAttribution` check does not fire). **Posture = HostServe (materializable)** — same
as PDB. Verified `Spec.Validate()` passes and `Posture()` = `host_serve`.

**Caveat (must project away):** SpliceAI fields under `variant.in_silico_predictors` are
CC-BY-NC-4.0 (Illumina). If the variant path is built, the normalized projection MUST
exclude SpliceAI to keep the snapshot purely CC0. The STR-only v1 path avoids this entirely.

## Declarative spec — `connectors/gnomad.yaml`

```yaml
id: gnomad
domain: genomics
maturity: L2
endpoints:
  graphql: https://gnomad.broadinstitute.org/api   # single POST endpoint
auth: none
upstream_limit:
  rps: 5
  burst: 10
  on_429: backoff
identifiers:
  - gnomad_str        # short_tandem_repeat id, e.g. "AR", "ARX_1"
  - ensembl_gene      # cross-ref carried on STR records (gene.ensembl_id)
license:
  # CC0-1.0 (verified gnomad.broadinstitute.org/policies). copyleft:false +
  # redistribute:true => HostServe => materializable. CC0 carries no attribution
  # obligation, so no attribution string. SpliceAI (CC-BY-NC) is projected away.
  spdx: CC0-1.0
  redistribute: true
  snapshot: true
  copyleft: false
pagination:
  # No pagination: short_tandem_repeats returns the whole bounded list in one POST.
  # reconcile_count:true — the authoritative total is len(list) itself.
  style: none
  reconcile_count: true
outputs:
  - json
manifest:
  # No server version field exists. SourceVersion is derived from the dataset enum
  # chosen at plan time (e.g. gnomad_r4), data-derived and baked into the snapshot.
  source_version_field: dataset
  hash: sha256
plugin: connectors/gnomad/gnomad.go
```

Verified: this block passes `Spec.Validate()` and yields `Posture()=HostServe`.
`style: none` parses (`PaginateNone`); `reconcile_count:true` is honest because the list IS
the total. Confidence: **high** (license + validate + posture all live-confirmed).

## Plugin — `connectors/gnomad/gnomad.go`

Same skeleton as PDB: injected `httpDoer` seam; `New(spec, doer)`; private JSON
`planSteps` in `contract.Plan.Steps`; Governor `AcquireWithOutcome` on EVERY POST;
`var _ contract.Connector = (*Connector)(nil)`. **One GraphQL POST helper** (`gqlPost`)
shared by list + detail, with FROZEN query-string constants (see hazard 1).

### Retrieval model (v1 — STR collection; clean CC0, true reconcile)
1. **Plan** — translate `dataset`/`reference_genome` filters via an ORDERED rule table
   (FilterSemantics source of truth), defaulting `dataset: gnomad_r4`. `search`/`list`
   stores `{dataset}`; `get`/`resolve` stores the explicit STR `id` list (total = len).
   No sort flag exists to force — the list is server-sorted by `id`; we **re-sort by `id`
   ourselves** in Retrieve to be defensive (the determinism keystone here, replacing PDB's
   forced `sort_by`).
2. **Retrieve (list)** — one POST of the FROZEN list query for `dataset`. Read
   `data.short_tandem_repeats`; if `errors` present and `data` null → fail. `authority =
   len(ids)`; `startCount==endCount==authority` (single shot, no mid-walk mutation
   possible — a structural win over PDB).
3. **Per-entry fetch (both paths)** — for each `id` in sorted order, POST the FROZEN STR
   *detail* query (`short_tandem_repeat(id,dataset)`). `RawRecord.Raw` = the verbatim
   `data.short_tandem_repeat` object bytes (re-marshal `json.RawMessage` of just that
   sub-object so the envelope/`errors` never enter Raw). `data.short_tandem_repeat == null`
   (+ "not found" error) → skip the id → downgrades to BestEffort (never false Complete).
4. **SourceVersion** = the `dataset` enum string (`gnomad_r4`). Stamp on
   `RecordSet.SourceVersion`; the resolver bakes it into the content-addressed snapshot, so
   Verify re-derives it from stored bytes — ATTESTED. (No header exists; this is the
   data-derived PDB pattern, deterministic by construction.)
5. **Completeness** — `NewComplete(fetched, authority)` ONLY when `reconcile && fetched ==
   authority`. Any skipped id → `NewBestEffort`. `NewComplete` PANICS on mismatch.

> v2 (optional, gated): `gene`/`variant`-keyed `get` paths. These have NO authoritative
> total (keyed lookups), so they are always BestEffort unless a fixed id list is supplied.
> Variant path MUST project away SpliceAI (CC-BY-NC). Keep v1 STR-only for the clean
> materializable proof.

### Normalize — pure function of `RawRecord.Raw`
Decode each Raw with `json.NewDecoder(...).UseNumber()` into a TYPED struct over STABLE STR
paths only. Suggested projection: `str_id (id)`, `gene_ensembl_id`, `gene_symbol`,
`gene_region`, `reference_repeat_unit`, `reference_region_chrom/start/stop`
(`main_reference_region`), `stripy_id`, `strchive_id`. Sort any emitted slice
(`reference_regions`, `associated_diseases`) by a Raw-derived key. `LogicalID =
"gnomad:" + id`; `SourceNative = rr.Raw`. Coordinates are integers (json.Number);
no float fields in the STR projection (the variant `af` float hazard does not apply to v1).
1:1 record-count-preserving (`checkedNormalize` enforces).

### FilterSemantics — ORDERED rule table, hashed
`canon.HashBytes(json.Marshal(orderedRules))`. `Version:"1.0.0"`,
`BenchmarkVerified:false`. Rules (ordered, frozen): `dataset (eq → DatasetId enum,
default gnomad_r4)`, `gene_symbol (eq)`, `gene_region (eq)`. Unknown field / bad operator
/ dataset value outside the enum = HARD error.

## Determinism non-negotiables (specialized to gnomAD)
1. **FROZEN query strings.** Because GraphQL response key order = query field order, the
   list query and the detail query MUST be compile-time constants. Changing a query string
   reorders Raw bytes → changes the hash. (Replaces PDB's "forced sort" as the #1 hazard.)
2. **Raw = the inner `data.<field>` object only**, re-marshaled from `json.RawMessage` —
   never the full `{"data":…}` / `{"errors":…}` envelope (the envelope can carry `errors`
   and is not the record).
3. **Defensive `sort.Strings(ids)` by STR `id`** before per-entry fetch → reproducible walk
   order even though the server already sorts.
4. **SourceVersion = `dataset` enum**, stamped on the RecordSet (baked into snapshot →
   attested by Verify). No clock, no header.
5. **Not-found detected via GraphQL `data:null`+`errors`, NOT HTTP status** (200 always).
   A missed detection would either crash Normalize or smuggle an error envelope into Raw.
6. Normalize is record-count-preserving (1:1).
7. Complete-or-fail: `fetched == len(list)`; single-shot list means no mid-walk mutation,
   but a 404-on-detail still downgrades.
8. `json.Number` for any numeric (future variant `af` path); no Go map order, no wall-clock
   on the hash path; Governor exercised on every POST.

## Fixture plan — `connectors/gnomad/testdata/`
- REAL captured `data.short_tandem_repeats` list body for `gnomad_r4` (77 records, or a
  SYNTHETIC trimmed list of 2–3 ids for the small fixture) via the FROZEN list query.
- REAL captured `data.short_tandem_repeat` detail bodies for 2–3 small ids (e.g. `AR`,
  `ABCD3`) via curl with the FROZEN detail query.
- `e2eDoer` keys fixtures by method+URL+**GraphQL query body** (single endpoint URL, so the
  body discriminates list-vs-detail-vs-which-id). No response headers needed (unlike
  UniProt — total/version are data-derived, not header-derived).
- Clone PDB's three test files: in-package (`gnomad_test.go`: Plan rule table + frozen
  query asserts + Normalize stable projection + json.Number + not-found→skip + semantics
  hash), `e2e_test.go` (Keystone fresh-Complete→materialized snapshot + Reproducible +
  Verify; determinism double-Resolve identical hash+version; Tamper `be.poison()`→ErrCorrupt;
  BestEffort one-id-404→ServedLive+ErrNotReproducible; GetByID), `testdata/` +
  `expected_hash.txt` (GNOMAD_UPDATE_GOLDEN=1).

## Self-verify before returning
`go build ./...`; `go test ./connectors/gnomad/... -race -count=1`; `go vet`; `gofmt`. Do
NOT edit frozen packages — only ADD `connectors/gnomad.yaml` and `connectors/gnomad/*`.

## Confidence / open questions
- License CC0-1.0 + HostServe + materializable: **high** (policies page + Validate/Posture confirmed live).
- STR collection as the materializable path with `len(list)` as authoritative total: **high** (77 records, byte-stable, server-sorted, single endpoint).
- "No server data-version field exists": **high** (full introspection of `meta`, `VariantDetails`, `ShortTandemRepeat` — nothing version-like; `dataset` enum is the only release signal).
- SpliceAI CC-BY-NC carve-out only matters if the variant path is built; v1 STR path is clean: **medium-high** (documented, not byte-probed for STR — STR has no SpliceAI fields).
- Whether `r4` STR list count (77) is stable across future releases: not a determinism concern (count is data-derived per snapshot), but flagged for the implementer.
