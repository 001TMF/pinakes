# DEMO-PLAN.md — Flagship Launch Demo: the Ebola determinism proof

Status: design, implementation-ready. Author: synthesizer pass.
Grounded in verified source (`connectors/ncbivirus/`, `cmd/pinakes/main.go`,
`surface/provider/engine.go`, `idl/spec.go`, `engine/snapshot/`).

> Honesty contract for this document: every number below that is *load-bearing for
> a claim* is either (a) pinned in the repo today, or (b) explicitly flagged as
> "capture at demo-build time." Where a number is a moving target (NCBI Virus grows
> daily), the demo proves a property of *one pinned snapshot*, never a magic
> constant. We do not assert a count we cannot re-derive offline.

---

## 1. The narrative — the Anthropic failure, honestly framed

Anthropic's *Paving the way for agents in biology* states the problem we exist to
solve: an agent's creativity is worthless if the data layer beneath it isn't
"boringly reliable." Their cited failure (quoted in `DECISIONS.md` north star):

> identical Ebolavirus queries returned **106 / 15 / 5** sequences → outbreak-origin
> estimates ranging from **1922 to April 2014** (the correct answer: **January 2014**).

The mechanism of that failure is mundane and that is the whole point. The same
logical query, issued three times, returned three different *sets* of sequences.
A downstream phylogenetic dating step is only as good as its input set; feed it
three different sets and you get three different molecular-clock origin dates. No
step "lied" — the retrieval layer silently returned different, incomplete slices,
and nothing flagged it.

Why does identical-query divergence happen against a source like NCBI Virus? Two
real, verifiable causes, both of which this connector is built to defeat:

1. **No stable order.** The NCBI Datasets v2 virus `dataset_report` endpoint exposes
   **no sort parameter** and additionally **reorders** multi-accession responses.
   The server's walk order is release-date-desc and is *not a contract*. A client
   that paginates and stops early (a `--limit`, a timeout, a default page cap) gets
   a different subset each time depending on order churn. (Verified: connector
   package doc, `connectors/ncbivirus/ncbivirus.go` lines 38-46; the rule table
   encodes no sort rule, lines 933-989.)
2. **Silent truncation.** A tool that takes the first N and returns them with no
   completeness signal *looks* successful at 106, at 15, at 5. There is no
   count reconciliation, so "I got fewer than exist" is indistinguishable from
   "that's all there is." This is exactly the gget-class behavior `DECISIONS.md`
   F4a calls out: "the Ebola 106/15/5 bug is gget silently truncating."

Pinakes' answer, in one sentence: **the same query, pinned to a snapshot, returns
one byte-identical set every time — and if the set is not provably complete, it
fails loudly instead of returning a smaller one.** A re-runnable manifest records
exactly what was returned, and `verify()` re-derives the whole result offline.

---

## 2. What the demo PROVES — and what it explicitly does NOT claim

### It proves (all four are real, mechanized, and tested today)

| Property | How the demo shows it | Where it's grounded |
|---|---|---|
| **Byte-identical reproducibility** | Run `search` twice against the same pinned snapshot → identical `logical_record_hash`. A golden hash is pinned in `testdata/expected_hash.txt`. | `TestNCBIVirus_Determinism_ByteIdentical` |
| **Imposed determinism (the actual fix)** | The connector sorts accessions (`sort.Strings`, line 362) and re-sorts every emitted slice in `Normalize`, discarding the server's unstable order *before anything is hashed*. | `ncbivirus.go` 230-362, 708-767 |
| **Complete-or-fail** | The manifest's `Completeness.State == Complete` only when `ReconciledCount == AuthoritativeCount` (the `x-ncbi-total-count` header). A mid-walk total change downgrades to `BestEffort` — never a silent short set. | `TestNCBIVirus_Keystone_EndToEnd` |
| **`verify()`-proven provenance** | `pinakes verify --manifest @manifest.json` re-derives `logical_record_hash`, `filter_logic_hash`, pinned `snapshot_version`, and `source_version` (x-datasets-version) from the pinned RAW snapshot. CC0/L2 ⇒ materializable ⇒ full re-derivation. | resolver `Verify`, asserted in keystone test |

### It does NOT claim (state these plainly in the demo README so no reviewer can accuse us of overclaiming)

- **We are NOT re-running phylogenetics.** We do not compute a molecular clock,
  build a tree, or produce an outbreak-origin date. The dating divergence is the
  *consequence* the Anthropic paper describes; we fix its *root cause* (the
  non-deterministic, possibly-incomplete input set). The demo's headline is
  "one deterministic, complete, verifiable input set," not "January 2014."
- **We are NOT claiming the count is the One True Number.** The count is a property
  of a *pinned snapshot at a pinned `x-datasets-version`*. NCBI Virus grows; a fresh
  pull next month returns more sequences. Determinism means "this pin always yields
  this set," not "this is the eternal count of Ebola sequences."
- **We are NOT claiming NCBI is wrong.** NCBI is authoritative and correct. The bug
  is in naive *client* retrieval (no imposed order, no reconciliation). We fix the
  client layer.
- **We are NOT re-deriving from the live API in `verify()`.** `verify()` re-derives
  from the *pinned RAW snapshot* committed with the demo. It is offline and
  network-free by design. (This is the strength, not a limitation.)

A one-line framing for the README and any deck: *"Pinakes doesn't make biology
reproducible by being smarter than NCBI. It makes it reproducible by imposing order
NCBI never promised, refusing to return an incomplete set, and shipping a manifest
that re-derives the answer from bytes — offline."*

---

## 3. Reproduction design — the `ncbi-virus` query → snapshot → verify path

### 3.1 The exact query (verified syntax)

- Source id: `ncbi-virus` (registered; CC0-1.0, L2, materializable — `e2eSpec()`).
- Taxon: **Zaire ebolavirus, NCBI taxid `186538`** (`Orthoebolavirus zairense`
  lineage; the species behind the 1976 Mayinga reference NC_002549.1, already in
  `testdata/report_NC_002549.1.ndjson`). This is the right taxon for the "Ebola"
  framing. (Note: the connector's *unit* tests use `2697049` = SARS-CoV-2 as a
  generic taxon; the **demo** must use `186538`.)
- Filter field: `organism_taxon_id` with operator `eq` (the only filter that selects
  the `/taxon/{id}` path segment; rule table line 936-941).
- CLI filter syntax: `--filters field:op:value` (verified in `cli/cli_test.go`:
  `--filters name:eq:alpha`). So: `--filters organism_taxon_id:eq:186538`.

Fully-formed upstream URL the connector builds (verified path shape, `e2e_test.go`
line 207, `buildListURL` line 863):
```
https://api.ncbi.nlm.nih.gov/datasets/v2/virus/taxon/186538/dataset_report?page_size=1000
```

### 3.2 The three-act path

1. **Live capture (once, by the demo author, online).** Pull the full Ebola set
   under the Governor (5 rps unauth, `e2eSpec` UpstreamLimit). The resolver
   materializes a content-addressed snapshot into the snapshot store and returns a
   manifest with a concrete pinned `snapshot_version`, the `x-datasets-version`
   `source_version`, the reconciled `Complete` count, and the `logical_record_hash`.
2. **Snapshot freeze.** That snapshot (the pinned RAW per-accession ndjson report
   lines, content-addressed via FastCDC + dedup, `engine/snapshot/`) plus the
   manifest are committed as the demo fixture. From now on the query is served
   *from the snapshot* — byte-identical, no upstream call (proven by the
   "pinned read must not call upstream" assertion in the determinism test).
3. **Verify (anyone, offline).** `pinakes verify --manifest @manifest.json`
   re-derives the hash chain from the pinned RAW snapshot. Pass ⇒ the result is
   exactly what the manifest claims.

### 3.3 The imposed-determinism angle (the part to emphasize)

The reason this works where naive clients fail is **not** that we ask NCBI for a
stable order — NCBI offers none. We *impose* it:

- `Retrieve` walks the list pages only to learn `x-ncbi-total-count` and the
  accession list, then `sort.Strings(accessions)` and fetches one per-accession
  report line each (line 359-362). The server's release-date-desc order is discarded.
- `Normalize` is pure: `json.Decoder.UseNumber` over stable report paths only, and
  every emitted slice is sorted by a Raw-derived key (lines 708-767). No clock, no
  map iteration order.
- `FilterSemantics.Hash` is `canon.HashBytes` over a `json.Marshal` of an **ordered**
  rule slice — never a Go map (lines 1009-1015). This is the `filter_logic_hash`
  in the manifest, so a semantics change is caught by `verify()`.

That is the literal, demonstrable fix for "106 / 15 / 5": three runs that, against
a pinned snapshot, *cannot* diverge, because order is imposed and completeness is
reconciled.

---

## 4. Capture + fixture approach for offline-deterministic CI

The demo and its CI must be **offline and deterministic**: no NCBI call in CI, no
flakiness, no rate-limit dependency. Two independent fixture layers, mirroring how
the connector is already tested:

### 4.1 Recorded-response fixtures (the `httpDoer` seam — already proven)

`connectors/ncbivirus.New(spec, doer)` takes an injectable `httpDoer`. The existing
e2e tests inject a fake doer (`e2eDoer`) that serves recorded list pages + per-
accession report bodies + the three response headers (`x-ncbi-total-count`,
`x-ncbi-next-page-token`, `x-datasets-version`) — see `completeDoer` in
`e2e_test.go`. **This is the CI fixture mechanism; reuse it verbatim for Ebola.**

Capture step (run once, online, by the demo author):
- A small `capture` helper (a `go test`-gated tool or a one-off recorder) issues the
  real Ebola walk and records, for each request, the URL → {status, body bytes,
  headers}. Persist as ndjson fixtures alongside a `headers.json`, exactly like the
  existing `list_*.ndjson` / `report_*.ndjson` + the `hdr(total, token, version)`
  shape.
- Commit those under `demo/ebola/testdata/` (Ebola accessions, not the COVID
  placeholders). The Mayinga reference `report_NC_002549.1.ndjson` is *already* a
  valid Ebola fixture and can seed this.

CI test then replays them through `ncbivirus.New(spec, recordedDoer)` → resolver →
asserts `Reproducible`, `Complete` with `ReconciledCount == AuthoritativeCount`,
a concrete pinned `snapshot_version`, and `Verify` passes — the keystone assertions,
re-pointed at Ebola fixtures.

### 4.2 Pinned snapshot + golden hash (the binary-level fixture)

- Commit the **materialized snapshot store directory** for the Ebola pin (the
  content-addressed chunks + version index under a `demo/ebola/state/` root) and the
  **manifest JSON**.
- Pin the **golden `logical_record_hash`** in `demo/ebola/testdata/expected_hash.txt`,
  reusing the exact pattern already in the connector
  (`NCBIVIRUS_UPDATE_GOLDEN=1` regeneration escape hatch). CI asserts the demo run
  reproduces the golden hash; an accidental connector/serializer/fixture change is
  caught loudly.
- CI runs `pinakes verify --manifest @demo/ebola/manifest.json` pointed at the
  committed snapshot root and asserts exit 0 — fully offline.

### 4.3 Required minimal engine patch (HONEST GAP — surface to founder)

`cmd/pinakes/main.go` today calls `provider.NewEngine(provider.DefaultConfig())`
with **no env override**: `StateRoot` defaults to `<UserCacheDir>/pinakes` and the
HTTP client is `http.DefaultClient`. For the demo and offline CI of the *binary*
(not just the package test), two tiny seams are needed:

1. **`PINAKES_STATE_ROOT` env → `cfg.StateRoot`.** ~3 lines in `main.go` so the
   binary can be pointed at the committed demo snapshot dir. (`provider.Config`
   already supports it; only `main.go`'s wiring is missing.)
2. **Offline guard for CI:** either a `PINAKES_STATE_ROOT` pointing at a fully
   materialized snapshot (so a pinned-version `search` never hits the network — the
   "pinned read must not call upstream" property already holds at the resolver
   layer), or run the CI assertion through the package-level recorded-doer test
   (4.1), which needs no main.go change at all.

Recommendation: do **4.1 (package recorded-doer test)** as the *gating* CI check
because it needs zero engine changes and is already the proven pattern; add the
`PINAKES_STATE_ROOT` wiring so the *human-facing demo* (the `demo/ebola` runnable)
can drive the real binary offline. The 3-line `main.go` patch is low-risk and worth
it for a binary-level demo.

---

## 5. Demo UX — a thin, compelling set of real `pinakes` commands

A `demo/ebola/` directory with a `run.sh` (or `make demo`) and a `README.md` that
tells the story. The commands are all real verbs from the frozen idl registry
(`idl/spec.go`): `catalog`, `search`, `verify`.

### 5.1 The runnable (what `demo/ebola/run.sh` executes)

```sh
# 0. Build the single static binary (no deps).
go build -o ./pinakes ./cmd/pinakes
export PINAKES_STATE_ROOT="$PWD/demo/ebola/state"   # the committed pinned snapshot

# 1. Show the source: CC0, L2, materializable — i.e. snapshot-reproducible.
./pinakes catalog --source-id ncbi-virus

# 2. The query that broke for Anthropic — but pinned to a snapshot.
#    Returns the normalized records + the re-runnable manifest.
./pinakes search \
  --source-id ncbi-virus \
  --filters organism_taxon_id:eq:186538 \
  --snapshot-version "$PIN" \
  > result.json

# 3. Prove determinism: run it again, diff the logical_record_hash. Identical.
./pinakes search \
  --source-id ncbi-virus \
  --filters organism_taxon_id:eq:186538 \
  --snapshot-version "$PIN" \
  > result2.json
#   -> assert jq '.manifest.logical_record_hash' is byte-identical across both

# 4. Prove provenance OFFLINE: verify re-derives the whole result from the
#    pinned RAW snapshot. No network. Exit 0 == proven.
./pinakes verify --manifest @manifest.json
```

`--snapshot-version` and `--source-id`/`--filters` are verified real flags
(`cli/gen_flags.go`, `cli/cli_test.go`). `verify --manifest @file` is the verified
`@path` convention (`cli/parse.go` 76-115). `$PIN` is the concrete pinned snapshot
version captured at demo-build time and committed into the README/run.sh.

### 5.2 The contrast beat (optional but powerful, honest)

To *show* the failure rather than just describe it, the README can include a
"naive client" one-liner that pages the live endpoint with a `--limit` and no
imposed order, run a few times, to exhibit divergent counts/sets — then contrast
with the pinned Pinakes run. Keep this clearly labeled as an *illustration of the
naive failure mode*, run against live NCBI (so it's honestly non-deterministic),
and never conflate it with the deterministic Pinakes path. (Founder decision Q3.)

### 5.3 README narrative arc

1. The Anthropic quote (106/15/5 → 1922–2014, correct Jan 2014).
2. Why it happens (no sort param + silent truncation) — 3 sentences.
3. The four guarantees (§2 table), with the explicit "we do NOT re-run
   phylogenetics" disclaimer up front.
4. The commands above, with expected output snippets (the `Complete` count, the
   hash, the green `verify` exit).
5. "Same sources, but trustworthy" (the F4a positioning line).

---

## 6. CI test plan

Gate on these, all offline:

1. **`demo/ebola` package test (recorded doer).** Replays committed Ebola fixtures
   through `ncbivirus.New(spec, recordedDoer)` → resolver. Asserts: `Reproducible`,
   `Completeness.State == Complete`, `ReconciledCount == AuthoritativeCount`,
   concrete pinned `snapshot_version` (not "latest"), `source_version` ==
   captured `x-datasets-version`, non-empty `logical_record_hash` and
   `filter_logic_hash`, and `Verify` passes. (Clone of `TestNCBIVirus_Keystone_*`.)
2. **Golden-hash pin.** Assert demo run reproduces `expected_hash.txt`;
   `*_UPDATE_GOLDEN=1` regenerates intentionally. (Clone of determinism test.)
3. **Byte-identical twice.** Two resolves, identical `logical_record_hash`; pinned
   read makes **zero** upstream calls (assert `doer.callCount()` unchanged).
4. **`verify` exit-0, offline.** Run `pinakes verify --manifest @demo/ebola/manifest.json`
   against the committed snapshot root; assert exit 0 and no network (CI runs with
   network egress disabled to *prove* offline).
5. **Negative test (the loud-failure proof).** Tamper one byte of the committed RAW
   snapshot (or the manifest's claimed count) and assert `verify` returns a
   reproducibility error code (e.g. `CodeHashMismatch` / `CodeCompletenessDrift`,
   per `idl/spec.go` verify error set) and **non-zero exit**. This is what proves
   "complete-or-fail" isn't decorative.
6. **No-network assertion.** The whole demo CI job runs with egress blocked; any
   accidental live call fails the job.

---

## 7. What gets committed (and sizes)

| Artifact | Path | Approx size | Notes |
|---|---|---|---|
| Recorded list-page fixtures | `demo/ebola/testdata/list_*.ndjson` | tens of KB–~1 MB | One line per accession's report-list entry; depends on captured total. |
| Per-accession report bodies | `demo/ebola/testdata/report_*.ndjson` | ~0.5–1 KB each | One per accession in the set; the bulk of the fixture weight. |
| Captured response headers | `demo/ebola/testdata/headers.json` | < 1 KB | total / token / version per request. |
| Materialized snapshot store | `demo/ebola/state/` | comparable to RAW, deduped | Content-addressed chunks + version index (FastCDC dedup, `engine/snapshot/`). |
| Manifest | `demo/ebola/manifest.json` | a few KB | The re-runnable artifact `verify` consumes. |
| Golden hash | `demo/ebola/testdata/expected_hash.txt` | 1 line | The drift tripwire. |
| Runnable + README | `demo/ebola/run.sh`, `README.md` | small | The UX. |

> Total committed size scales with the Ebola accession count (capture at build
> time). If the full Zaire-ebolavirus set is large enough to bloat the repo
> (thousands of accessions), **founder decision Q1**: either (a) commit the full set
> (most honest, "complete" is literal), or (b) scope the demo to a defensible
> sub-query (e.g. RefSeq-only via `--filters refseq_only:eq:true`, a real rule at
> line 945) and state the scope explicitly. Recommendation: prefer (a) if it stays
> under a few MB; the "complete" claim is the whole point. Use git-lfs only if
> forced — a plain-file repo is part of the "auditable" story.

---

## 8. Stage 2b — signed-release outline

The wedge (F2): a **single signed static binary** with **offline `verify`** and
**MCP-as-same-binary**. Stage 2b makes that binary installable and *trustworthy to
install*. Go-native toolchain throughout.

### 8.1 Build + provenance
- **`goreleaser`** to cross-compile the single static `pinakes` binary
  (darwin/linux × amd64/arm64) reproducibly. (No scaffold exists yet — `.goreleaser*`
  absent; this is net-new.)
- **SLSA provenance** via GitHub Actions' provenance generator on the release job, so
  each artifact has a verifiable build attestation.

### 8.2 Signing (the trust story that matches the product)
- **cosign / sigstore keyless signing** of every release artifact + checksums
  (OIDC-based, no long-lived keys). Verifiable with `cosign verify-blob`.
- It is poetic and on-message: the product that proves data provenance ships with
  *signed binary* provenance. Lead the release notes with this.

### 8.3 SBOM
- **`syft`** generates an SBOM (SPDX/CycloneDX) per release; attach to the GitHub
  release and (optionally) attest with cosign. Go's small, vendored dependency set
  makes this clean.

### 8.4 Distribution channels
- **`curl | sh` installer** (a `get.pinakes.ai`-style script) that downloads the
  right artifact, **verifies the cosign signature + checksum before installing**
  (the installer itself models the trust posture).
- **Homebrew tap** (`brew install pinakes`) — needs the formula + a tap repo.
- **pip** (`pip install pinakes`) — the thin Python client SDK wrapping REST
  (F2), plus optionally a binary-bundling wheel for the CLI.
- **bioconda** — the channel the bio crowd actually uses; a recipe PR to
  bioconda-recipes.

### 8.5 Steps that NEED founder name reservations / accounts (gating)
These cannot be done by an agent without the founder's identities (cross-ref
`DECISIONS.md` X1/X2):

- **GitHub repo + Actions + Releases** on the founder's personal account — need the
  GitHub username to add the remote and run release workflows (X2, open).
- **PyPI `pinakes`** reservation + API token (X2).
- **npm `pinakes`** reservation (X2) — for the JS client, if shipped.
- **Homebrew tap** repo (`founder/homebrew-pinakes`) under the founder's account.
- **bioconda** recipe — a PR to a community repo; needs a maintainer GitHub handle.
- **`pinakes.ai` domain** for `get.pinakes.ai` installer host + docs (X1, open).
- **cosign keyless** uses GitHub OIDC identity → tied to the repo owner; the
  signing *identity* (the `--certificate-identity` consumers verify against) is the
  founder's repo's workflow identity, so the repo must exist first.

Sequencing note: 8.1–8.3 (build, SLSA, SBOM) can be scaffolded now against a
placeholder repo; 8.4–8.5 are blocked on X1/X2 name reservations. Recommend a
10-minute placeholder publish on PyPI/npm to prevent squatting (already noted in X2)
before any public launch chatter.

---

## 9. Open questions for the founder

These are genuine narrative/scope/positioning calls — the launch story is yours to
bless. (Technical/naming calls I'm not offloading; these are direction.)

1. **Commit the full Ebola set, or a scoped sub-query?** (§7) Full set = the
   "complete" claim is literal but heavier in-repo; a RefSeq-only or date-bounded
   sub-query is lighter and still honest if labeled. Which serves the launch?
2. **Which Ebola taxon framing?** Demo uses Zaire ebolavirus (`186538`,
   species-level, matches the 1976 Mayinga reference and the dominant 2014 outbreak
   lineage). Alternatives: genus *Orthoebolavirus* (broader, bigger set) or the
   exact taxon Anthropic used (unknown to us). Want the broadest "Ebola" or the
   tightest defensible one?
3. **Include the live "naive failure" contrast beat?** (§5.2) Showing 106/15/5-style
   divergence *live* is the most visceral proof, but it's non-deterministic by
   nature and adds a live-network step to the demo. Include as an optional/illustrative
   act, or keep the demo 100% offline and just *describe* the failure?
4. **How hard to lean on "January 2014"?** We can faithfully say "the correct origin
   is January 2014, and the divergent dates came from divergent input sets" — but we
   do NOT compute the date. Are you comfortable with the framing "we fix the input
   that the dating depends on," and explicitly disclaiming that we run phylogenetics?
   (Recommended: yes, with the disclaimer front-and-center — it's the honest and
   still-compelling stance.)
5. **Name/credit Anthropic in the launch?** Citing *Paving the way for agents in
   biology* is our entire north star and is fair use of a public quote — but it
   frames the launch as "fixing Anthropic's example." Lean in (credibility,
   provenance of the thesis) or genericize ("a documented reproducibility failure")?
6. **Release trust posture as a headline?** (§8.2) Do we make "signed binary, SBOM,
   SLSA, offline verify" a *launch headline* (matches the product thesis perfectly)
   or keep it as a credibility footnote? Recommendation: headline it — it's
   differentiated and on-message.
