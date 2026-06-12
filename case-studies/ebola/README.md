# Reproducibility demo — complete, deterministic, verifiable retrieval

**Ask a public biological database the same question twice and you can get different answers.**

Identical queries return different *result sets*: tools paginate differently, stop early, or silently truncate, and the databases often expose no stable order. An analysis built on top then reaches different conclusions on different runs — and nothing flags that the *input* drifted. Even just *counting* how many records match a query is a routine first step; when the count itself isn't reproducible, everything downstream inherits the drift.

Pinakes fixes the layer underneath: **the same query, pinned to a snapshot, returns one byte-identical set every time — and if the set is not provably complete, it fails loudly instead of quietly returning a smaller one.** A re-runnable manifest records exactly what was returned, and `verify()` re-derives it offline.

This demo proves it on real data: the **complete-genome records for *Zaire ebolavirus*** in NCBI Virus (the `dataset_report` metadata + accessions, not the nucleotide sequences themselves).

| | |
|---|---|
| Query | complete-genome records, taxon `186538`, released since `2023-01-01` |
| Pinned snapshot | `sha256:b1983c09…` (NCBI datasets version `18.30.1`) |
| Result | **32 records, Complete (32/32)** |
| Logical-record hash | `sha256:01fffd0c…` |
| Snapshot on disk | ~116 KB, content-addressed, committed in [`state/`](./state) |

## Run it

```sh
./case-studies/ebola/run.sh
```

It builds `pinakes`, points it at the committed snapshot (`PINAKES_STATE_ROOT`), runs the pinned query **twice** (hashes identical), and runs `pinakes verify` — all offline.

```sh
# the four real commands, distilled:
export PINAKES_STATE_ROOT="$PWD/case-studies/ebola/state"
PIN=sha256:b1983c09cd5c70137db4724494d2efaf263baa88c795b4ff1a457ba82fe72f90
pinakes search --source-id ncbi-virus \
  --filters organism_taxon_id:eq:186538 \
  --filters complete_only:eq:true \
  --filters released_since:gte:2023-01-01 \
  --snapshot-version "$PIN"            # → 32 records, Complete, hash 01fffd0c…
pinakes verify --manifest @case-studies/ebola/manifest.json   # → {"verified": true}
```

The offline proof also runs in CI: [`ebola_test.go`](./ebola_test.go) denies *all* network and asserts the pinned result reproduces byte-for-byte, is Complete, verifies, and that a **tampered manifest is refused**.

## What this proves

1. **Byte-identical reproducibility** — the same pin yields the same `logical_record_hash`, every run.
2. **Imposed determinism (the actual fix)** — NCBI Virus exposes no sort parameter and reorders responses; the connector sorts accessions itself before hashing, so a pinned re-run *cannot* diverge.
3. **Complete-or-fail** — at capture, the retrieved count was reconciled against the source's authoritative total (32 = 32), so the manifest is marked `Complete`. `verify` re-derives both that count and the record hash from the snapshot, so a shortened or altered snapshot is refused (completeness / hash drift) — a short set never passes as complete. (`ebola_test.go` corrupts the snapshot and asserts the refusal.)
4. **`verify()`-proven provenance** — `verify` re-derives all derived manifest fields and the pinned record set from the pinned RAW snapshot, **offline**. Exit 0 means the snapshot reproduces exactly the result the manifest claims.

## What this does **not** claim

- It does **not** run phylogenetics or compute an outbreak date. It fixes the *input* that such an analysis depends on — a single, complete, deterministic, verifiable set — not the analysis itself.
- It does **not** assert a "true" eternal count. `32` is a property of *this pin* at *this* datasets version; NCBI grows daily. Determinism means "this pin always yields this set," not "this is the count of all Ebola sequences forever."
- It does **not** claim NCBI is wrong. NCBI is authoritative. The failure it fixes is naive **client** retrieval — no imposed order, no reconciliation, no provenance.

> Same sources. Trustworthy retrieval. It is `git` for biological data: pin it, reproduce it byte-for-byte, verify it offline.
