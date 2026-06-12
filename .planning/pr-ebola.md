## Flagship reproducibility demo — pinned, complete, offline-verifiable

A runnable proof that Pinakes makes public-database retrieval **deterministic**: the complete-genome **records** for *Zaire ebolavirus* in NCBI Virus (`dataset_report` metadata + accessions — taxid `186538`, complete genomes released since `2023-01-01`), pinned to a content-addressed snapshot, reproduced byte-for-byte and verified **offline**.

| | |
|---|---|
| Pinned snapshot | `sha256:b1983c09…` (NCBI datasets `18.30.1`), **116 KB committed** |
| Result | 32 records, **Complete (32/32)**, hash `sha256:01fffd0c…`, reproducible |

### What's here
- **`demo/ebola/state/` + `manifest.json` + `testdata/expected_hash.txt`** — the committed pinned snapshot, the `verify()` manifest, the golden hash.
- **`demo/ebola/ebola_test.go`** — the offline proof, with **every upstream call denied**. Asserts: the pinned result reproduces the golden hash, is `Complete (32/32)`, `verify()` passes with **zero upstream calls**, a tampered manifest is refused (`ErrHashMismatch`), and a **corrupted snapshot** is refused. Runs in CI.
- **`demo/ebola/run.sh` + `README.md`** — the UX and an honest narrative.
- **`cmd/pinakes/main.go`** — `+ PINAKES_STATE_ROOT` env so the binary runs against a committed snapshot (the offline demo).

### Honesty contract (stated in the README)
Proves exactly four things — byte-identical reproducibility, *imposed* determinism (NCBI Virus has no stable order; the connector imposes one), complete-or-fail (reconciled at capture; `verify` re-derives the count + hash, so a short/altered set is refused), and offline `verify()`. Explicitly does **not** run phylogenetics, claim a "true" eternal count, or claim NCBI is wrong (the failure it fixes is naive *client* retrieval).

### Review
Cross-model reviewed by **codex gpt-5.5** — it caught real overclaiming ("retrieves genomes" → it's `dataset_report` records; "re-derives the entire manifest" → derived fields + the pinned result) and a weak tamper assertion (now asserts `ErrHashMismatch` + the snapshot-corruption test). All tightened.

### Gates
`gofmt`/`vet` clean · `go build ./...` + binary · `go test ./... -race` green · the demo runs offline through the real `pinakes` binary (`./demo/ebola/run.sh`).
