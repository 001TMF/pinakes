## UniProt (UniProtKB) L2 connector — the cursor-header generalization-prover

Second L2 reference connector after PDB. Its job is to **prove the determinism pattern
generalizes** before the Stage-1 fan-out, by exercising the axes PDB never did:

| Axis | PDB | UniProt |
|---|---|---|
| Authoritative total | `total_count` (JSON body) | **`X-Total-Results` header** |
| Pagination | offset (`paginate.start`) | **opaque cursor in `Link; rel="next"` header** |
| Source version | data-derived (max release date) | **`X-UniProt-Release` header** (e.g. `2026_02`) |
| License | CC0 (no attribution) | **CC-BY-4.0 — attribution required, still HostServe/materializable** |

If the pattern needed to flex for header-based total/cursor/version or an attribution-bearing
license, this is where we find out — before 8 more connectors clone it.

### Design
Mirrors the PDB retrieval model (search-to-list → per-entry fetch): walks the `Link rel="next"`
cursor **only** to learn the `X-Total-Results` total and the sorted accession list, then fetches
one verbatim `/uniprotkb/{accession}.json` body per accession as `RawRecord.Raw`. Forced
`sort=accession asc` makes the walk reproducible. The cursor token, `Link`, and `X-Total-Results`
never enter a RawRecord or the hash. `SourceVersion` = the release header, stamped on the RecordSet
and baked into the content-addressed snapshot, so `Verify` re-derives (attests) it. The
header-derived total/cursor/version required a **header-aware fake doer** in both the unit and e2e
suites (PDB's body-only fakes don't suffice).

### Review hardening
Built author≠verifier and hardened through **dual Claude adversarial review** (determinism +
contract/license lenses) plus **two GPT-5.5 cross-model rounds**. Every fix has a dedicated
regression test:

- **Bounded cursor walk** — cycle guard (visited-URL set) + total-derived page budget
  (overflow-guarded) + hard-cap backstop + distinct-count bound. A perpetual/self-referential
  `Link rel="next"` downgrades to BestEffort, never hangs (proven: 927k req/2s pre-fix).
- **Accession dedup** — a cursor re-list neither double-fetches (which `canon` rejects as
  `ErrDuplicateRecord`) nor yields a false Complete; a benign caller-supplied **get-path** duplicate
  dedupes silently and stays Complete.
- **Unknown total ≠ zero** — an absent/unparseable `X-Total-Results` is UNKNOWN, never a false
  `Complete(0,0)`.
- **Per-page drift** — every page's total/release is compared against page 0, catching an
  `A→B→A` mid-walk mutation that first-vs-last would hide.
- **Release authority** — the search-page release is authoritative (not the noisier last-entry
  header), with a correct fallback + incoherence detection when the search header is absent.
- **Honor the plan** — Retrieve reads the plan-snapshotted `PageSize`/`Reconcile`.
- **Filter rendering** — a multi-value `in` renders a valid `(a OR b)` group, not `a,b`.

### Determinism gate
44 tests; byte-identical-twice determinism gate pinning the golden `LogicalRecordHash`
`sha256:38e22b9cce267e69b6aa02fa4694b4dff051dd7dd1099acebbc0120cb4366828` (the hash was **unchanged
across all three hardening rounds**); `go test ./... -race` green across the repo; real curl-captured
entry fixtures; synthetic header-bearing search pages. `BenchmarkVerified=false` until a live
BioRetrievalBench run (network-gated founder action).

Adds `connectors/uniprot.yaml` + `connectors/uniprot/**` only; no frozen package touched.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
