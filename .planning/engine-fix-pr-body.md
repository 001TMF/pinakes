## What
Applies the **14 confirmed findings** from a comprehensive multi-dimension engine review (6 dimensions × adversarial confirm; 1 refuted). The review specifically targeted **cross-cutting/composition** bugs the per-component reviews couldn't see — and found a real one.

## The load-bearing fix: complete-or-fail honesty
The resolver built `Completeness` from the **raw** record count but delivered + hashed the **normalized** records. A connector that filtered in `Normalize` would ship a manifest with a **false count**, and `Verify` couldn't catch it (re-derivation used the same wrong formula → both sides consistently wrong).

**Fix:** `Normalize` MUST be record-count-preserving — a connector that drops records filters in `Retrieve`, where the drop is reconciled against the source's authoritative total (so `Completeness` stays honest). Enforced via a `checkedNormalize` helper at all three call sites with a **loud refusal**. `servePinned` now builds `Completeness` from the delivered normalized count; `serveFresh` also validates the content-addressed round-trip preserves the count.

Plus `contract.SetReproducible` now gates on `Completeness.Reconciled()` (state **and** count equality) instead of `IsComplete()` — a no-op for valid `NewComplete` manifests, hardening against tampered Complete states (the one deliberate, safe frozen-contract strengthening).

## Snapshot store
- `SnapshotManifest.validate` rejects **`FormatVersion` drift** loudly (was silent) and guards the chunk-length `int64` sum against **overflow**.
- `Store.Resolve`/`ResolveLatest` hold the mutex **through the manifest fetch**, closing a **TOCTOU** where a concurrent GC could delete the manifest between the index read and the fetch. (Documented: read-serialization is fine for the fast FS backend; a future high-latency backend may want non-blocking re-validate-after-fetch; `readChunks` remains a known GC-coordination item — loud `ErrNotFound`, never corruption.)

## Tests + hygiene
New resolver regression tests for previously-untested error paths: `Plan` error, `Retrieve` error, governor-acquire failure, non-finite-float rejection, and the record-count-preserving refusal. Plus a `gofmt` cleanup of 4 pre-existing dirty files.

## Refuted (1)
A claimed idgraph/canon sort conflict — correctly dismissed; the canon candidate tie-break already provides a total order.

## Verification
`go build` / `go vet` / `gofmt` clean; **`go test ./... -race` green** across every package (including `connectors/pdb`). Dual adversarial review of the fixes (correctness + regression-safety) passed with **zero findings**; author-gated independently.

Recommend merging this **before** PR #1/#2 (it's the foundation), though they don't conflict (PDB touches `connectors/`, IDL touches `idl/`).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
