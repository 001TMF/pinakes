## What
The **first L2 connector** (`connectors/pdb`) and the **reference pattern** the 9-source domain-connector wave copies. Implements the frozen `contract.Connector` over the two RCSB APIs (Search + Data) with one added seam — an injected `httpDoer` — so `Retrieve` is hermetically testable with **zero network in CI**.

## Determinism (the non-negotiable rule)
The logical-record hash depends **only** on the verbatim `/core/entry` Raw bytes:
- `Plan` **forces** `sort_by: rcsb_id asc` + `results_content_type: experimental` (RCSB's default relevance `score` sort is non-deterministic).
- The Search response (volatile `query_id`/`score`) is **never** the `RawRecord` — only `/core/entry` bodies are; only `total_count` + identifiers are decoded.
- `Normalize` decodes Raw with `json.Number` over **stable** entry paths, sorts every emitted slice by a Raw-derived key, and derives `SourceVersion` from the data (`max(initial_release_date)`), never the clock.
- `FilterSemantics.Hash` = `canon.HashBytes` over an **ordered** rule slice (never a Go map).

## Complete-or-fail + Governor
`NewComplete` is only ever called when `fetched == authority` **and** the total was stable across the walk; a 404/missing entry or mid-walk count mutation downgrades to `BestEffort` with a reason (**never a false Complete**). The Governor is driven via `AcquireWithOutcome` on every call (429→Throttled+backoff, 5xx/transport→Failed, 204/404→Success).

## Verification
- **23 tests under `-race`**, all green (the 16 design tests + 7 hardening). End-to-end gate clones the resolver's **byte-identical-twice** + tamper-refusal + best-effort-not-reproducible proofs.
- Fixtures captured **live from RCSB** (real 4HHB/1MBN values); golden logical-record hash pinned (`testdata/expected_hash.txt`).
- **Dual adversarial review** (determinism + correctness lenses) passed with **zero findings**; reviewed line-by-line by the author too.
- `go build` / `go vet` / `gofmt` clean; full repo green; hash stable across 3 fresh runs.

## Honest deferrals (documented in code, not faked)
- **UniProt/source-organism cross-ref edge → v1.1** — lives on `/core/polymer_entity`, not the entry record. Real fixture captured (`P69905`, taxon 9606) but not wired; the spec lists the identifiers but v1 emits no idgraph edge yet.
- **`FilterSemantics.BenchmarkVerified = false`** until the network-gated live BioRetrievalBench confirms the encoded filter rules match the RCSB web UI (founder action, never in CI).
- `upstream_limit rps:5/burst:10` is a conservative guess — RCSB publishes no numeric limit.

This is the pattern the connector fan-out clones; once merged, the 9-way wave proceeds (each its own branch + adversarial verifier + PR).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
