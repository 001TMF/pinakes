# RESUME — core-build agent handover (read this first after a compaction)

> You are the **core-build agent** for **Pinakes** (name LOCKED; see naming below). Your charter: build the engine + biology-database integration + surfaces, to **final state**, **quality over everything** (not speed, not cost). A second agent owns arXiv ingestion + all cloud/hosting (`WORK_DESIGNATION.md`). Resume **full steam, orchestrating with Workflows**.

## What Pinakes is (one breath)
One Go engine that gives AI agents **deterministic, verifiable** access to data across domains. Same query → byte-identical normalized records, **complete-or-fail-loudly**, every result ships a re-runnable provenance **manifest** + `verify()`. **1 engine → 3 surfaces (CLI · MCP · REST, one IDL) → 2 domains (biology = ~60 connector sources; literature = arXiv, its own record type).** North star: Anthropic *"agents in biology"* — the Ebola 106/15/5 failure; viral demo = reproduce it deterministically.

## Read these (in order)
`DECISIONS.md` (all locked calls F1–F11, X1–X9) · `BUILD_ROADMAP.md` (stages → orchestration primitives) · `CONTRACTS.md` (freeze policy + canonical-serialization spec) · `ARXIV.md` (literature domain) · `WORK_DESIGNATION.md` (the two-agent seam) · `REHOSTING.md` (per-source rehost rights).

## State of the build (update this as you go)
**Committed on `main`:**
- Stage 0A — contracts **FROZEN** (`engine/contract`), canonical hasher (`engine/canon`). 59 tests; adversarial review caught+fixed 2 real determinism bugs.
- Stage 0B(part) — **snapshot store** (`engine/snapshot`): content-addressed + content-defined chunking + GC; passes `-race`. The `Backend` seam is here.
- **Governor** (`engine/governor`): **DONE — hardened + twice adversarially reviewed.** 69 tests, 93.3% coverage, green under `-race -count=3` and the no-race flake path 0/6. Bounded virtual-clock pump (never wall-clock waits; the prior stall scenario now runs ~10ms deterministically). Real bugs found+fixed by the review: reserve busy-spin → then a reserve free-starvation bug → now a **work-conserving free-class rate cap** (horde protection bare WFQ can't give); **true proportional WFQ** (normalized deficit credit, 4:1); **feedback-complete contract seam** (additive `AcquireWithOutcome`/`ReportFunc` so connectors drive adaptive 429 + breaker — was a CRITICAL gap); `On429:"fail"`; atomic Permit guard; weight>burst guard. Commits 25b0cc1→a57f20a.
- arXiv integration: `literature/doc.go` (PaperRecord/FigureRef), `ARXIV.md`, F11/X9/§3b.

**NOT done (your critical path, in order):**
1. **Identifier graph** (`engine/idgraph`) — versioned, snapshot-aware, as-of resolution, hybrid authority + conflict surfacing. Emits the FROZEN contract types: `contract.Ambiguity{Field,Candidates,ResolvedBy}` + `AmbiguityCandidate{Value,Source,SourceVersion,Confidence,ValidFrom,ValidUntil}`; stamps `Provenance.IdentifierGraphVersion`; query carries `IDs`/`AsOfSnapshot`/`ResolveTo` (contract/query.go). Design via a workflow design-panel first.
3. **Resolver + `verify()`** (`engine/resolver`) — complete-or-fail count reconciliation + manifest assembly; prove END-TO-END against a mock connector (query→complete→manifest→verify byte-identical; + failure cases: count mismatch fails, `latest`→reproducible:false, L1 never reproducible, multi-source partial).
4. **Stage 1 connectors** (depth-first, first wave = **10** per F4: NCBI Virus, NCBI E-utilities, PDB, AlphaFold, Ensembl, UniProt, PubChem, ClinVar, ChEMBL [copyleft-isolated], gnomAD [ODbL/proxy]) — prove the pattern + adversarial harness on the first 2–3, then worktree fan-out the rest, each PAIRED with an independent adversarial verifier. Gate: PDB verifies byte-identical twice.
5. **Stage 2 surfaces**: CLI/MCP/REST from one IDL + parity test. (cli/mcp/api/idl are empty placeholders now.)
6. Catalog gen, bench, canaries (2b/2c) → Stage 3 breadth factory → Stage 4 hosted/revenue → Stage 5 enterprise/compliance → **Stage 6 (LAST): literature/arXiv domain** (full-corpus rehost; ingest-cloud agent does conversion+hosting, core does the record-type + engine wiring). **arXiv ships LAST — never before biology.**

## How to resume (do this)
1. `export PATH="$PATH:/opt/homebrew/bin"` then `cd` repo; `go build ./... && go test ./... -race -count=1` to confirm green baseline.
2. **Launch a Workflow** for "Stage 0B remainder": phase 1 Governor-harden (guardrails above), phase 2 idgraph, phase 3 resolver+verify, phase 4 independent adversarial review. Sequential, single trunk (no worktrees — this is the spine). Each phase gated on its own `-race` tests; halt loudly on failure. Commit after the adversarial review passes.
3. Then Stage 1 connectors as a worktree fan-out with paired adversarial verifiers.
4. Keep `DECISIONS.md`/`BUILD_ROADMAP.md` current; commit at each green gate with the Co-Authored-By trailer.

## Orchestration doctrine (non-negotiable)
- **Contract-freeze before fan-out** (engine/contract, idl, schema are read-only).
- **Author ≠ verifier** for anything correctness-critical.
- Workflows for orchestration; sequential single-trunk for the spine, worktree fan-out for connectors, standing TeamCreate only at breadth (Stage 3).
- Determinism bugs are non-local — pin `SerializerVersion`, keep golden fixtures, bisect drift.

## Naming (LOCKED)
Name is **Pinakes** — from the Greek *Pínakes*, the catalogue of the **Library of Alexandria**, the first index of all knowledge — fitting for a deterministic, verifiable catalogue of knowledge for agents. It is domain-neutral (product spans biology + literature + future). Identity: domain **pinakes.ai** (`.com` taken) · CLI/pkg `pinakes` (free on PyPI + npm) · env `PINAKES_API_KEY` · key prefix `pk_live_` · **founder's personal GitHub** (no org) · Go module `github.com/pinakes/pinakes`. The code rename is **done**. Rejected along the way: Operon, Cistron/Regulon/Contig, Provenir, the truth/provenance cluster (collision-checked), the bio names (Cladon/Phylos/Cladine), and runner-up Pinakon (had the `.com`; Pinakes won on meaning).

## Coordination facts
- **GitHub: github.com/001TMF/pinakes** (founder's personal account, PRIVATE). Remote `origin` wired, `main` pushed/tracking. Module path stays `github.com/pinakes/pinakes` (locked import-path identity, independent of the repo URL).
- Other agent = arXiv ingestion + all cloud (`WORK_DESIGNATION.md`); do not build hosting/ingest yourself.
- Founder-ops team (`founder-ops`) is idle, standing by to claim PyPI/npm names once the founder provides tokens.
- Open founder/counsel gates: X1–X9 in `DECISIONS.md` (none block the engine).
