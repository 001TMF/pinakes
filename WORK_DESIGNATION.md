# Work Designation — two agents, one repo, clean seam

> **Above all: quality, not speed.** No shortcuts, no stubs-that-lie, no "good enough." Every unit ships with tests that pass under `-race`, and correctness-critical code is adversarially verified (author ≠ verifier). Time is not a constraint; correctness is the only constraint.

Two agents build Provenir in parallel against a **frozen contract seam**. They never edit each other's packages; they meet only at two Go interfaces.

## The two streams

### Stream A — Core Build  ·  owner: **Claude (this agent, "core")**
The engine and everything that runs on it.
- **Engine spine:** `engine/contract` (FROZEN), `engine/canon` (done), `engine/snapshot` (done), `engine/governor` (**in progress — I own this**), `engine/idgraph`, `engine/resolver` (+ `verify()`), manifest service.
- **Connector framework + biology connectors:** `connectors/` — NCBI Virus, PDB, AlphaFold, Ensembl, UniProt, … (the whole biology domain).
- **Surfaces:** `cli/`, `mcp/`, `api/`, `idl/` — one IDL → CLI flags + MCP tools + OpenAPI, built in Stage 2.
- **Literature domain *record type & engine wiring*:** `literature/` — the `PaperRecord`/`FigureRef` types (done) and the code that stores/serves them *through the engine* (snapshot store + manifest + surfaces). I own the **shape**; Stream B owns the **ingestion that fills it**.
- **Catalog, BioRetrievalBench, semantic canaries, signed-release plumbing (the build side).**

### Stream B — Ingestion & Cloud  ·  owner: **the other agent ("ingest-cloud")**
Everything that runs *outside* the binary: getting data in, and standing the service up.
- **arXiv ingestion/conversion pipeline:** pull the corpus from arXiv's S3 (requester-pays, us-east-1), LaTeX→markdown (CPU, ~90%) + PDF→markdown OCR fallback (GPU, ~10%), extract figures, and **emit `literature.PaperRecord`s + figure bytes** into the snapshot store. (`ARXIV.md` §3, §6.)
- **Snapshot store cloud backend:** implement `snapshot.Backend` for **Cloudflare R2 / S3** (`engine/snapshot/backend.go` is the exact interface). The local FS backend already ships; this is a drop-in.
- **All cloud / hosting / deploy:** GCP (Cloud Run + Cloud SQL), Cloudflare (R2 + Pages), AWS Open Data registration, CI/CD infra, the cost model. (`ARXIV.md` §6; `BUILD_ROADMAP.md` Stage 2b/4.)

## The seam — exactly two contracts (both already in the repo)

Stream B implements *against* these; Stream A owns and may evolve them (with notice). Neither contract requires the other agent to read Stream A's internals.

1. **`snapshot.Backend`** (`engine/snapshot/backend.go`) — the object-store interface. 5 methods, content-addressed by lowercase-hex SHA-256, concurrency-safe, with `*OpStats` per-op accounting:
   ```go
   Put(key string, content []byte, st *OpStats) (alreadyExisted bool, err error)
   Get(key string, st *OpStats) ([]byte, error)
   Has(key string, st *OpStats) (bool, error)
   List(st *OpStats) ([]string, error)
   Delete(key string, st *OpStats) error
   ```
   The R2/S3 backend lives in its **own package** (e.g. `engine/snapshot/r2backend` or `ingest/r2`) and is selected at runtime. It must never weaken the content-addressing invariant (bytes must hash to their key; mismatch → `ErrCorrupt`, loud).

2. **`literature.PaperRecord` / `FigureRef`** (`literature/doc.go`) — the document record shape the converter must produce: version-pinned `arxiv:<id>@v<n>`, markdown body, ordered `[]FigureRef` (each `sha256:` + media type + caption — **never inline bytes**), per-paper `License`/`Attribution`, and `ConverterVersion` (pin the converter so a change is detectable, same discipline as `SerializerVersion`). Figure bytes go into the snapshot store at `sha256(bytes)`; the record carries only the hash.

## Directory ownership (hard rule — CI will enforce on merge)

| Path | Owner | Other agent |
|---|---|---|
| `engine/**`, `connectors/**`, `cli/ mcp/ api/ idl/**`, `schema/**` | **A (core)** | do **not** edit |
| `engine/contract/**`, `idl/**`, `schema/manifest.schema.json` | **FROZEN** | nobody edits (see `CONTRACTS.md`) |
| `literature/doc.go` (the record type) | **A (core)** | read-only; propose changes via the seam |
| arXiv converter, R2/S3 backend pkg, `ingest/**`, `deploy/**`, cloud config | **B (ingest-cloud)** | A does not edit |
| `ARXIV.md` (design), `REHOSTING.md` | shared read; **B** maintains arXiv cost/ingest sections | |

## Branch / worktree strategy

- **A (core)** works on `main`.
- **B (ingest-cloud)** works in a **git worktree on its own branch** (`feat/ingest-cloud`), branched from the latest `main` checkpoint, and opens PRs back. A worktree shares the repo but isolates the working tree, so the two agents never collide on files.
- The seam contracts (`snapshot.Backend`, `literature.PaperRecord`) are committed on `main`; B branches from a commit that includes them.
- Merges: B's PRs are reviewed against the directory-ownership rule; any PR touching a Stream-A or FROZEN path is rejected.

## Quality bar (both streams)

- Every package: `go build ./... && go vet ./... && go test ./... -race -count=1` green. No skipped tests, no `t.Skip` to dodge a hang — a hanging test is a *bug in the test* (make it deterministic; for time, use a virtual clock; always run with `-timeout`).
- Correctness-critical code (determinism, completeness, the converter's fidelity) gets an **independent adversarial verifier** — a second agent that tries to break it, in its own worktree, with no shared scratchpad.
- No silent failure. Ever. Complete-or-fail, corrupt-or-loud, verify-or-reject.
- The seam is sacred: if a contract needs to change, it changes in one place (Stream A) with notice, never forked.
