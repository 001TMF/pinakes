Keeps this repo to the **downloadable engine**. Removes the hosted-service remnants the cloud-remnants audit found (`.planning/cloud-remnants-audit.md`), each verified safe in the `pinakes-cloud` repo first.

## Removed
- **`web/index.html`** — the *stale* hosted signup/pricing landing page (top of file is literally marked `STALE … rebuild in Stage 2b`). The live site is in pinakes-cloud (`web/` + `app/`, fuller + newer).
- **`outreach/`** (4 files) — NCBI/EBI pooled-key permission drafts + the rehosting/biosecurity/DUA counsel brief. **Relocated to pinakes-cloud** (`outreach/`, commit `f9782dc`) before removal here.
- **`coverage.html`** — a tracked `go tool cover` artifact; `git rm --cached` + added to `.gitignore` (which ignored `*.out` but not `coverage.html`).

## Build-safety
- `go build ./...` unaffected; no engine package imports `web/` or `outreach/`.
- `go.mod` has a single external dep (`golang.org/x/text`); no cloud SDKs, no hosted server, no ingestion code.

## Deliberately NOT changed
- Engine surfaces `cli/`, `mcp/`, `api/` — these are the **user end**, kept.
- Planning docs (REHOSTING/ARXIV/FOUNDER_ACTIONS/PRD/…) — left **intact**; they're build-time context, excluded from the shipped engine at packaging, so their cloud content never ships.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
