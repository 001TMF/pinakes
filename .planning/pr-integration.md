## Stage 2 capstone — the single `pinakes` binary + cross-surface parity proof

The final Stage 2 piece: wires the three merged surfaces into one runnable binary, and proves they can't drift.

### `cmd/pinakes/main.go` — the single static binary
Builds **one** `provider.NewEngine` (the only place the provider — and the 10-connector import graph — is pulled in) and **one** shared `core.Handler`, then dispatches:
- `pinakes mcp` — stdio MCP server (north star), JSON-RPC over stdin/stdout
- `pinakes serve [-addr]` — local REST surface, loopback-only
- `pinakes <verb> [flags]` — a CLI verb from the frozen registry
- unknown/empty → usage, exit 2

Args are validated **before** the engine is built (a bad config can't mask the help path); `SIGINT`+`SIGTERM` drive graceful shutdown; clean shutdown exits 0.

### `parity/conformance_test.go` — the cross-surface parity proof
The capstone of the hybrid-codegen design. Two layers, both against the **one** frozen `idl.Registry` (repo root located via `runtime.Caller`, not cwd):
1. **Drift guard** — `gen.MCP/OpenAPI/CLIFlags(reg)` reproduce the checked-in `mcp/gen_tools.json` / `api/openapi.json` / `cli/gen_flags.go` **byte-for-byte**.
2. **Cross-surface projection** — each descriptor is parsed back to a per-verb view {per-surface name; request field json-names (declaration order); error codes; operationId} and asserted equal to `gen.VerbView(reg)`. A missing verb, renamed field, dropped error code, or renamed `operationId` on **any** surface fails — and names which surface drifted.

**Proven non-vacuous** by the build agent tampering disposable `/tmp` copies: dropping a field from `openapi.json`, renaming `pinakes_get`→`pinakes_fetch` in `gen_tools.json`, and removing a CLI flag each independently failed the test.

### Review
2 adversarial Claude lenses → **ship**; gpt-5.5 cross-model raised 3 binary hardening hypotheses (SIGTERM, validate-before-build, clean-shutdown exit) — all verified **already handled** in the final code (corroborated by the contract reviewer's runtime check).

### Gates (personal)
`gofmt`/`vet` clean · `go build ./...` + binary build · `go test ./... -race` **green** (29 pkgs incl. `parity`) · **binary smokes offline**: `pinakes catalog` lists 10 sources; `pinakes mcp` → `initialize` + `tools/list` (8 tools), exit 0.
