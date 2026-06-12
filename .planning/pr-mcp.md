Hand-rolled stdio JSON-RPC 2.0 server (zero MCP-SDK dependency), a thin adapter over the shared `surface/core` handler. `tools/list` serves the seeded `mcp/gen_tools.json`; `tools/call` dispatches `pinakes_<verb>` → `core.<Verb>`, rendering `isError` from `idl.Error`.

**Review (determinism + contract Claude + gpt-5.5 cross-model) caught & fixed:**
- JSON-RPC `id:null` compliance on error/notification frames (dropped `omitempty`, coerce nil→null).
- **Content-Length DoS guard** (16 MiB) before allocation.
- Header-read bound (8 KiB running budget).
- Request-id type validation (string/number/null only → `-32600`).
- Required `job_id` refusal (`idl.CodeInvalidFilter`) in surface code, not the frozen core.
- 1 nit rejected: unknown-tool `-32602` is intentional and test-pinned.

`gofmt`/`vet` clean · `go test ./mcp/... -race` green · coexists green with cli/api (verified via local octopus integration).
