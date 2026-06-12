## What
Freezes the **IDL contract** (`idl/`) — the single source of truth from which the CLI, MCP, and REST surfaces are generated. This is the **surfaces-track unblocker**: the code generators and surface handlers build against this frozen contract (and can now fan out in parallel, each testable against the `MockConnector` with no real connectors).

## The contract
- **Registry** (`idl/spec.go`) — the 8 verbs (`catalog/search/get/resolve/estimate/export/jobs/verify`) with per-surface names (`CLIName`/`MCPToolName`/`RESTMethod`+`RESTPath`), **hand-written** typed request/response shapes mapped field-by-field to the frozen contract types, and the applicable error set per verb. `idl.Version` pinned to `contract.ManifestSchemaVersion`.
- **Error model** (`idl/errors.go`) — a frozen string `Code` vocabulary in three bands: local validation (`BAD_ENUM`/`UNKNOWN_FIELD`/`INVALID_FILTER`, raised *before* any upstream call) + **one code per resolver/verify sentinel (all 22 covered)** + an `INTERNAL` fallback. `Translate(err)` is **total**: `errors.As` passthrough for local errors, `errors.Is` matching (so `%w`-wrapped sentinels resolve), nil/unknown → `INTERNAL`. `idl.Error` implements `error`+`Unwrap` so `errors.Is` survives translation. → every surface emits the **same code for the same condition**.
- **Wiring seam** (`idl/seam.go`) — the `ResolverProvider` interface + the documented 5-step `SurfaceHandler` pattern (parse → validate-vs-catalog → coerce to `NormalizedQuery` → `Resolve`/`Verify` → translate+render). Interface/doc only; the concrete provider is the surfaces track.
- **Parity anchor** (`CanonicalJSON` + `testdata/registry.golden.json`) — a deterministic JSON serialization of the registry **spec structure** (verbs + ordered field lists + error codes; no maps, no code text — the design's drift-resistant mitigation) pinned to a checked-in golden, so any verb/field/error drift **fails the build**.

## Verification
- **18 tests under `-race`**, all green: registry completeness (8 verbs) + per-surface name uniqueness + sentinel-coverage (every resolver `Err*` → distinct non-fallback code) + translator totality (nil/wrapped/passthrough/unknown) + golden parity + determinism (16× identical).
- `go build` / `go vet` / `gofmt` clean; full repo green; **no frozen-contract file modified**.
- **Dual adversarial review** (contract-fit + completeness/parity) passed with **zero findings**; author-verified the registry + error translator.

## Deferred to the surfaces track (documented, not faked)
- `idl/gen` code generators, the generated CLI/MCP/REST handlers, the concrete `ResolverProvider`, and the cross-surface parity test — all build against this frozen IDL.
- IDL-level shape placeholders pending surfaces: REST path params (static body/query only for now), async job lifecycle (opaque `job_id` + state), multi-source resolve, pagination metadata.

Once merged, the surfaces (REST → CLI → MCP) fan out in parallel against this contract.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
