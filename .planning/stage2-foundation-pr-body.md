## Stage 2 Foundation — the single-trunk base the 3 surface worktrees fork from

Builds the shared layer every surface (MCP/CLI/REST) depends on, off the frozen `idl/`. No surface handlers yet — those are the next 3 parallel worktrees that fork from this once merged.

### What's in it
- **`idl/fields.go`** — exported `idl.Fields`: ONE reflection path now shared by `CanonicalJSON` and the generators (they can't disagree about the field set). The `spec.go` refactor is additive — the registry golden is **byte-identical / untouched**.
- **`engine/resolver/estimate.go`** — additive `Resolver.Estimate(ctx, q)` (Plan-only: no Retrieve, no snapshot write; reuses the `ErrUnknownSource` sentinel). Gives the `estimate` verb an engine path. The one engine-touching change, confirmed with the founder.
- **`surface/provider`** — concrete `idl.ResolverProvider` (`*provider.Engine`): builds the `*resolver.Resolver` **once** from 10 `//go:embed`ed connector specs via a registration table keyed by spec id. Ships an exported `provider.MockConnector` + `provider.NewMock` test provider (fills the gap that the engine's `mockConnector` is unexported) so all three surfaces test with zero network.
- **`surface/core`** — ONE `*core.Handler` implementing the 8-verb `idl.SurfaceHandler` (the frozen 5-step pattern): `validateVsCatalog`, per-verb `coerce`, `StatusFor`, `Translate`. Surfaces become ~100-line parse+render adapters → cross-surface error-code parity is true *by construction*.
- **`idl/gen` + `cmd/pinakes-gen`** — deterministic hybrid generators emitting the three machine-shaped descriptors from the frozen Registry: MCP `inputSchema`, OpenAPI 3.1, and a self-contained CLI flag table. Byte-deterministic (ordered emission, no-escape, no clock); golden + 16×-determinism tests.
- **Seeded artifacts** — `mcp/gen_tools.json`, `api/openapi.json`, `cli/gen_flags.go` (the surface worktrees consume these read-only).
- Connector YAMLs relocated (`git mv`) to `surface/provider/specs/` as the single canonical embeddable home (they were not loaded by any code before).
- New dep: `gopkg.in/yaml.v3` (spec loading), centralized here so the worktrees never race the lockfile.

### Decisions baked in (founder-confirmed)
- Hand-rolled, zero-dep surfaces (only yaml added); `Resolver.Estimate` added now; `EngineVersion = "pinakes/0.1.0"`; `graph=nil` for v1; synchronous-only jobs/export (`jobs` returns a `not_implemented` stub, `export` an inline local-path `Location`).

### Review
- **Determinism lens** (adversarial Claude): SHIP, 0 findings.
- **Contract/completeness lens** (adversarial Claude): SHIP, 1 minor + 2 nits.
- **gpt-5.5 cross-model** (Sonnet→codex): caught **3 real generator majors** the Claude reviewers missed — HTML-escape discipline in `orderedObject.MarshalJSON`, GET verbs emitting no OpenAPI params, and response schemas mistyped as `string`. All fixed.
- 7 findings applied, 2 correctly rejected (an error-grouping suggestion that would invert the `idl/gen → surface/core` layering; a provisional export-path nit owned by the surfaces track).

### Gates (personal, post-fix)
`gofmt -l .` clean · `go vet ./...` clean · `go build ./...` clean · `go test ./... -race -count=1` **green** (incl. new `idl/gen`, `surface/core`, `surface/provider`) · registry golden `git diff` empty.

### Deferred to the surfaces track (not blockers)
Real export `Location` scheme; optional OpenAPI error-grouping-by-HTTP-status (needs a neutral home for the status map to avoid the layering inversion).
