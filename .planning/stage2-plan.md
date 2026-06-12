# Pinakes Stage 2 (Surfaces) — Reconciled Build Plan

Status: implementation-ready. Synthesized from three proposals (minimal-machinery,
parity-maximal, testability-isolation). Every type/signature below was verified
against the merged Stage 1 repo on 2026-06-12.

---

## 1. Overview & topology

Stage 2 turns the frozen `idl.Registry` + the built `*resolver.Resolver` into three
thin surfaces (MCP, CLI, REST) behind ONE shared 5-step handler, plus a single
static `pinakes` binary. The in-process engine is the only topology in this repo;
the hosted REST deployment and the CLI's HTTP-to-cloud mode are a separate repo's
lane (out of scope).

Architecture (decided, reconciling all three proposals):

```
                         cmd/pinakes/main.go  (INTEGRATION — only package main)
                                  |
                 builds ONE provider.Engine (concrete idl.ResolverProvider)
                                  |
                     core.New(provider) -> ONE *core.Handler  (implements idl.SurfaceHandler)
                          /             |              \
                    mcp.Serve       cli.Run         api.Serve
                   (stdio JSON-RPC) (argv verbs)   (local net/http)
                    parse+render     parse+render   parse+render
```

Three structural decisions, taken from the proposals where they agree and resolved
where they conflict:

- **ONE shared `*core.Handler` implements `idl.SurfaceHandler` once** (all three
  proposals converge here). Surfaces are ~100-line parse+render adapters. This makes
  the cross-surface error/Code parity TRUE BY CONSTRUCTION (steps 2-5 are literally
  the same Go code path), which is minimal-machinery's central payoff and also
  satisfies parity-maximal's "the error model is identical on all three."
- **HYBRID codegen**: generate ONLY the three machine-shaped descriptors (MCP
  inputSchema, OpenAPI 3.1, CLI flag tables) deterministically from the Registry;
  hand-write the handler behavior. We adopt minimal-machinery's *scope* (do not
  generate a 4th "error-code catalog" artifact — error codes are already pinned by
  the Registry golden and surfaced through `idl.Translate`; a 4th generated artifact
  is machinery that does not pull its weight) but adopt parity-maximal's *rigor*
  (a single shared canonical encoder, all four-way projection asserted in the
  cross-surface test).
- **Provably-disjoint worktrees**: testability-isolation's carving — each surface
  owns exactly its own package dir (`mcp/`, `cli/`, `api/`) plus its checked-in
  generated artifact; Foundation owns everything shared; the binary + cross-surface
  test are a separate INTEGRATION unit. No two surface worktrees touch the same file.

### Naming decisions (resolving the three proposals' divergent package names)

The three proposals used different package names for the same concepts. Decided:

| Concept | Decided package | Rejected alternatives | Why |
|---|---|---|---|
| concrete provider | `surface/provider` | `engine/runtime`, `wiring` | Keep it OUT of `engine/` — the engine core's documented invariant is that it never imports `connectors` (resolver.go top comment). A provider that imports all 10 connectors must NOT live under `engine/`. `surface/` groups it with the shared handler. |
| shared handler | `surface/core` | `surfaces/core`, `surface` (flat) | `surface/core` reads cleanly and leaves room for `surface/provider` as a sibling. |
| generators | `idl/gen` | (all three agree) | `idl/doc.go` already reserves this exact path. It is library + `cmd/pinakes-gen` driver; NOT part of the runtime binary. |
| gen driver | `cmd/pinakes-gen` | (all three agree) | Foundation-owned; regenerates checked-in artifacts. |
| cross-surface test | `parity/` (top-level pkg) | `idl/gen/parity_crosssurface_test.go` | A top-level `parity/` package keeps the cross-surface test OUT of any surface worktree's dir (disjointness) and lets it import `mcp`, `cli`, `api`, `idl` simultaneously without an import cycle. minimal-machinery put it in `idl/gen`; that would force `idl/gen` to import the three surfaces, which inverts the dependency. Rejected. |

---

## 2. Concrete ResolverProvider design

Package `surface/provider`. Concrete type `*provider.Engine` with
`var _ idl.ResolverProvider = (*Engine)(nil)`. It exposes exactly the seam
(idl/seam.go): `GetResolver() *resolver.Resolver` and `Sources() []idl.SourceCatalogEntry`.
The resolver is built ONCE in `NewEngine`; both the `*resolver.Resolver` and a
pre-sorted `[]idl.SourceCatalogEntry` are cached on the struct (the seam mandates
build-once; the resolver "never mutates its own state after construction" so it is
safe to share across concurrent REST requests).

### 2.1 The connector-registration path (the load-bearing seam)

VERIFIED FACTS that drive this design:
- All 10 connectors expose `New(connectors.Spec, httpDoer) (*Connector, error)` with
  an *identical, structural* `httpDoer interface { Do(*http.Request) (*http.Response, error) }`
  that `*http.Client` satisfies. (grep over `connectors/*/`.)
- Each connector has `var _ contract.Connector = (*Connector)(nil)`.
- Connectors are NOT self-registering; there is no shared registry.
- Each connector hardcodes an internal `const sourceID` that MUST equal the yaml
  `id` AND the resolver source-map key (verified: pdb="pdb", ncbiprotein="ncbi-protein",
  ncbivirus="ncbi-virus", etc. — the internal const already matches the hyphenated
  yaml ids exactly). So the registry MUST key by `spec.ID`.
- Package import names differ from ids: `connectors/ncbiprotein` has id `ncbi-protein`,
  `connectors/ncbivirus` has id `ncbi-virus`. Only the import alias in the one
  registration file cares.

`provider/registry.go` — the ONE file that imports all 10 connector packages:

```go
package provider

import (
	"net/http"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/connectors/alphafold"
	"github.com/pinakes/pinakes/connectors/chembl"
	"github.com/pinakes/pinakes/connectors/clinvar"
	"github.com/pinakes/pinakes/connectors/ensembl"
	"github.com/pinakes/pinakes/connectors/gnomad"
	ncbiprotein "github.com/pinakes/pinakes/connectors/ncbiprotein"
	ncbivirus "github.com/pinakes/pinakes/connectors/ncbivirus"
	"github.com/pinakes/pinakes/connectors/pdb"
	"github.com/pinakes/pinakes/connectors/pubchem"
	"github.com/pinakes/pinakes/connectors/uniprot"
)

// build adapts a typed connector constructor to the contract.Connector seam.
// *http.Client satisfies every connector's structural httpDoer.
type build func(s connectors.Spec, hc *http.Client) (contract.Connector, error)

type entry struct {
	build       build
	specVersion string // pinned per-connector spec version stamped into the manifest
}

// registry is keyed by spec.ID (the yaml id == the connector's internal const id).
// Ordered comment for human review; iteration is always over a sorted spec slice.
var registry = map[string]entry{
	"alphafold":    {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return alphafold.New(s, hc) }, "alphafold/1.0.0"},
	"chembl":       {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return chembl.New(s, hc) }, "chembl/1.0.0"},
	"clinvar":      {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return clinvar.New(s, hc) }, "clinvar/1.0.0"},
	"ensembl":      {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ensembl.New(s, hc) }, "ensembl/1.0.0"},
	"gnomad":       {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gnomad.New(s, hc) }, "gnomad/1.0.0"},
	"ncbi-protein": {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbiprotein.New(s, hc) }, "ncbi-protein/1.0.0"},
	"ncbi-virus":   {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbivirus.New(s, hc) }, "ncbi-virus/1.0.0"},
	"pdb":          {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pdb.New(s, hc) }, "pdb/1.0.0"},
	"pubchem":      {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pubchem.New(s, hc) }, "pubchem/1.0.0"},
	"uniprot":      {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return uniprot.New(s, hc) }, "uniprot/1.0.0"},
}
```

The `specVersion` constants mirror the e2e tests' convention (pdb e2e uses
`"pdb/1.0.0"`). A Foundation test asserts `registry` key set == loaded yaml id set
(no missing/extra factory) — parity-maximal's "factory drift" mitigation.

### 2.2 Spec loading (`provider/load.go`)

DECIDED: `//go:embed` the yaml + parse with `gopkg.in/yaml.v3` at startup. This is
the reconciliation of the three proposals' split:
- minimal-machinery proposed embed+generate a Go-literal specs table (dep-free) OR
  runtime yaml; testability-isolation/parity-maximal proposed embed + runtime yaml.
- DECISION: embed the yaml files into the `provider` package via `//go:embed
  *.yaml` (copied/symlinked under `provider/specs/` at Foundation time — see open
  question) and parse with `gopkg.in/yaml.v3`. Rationale: (a) the single-static-binary
  mandate requires the specs be IN the binary, so embed is non-negotiable; (b) yaml
  is already the single source of truth and `connectors.Spec` has `yaml:` tags on
  every field — adding a generated Go-literal table is a 4th generated artifact and
  a second source of truth, which fights minimal-machinery's own "nothing generated
  that can be written once" principle. The one new dep (`gopkg.in/yaml.v3`) is
  accepted and centralized in Foundation's go.mod. It is the FIRST and only new
  runtime dep the provider needs.

```go
//go:embed specs/*.yaml
var specsFS embed.FS

func LoadSpecs() ([]connectors.Spec, error) {
	entries, _ := fs.Glob(specsFS, "specs/*.yaml")
	sort.Strings(entries) // deterministic order
	out := make([]connectors.Spec, 0, len(entries))
	for _, p := range entries {
		b, err := specsFS.ReadFile(p)
		if err != nil { return nil, err }
		var s connectors.Spec
		if err := yaml.Unmarshal(b, &s); err != nil { return nil, fmt.Errorf("provider: %s: %w", p, err) }
		if err := s.Validate(); err != nil { return nil, err } // frozen validator, fails closed
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
```

### 2.3 The five `resolver.NewResolver` inputs (exact, verified)

`resolver.NewResolver(sources map[string]Source, gov *contract.Governor, store *snapshot.Store, graph *idgraph.Graph, engineVersion string) *Resolver` (verified signature, resolver.go:64).

`NewEngine(cfg Config)` assembles them ONCE:

1. **sources** `map[string]resolver.Source` keyed by `spec.ID`:
   ```go
   maturity, _ := contract.ParseMaturityLevel(spec.Maturity) // Validate already proved ok
   conn, err := registry[spec.ID].build(spec, httpClient)
   src := resolver.Source{
       ID:                   spec.ID,
       Connector:            conn,
       Maturity:             maturity,
       License:              spec.ContractLicense(), // existing method, returns contract.License
       ConnectorSpecVersion: registry[spec.ID].specVersion,
   }
   ```
2. **gov** `*contract.Governor`:
   ```go
   g, err := governor.NewFromSpecs(specs, cfg.ReserveFraction) // verified sig: ([]connectors.Spec, float64, ...Option)
   gov := g.Bind(cfg.Tenant, governor.Free, governor.Interactive) // verified: Bind(string, Tier, Priority) *contract.Governor
   ```
   The in-process binary uses one default tenant, `Free` tier, `Interactive`
   priority. (Verified const names: `governor.Free`, `governor.Interactive` —
   the proposals' `TierFree`/`PriorityInteractive` are WRONG; the actual constants
   are `Free`/`Paid`/`Enterprise` and `Batch`/`Interactive`.)
3. **store** `*snapshot.Store`:
   ```go
   store, err := snapshot.NewStore(cfg.StateRoot) // VERIFIED: returns (*Store, error) — NOT single-return as proposals wrote
   ```
   `cfg.StateRoot` defaults to `<os.UserCacheDir>/pinakes`.
4. **graph** `*idgraph.Graph`: **nil for v1.** resolver.go explicitly accepts nil
   "if no query uses as-of identifier resolution," and `stampGraph` is a no-op when
   `graph == nil`. Record-level idgraph edge resolution is documented as deferred
   past Stage 1 (resolver.go `stampGraph` comment). A loaded `idgraph.Build(...)` is
   a later additive step. (Open question to founder below.)
5. **engineVersion** `string`: a single pinned `provider.EngineVersion` const
   (provider/version.go), stamped into every manifest and re-checked at Verify.
   Stable and deliberate (a change invalidates every prior manifest via
   `ErrEngineMismatch`). Open question below for the canonical token.

### 2.4 Sources() assembly

From the same `[]resolver.Source`, build one `idl.SourceCatalogEntry` per source,
sorted by SourceID once at construction, returned as a defensive copy:

```go
idl.SourceCatalogEntry{
    SourceID:  src.ID,
    Maturity:  src.Maturity,
    License:   src.License,
    Semantics: src.Connector.FilterSemantics(), // contract.SemanticsSpec
}
```

This is exactly the split documented in seam.go (maturity/license from the
resolver.Source, Semantics from the Connector interface).

### 2.5 MockConnector test provider (FOUNDATION must ship this)

VERIFIED GAP: the engine's `mockConnector` is unexported (only in
`engine/resolver/mock_test.go`); `engine/contract` has NO exported MockConnector.
There is also NO exported in-memory snapshot backend (`memBackend` lives only in
test files: `engine/snapshot/membackend_test.go` and `connectors/pdb/e2e_test.go`).

So the Foundation ships an EXPORTED deterministic fixture, used by all three surface
test suites and the parity test:

- `provider/mockconn.go`: `provider.MockConnector` — a tiny deterministic
  `contract.Connector` (fixed `RecordSet`, real `FilterSemantics()` returning a
  `SemanticsSpec` with a couple of `SemanticField`s incl. operators + a closed
  `Enum`, so validate-vs-catalog is exercisable). Models `mock_test.go`'s
  `mockConnector` but exported and standalone.
- `provider/mock.go`: `provider.NewMock(t testing.TB, sources ...MockSource) *Engine`
  builds an `*Engine` whose resolver is constructed via the SAME
  `resolver.NewResolver(...)` call as `NewEngine`, but with:
  - sources from the in-memory `MockConnector` (no real connectors, no yaml, no
    registration table, no network),
  - `gov := contract.NewGovernor("test", nil)` (nil-hook governor grants immediately
    — exactly what `connectors/pdb/e2e_test.go testGovernor()` uses),
  - `store, _ := snapshot.NewStore(t.TempDir())` (FS-backed over a temp dir; one
    Store per root per the documented constraint; fresh dir per test keeps it
    -race clean). We deliberately do NOT export a mem backend in Stage 2 — `NewStore`
    over `t.TempDir()` is sufficient and avoids a second new exported type.
  - `graph = nil`, `engineVersion = provider.EngineVersion`.

Because prod `NewEngine` and `NewMock` converge on the identical
`resolver.NewResolver(...)` call, the surfaces cannot drift in engine construction.

---

## 3. Hybrid generator design (`idl/gen`)

Library package + `cmd/pinakes-gen` driver. Reads ONLY `idl.NewRegistry()` (and per
the schema, the reflected request/response field lists). Generates the three
machine-shaped descriptors and nothing else. Does NOT generate handler bodies.

### 3.1 The shared field-reflection path (the single most important reuse)

Today `fieldList`/`canonicalField` are unexported in `idl/spec.go` and feed ONLY
`CanonicalJSON`. Foundation adds `idl/fields.go` exporting:

```go
// idl.Field is one request/response field: Go name + JSON name, declaration order.
type Field struct { Name, JSON string }

// idl.Fields reflects a struct exemplar's exported fields (json tag aware, "-" skipped).
func Fields(exemplar any) []Field { ... }
```

`spec.go`'s `fieldList` is refactored to call `idl.Fields` (mapping to its internal
`canonicalField`). This guarantees the generated schemas and the golden read the
field list through ONE code path — they cannot disagree about the field set. This
is the single change to the frozen `idl` package, and it is PURELY ADDITIVE (a new
exported helper + an internal refactor that leaves `CanonicalJSON`'s output
byte-identical, asserted by the unchanged `TestRegistryGoldenParity`).

NOTE on the reflection blast-radius risk (the contract's own risk note): promoting
the field list to public codegen widens reflection's reach — a struct-tag typo now
reshapes all three descriptors at once. Mitigation: the cross-surface parity test
re-derives `want` from the SAME `idl.Fields`, so any drift fails loudly; the golden
is regenerated deliberately, never blindly.

### 3.2 The shared projection (`idl/gen/view.go`)

A pure projection all three generators AND the parity test consume:

```go
type Verb struct {
	Name        string
	CLIName     string
	MCPToolName string
	RESTMethod  string
	RESTPath    string
	Request     []idl.Field // sorted? NO — declaration order (matches golden's fieldList order)
	Response    []idl.Field
	Errors      []string    // VerbSpec.Errors as stable code strings, declaration order
	Doc         string
}

func VerbView(reg *idl.Registry) []Verb // verbs sorted by Name
```

### 3.3 The three artifacts (generated from `VerbView` only)

1. **MCP tool descriptors -> `mcp/gen_tools.json`** (a single document
   `{"tools":[{name, description, inputSchema}...]}` ). One JSON Schema
   (draft-2020-12) per verb keyed by `MCPToolName` (`pinakes_search`, ...).
   `properties` derived from the verb's request `[]idl.Field`; Go kind -> JSON type
   (`string`->string, `int64`->integer, `bool`->boolean, `[]FilterInput`->array of
   the FilterInput object schema, `[]byte` (VerifyRequest.Manifest)->string with
   `contentEncoding: base64`). `description` = `VerbSpec.Doc`. Per-source filter
   enums/operators are NOT in the static schema (they are runtime/per-source from
   the catalog verb); the description points at `catalog` for per-source validation.
2. **OpenAPI 3.1 -> `api/openapi.json`**. `paths` from `RESTPath`, methods from
   `RESTMethod`, requestBody schema = request fields -> `components/schemas/<Verb>Request`,
   response schema = response fields -> `<Verb>Response`, error responses block from
   `VerbSpec.Errors` (each `Code` -> a documented response with the stable string).
   `info.version` = `idl.Version`.
3. **CLI flag/usage tables -> `cli/gen_flags.go`**. A `var flagSpecs = map[string][]flagSpec{...}`
   keyed by `CLIName`; one `flagSpec{Name, Type, Required, Help}` per request field
   (Name = kebab-cased json tag, deterministic; Type from Go kind; Help = json name
   + type, since field docstrings are not reflectable; verb-level usage = `VerbSpec.Doc`).

### 3.4 Deterministic emission (mirrors CanonicalJSON discipline exactly)

- Iterate verbs in name-sorted order; NEVER range a Go map into output. JSON Schema
  `properties` (an object) is emitted via an ORDERED key writer (a `[]kv` slice or
  ordered struct), preserving declaration order == the field order the golden
  records — never `map[string]any` (which would alphabetize and diverge from the
  golden's order). This is testability-isolation's and parity-maximal's shared
  determinism note.
- `json.Encoder` with `SetEscapeHTML(false)` + `SetIndent("", "  ")` — identical to
  `CanonicalJSON`.
- No wall-clock, no hostname, no absolute paths, no build info.
- The CLI `.go` artifact is run through `go/format.Source` in the generator so the
  bytes are gofmt-stable across Go versions; it carries a
  `// Code generated by idl/gen; DO NOT EDIT.` header. JSON artifacts skip templates
  (encode a sorted struct).

### 3.5 Golden tests (Layer A — per-artifact, in `idl/gen`)

`idl/gen/gen_golden_test.go`: `TestGenMCPGolden` / `TestGenOpenAPIGolden` /
`TestGenCLIGolden` assert the live generator output is byte-identical to the
checked-in artifact, regenerated only via `PINAKES_REGEN_GOLDEN=1` (the SAME env
convention `idl/parity_test.go` already uses). Goldens live in `idl/gen/testdata/`.
A determinism sub-test runs each generator 16x and asserts byte-stability (mirrors
`TestCanonicalJSONDeterministic`). A single `make regen` target regenerates the idl
golden AND all three artifact goldens atomically (parity-maximal's regen-ordering
mitigation), so a contributor cannot regenerate one and not the others.

DECISION on where the generated files live: they are CHECKED IN INSIDE the surface
package dirs (`mcp/gen_tools.json`, `api/openapi.json`, `cli/gen_flags.go`) because
the surface package consumes them, but Foundation produces the INITIAL versions and
the generator SOURCE is `idl/gen` (foundation-frozen before the surfaces fork). HARD
RULE: only `cmd/pinakes-gen` (Foundation) regenerates them; surface worktrees treat
the checked-in artifact as a READ-ONLY input. This is the disjointness guarantee:
Foundation commits the initial generated file into the surface dir; the surface
worktree owns/edits its hand-written code in that dir but never the `*_gen` file.
(This is the one place the three proposals disagreed on ownership; resolved in favor
of "Foundation seeds the artifact, surface owns the dir, regen is Foundation-only.")

---

## 4. Shared 5-step handler skeleton (`surface/core`)

ONE concrete `*core.Handler` holds an `idl.ResolverProvider` and implements
`idl.SurfaceHandler` (all 8 verbs). The three surfaces do NOT re-implement the 5
steps; they call this one core and only parse+render.

The 5 steps (verified against requests.go/responses.go/seam.go/resolver.go):

1. **PARSE** — surface-specific (lives in the surface adapter, NOT core). Decodes
   native input into the verb's idl request struct, then hands the populated
   `*idl.SearchRequest` (etc.) to core. Parse failure -> `idl.NewValidationError(CodeInvalidFilter, msg)`.
2. **validateVsCatalog** (`core/steps.go`, SHARED verbatim by search/estimate/export):
   `func validateVsCatalog(entry idl.SourceCatalogEntry, filters []idl.FilterInput) error`.
   Looks up the source via `provider.Sources()`; for each `FilterInput`: Field not in
   `Semantics.Fields` -> `CodeUnknownField`; Operator not in `SemanticField.Operators`
   -> `CodeInvalidFilter`; Value outside a closed `SemanticField.Enum` -> `CodeBadEnum`;
   value unparseable to `SemanticField.Type` -> `CodeInvalidFilter`. Pure function over
   the seam's catalog view; ZERO engine calls. Uses `idl.NewValidationError`.
3. **coerce** (`core/coerce.go`, one tiny function per verb-shape, SHARED) ->
   `contract.NormalizedQuery` per the frozen requests.go docstrings. Verified field
   mappings: `SourceID`->SourceID, `Filters`->[]contract.Filter, IDs->IDs,
   ResolveTo->ResolveTo, SnapshotVersion->SnapshotVersion, AsOfSnapshot->AsOfSnapshot,
   RequestedAssembly->RequestedAssembly, Limit->Limit, Cursor->Cursor,
   OutputFormat->OutputFormat, and `Operation` set per verb
   ("search"/"get"/"resolve"/"estimate"/"export"). catalog/jobs/verify skip coerce.
4. **resolveOrVerify** (SHARED): search/get/resolve/export call
   `provider.GetResolver().Resolve(ctx, q)`; verify `json.Unmarshal(req.Manifest)`
   -> `*contract.Manifest` then `provider.GetResolver().Verify(ctx, m)` (returns only
   error; nil == pass; `VerifyResponse.Verified = err == nil`). catalog reads
   `provider.Sources()`; jobs is a control-plane stub.
   **ESTIMATE is the documented exception** (see 4.1).
5. **translateAndRender** (translate SHARED; render per-surface): core sets
   `resp.Error = ptrTo(idl.Translate(err))` on the verb response and leaves result
   fields nil on error (the RENDER CONTRACT in responses.go). The Code is identical
   on all surfaces. Render differs only in the envelope:
   - REST: HTTP status via `core.StatusFor(code)` (a small map, owned by core/Foundation:
     validation codes (BAD_ENUM/UNKNOWN_FIELD/INVALID_FILTER) -> 400; UNKNOWN_SOURCE -> 404;
     SNAPSHOT_NOT_FOUND -> 404; drift/verify-refusal codes -> 422; INTERNAL -> 500) + JSON body.
   - MCP: tool result with `isError` + the response JSON.
   - CLI: JSON to stdout on success; `code: message` to stderr + nonzero exit on error.

`core.StatusFor` is owned by Foundation (`surface/core/status.go`) so REST cannot
drift from a hand-maintained copy. It is golden-tested alongside the OpenAPI error
responses (minimal-machinery's REST-status risk mitigation).

SHARED vs PER-SURFACE summary: shared (core) = validateVsCatalog, coerce,
resolveOrVerify, translate, StatusFor, and the entire 8-verb dispatch. Per-surface
(cli/mcp/api) = ONLY parse (native decode) and render (native envelope encode).

### 4.1 The ESTIMATE gap (decided, but flagged for founder confirmation)

VERIFIED BLOCKER: `*resolver.Resolver` exposes ONLY `Resolve` and `Verify` (grep of
all `func (r *Resolver)`). The estimate verb needs `contract.Connector.Plan(q)`
WITHOUT Retrieve (Plan returns `EstimatedRecords/EstimatedBytes/EstimatedSourceCalls`,
verified in `engine/contract/query.go`). But the seam (`idl.ResolverProvider`)
exposes neither the connector nor a Plan method, and `SourceCatalogEntry`
deliberately omits the Connector.

DECISION (Foundation owns this; it touches the engine spine): **add a thin
`func (r *Resolver) Estimate(ctx context.Context, q contract.NormalizedQuery) (contract.Plan, error)`**
to `engine/resolver/estimate.go` that looks up the source, calls
`src.Connector.Plan(q)` (no Retrieve), and returns the Plan. This is the minimal,
seam-preserving option: it keeps the provider seam unchanged (still just
`GetResolver()` + `Sources()`), and the handler's Estimate step calls
`provider.GetResolver().Estimate(ctx, q)` exactly like Resolve. The rejected
alternative — widening `idl.ResolverProvider` to expose `contract.Connector` — is
explicitly forbidden by seam.go's "wiring seam leakage" note. This is the ONE
engine-touching change in Stage 2; it is additive (a new exported method, no
signature change to existing methods) and must be in the Foundation PR so it is not
discovered mid-surface-track. **Founder confirmation requested** because it edits
the frozen-adjacent engine boundary.

---

## 5. Per-surface implementation notes

All three surfaces: a `switch` over verb name -> (decode req) -> `core.<Verb>(ctx, req)`
-> (encode resp). Each surface package imports only `idl` + `surface/core` (+ stdlib);
NONE imports `provider` or another surface. Each exposes a single entrypoint taking
`(ctx, *core.Handler, io...)` so the binary wires one core into all three.

### 5.1 MCP (north-star surface) — `mcp/`
- `mcp/server.go`: stdio JSON-RPC loop; `tools/list` returns the generated
  `gen_tools.json` tools; `tools/call` dispatches `name` -> `core.<Verb>`.
- `mcp/render.go`: tool-result envelope + `isError` mapping from `idl.Error`.
- DECISION: hand-roll the stdio JSON-RPC framing (stdlib `encoding/json` over
  stdin/stdout), zero MCP-SDK dependency, true to the minimal-machinery + locked-stack
  posture. (Founder steer requested below on dep-vs-control.)
- `mcp/gen_tools.json` (Foundation-seeded, checked in).
- Tests: `mcp/server_test.go` against `provider.NewMock`.

### 5.2 CLI — `cli/`
- `cli/root.go`: `Run(ctx, h *core.Handler, args []string) int` — dispatch
  `pinakes <verb>` -> core; returns exit code. (main() is INTEGRATION; cli only
  exposes `Run`.)
- `cli/parse.go`: stdlib `flag` decode using the generated `flagSpecs` table ->
  idl request structs.
- `cli/render.go`: stdout JSON on success / stderr + exit-code on error.
- DECISION: hand-rolled `flag` over the generated flag table; NO cobra dependency
  (matches the determinism/minimal-dep ethos; the generated table already supplies
  flag metadata so cobra buys little). (Founder steer requested.)
- `cli/gen_flags.go` (Foundation-seeded, checked in).
- Tests: `cli/cli_test.go` against `provider.NewMock`.

### 5.3 REST — `api/`
- `api/router.go`: stdlib `net/http` mux binding `RESTPath`/`RESTMethod` -> core.
- `api/handlers.go`: per-verb decode body/query -> idl request -> core ->
  `core.StatusFor(code)` + JSON. (api imports `core.StatusFor`; it does NOT own the
  status map.)
- `api/render.go`: the envelope (status + JSON body).
- `api/serve.go`: `Serve(ctx, h *core.Handler, addr string)` — local `http.Server`,
  bind-to-localhost, no auth (in-process topology only; hosted/auth is the other repo).
- `api/openapi.json` (Foundation-seeded, checked in).
- Tests: `api/api_test.go` against `provider.NewMock` (via `httptest`).

### 5.4 JOBS / EXPORT day-one behavior (decided, flagged)
- DECISION: Stage 2 is synchronous-only. `export` returns `Location` inline (a local
  file path) with empty `JobID`; `jobs` returns a fixed, parity-valid stub
  (`JobsResponse{JobID: req.JobID, State: "not_implemented"}` with no Error, so the
  parity test pins something real). The async lifecycle is deferred per requests.go.
  (Founder confirmation requested on the exact stub state token + export Location
  scheme.)

---

## 6. Cross-surface parity test (`parity/` — INTEGRATION unit)

Two layers, building directly on the existing `Registry.CanonicalJSON()` + golden.

**Layer A** = the per-artifact goldens in `idl/gen` (section 3.5): each generator's
output is byte-pinned. (These ship with the FOUNDATION + surface units, not here.)

**Layer B** = `parity/conformance_test.go` (lives in top-level `parity/` so it can
import `idl`, `idl/gen`, `mcp`, `cli`, `api` without a cycle and no surface owns it).
It does NOT diff JSON-against-JSON across surfaces (they have different shapes); it
PROJECTS each surface back to a canonical `VerbView` and asserts equality:

```
reg  := idl.NewRegistry()
want := gen.VerbView(reg)            // the authority

// (a) MCP: parse the checked-in mcp/gen_tools.json
//     tool name set == {VerbSpec.MCPToolName}; each tool's inputSchema.properties
//     keys == that verb's request field json-names; tool error enum == VerbSpec.Errors.
// (b) OpenAPI: parse api/openapi.json
//     path+method == RESTPath+RESTMethod; requestBody schema props == request fields;
//     response schema props == response fields; documented error codes == VerbSpec.Errors.
// (c) CLI: read cli.flagSpecs table
//     keys == {CLIName}; each command's flag set == request field json-names.
```

Assertions:
1. VERB SET identical across (a),(b),(c) and == the 8-verb registry set (== verbCount).
2. Per-surface NAMES match the Registry's CLIName/MCPToolName/RESTMethod+RESTPath.
3. REQUEST FIELD sets byte-identical per verb across all three.
4. ERROR CODE sets per verb identical across surfaces and == VerbSpec.Errors.
5. A drift guard: re-run all three `idl/gen` generators in-process and assert the
   bytes equal the checked-in `*_gen` artifacts (no stale generated surface code).
6. ERROR-RENDER parity (dynamic): feed a fixed list of resolver sentinels through
   `idl.Translate` and each surface's render, asserting an identical `idl.Code` lands
   in each native envelope.

Because every surface input is derived from the SAME `idl.Fields` and the test
re-derives `want` from the same Registry, the test is true by construction and fails
loudly the instant any generator drifts or a golden is stale. The existing
`TestRegistryGoldenParity` remains the contract-layer anchor underneath all of this.

---

## 7. Single-binary wiring (`cmd/pinakes/main.go` — INTEGRATION)

The ONLY `package main` (verified: no `cmd/` dir, no `main.go` exists today). ~30
lines, owned by INTEGRATION so no surface worktree touches it:

```go
func main() {
	prov, err := provider.NewEngine(provider.DefaultConfig()) // loads embedded yaml, builds resolver ONCE
	if err != nil { fatal(err) }
	h := core.New(prov) // the one idl.SurfaceHandler
	ctx := context.Background()
	if len(os.Args) < 2 { os.Exit(cli.Run(ctx, h, nil)) }
	switch os.Args[1] {
	case "mcp":   mcp.Serve(ctx, h, os.Stdin, os.Stdout)   // stdio MCP — NORTH STAR
	case "serve": api.Serve(ctx, h, addrFromArgs(os.Args)) // local REST
	default:      os.Exit(cli.Run(ctx, h, os.Args[1:]))    // pinakes <verb> ...
	}
}
```

All three subcommands wire over the SAME `core.Handler` over the SAME
`provider.NewEngine()` — one resolver construction, three renderers. `provider` is
imported in exactly ONE place: `cmd/pinakes/main.go`. The three surface worktrees
compile and test against `provider.NewMock` without ever touching the connector
import graph. This realizes the F2 "single static binary, MCP-as-same-binary" intent
with zero shared-file edits between surfaces.

---

## 8. The 5-PR sequence

| Step | PR | Branch from | Contains |
|---|---|---|---|
| P | (this plan) | — | `.planning/stage2-plan.md` |
| F | **Foundation** (single trunk) | Stage 1 main | `idl/fields.go`; `engine/resolver/estimate.go`; `surface/provider/*`; `surface/core/*`; `idl/gen/*` + `cmd/pinakes-gen`; the THREE seeded generated artifacts committed into `mcp/`,`cli/`,`api/`; `go.mod`/`go.sum` (yaml dep). Merges before any S. |
| S1 | **Surface-MCP** worktree | F | `mcp/server.go`, `mcp/render.go`, `mcp/server_test.go` (the seeded `mcp/gen_tools.json` is read-only input). |
| S2 | **Surface-CLI** worktree | F | `cli/root.go`, `cli/parse.go`, `cli/render.go`, `cli/cli_test.go` (seeded `cli/gen_flags.go` read-only). |
| S3 | **Surface-REST** worktree | F | `api/router.go`, `api/handlers.go`, `api/render.go`, `api/serve.go`, `api/api_test.go` (seeded `api/openapi.json` read-only). |
| I | **Integration** | F + S1 + S2 + S3 | `cmd/pinakes/main.go`; `parity/conformance_test.go`; `go.mod tidy`. Trivial merge. |

S1/S2/S3 run in parallel worktrees off the merged F branch.

---

## 9. Disjoint work-carving table

| Unit | Owned files/dirs (provably disjoint) | dependsOn |
|---|---|---|
| FOUNDATION | `idl/fields.go`; `engine/resolver/estimate.go`; `surface/provider/` (engine.go, registry.go, load.go, version.go, mock.go, mockconn.go, specs/*.yaml, provider_test.go); `surface/core/` (handler.go, steps.go, coerce.go, status.go, core_test.go); `idl/gen/` (view.go, fields-consume, mcp.go, openapi.go, cli.go, gen.go, gen_golden_test.go, testdata/); `cmd/pinakes-gen/main.go`; the seeded `mcp/gen_tools.json`, `cli/gen_flags.go`, `api/openapi.json`; `go.mod`, `go.sum` | Stage 1 (merged) |
| SURFACE-MCP | `mcp/server.go`, `mcp/render.go`, `mcp/server_test.go`, `mcp/testdata/` | FOUNDATION |
| SURFACE-CLI | `cli/root.go`, `cli/parse.go`, `cli/render.go`, `cli/cli_test.go`, `cli/testdata/` | FOUNDATION |
| SURFACE-REST | `api/router.go`, `api/handlers.go`, `api/render.go`, `api/serve.go`, `api/api_test.go`, `api/testdata/` | FOUNDATION |
| INTEGRATION | `cmd/pinakes/main.go`, `parity/conformance_test.go`, `parity/testdata/` | SURFACE-MCP, SURFACE-CLI, SURFACE-REST |

Disjointness proof: the three surface units touch ONLY their own package dir
(`mcp/` vs `cli/` vs `api/`), and never the seeded `*_gen` artifact in that dir (read-only).
`idl/gen` and `surface/*` are Foundation-frozen before the fork. `cmd/` and `parity/`
exist only in INTEGRATION. No file is owned by two units. `go.mod`/`go.sum` are
Foundation-only (no surface adds a dep), preventing the lockfile race.

---

## 10. Risks & mitigations

1. **ESTIMATE has no engine path.** `*resolver.Resolver` exposes only Resolve/Verify
   (verified). MIT: Foundation adds `resolver.Estimate(ctx,q)` (Plan-only, no
   Retrieve); seam unchanged. Founder confirmation (edits engine boundary).
2. **No exported mock connector / no exported mem backend.** `mockConnector` and
   `memBackend` are test-only (verified). MIT: Foundation ships `provider.MockConnector`
   + `provider.NewMock` using `snapshot.NewStore(t.TempDir())`. Without it each
   surface invents its own substrate and the parity test loses a shared base.
3. **No yaml parser in the module** (only `golang.org/x/text`, verified). MIT: add
   `gopkg.in/yaml.v3`, embed `provider/specs/*.yaml`, centralize in Foundation go.mod.
4. **Reflection is now load-bearing in three generators.** A struct-tag typo reshapes
   all three descriptors. MIT: cross-surface parity re-derives from the same
   `idl.Fields`; golden regenerated deliberately.
5. **Map-order / property-order in emission.** JSON Schema `properties` is an object;
   emitting from a Go map alphabetizes/leaks order. MIT: ordered key writer
   (declaration order), fixed indent, `SetEscapeHTML(false)`, `go/format.Source` for
   the `.go` artifact — exactly as CanonicalJSON does.
6. **Connector const id == yaml id == registry key is load-bearing.** Verified true
   today (incl. hyphenated `ncbi-protein`/`ncbi-virus`). MIT: a Foundation test
   asserts `registry` key set == loaded yaml id set; the resolver already refuses a
   `rs.SourceID != src.ID` mismatch loudly.
7. **EngineVersion / tenant are provider policy, not contract.** A careless
   EngineVersion bump invalidates every prior manifest at Verify (`ErrEngineMismatch`).
   MIT: one reviewed place (`provider/version.go` + `DefaultConfig`), stable across
   surfaces.
8. **REST status mapping is a new contract surface** not in frozen idl. MIT: lives in
   `surface/core/status.go` (Foundation-owned), golden-tested with the OpenAPI error
   responses so REST cannot drift.
9. **`snapshot.NewStore` returns `(*Store, error)`** (verified) and **governor consts
   are `Free`/`Interactive`, not `TierFree`/`PriorityInteractive`** — all three
   proposals had these wrong. Corrected throughout this plan.
10. **Single-Store-per-root.** `pinakes serve` is one process/one Store; test provider
    uses a fresh `t.TempDir()` per test for -race isolation.

---

## 11. Open questions for founder (deduped, north-star steers only)

1. **ESTIMATE path** — confirm adding `resolver.Estimate(ctx,q)` (Plan-only) to the
   engine spine is acceptable. It is the minimal seam-preserving option (the
   alternative leaks `contract.Connector` past the seam, which seam.go forbids), but
   it edits the frozen-adjacent engine boundary, so it is a founder/platform call.
2. **MCP transport** — hand-roll the stdio JSON-RPC loop (zero-dep, full control,
   north-star surface fully auditable) vs adopt a Go MCP SDK dependency? Plan
   currently assumes hand-rolled. Dep-vs-control steer.
3. **CLI framework** — hand-rolled stdlib `flag` over the generated table (near-zero
   deps) vs cobra? Plan assumes hand-rolled. Ergonomics-vs-deps steer.
4. **EngineVersion token** — the canonical `pinakes/<x.y.z>` string stamped into every
   manifest (a change invalidates all prior manifests at Verify). Needs a deliberate
   versioning decision, not a researchable one.
5. **idgraph at startup** — ship `graph=nil` for v1 (resolve returns records without
   as-of edge rewriting, which resolver.go already supports and `stampGraph` no-ops),
   or wire a real `idgraph.Build` over connector Identifiers now? Gates whether the
   resolve/get AsOfSnapshot path is exercised in Stage 2.
6. **JOBS/EXPORT day-one** — confirm synchronous-only: `export` returns inline
   `Location` (local path) with empty `JobID`; `jobs` returns a fixed
   not-implemented-but-parity-valid stub. Confirm the stub state token + export
   Location scheme so the parity test pins something real.
