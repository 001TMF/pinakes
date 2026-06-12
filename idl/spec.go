package idl

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/pinakes/pinakes/engine/contract"
)

// Version is the frozen version of the IDL contract. It is pinned to
// contract.ManifestSchemaVersion: the IDL and the manifest move together, because
// a change to either is a serializer-visible, surface-visible break that must be
// reviewed as one (CONTRACTS.md, FREEZE POLICY). Bumping one without the other is
// a contract violation.
const Version = contract.ManifestSchemaVersion

// Verb is the typed enumeration of the eight IDL verbs (PRD section 9.2). The
// verb set is the spine of the contract: every surface exposes exactly these
// eight, named per the surface, generated from this one registry. The numeric
// values are an internal index only; the stable identity of a verb is its Name
// (and per-surface CLIName / MCPToolName / RESTPath), which the parity golden
// pins.
type Verb uint8

const (
	// VerbCatalog lists sources and per-source filter schemas (the agent's
	// planning surface). It does not call Resolve/Verify.
	VerbCatalog Verb = iota
	// VerbSearch runs a filter-driven query against one source.
	VerbSearch
	// VerbGet fetches explicit records by identifier.
	VerbGet
	// VerbResolve maps identifiers into a target namespace via the identifier graph.
	VerbResolve
	// VerbEstimate is a dry run returning the connector's Plan cost estimates.
	VerbEstimate
	// VerbExport materializes a result to a named output format.
	VerbExport
	// VerbJobs queries the status of an asynchronous job (control plane).
	VerbJobs
	// VerbVerify proves a manifest reproduces (resolver.Verify).
	VerbVerify
)

// verbCount is the number of defined verbs; a complete Registry has exactly this
// many entries. Kept in sync with the const block above and asserted by the tests.
const verbCount = 8

// String returns the stable canonical token for the verb (its Name). It is the
// identity used in logs, the registry key, and the parity golden.
func (v Verb) String() string {
	switch v {
	case VerbCatalog:
		return "catalog"
	case VerbSearch:
		return "search"
	case VerbGet:
		return "get"
	case VerbResolve:
		return "resolve"
	case VerbEstimate:
		return "estimate"
	case VerbExport:
		return "export"
	case VerbJobs:
		return "jobs"
	case VerbVerify:
		return "verify"
	default:
		return "unknown"
	}
}

// Valid reports whether v is a defined verb.
func (v Verb) Valid() bool { return v < verbCount }

// VerbSpec is the frozen, per-verb contract entry: everything the three surface
// generators need to emit that verb's CLI command, MCP tool, and REST route, plus
// the error set the verb may emit and a docstring. RequestType and ResponseType
// are zero-value exemplars of the hand-written request/response structs (a
// surfaces-track generator reads their fields by reflection; the IDL itself only
// pins the type identity, so the field LIST is hand-written and auditable in
// requests.go / responses.go).
type VerbSpec struct {
	// Verb is the typed verb this spec describes.
	Verb Verb

	// Name is the stable, surface-neutral verb name (equals Verb.String()).
	Name string

	// CLIName is the cobra subcommand name on the CLI surface (e.g. "search").
	CLIName string

	// MCPToolName is the MCP tool name (namespaced "pinakes_<verb>" so it is
	// unambiguous among an agent's tools).
	MCPToolName string

	// RESTMethod is the HTTP method on the REST surface ("GET" for read-only
	// catalog/jobs, "POST" for everything that carries a query/manifest body).
	RESTMethod string

	// RESTPath is the REST route template (e.g. "/v1/search"). Path parameters are
	// deferred to the surfaces track (design deferred item 1); the frozen contract
	// uses body/query parameters, so the paths are static.
	RESTPath string

	// RequestType is a zero-value exemplar of the verb's hand-written request
	// struct (e.g. SearchRequest{}). Never nil.
	RequestType any

	// ResponseType is a zero-value exemplar of the verb's hand-written response
	// struct (e.g. SearchResponse{}). Never nil.
	ResponseType any

	// Errors is the set of IDL error codes this verb may emit, in declaration
	// order. Every verb has at least one. The set is the union of the local-
	// validation codes its input can trigger and the engine refusals its
	// Resolve/Verify path can surface.
	Errors []Code

	// Doc is the human-readable description of the verb, surfaced in CLI help, the
	// MCP tool description, and the OpenAPI summary. Never empty.
	Doc string
}

// Registry is the single, frozen source of truth: the map of verb to VerbSpec the
// three surface generators consume. It is constructed once by NewRegistry and is
// not mutated thereafter.
type Registry struct {
	verbs map[Verb]*VerbSpec
}

// commonEngineErrors is the set of engine refusals any verb that coerces to a
// NormalizedQuery and calls resolver.Resolve can surface (an unknown source, a
// missing pinned snapshot, or the catch-all Internal). It is shared so the per-
// verb Errors lists stay honest and consistent.
var commonEngineErrors = []Code{CodeUnknownSource, CodeSnapshotNotFound, CodeInternal}

// localValidationErrors is the set of pre-resolver refusals any filter-bearing
// verb can raise from the catalog schema (validate-vs-catalog step).
var localValidationErrors = []Code{CodeBadEnum, CodeUnknownField, CodeInvalidFilter}

// connectorCallerErrors is the set of caller-fixable refusals a CONNECTOR raises
// from Plan/Retrieve for a query that passed the catalog schema but still violates a
// source-specific rule the schema cannot express (a missing required co-filter, a
// malformed id, an out-of-range/empty filter value). idl.Translate maps
// contract.ErrUnsatisfiableQuery to CodeUnsatisfiableQuery, so EVERY verb that drives
// a connector can emit it — it is declared on each so the published per-verb error
// contract (the generated OpenAPI code enum) stays honest about what a caller can see.
var connectorCallerErrors = []Code{CodeUnsatisfiableQuery}

// NewRegistry builds the frozen registry: one VerbSpec per verb, wiring each to
// its hand-written request/response types, its per-surface names, and its
// applicable error set. This is the only constructor; the result is immutable.
func NewRegistry() *Registry {
	specs := []*VerbSpec{
		{
			Verb:         VerbCatalog,
			Name:         "catalog",
			CLIName:      "catalog",
			MCPToolName:  "pinakes_catalog",
			RESTMethod:   "GET",
			RESTPath:     "/v1/catalog",
			RequestType:  CatalogRequest{},
			ResponseType: CatalogResponse{},
			// Catalog reads the source registry; its only refusal is an unknown
			// source id when scoped, plus the catch-all.
			Errors: []Code{CodeUnknownSource, CodeInternal},
			Doc:    "List registered sources with maturity and license, or return one source's per-source filter schema (SemanticsSpec.Fields) so an agent can validate filters locally before querying.",
		},
		{
			Verb:         VerbSearch,
			Name:         "search",
			CLIName:      "search",
			MCPToolName:  "pinakes_search",
			RESTMethod:   "POST",
			RESTPath:     "/v1/search",
			RequestType:  SearchRequest{},
			ResponseType: SearchResponse{},
			Errors:       append(append(append([]Code{}, localValidationErrors...), connectorCallerErrors...), commonEngineErrors...),
			Doc:          "Run a filter-driven query against one source and return the normalized records plus the re-runnable manifest. Complete-or-fail: the result is never a silent truncation.",
		},
		{
			Verb:         VerbGet,
			Name:         "get",
			CLIName:      "get",
			MCPToolName:  "pinakes_get",
			RESTMethod:   "POST",
			RESTPath:     "/v1/get",
			RequestType:  GetRequest{},
			ResponseType: GetResponse{},
			// get is id-driven (no filters), so it cannot raise the filter
			// validation codes; it can fail an as-of resolution against the graph, and
			// a connector can reject a malformed id (UNSATISFIABLE_QUERY).
			Errors: append(append([]Code{CodeGraphDrift}, connectorCallerErrors...), commonEngineErrors...),
			Doc:    "Fetch explicit records by identifier from one source, optionally resolving identifiers as-of a pinned snapshot via the versioned identifier graph. Returns records plus the re-runnable manifest.",
		},
		{
			Verb:         VerbResolve,
			Name:         "resolve",
			CLIName:      "resolve",
			MCPToolName:  "pinakes_resolve",
			RESTMethod:   "POST",
			RESTPath:     "/v1/resolve",
			RequestType:  ResolveRequest{},
			ResponseType: ResolveResponse{},
			// resolve maps identifiers via the graph; graph/provenance drift are its
			// distinctive refusals, on top of the common engine set, and a connector
			// can reject a malformed id (UNSATISFIABLE_QUERY).
			Errors: append(append([]Code{CodeGraphDrift, CodeProvenanceDrift}, connectorCallerErrors...), commonEngineErrors...),
			Doc:    "Map identifiers from their native namespace into a target namespace using the versioned identifier graph, surfacing conflicting many-to-many mappings as ambiguities rather than silently resolving them.",
		},
		{
			Verb:         VerbEstimate,
			Name:         "estimate",
			CLIName:      "estimate",
			MCPToolName:  "pinakes_estimate",
			RESTMethod:   "POST",
			RESTPath:     "/v1/estimate",
			RequestType:  EstimateRequest{},
			ResponseType: EstimateResponse{},
			Errors:       append(append(append([]Code{}, localValidationErrors...), connectorCallerErrors...), commonEngineErrors...),
			Doc:          "Dry run: return the connector's Plan estimates (records, bytes, source calls) for a query WITHOUT retrieving. Estimates never substitute for count reconciliation.",
		},
		{
			Verb:         VerbExport,
			Name:         "export",
			CLIName:      "export",
			MCPToolName:  "pinakes_export",
			RESTMethod:   "POST",
			RESTPath:     "/v1/export",
			RequestType:  ExportRequest{},
			ResponseType: ExportResponse{},
			Errors:       append(append(append([]Code{}, localValidationErrors...), connectorCallerErrors...), commonEngineErrors...),
			Doc:          "Materialize a query result to a named output format (parquet/json/fasta/vcf/mmcif) and return a locator plus the re-runnable manifest. The reproducibility anchor is the canonical NDJSON hash, not the export bytes.",
		},
		{
			Verb:         VerbJobs,
			Name:         "jobs",
			CLIName:      "jobs",
			MCPToolName:  "pinakes_jobs",
			RESTMethod:   "GET",
			RESTPath:     "/v1/jobs",
			RequestType:  JobsRequest{},
			ResponseType: JobsResponse{},
			// Control-plane verb: an unknown job id maps to the catch-all (the async
			// lifecycle, including a dedicated not-found code, is deferred).
			Errors: []Code{CodeInternal},
			Doc:    "Query the status of an asynchronous job (a long export or large search) by opaque job id, or request its cancellation. The async job lifecycle is owned by the surfaces track.",
		},
		{
			Verb:         VerbVerify,
			Name:         "verify",
			CLIName:      "verify",
			MCPToolName:  "pinakes_verify",
			RESTMethod:   "POST",
			RESTPath:     "/v1/verify",
			RequestType:  VerifyRequest{},
			ResponseType: VerifyResponse{},
			// verify can surface every re-derivation refusal; this is the full set of
			// reproducibility codes the resolver's Verify path emits.
			Errors: []Code{
				CodeManifestNil, CodeNotReproducible, CodeNoSources, CodeMultiSourceUnsupported,
				CodeImmatureSource, CodeUnpinnedSource, CodeManifestSchemaDrift, CodeEngineMismatch,
				CodeSerializerDrift, CodeUnknownSource, CodeSpecDrift, CodeFilterDrift, CodeGraphDrift,
				CodeSnapshotNotFound, CodeHashMismatch, CodeSchemaDrift, CodeCompletenessDrift,
				CodeServedFromDrift, CodeProvenanceDrift, CodeLicenseDrift, CodeQuerySnapshotMismatch,
				CodeManifestDrift, CodeInternal,
			},
			Doc: "Prove a manifest reproduces by re-deriving it from the pinned snapshot and pinned connector code, then asserting field-by-field equality. A pass attests: re-issuing this query against the pinned snapshot reproduces these exact records and this entire derived manifest.",
		},
	}

	m := make(map[Verb]*VerbSpec, len(specs))
	for _, s := range specs {
		m[s.Verb] = s
	}
	return &Registry{verbs: m}
}

// Spec returns the VerbSpec for v, or nil if v is not registered.
func (r *Registry) Spec(v Verb) *VerbSpec { return r.verbs[v] }

// Verbs returns a copy of the verb->spec map so a caller cannot mutate the frozen
// registry. The map is small (eight entries); a defensive copy is cheap and keeps
// the registry immutable from the outside.
func (r *Registry) Verbs() map[Verb]*VerbSpec {
	cp := make(map[Verb]*VerbSpec, len(r.verbs))
	for k, v := range r.verbs {
		cp[k] = v
	}
	return cp
}

// canonicalField is one request/response field in the canonical serialization: the
// Go field name plus its JSON tag name, in declaration order. The field LIST is
// derived by reflection over the hand-written structs HERE (in the parity anchor
// only) so the golden records exactly the fields a caller sees; the structs
// themselves remain hand-written and auditable (the design's risk mitigation: do
// not rely on reflection for the contract shape, only to serialize the already-
// fixed shape into the golden).
type canonicalField struct {
	Name string `json:"name"`
	JSON string `json:"json"`
}

// canonicalVerb is the canonical, serializer-stable view of one VerbSpec: its
// stable names per surface, its ordered request/response field lists, and its
// error codes. It is a JSON-serialized SPEC STRUCTURE — NOT code text — so the
// golden is diff-resistant to Go formatting, map ordering, and platform float
// formatting (the design's determinism mitigation).
type canonicalVerb struct {
	Verb        string           `json:"verb"`
	Name        string           `json:"name"`
	CLIName     string           `json:"cli_name"`
	MCPToolName string           `json:"mcp_tool_name"`
	RESTMethod  string           `json:"rest_method"`
	RESTPath    string           `json:"rest_path"`
	Request     []canonicalField `json:"request"`
	Response    []canonicalField `json:"response"`
	Errors      []string         `json:"errors"`
}

// canonicalRegistry is the top-level canonical document the parity golden pins. It
// is sorted by verb name so iteration over the registry's map (random order in Go)
// can never change the bytes.
type canonicalRegistry struct {
	Version string          `json:"version"`
	Verbs   []canonicalVerb `json:"verbs"`
}

// fieldList projects a struct exemplar's exported fields into the JSON-tagged
// canonicalField shape the golden serializes, in declaration order. It is the thin
// serialization adapter over the ONE reflection path (idl.Fields): the field walk
// lives in fields.go so the parity anchor and the surface generators describe the
// hand-written struct shape identically. It is used ONLY by CanonicalJSON; the
// contract shape is the hand-written struct, not this reflection.
func fieldList(exemplar any) []canonicalField {
	fs := Fields(exemplar)
	if fs == nil {
		return nil
	}
	out := make([]canonicalField, len(fs))
	for i, f := range fs {
		out[i] = canonicalField{Name: f.Name, JSON: f.JSON}
	}
	return out
}

// canonicalize projects the registry into its sorted, serializer-stable form.
func (r *Registry) canonicalize() canonicalRegistry {
	cv := make([]canonicalVerb, 0, len(r.verbs))
	for _, s := range r.verbs {
		errs := make([]string, len(s.Errors))
		for i, c := range s.Errors {
			errs[i] = string(c)
		}
		cv = append(cv, canonicalVerb{
			Verb:        s.Verb.String(),
			Name:        s.Name,
			CLIName:     s.CLIName,
			MCPToolName: s.MCPToolName,
			RESTMethod:  s.RESTMethod,
			RESTPath:    s.RESTPath,
			Request:     fieldList(s.RequestType),
			Response:    fieldList(s.ResponseType),
			Errors:      errs,
		})
	}
	sort.Slice(cv, func(i, j int) bool { return cv[i].Name < cv[j].Name })
	return canonicalRegistry{Version: Version, Verbs: cv}
}

// CanonicalJSON renders the registry to its deterministic canonical JSON — the
// PARITY ANCHOR. It is a JSON-serialized SPEC STRUCTURE (verbs + per-verb request/
// response field names + per-surface names + error codes), NOT code text, so it is
// byte-stable across platforms and Go formatting (design risk mitigation). The
// checked-in idl/testdata/registry.golden.json is exactly these bytes; the parity
// test asserts byte-identity to detect any drift in the contract from day one.
//
// The output is indented for human-reviewable diffs; indentation is fixed (two
// spaces) so it remains deterministic. The verb list is sorted by name and no Go
// maps are serialized, so the bytes are reproducible.
func (r *Registry) CanonicalJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r.canonicalize()); err != nil {
		return nil, fmt.Errorf("idl: canonicalize registry: %w", err)
	}
	return buf.Bytes(), nil
}

// canonicalJSONEqual reports whether the registry's current CanonicalJSON equals
// want (the golden), returning the actual bytes for a helpful diff on mismatch.
func (r *Registry) canonicalJSONEqual(want []byte) (bool, []byte, error) {
	got, err := r.CanonicalJSON()
	if err != nil {
		return false, nil, err
	}
	return bytes.Equal(got, want), got, nil
}
