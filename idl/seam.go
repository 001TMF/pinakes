package idl

import (
	"context"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
)

// This file defines the WIRING SEAM between the frozen IDL and the engine: the
// boundary the surfaces track builds its thin clients against. It is
// INTERFACE/DOC ONLY — there is NO concrete provider implementation here. A real
// ResolverProvider (loading connector specs from disk, building the Governor,
// snapshot store, and identifier graph) belongs to the surfaces track and is
// constructed there against this frozen seam.
//
// The seam exists so every surface (CLI, MCP, REST) is a thin client over the
// SAME *resolver.Resolver, obtained the SAME way, and so each surface is
// independently testable: a test injects a ResolverProvider backed by a resolver
// built from a MockConnector, with no real connectors and no network.

// ResolverProvider yields the *resolver.Resolver every surface handler runs
// against. Implementations build the resolver ONCE at startup from:
//
//   - the connector registry (resolver.Source values derived from the declarative
//     connectors.Spec + the typed contract.Connector plugin: id, maturity,
//     license, connector-spec version);
//   - the contract.Governor connectors acquire upstream permits through;
//   - the content-addressed snapshot store (snapshot.Store);
//   - the versioned identifier graph (idgraph.Graph; may be nil if no query uses
//     as-of identifier resolution);
//   - the engine version stamped into every manifest and re-checked at Verify.
//
// These are exactly the five inputs resolver.NewResolver takes (engine/resolver/
// resolver.go). The provider is the single place those inputs are assembled, so
// the three surfaces share one resolver construction and cannot drift in how they
// build the engine.
//
// GetResolver returns the shared resolver. The resolver never mutates its own
// state after construction and the store serializes its own writes, so the same
// instance is safe to hand to every concurrent request — implementations should
// build it once and return that instance, not rebuild per call.
//
// The provider is intentionally minimal: it exposes the resolver and the source
// catalog (Sources, below) and nothing else, so a surface handler cannot reach
// past the seam into engine internals. Direct resolver construction inside a
// handler is forbidden (design risk: "wiring seam leakage"); handlers obtain the
// resolver only through this interface.
type ResolverProvider interface {
	// GetResolver returns the shared, pre-built resolver. It does not take a
	// context: the resolver is request-independent; per-request cancellation flows
	// through the ctx passed to Resolve/Verify, not through construction.
	GetResolver() *resolver.Resolver

	// Sources returns the catalog metadata for every registered source, in a
	// stable order, so the `catalog` verb and the validate-vs-catalog step can read
	// the per-source SemanticsSpec.Fields without reaching into resolver internals.
	// The frozen contract.Connector interface exposes FilterSemantics(), which
	// yields the SemanticsSpec the catalog publishes; the maturity/license metadata
	// that is NOT on the Connector interface comes from the resolver.Source the
	// provider built. This method is the seam's read-only view of that registry.
	Sources() []SourceCatalogEntry
}

// SourceCatalogEntry is the seam's view of one registered source: the metadata the
// catalog and the validate-vs-catalog step need, assembled from the
// resolver.Source the provider built. It deliberately mirrors what the frozen
// contract exposes — the SemanticsSpec (via the Connector) for the filter schema,
// plus maturity and license that live on the source registry entry, not the
// Connector interface.
type SourceCatalogEntry struct {
	// SourceID is the connector id. Mirrors resolver.Source.ID.
	SourceID string

	// Maturity is the declared maturity level. Mirrors resolver.Source.Maturity.
	Maturity contract.MaturityLevel

	// License is the per-source license declaration. Mirrors resolver.Source.License.
	License contract.License

	// Semantics is the connector's filter-semantics spec — the basis of the per-
	// source filter schema the catalog publishes and the validate-vs-catalog step
	// checks against (contract.Connector.FilterSemantics()). Its Fields drive the
	// BAD_ENUM / UNKNOWN_FIELD / INVALID_FILTER local validation.
	Semantics contract.SemanticsSpec
}

// SurfaceHandler is the DOCUMENTED CONTRACT every per-verb surface handler
// follows. It is an interface the surfaces track implements (once per surface), so
// the five-step pattern below is uniform across CLI, MCP, and REST and the error
// model is identical on all three. There is NO implementation in this package —
// only the contract.
//
// THE FIVE-STEP HANDLER PATTERN (PRD sections 8.2, 9.3, 9.6) — every verb that
// touches the engine follows it exactly:
//
//  1. PARSE — turn the surface-native input (CLI flags, MCP tool input JSON, REST
//     body/query) into the verb's hand-written request struct (requests.go).
//     Parse failures are local INVALID_FILTER-class errors, never engine calls.
//
//  2. VALIDATE-VS-CATALOG — for a filter-bearing verb, check every FilterInput
//     against the source's SemanticsSpec.Fields (obtained from the provider's
//     Sources): an unknown field is UNKNOWN_FIELD, a disallowed operator or
//     unparseable value is INVALID_FILTER, a value outside a closed Enum is
//     BAD_ENUM. This catches malformed queries LOCALLY, before any upstream call
//     (PRD section 9.3). Use NewValidationError to construct these.
//
//  3. COERCE — map the validated request struct to a single
//     contract.NormalizedQuery (the per-field mapping is documented in
//     requests.go), so the resolver and connectors see exactly one query shape
//     regardless of surface (engine/contract/query.go). `catalog`, `jobs`, and
//     `verify` are the exceptions: catalog/jobs are control-plane (no query) and
//     verify's input IS a manifest.
//
//  4. RESOLVE/VERIFY — call resolver.Resolve (search/get/resolve/estimate/export)
//     or resolver.Verify (verify) on the provider's resolver with the request
//     context, so cancellation propagates.
//
//  5. TRANSLATE + RENDER — translate any engine error to a stable idl.Error via
//     Translate (the single error-model seam), set it on the verb's response
//     struct, and render the response to the surface-native envelope (REST status
//     + JSON, MCP tool result, CLI output). The Code is identical on every
//     surface; only the rendering differs.
//
// Because all three surfaces run this identical pattern over the same resolver and
// the same Translate, the cross-surface parity test (surfaces track) can assert
// the verb set, request fields, error codes, and response fields are byte-identical
// — which the registry's CanonicalJSON already pins at the contract layer.
type SurfaceHandler interface {
	// Catalog lists sources or returns one source's filter schema. It is the only
	// verb that does not coerce to a NormalizedQuery (it reads the registry).
	Catalog(ctx context.Context, req *CatalogRequest) (*CatalogResponse, error)

	// Search runs a filter-driven query (steps 1-5 with a NormalizedQuery whose
	// Operation is "search").
	Search(ctx context.Context, req *SearchRequest) (*SearchResponse, error)

	// Get fetches explicit records by identifier (Operation "get").
	Get(ctx context.Context, req *GetRequest) (*GetResponse, error)

	// Resolve maps identifiers into a target namespace (Operation "resolve").
	Resolve(ctx context.Context, req *ResolveRequest) (*ResolveResponse, error)

	// Estimate returns dry-run Plan estimates without retrieving (Operation
	// "estimate").
	Estimate(ctx context.Context, req *EstimateRequest) (*EstimateResponse, error)

	// Export materializes a result to a named output format (Operation "export").
	Export(ctx context.Context, req *ExportRequest) (*ExportResponse, error)

	// Jobs queries an asynchronous job's status (control plane; no NormalizedQuery).
	// The async lifecycle is deferred to the surfaces track.
	Jobs(ctx context.Context, req *JobsRequest) (*JobsResponse, error)

	// Verify proves a manifest reproduces (resolver.Verify; input IS a manifest, no
	// NormalizedQuery coercion).
	Verify(ctx context.Context, req *VerifyRequest) (*VerifyResponse, error)
}
