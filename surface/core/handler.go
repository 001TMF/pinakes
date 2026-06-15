// Package core is the ONE shared five-step handler every surface (CLI, MCP, REST)
// runs against. The surfaces do NOT re-implement the per-verb logic — they only
// PARSE their native input into the frozen idl request structs (requests.go) and
// RENDER the frozen idl response structs (responses.go) to their native envelope.
// Everything between — validate-vs-catalog, coerce, resolve/verify, translate — is
// owned here, so the three surfaces cannot drift in their error model or query
// shape (PRD sections 8.2, 9.3, 9.6; idl/seam.go SurfaceHandler).
//
// The handler holds an idl.ResolverProvider (the wiring seam) and nothing else: it
// reaches the shared resolver only through provider.GetResolver() and the source
// catalog only through provider.Sources(), never past the seam into engine
// internals (seam.go "wiring seam leakage").
//
// THE FIVE-STEP PATTERN (seam.go), per verb that touches the engine:
//
//  1. PARSE            — done by the surface adapter, before core; failures arrive
//     as the populated request struct or are rejected natively.
//  2. VALIDATE-VS-CATALOG — steps.go validateVsCatalog over the source's
//     SemanticsSpec.Fields; ZERO engine calls.
//  3. COERCE          — coerce.go maps the request to one contract.NormalizedQuery
//     with the per-verb Operation set.
//  4. RESOLVE/VERIFY  — provider.GetResolver().Resolve / .Verify / .Estimate.
//  5. TRANSLATE+RENDER — translate any error to a stable idl.Error via
//     idl.Translate and set it on the response; the surface
//     renders the envelope.
//
// On any error the result fields are left nil and resp.Error is set (the RENDER
// CONTRACT in responses.go): the Code is identical across all three surfaces; only
// the rendering differs.
package core

import (
	"context"
	"encoding/json"
	"fmt"

	"pinakes.sh/pinakes/engine/contract"
	"pinakes.sh/pinakes/idl"
)

// Handler is the single concrete idl.SurfaceHandler. It is stateless apart from
// the injected provider and is safe for concurrent use: the provider's resolver is
// request-independent and never mutated after construction, and the catalog view
// is returned as a defensive copy.
type Handler struct {
	provider idl.ResolverProvider
}

// compile-time proof Handler satisfies the frozen surface contract.
var _ idl.SurfaceHandler = (*Handler)(nil)

// New builds the shared handler over a wiring-seam provider. Every surface
// constructs exactly one of these (core.New(prov)) and dispatches all eight verbs
// through it.
func New(provider idl.ResolverProvider) *Handler {
	return &Handler{provider: provider}
}

// errResp wraps a translated engine/validation error as an idl.Error pointer for a
// response's Error field. It centralizes step 5's "set resp.Error, leave results
// nil" so every verb method routes errors identically.
func errResp(err error) *idl.Error {
	e := idl.Translate(err)
	return &e
}

// lookupSource returns the catalog entry for sourceID from the provider's source
// view, or an UNKNOWN_SOURCE validation error if absent. validate-vs-catalog needs
// the entry before any engine call, so an unknown source is caught locally here
// (it mirrors resolver.ErrUnknownSource's translated code, CodeUnknownSource).
func (h *Handler) lookupSource(sourceID string) (idl.SourceCatalogEntry, error) {
	for _, e := range h.provider.Sources() {
		if e.SourceID == sourceID {
			return e, nil
		}
	}
	return idl.SourceCatalogEntry{}, idl.NewValidationError(idl.CodeUnknownSource, fmt.Sprintf("unknown source %q", sourceID))
}

// Catalog lists every source's metadata, or — when a SourceID is given — that one
// source's filter schema. It is the only verb that does not coerce to a
// NormalizedQuery: it reads the provider's registry view (provider.Sources()) and
// makes ZERO engine calls (seam.go; PRD section 9.3).
func (h *Handler) Catalog(ctx context.Context, req *idl.CatalogRequest) (*idl.CatalogResponse, error) {
	resp := &idl.CatalogResponse{}
	if req.SourceID != "" {
		entry, err := h.lookupSource(req.SourceID)
		if err != nil {
			resp.Error = errResp(err)
			return resp, nil
		}
		sem := entry.Semantics
		resp.Schema = &sem
		return resp, nil
	}
	entries := h.provider.Sources()
	resp.Sources = make([]idl.SourceSummary, 0, len(entries))
	for _, e := range entries {
		resp.Sources = append(resp.Sources, idl.SourceSummary{
			SourceID: e.SourceID,
			Maturity: e.Maturity.String(),
			License:  e.License,
		})
	}
	return resp, nil
}

// Search runs the full five steps with Operation="search": validate the filters
// against the source catalog, coerce to a NormalizedQuery, Resolve, translate.
func (h *Handler) Search(ctx context.Context, req *idl.SearchRequest) (*idl.SearchResponse, error) {
	resp := &idl.SearchResponse{}
	entry, err := h.lookupSource(req.SourceID)
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	if err := validateVsCatalog(entry, req.Filters); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	if err := validateLimit(req.Limit); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	records, manifest, err := h.provider.GetResolver().Resolve(ctx, coerceSearch(req))
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Records, resp.Manifest = records, manifest
	return resp, nil
}

// Get fetches explicit records by identifier (Operation="get"). It is id-driven so
// there is no validate-vs-catalog step; it coerces and Resolves.
func (h *Handler) Get(ctx context.Context, req *idl.GetRequest) (*idl.GetResponse, error) {
	resp := &idl.GetResponse{}
	if _, err := h.lookupSource(req.SourceID); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	// IDs is a required request field (requests.go: no omitempty); an empty list is
	// a malformed query, refused locally before any engine call.
	if len(req.IDs) == 0 {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, "get requires at least one id"))
		return resp, nil
	}
	if err := validateIDs(req.IDs); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	records, manifest, err := h.provider.GetResolver().Resolve(ctx, coerceGet(req))
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Records, resp.Manifest = records, manifest
	return resp, nil
}

// Resolve maps identifiers into a target namespace (Operation="resolve"). Like
// Get it is id-driven (no filter validation); it coerces and Resolves.
func (h *Handler) Resolve(ctx context.Context, req *idl.ResolveRequest) (*idl.ResolveResponse, error) {
	resp := &idl.ResolveResponse{}
	if _, err := h.lookupSource(req.SourceID); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	// IDs and ResolveTo are required request fields (requests.go: no omitempty); a
	// resolve with no ids or no target namespace is malformed, refused locally.
	if len(req.IDs) == 0 {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, "resolve requires at least one id"))
		return resp, nil
	}
	if req.ResolveTo == "" {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, "resolve requires a resolve_to target namespace"))
		return resp, nil
	}
	if err := validateIDs(req.IDs); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	records, manifest, err := h.provider.GetResolver().Resolve(ctx, coerceResolve(req))
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Records, resp.Manifest = records, manifest
	return resp, nil
}

// Estimate returns the connector's dry-run Plan estimates (Operation="estimate")
// WITHOUT retrieving. It is the documented exception to step 4: instead of Resolve
// it calls the additive resolver.Estimate (engine/resolver/estimate.go), which
// looks up the source and calls Connector.Plan with no Retrieve, and reads the
// Plan's Estimated* fields into the response (PRD section 9.2; plan section 4.1).
func (h *Handler) Estimate(ctx context.Context, req *idl.EstimateRequest) (*idl.EstimateResponse, error) {
	resp := &idl.EstimateResponse{}
	entry, err := h.lookupSource(req.SourceID)
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	if err := validateVsCatalog(entry, req.Filters); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	plan, err := h.provider.GetResolver().Estimate(ctx, coerceEstimate(req))
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.SourceID = plan.SourceID
	resp.EstimatedRecords = plan.EstimatedRecords
	resp.EstimatedBytes = plan.EstimatedBytes
	resp.EstimatedSourceCalls = plan.EstimatedSourceCalls
	return resp, nil
}

// Export materializes a query result (Operation="export"). At Foundation time the
// export is SYNCHRONOUS: it Resolves the query (the reproducibility anchor is over
// canonical NDJSON, not the export bytes — responses.go) and returns the manifest
// with an inline local Location and an empty JobID. The async job lifecycle is
// deferred to the surfaces track (responses.go; idl deferred item 2).
func (h *Handler) Export(ctx context.Context, req *idl.ExportRequest) (*idl.ExportResponse, error) {
	resp := &idl.ExportResponse{}
	entry, err := h.lookupSource(req.SourceID)
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	// OutputFormat is a required request field (requests.go: no omitempty); an empty
	// format is malformed, refused locally before any engine call.
	if req.OutputFormat == "" {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, "export requires an output_format"))
		return resp, nil
	}
	// Filters and IDs are mutually exclusive at the surface layer (requests.go
	// ExportRequest); supplying both is a malformed query, refused locally.
	if req.Filters != nil && req.IDs != nil {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, "export accepts filters or ids, not both"))
		return resp, nil
	}
	if err := validateIDs(req.IDs); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	if err := validateVsCatalog(entry, req.Filters); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	records, manifest, err := h.provider.GetResolver().Resolve(ctx, coerceExport(req))
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Manifest = manifest
	resp.OutputFormat = req.OutputFormat
	// Synchronous, in-process export. For a sequence format (fasta) MaterializeExport
	// fetches the bytes through the source connector and writes a real local file,
	// returning a file:// path to it; for any other format it returns the legacy
	// content-addressed logical locator derived from the reproducibility anchor, so
	// the same result always locates the same export. No JobID — nothing ran
	// asynchronously.
	loc, err := h.provider.GetResolver().MaterializeExport(ctx, req.OutputFormat, manifestHash(manifest), records)
	if err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Location = loc
	return resp, nil
}

// manifestHash returns the manifest's logical-record hash (the reproducibility
// anchor), which both names a materialized export artifact and keys the legacy
// content-addressed locator. A nil manifest (defensive; Resolve returns non-nil on
// success) yields an empty key.
func manifestHash(m *contract.Manifest) string {
	if m == nil {
		return ""
	}
	return m.LogicalRecordHash
}

// Jobs is a control-plane stub at Foundation time: the async job lifecycle is
// deferred to the surfaces track (responses.go; idl deferred item 2). It returns a
// fixed, VALID JobsResponse with State "not_implemented" and no error, so the verb
// is wired and renderable on every surface without promising async semantics.
func (h *Handler) Jobs(ctx context.Context, req *idl.JobsRequest) (*idl.JobsResponse, error) {
	return &idl.JobsResponse{
		JobID: req.JobID,
		State: "not_implemented",
	}, nil
}

// Verify proves a manifest reproduces. Its input IS a manifest (no NormalizedQuery
// coercion): it unmarshals the raw JSON to a *contract.Manifest (an unmarshal
// failure is local INVALID_FILTER-class validation) and calls resolver.Verify,
// which returns only an error — nil means the manifest reproduces. Verified is set
// to (err == nil); on refusal the translated code lands in resp.Error
// (responses.go).
func (h *Handler) Verify(ctx context.Context, req *idl.VerifyRequest) (*idl.VerifyResponse, error) {
	resp := &idl.VerifyResponse{}
	var m contract.Manifest
	if err := json.Unmarshal(req.Manifest, &m); err != nil {
		resp.Error = errResp(idl.NewValidationError(idl.CodeInvalidFilter, fmt.Sprintf("manifest decode: %v", err)))
		return resp, nil
	}
	if err := h.provider.GetResolver().Verify(ctx, &m); err != nil {
		resp.Error = errResp(err)
		return resp, nil
	}
	resp.Verified = true
	return resp, nil
}
