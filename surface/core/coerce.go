package core

import (
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/idl"
)

// This file is step 3 of the five-step pattern: COERCE the validated, surface-
// native request struct (requests.go) into the engine's single
// contract.NormalizedQuery (engine/contract/query.go), so the resolver and
// connectors see exactly one query shape regardless of surface. The per-field
// mapping is the frozen contract documented field-by-field in requests.go; each
// coercer sets Operation to its verb. catalog/jobs/verify do NOT coerce (catalog
// and jobs are control-plane; verify's input IS a manifest).

// coerceFilters maps the surface's ordered FilterInput slice to the engine's
// []contract.Filter, one-to-one (FilterInput mirrors contract.Filter exactly —
// requests.go). It is the shared filter mapping used by search/estimate/export.
// nil in -> nil out (preserves the omitempty distinction).
func coerceFilters(in []idl.FilterInput) []contract.Filter {
	if in == nil {
		return nil
	}
	out := make([]contract.Filter, len(in))
	for i, f := range in {
		out[i] = contract.Filter{Field: f.Field, Operator: f.Operator, Value: f.Value}
	}
	return out
}

// coerceSearch maps a SearchRequest to a search NormalizedQuery: filter-driven, no
// IDs (requests.go SearchRequest).
func coerceSearch(req *idl.SearchRequest) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:          req.SourceID,
		Operation:         "search",
		Filters:           coerceFilters(req.Filters),
		SnapshotVersion:   req.SnapshotVersion,
		RequestedAssembly: req.RequestedAssembly,
		Limit:             req.Limit,
		Cursor:            req.Cursor,
	}
}

// coerceGet maps a GetRequest to a get NormalizedQuery: id-driven, no Filters
// (requests.go GetRequest).
func coerceGet(req *idl.GetRequest) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:          req.SourceID,
		Operation:         "get",
		IDs:               req.IDs,
		AsOfSnapshot:      req.AsOfSnapshot,
		SnapshotVersion:   req.SnapshotVersion,
		RequestedAssembly: req.RequestedAssembly,
	}
}

// coerceResolve maps a ResolveRequest to a resolve NormalizedQuery: IDs populated
// and ResolveTo set (requests.go ResolveRequest).
func coerceResolve(req *idl.ResolveRequest) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:        req.SourceID,
		Operation:       "resolve",
		IDs:             req.IDs,
		ResolveTo:       req.ResolveTo,
		AsOfSnapshot:    req.AsOfSnapshot,
		SnapshotVersion: req.SnapshotVersion,
	}
}

// coerceEstimate maps an EstimateRequest to an estimate NormalizedQuery: the same
// filter-driven shape a search would coerce to, with Operation="estimate"
// (requests.go EstimateRequest).
func coerceEstimate(req *idl.EstimateRequest) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:        req.SourceID,
		Operation:       "estimate",
		Filters:         coerceFilters(req.Filters),
		SnapshotVersion: req.SnapshotVersion,
	}
}

// coerceExport maps an ExportRequest to an export NormalizedQuery: Filters or IDs
// (mutually exclusive at the surface layer) plus OutputFormat (requests.go
// ExportRequest).
func coerceExport(req *idl.ExportRequest) contract.NormalizedQuery {
	return contract.NormalizedQuery{
		SourceID:          req.SourceID,
		Operation:         "export",
		Filters:           coerceFilters(req.Filters),
		IDs:               req.IDs,
		OutputFormat:      req.OutputFormat,
		SnapshotVersion:   req.SnapshotVersion,
		RequestedAssembly: req.RequestedAssembly,
	}
}
