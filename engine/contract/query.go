package contract

// NormalizedQuery is the engine's single, surface-independent representation of
// a request. The CLI, MCP, and REST surfaces all parse their inputs down to this
// one type (PRD section 8.2), so the resolver and connectors see exactly one
// query shape regardless of how the request arrived.
//
// A NormalizedQuery is the unit that gets canonicalized into the cache key
// together with the connector version, snapshot version, and serializer version
// (PRD section 7.2). Its field set is therefore part of the frozen contract: any
// field that can change a result MUST live here so it participates in the key.
type NormalizedQuery struct {
	// SourceID is the connector this query targets (e.g. "ensembl", "pdb").
	SourceID string `json:"source_id" yaml:"source_id"`

	// Operation is the verb (search, get, resolve, estimate, export). The verb
	// set is defined by the IDL (PRD section 9.2); kept as a typed string here so
	// the contract does not couple to the full IDL.
	Operation string `json:"operation" yaml:"operation"`

	// IDs is the explicit identifier list for a `get`/`resolve` request. Empty
	// for filter-driven `search`.
	IDs []string `json:"ids,omitempty" yaml:"ids,omitempty"`

	// Filters is the set of normalized field filters for a `search`. Values are
	// kept as strings in this contract so the type is serializer-stable; the
	// connector's FilterSemantics interprets and validates them.
	Filters []Filter `json:"filters,omitempty" yaml:"filters,omitempty"`

	// SnapshotVersion pins the query to a content-addressed snapshot. The
	// reserved value "latest" (or empty) means "the current version" and is
	// explicitly NON-reproducible — a manifest produced against it carries
	// reproducible:false (PRD section 6.1; Build Handoff invariant 1).
	SnapshotVersion string `json:"snapshot_version,omitempty" yaml:"snapshot_version,omitempty"`

	// AsOfSnapshot, when true, resolves identifiers as-of the pinned snapshot
	// version using the versioned identifier graph (PRD section 7.4). Identifier-
	// graph resolution is opt-in on `get` (PRD section 9.2).
	AsOfSnapshot bool `json:"as_of_snapshot,omitempty" yaml:"as_of_snapshot,omitempty"`

	// ResolveTo is the target identifier namespace for a `resolve` request.
	ResolveTo string `json:"resolve_to,omitempty" yaml:"resolve_to,omitempty"`

	// Limit is a HARD CEILING on the number of records a FRESH retrieval may
	// return (0 = unbounded). The resolver enforces it after retrieval: when a
	// positive Limit is below the retrieved count, the result is truncated to the
	// first Limit records (reproducible because the connector emits in an imposed
	// deterministic order) and DOWNGRADED to best-effort — a bounded result is not
	// the whole answer, so it can never be Complete (the complete-or-fail
	// invariant) and is therefore served live and NON-reproducible (no snapshot is
	// materialized for a truncated set). A genuinely-complete set within the limit
	// is unaffected and still materializes a reproducible snapshot. A PINNED read
	// (SnapshotVersion set) ignores Limit entirely: a snapshot is an immutable,
	// exact, Complete artifact and is reproduced verbatim, so Verify stays
	// consistent.
	//
	// This resolver ceiling bounds what is normalized/hashed/stored/served; it does
	// NOT yet bound the CONNECTOR'S fetch memory. Having connectors honor
	// plan.Query.Limit as a walk ceiling (so a huge upstream is never fully fetched
	// into memory in the first place) is a tracked follow-up.
	//
	// Cursor is the opaque pagination cursor.
	Limit  int64  `json:"limit,omitempty" yaml:"limit,omitempty"`
	Cursor string `json:"cursor,omitempty" yaml:"cursor,omitempty"`

	// RequestedAssembly pins the genome assembly the caller wants results in
	// (GRCh37 / GRCh38 / T2T-CHM13). Liftover, if needed, is an explicit,
	// provenance-stamped transform recorded in the normalized records (PRD
	// section 7.4). Empty means the source's native assembly.
	RequestedAssembly string `json:"requested_assembly,omitempty" yaml:"requested_assembly,omitempty"`

	// OutputFormat is the desired export format token (e.g. "parquet", "json",
	// "fasta", "vcf", "mmcif"). The reproducibility anchor is independent of this
	// — the logical-record hash is computed over canonical NDJSON, not over the
	// chosen output bytes (PRD section 6.1).
	OutputFormat string `json:"output_format,omitempty" yaml:"output_format,omitempty"`
}

// Filter is one normalized field predicate within a NormalizedQuery. The field
// name is a normalized-schema field; the operator and value are interpreted by
// the connector's encoded web-UI filter semantics.
type Filter struct {
	Field    string `json:"field" yaml:"field"`
	Operator string `json:"operator" yaml:"operator"`
	Value    string `json:"value" yaml:"value"`
}

// Plan is the connector's resolved execution plan for a NormalizedQuery: the
// concrete upstream calls, pagination strategy, and count-reconciliation
// approach that Retrieve will execute (PRD section 8.2, step 4). It is produced
// by Connector.Plan and consumed by Connector.Retrieve.
//
// The contract keeps Plan deliberately minimal and opaque: the SourceID and the
// canonicalized query identity are part of the frozen contract (they feed the
// cache key and the manifest), while the connector-specific call details live in
// the connector's own typed plan, carried opaquely in Steps so the contract does
// not have to model every source's mechanics.
type Plan struct {
	// SourceID echoes the query's target source.
	SourceID string `json:"source_id" yaml:"source_id"`

	// Query is the (already normalized) query this plan satisfies, retained so
	// the resolver can derive the canonical cache key and the manifest from the
	// plan alone.
	Query NormalizedQuery `json:"query" yaml:"query"`

	// Pagination is the pagination policy the connector will use to walk the
	// source to completion with count reconciliation (PRD section 6.2).
	Pagination PaginationPolicy `json:"pagination" yaml:"pagination"`

	// EstimatedRecords / EstimatedBytes / EstimatedSourceCalls power the
	// `estimate` dry-run verb (PRD section 9.2) and quota checks. They are
	// estimates only and never substitute for count reconciliation.
	EstimatedRecords     int64 `json:"estimated_records,omitempty" yaml:"estimated_records,omitempty"`
	EstimatedBytes       int64 `json:"estimated_bytes,omitempty" yaml:"estimated_bytes,omitempty"`
	EstimatedSourceCalls int64 `json:"estimated_source_calls,omitempty" yaml:"estimated_source_calls,omitempty"`

	// Steps carries the connector-private, serialized plan details (the concrete
	// upstream calls). It is opaque to the engine; only the owning connector
	// interprets it.
	Steps []byte `json:"steps,omitempty" yaml:"steps,omitempty"`
}

// PaginationStyle enumerates the pagination algorithms a connector may declare
// (PRD sections 6.2, 7.1). A per-style algorithm with start/end count capture is
// specified per connector so mid-walk source mutation is flagged.
type PaginationStyle uint8

const (
	// PaginatePage walks numbered pages.
	PaginatePage PaginationStyle = iota
	// PaginateOffset walks by offset/limit.
	PaginateOffset
	// PaginateCursor walks by an opaque cursor returned by the source.
	PaginateCursor
	// PaginateToken walks by a continuation token.
	PaginateToken
	// PaginateNone is a single-shot retrieval (no pagination).
	PaginateNone
)

// String returns the canonical token for the pagination style.
func (s PaginationStyle) String() string {
	switch s {
	case PaginatePage:
		return "page"
	case PaginateOffset:
		return "offset"
	case PaginateCursor:
		return "cursor"
	case PaginateToken:
		return "token"
	case PaginateNone:
		return "none"
	default:
		return "unknown"
	}
}

// Valid reports whether s is a defined pagination style.
func (s PaginationStyle) Valid() bool { return s <= PaginateNone }

// ParsePaginationStyle parses a token ("page"/"offset"/"cursor"/"token"/"none")
// into a PaginationStyle.
func ParsePaginationStyle(s string) (PaginationStyle, bool) {
	switch s {
	case "page":
		return PaginatePage, true
	case "offset":
		return PaginateOffset, true
	case "cursor":
		return PaginateCursor, true
	case "token":
		return PaginateToken, true
	case "none":
		return PaginateNone, true
	default:
		return 0, false
	}
}

// PaginationPolicy is the resolved pagination strategy for a Plan.
type PaginationPolicy struct {
	// Style is the pagination algorithm.
	Style PaginationStyle `json:"style" yaml:"style"`

	// ReconcileCount requires the connector to capture the source's authoritative
	// total and reconcile it against the retrieved count, so the result can be
	// marked Complete only when they match (PRD section 6.2). When the source
	// exposes no trustworthy total this is false and the result downgrades to
	// best-effort.
	ReconcileCount bool `json:"reconcile_count" yaml:"reconcile_count"`

	// PageSize is the per-request page/batch size used while walking.
	PageSize int64 `json:"page_size,omitempty" yaml:"page_size,omitempty"`
}
