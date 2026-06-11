package idl

// This file holds the HAND-WRITTEN typed request struct for every verb. They are
// explicit (no reflection-derived field lists) per the design's risk note: the
// IDL is the single point of failure for all three surfaces, so its request shape
// must be auditable as plain Go with a docstring on every field tying it to the
// contract type it coerces to.
//
// COERCION CONTRACT: each surface parses its native input (CLI flags, MCP tool
// input, REST body/query) into one of these structs, validates it against the
// per-source catalog schema, then coerces it to a single contract.NormalizedQuery
// (engine/contract/query.go) before calling the resolver. The field-to-
// NormalizedQuery mapping is documented per field below; that mapping is the
// surfaces track's contract, frozen here.
//
// SERIALIZER STABILITY: these structs contain NO Go maps (map iteration order is
// nondeterministic) and only ordered slices, so their JSON encoding is stable and
// the parity golden over the registry is reproducible. FilterInput keeps filters
// as an ordered slice of (field, operator, value) triples, mirroring
// contract.Filter exactly.

// FilterInput is one normalized field predicate as it arrives on a surface,
// before coercion. It mirrors contract.Filter one-to-one (engine/contract/
// query.go): Field is a normalized-schema field name, Operator and Value are
// interpreted by the connector's FilterSemantics. The surface validates each
// FilterInput against the source's SemanticsSpec.Fields (catalog schema) and then
// coerces the slice to []contract.Filter.
type FilterInput struct {
	// Field is the normalized-schema field name. Validated against
	// SemanticField.Name; an unknown field is UNKNOWN_FIELD. -> contract.Filter.Field.
	Field string `json:"field"`

	// Operator is the comparison operator. Validated against
	// SemanticField.Operators; a disallowed operator is INVALID_FILTER.
	// -> contract.Filter.Operator.
	Operator string `json:"operator"`

	// Value is the (string-encoded) predicate value. Validated against
	// SemanticField.Type and, where present, SemanticField.Enum (a value outside
	// the closed set is BAD_ENUM). -> contract.Filter.Value.
	Value string `json:"value"`
}

// CatalogRequest is the input to the `catalog` verb. The catalog is the agent's
// planning surface: with no SourceID it lists every registered source's metadata
// (id, maturity, license); with a SourceID it returns that source's per-source
// filter schema built from SemanticsSpec.Fields (PRD section 9.3). The catalog
// reads the resolver's source registry, so it does NOT coerce to a
// NormalizedQuery — it is the one verb that never calls Resolve/Verify.
type CatalogRequest struct {
	// SourceID optionally scopes the catalog to one source. Empty lists all
	// sources (metadata only); set returns that source's SemanticsSpec.Fields
	// schema. Not a NormalizedQuery field — this is registry introspection.
	SourceID string `json:"source_id,omitempty"`
}

// SearchRequest is the input to the `search` verb: a filter-driven query against
// one source. It coerces to a contract.NormalizedQuery with Operation="search"
// and no IDs (search is filter-driven, get is id-driven).
type SearchRequest struct {
	// SourceID is the source to search. -> NormalizedQuery.SourceID.
	SourceID string `json:"source_id"`

	// Filters is the ordered set of normalized field predicates. Validated against
	// the source's SemanticsSpec.Fields, then coerced to []contract.Filter.
	// -> NormalizedQuery.Filters.
	Filters []FilterInput `json:"filters,omitempty"`

	// SnapshotVersion pins the query to a content-addressed snapshot. Empty or
	// "latest" is explicitly non-reproducible. -> NormalizedQuery.SnapshotVersion.
	SnapshotVersion string `json:"snapshot_version,omitempty"`

	// RequestedAssembly pins the genome assembly results are returned in (GRCh37 /
	// GRCh38 / T2T-CHM13). Empty means the source's native assembly.
	// -> NormalizedQuery.RequestedAssembly.
	RequestedAssembly string `json:"requested_assembly,omitempty"`

	// Limit caps the number of records (0 = unbounded, subject to complete-or-fail
	// reconciliation). -> NormalizedQuery.Limit.
	Limit int64 `json:"limit,omitempty"`

	// Cursor is the opaque pagination cursor for the next page.
	// -> NormalizedQuery.Cursor.
	Cursor string `json:"cursor,omitempty"`
}

// GetRequest is the input to the `get` verb: fetch explicit records by
// identifier. It coerces to a contract.NormalizedQuery with Operation="get" and a
// populated IDs list (no Filters).
type GetRequest struct {
	// SourceID is the source to fetch from. -> NormalizedQuery.SourceID.
	SourceID string `json:"source_id"`

	// IDs is the explicit identifier list to fetch. -> NormalizedQuery.IDs.
	IDs []string `json:"ids"`

	// AsOfSnapshot, when true, resolves identifiers as-of the pinned snapshot
	// version using the versioned identifier graph. Identifier-graph resolution is
	// opt-in on get (PRD section 9.2). -> NormalizedQuery.AsOfSnapshot.
	AsOfSnapshot bool `json:"as_of_snapshot,omitempty"`

	// SnapshotVersion pins the query to a content-addressed snapshot. Empty or
	// "latest" is non-reproducible. -> NormalizedQuery.SnapshotVersion.
	SnapshotVersion string `json:"snapshot_version,omitempty"`

	// RequestedAssembly pins the genome assembly results are returned in.
	// -> NormalizedQuery.RequestedAssembly.
	RequestedAssembly string `json:"requested_assembly,omitempty"`
}

// ResolveRequest is the input to the `resolve` verb: map identifiers from their
// native namespace into a target namespace using the versioned identifier graph
// (PRD section 7.4). It coerces to a contract.NormalizedQuery with
// Operation="resolve", IDs populated, and ResolveTo set.
type ResolveRequest struct {
	// SourceID is the source whose identifier namespace the IDs originate in.
	// -> NormalizedQuery.SourceID.
	SourceID string `json:"source_id"`

	// IDs is the identifier list to resolve. -> NormalizedQuery.IDs.
	IDs []string `json:"ids"`

	// ResolveTo is the target identifier namespace (e.g. "hgnc", "refseq").
	// -> NormalizedQuery.ResolveTo.
	ResolveTo string `json:"resolve_to"`

	// AsOfSnapshot resolves as-of the pinned snapshot version using the versioned
	// identifier graph. -> NormalizedQuery.AsOfSnapshot.
	AsOfSnapshot bool `json:"as_of_snapshot,omitempty"`

	// SnapshotVersion pins the query to a content-addressed snapshot.
	// -> NormalizedQuery.SnapshotVersion.
	SnapshotVersion string `json:"snapshot_version,omitempty"`
}

// EstimateRequest is the input to the `estimate` verb: a dry run that returns the
// connector's Plan estimates (records / bytes / source calls) WITHOUT retrieving
// (PRD section 9.2). It coerces to the same NormalizedQuery a `search` would, with
// Operation="estimate"; the surfaces track resolves it to a Plan and reads the
// Estimated* fields rather than running Retrieve.
type EstimateRequest struct {
	// SourceID is the source to estimate against. -> NormalizedQuery.SourceID.
	SourceID string `json:"source_id"`

	// Filters is the query whose cost is estimated. Validated against the source's
	// SemanticsSpec.Fields, then coerced to []contract.Filter.
	// -> NormalizedQuery.Filters.
	Filters []FilterInput `json:"filters,omitempty"`

	// SnapshotVersion pins the estimate to a snapshot (for an estimate against a
	// materialized snapshot). -> NormalizedQuery.SnapshotVersion.
	SnapshotVersion string `json:"snapshot_version,omitempty"`
}

// ExportRequest is the input to the `export` verb: materialize a query result to
// a named output format (parquet/json/fasta/vcf/mmcif). The reproducibility
// anchor is independent of the output format — the logical-record hash is over
// canonical NDJSON, not the export bytes (PRD section 6.1). It coerces to a
// contract.NormalizedQuery with Operation="export" and OutputFormat set.
type ExportRequest struct {
	// SourceID is the source to export from. -> NormalizedQuery.SourceID.
	SourceID string `json:"source_id"`

	// Filters is the filter-driven query to export (mutually exclusive with IDs at
	// the surface layer). -> NormalizedQuery.Filters.
	Filters []FilterInput `json:"filters,omitempty"`

	// IDs is the explicit identifier list to export (mutually exclusive with
	// Filters). -> NormalizedQuery.IDs.
	IDs []string `json:"ids,omitempty"`

	// OutputFormat is the desired export format token (e.g. "parquet", "json",
	// "fasta", "vcf", "mmcif"). -> NormalizedQuery.OutputFormat.
	OutputFormat string `json:"output_format"`

	// SnapshotVersion pins the export to a content-addressed snapshot so the export
	// is reproducible. -> NormalizedQuery.SnapshotVersion.
	SnapshotVersion string `json:"snapshot_version,omitempty"`

	// RequestedAssembly pins the genome assembly the export is rendered in.
	// -> NormalizedQuery.RequestedAssembly.
	RequestedAssembly string `json:"requested_assembly,omitempty"`
}

// JobsRequest is the input to the `jobs` verb: query the status of an
// asynchronous job (a long export or large search). The async job lifecycle
// (polling interval, cancellation) is explicitly DEFERRED to the surfaces track
// (design deferred item 2); the frozen contract is an opaque job id plus an
// optional cancel intent. `jobs` is a control-plane verb and does NOT coerce to a
// NormalizedQuery.
type JobsRequest struct {
	// JobID is the opaque identifier of the job to query, returned by a prior
	// async export/search. Not a NormalizedQuery field — control-plane only.
	JobID string `json:"job_id"`

	// Cancel, when true, requests cancellation of the job rather than a status
	// read. The cancellation semantics are deferred to the surfaces track.
	Cancel bool `json:"cancel,omitempty"`
}

// VerifyRequest is the input to the `verify` verb: prove a previously returned
// manifest reproduces, by re-deriving it from the pinned snapshot and pinned
// connector code (PRD section 6.1; resolver.Verify). The caller supplies the
// manifest as raw JSON bytes; the surface unmarshals it to *contract.Manifest and
// hands it to resolver.Verify. `verify` does NOT coerce to a NormalizedQuery — its
// input IS a manifest.
type VerifyRequest struct {
	// Manifest is the JSON-encoded contract.Manifest to verify (the artifact that
	// shipped with a prior result). The surface unmarshals it to *contract.Manifest
	// and calls resolver.Verify; an unmarshal failure is INVALID_FILTER-class local
	// validation, a verify refusal is a translated engine error.
	Manifest []byte `json:"manifest"`
}
