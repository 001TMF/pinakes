package idl

import "github.com/pinakes/pinakes/engine/contract"

// This file holds the HAND-WRITTEN typed response struct for every verb. Like the
// requests, they are explicit (no reflection) and serializer-stable: they embed
// the frozen contract result types (engine/contract) by pointer so the surfaces
// render exactly what the engine produced — the NormalizedRecords plus the
// re-runnable Manifest — without re-modelling them.
//
// RENDER CONTRACT: every response carries an optional *Error (the IDL error
// model, errors.go). On the happy path Error is nil and the result fields are
// populated; on a refusal Error is set (with a stable Code) and the result fields
// are nil. The surfaces render Error to their native envelope (REST status + JSON,
// MCP tool error, CLI stderr) but the Code is identical across all three.
//
// The frozen result types are embedded by POINTER and never copied/re-modelled,
// so the manifest a caller verifies is byte-identical to the one the engine
// emitted — the #3 moat ("a reproducible bio dataset is a Pinakes manifest").

// SourceSummary is one source's catalog metadata: the honest, first-class fields
// an agent needs to plan a query (PRD sections 5.1, 9.3). It is assembled by the
// catalog from the resolver's source registry, NOT from a NormalizedQuery result.
type SourceSummary struct {
	// SourceID is the connector id (e.g. "ensembl"). -> resolver.Source.ID.
	SourceID string `json:"source_id"`

	// Maturity is the source's declared maturity short code ("L0".."L3"). Rendered
	// from contract.MaturityLevel.String so a caller knows how much of the
	// determinism promise applies. -> resolver.Source.Maturity.
	Maturity string `json:"maturity"`

	// License is the per-source license declaration (SPDX, posture, attribution).
	// Embedded directly from the frozen contract.License. -> resolver.Source.License.
	License contract.License `json:"license"`
}

// CatalogResponse is the output of the `catalog` verb. With no SourceID it carries
// the Sources list (metadata for every registered source); with a SourceID it
// additionally carries that source's filter Schema, built from
// SemanticsSpec.Fields (PRD section 9.3), so the agent can validate filters
// locally before querying.
type CatalogResponse struct {
	// Sources is every registered source's metadata, in a stable, registry-sorted
	// order (serializer-stable: a slice, not a map). Populated for the list form.
	Sources []SourceSummary `json:"sources,omitempty"`

	// Schema is the requested source's filter schema: the SemanticsSpec.Fields the
	// agent validates filters against. Embedded from the frozen contract type so
	// the catalog publishes exactly what the connector declared. Populated only
	// when the request named a SourceID.
	Schema *contract.SemanticsSpec `json:"schema,omitempty"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// SearchResponse is the output of the `search` verb: the normalized records and
// the re-runnable manifest the engine produced. Both are embedded from the frozen
// contract types by pointer, unmodified.
type SearchResponse struct {
	// Records is the normalized, canonical logical-record set (the artifact the
	// reproducibility anchor is computed over). -> resolver.Resolve return value.
	Records *contract.NormalizedRecords `json:"records,omitempty"`

	// Manifest is the re-runnable provenance record that ships with the result —
	// the artifact `verify` executes against. -> resolver.Resolve return value.
	Manifest *contract.Manifest `json:"manifest,omitempty"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// GetResponse is the output of the `get` verb. Shape-identical to SearchResponse:
// both return the normalized records plus the manifest from resolver.Resolve, so
// a caller renders them the same way regardless of how the records were selected.
type GetResponse struct {
	// Records is the normalized logical-record set for the requested IDs.
	Records *contract.NormalizedRecords `json:"records,omitempty"`

	// Manifest is the re-runnable provenance record for the result.
	Manifest *contract.Manifest `json:"manifest,omitempty"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// ResolveResponse is the output of the `resolve` verb: the records carry the
// mapped identifiers in their normalized Fields, and any conflicting many-to-many
// mapping is surfaced in NormalizedRecord.Ambiguities rather than silently
// resolved (PRD section 7.4). The manifest pins the identifier-graph version that
// produced the mapping (Manifest.Provenance.IdentifierGraphVersion).
type ResolveResponse struct {
	// Records is the normalized records with resolved identifiers and surfaced
	// ambiguities. -> resolver.Resolve return value.
	Records *contract.NormalizedRecords `json:"records,omitempty"`

	// Manifest is the re-runnable provenance record, pinning the identifier-graph
	// version used for the mapping. -> resolver.Resolve return value.
	Manifest *contract.Manifest `json:"manifest,omitempty"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// EstimateResponse is the output of the `estimate` verb: the connector's dry-run
// Plan estimates, never substituting for count reconciliation (PRD section 9.2).
// The fields mirror contract.Plan.Estimated* exactly.
type EstimateResponse struct {
	// SourceID echoes the estimated source. -> contract.Plan.SourceID.
	SourceID string `json:"source_id"`

	// EstimatedRecords is the connector's estimate of records the query would
	// return. -> contract.Plan.EstimatedRecords.
	EstimatedRecords int64 `json:"estimated_records"`

	// EstimatedBytes is the connector's estimate of result bytes.
	// -> contract.Plan.EstimatedBytes.
	EstimatedBytes int64 `json:"estimated_bytes"`

	// EstimatedSourceCalls is the connector's estimate of upstream calls the walk
	// would make (for quota checks). -> contract.Plan.EstimatedSourceCalls.
	EstimatedSourceCalls int64 `json:"estimated_source_calls"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// ExportResponse is the output of the `export` verb. The export bytes themselves
// are a derived artifact streamed/located out-of-band (large payloads are not
// inlined in the response envelope); the response carries the LOCATOR plus the
// manifest, so the export's provenance is verifiable independently of the bytes.
type ExportResponse struct {
	// Manifest is the re-runnable provenance record for the exported result — the
	// reproducibility anchor (logical-record hash) is over canonical NDJSON, NOT
	// over the export bytes (PRD section 6.1). -> resolver.Resolve return value.
	Manifest *contract.Manifest `json:"manifest,omitempty"`

	// Location is the opaque locator for the produced export artifact (a path,
	// object key, or signed URL — the surfaces track decides the scheme). Empty
	// when the export was produced asynchronously and is fronted by a JobID.
	Location string `json:"location,omitempty"`

	// OutputFormat echoes the produced format token. -> NormalizedQuery.OutputFormat.
	OutputFormat string `json:"output_format,omitempty"`

	// JobID is set when the export ran asynchronously; the caller polls it via the
	// `jobs` verb. The async lifecycle is deferred to the surfaces track.
	JobID string `json:"job_id,omitempty"`

	// Error is the IDL error model entry; nil on success.
	Error *Error `json:"error,omitempty"`
}

// JobsResponse is the output of the `jobs` verb: the status of an asynchronous
// job. The status vocabulary and lifecycle are DEFERRED to the surfaces track
// (design deferred item 2); the frozen contract is an opaque id, a status token,
// and an optional terminal error.
type JobsResponse struct {
	// JobID echoes the queried job. -> JobsRequest.JobID.
	JobID string `json:"job_id"`

	// State is the opaque job state token (e.g. "queued", "running", "done",
	// "failed"). The closed vocabulary is defined by the surfaces track.
	State string `json:"state"`

	// Location is the export locator once a successful job is done (mirrors
	// ExportResponse.Location). Empty until then.
	Location string `json:"location,omitempty"`

	// Error is the IDL error model entry; nil on success. A job that terminated in
	// failure carries a translated engine Error here.
	Error *Error `json:"error,omitempty"`
}

// VerifyResponse is the output of the `verify` verb. resolver.Verify returns only
// an error (a pass is a nil error); the IDL surfaces that as a boolean plus the
// optional refusal. Verified=true means re-issuing the query against the pinned
// snapshot reproduces these exact records and this entire derived manifest.
type VerifyResponse struct {
	// Verified is true iff resolver.Verify returned nil (the manifest reproduces).
	// When false, Error carries the translated refusal code (e.g. HASH_MISMATCH,
	// SPEC_DRIFT, NOT_REPRODUCIBLE).
	Verified bool `json:"verified"`

	// Error is the translated verify refusal when Verified is false; nil when
	// Verified is true.
	Error *Error `json:"error,omitempty"`
}
