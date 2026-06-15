package contract

import "context"

// Connector is the FROZEN interface every source connector implements (PRD
// section 7.1). It is the single most important signature in the project: the
// declarative YAML spec covers the uniform part (auth, limits, license,
// pagination, outputs), and this typed plugin implements the part that is
// genuinely code — query planning, retrieval, normalization, and the encoded
// web-UI filter semantics.
//
// The four methods map one-to-one onto the request lifecycle (PRD section 8.2):
//
//	Plan      — turn a NormalizedQuery into a concrete execution Plan.
//	Retrieve  — execute the Plan through the Governor, paginating to completion
//	            with count reconciliation; return the source-native RecordSet and
//	            the complete-or-fail Completeness.
//	Normalize — map the source-native RecordSet to NormalizedRecords, preserving
//	            the source-native record and stamping assembly/ontology/unit/
//	            ambiguity (PRD sections 5.1, 7.4).
//	FilterSemantics — the connector's versioned, hashed web-UI filter logic,
//	            whose hash is pinned into every manifest.
//
// FREEZE: this interface is read-only contract. A connector merges only when its
// BioRetrievalBench suite and an independent adversarial attack suite are green
// (PRD section 7.1; DECISIONS F6). Any change to this signature routes through
// the single platform agent (DECISIONS F8).
type Connector interface {
	// Plan resolves a NormalizedQuery into a concrete execution Plan: the upstream
	// calls, the pagination policy (including whether count reconciliation is
	// possible), and the dry-run estimates. It must not perform retrieval.
	Plan(q NormalizedQuery) (Plan, error)

	// Retrieve executes the Plan, acquiring every upstream call permit through
	// gov, and paginates to completion. It returns the source-native RecordSet
	// and the Completeness verdict. It MUST honor the complete-or-fail invariant:
	// return CompleteState only when the retrieved count reconciles against the
	// source's authoritative total; otherwise BestEffort (with a reason) or
	// Partial, never a false Complete (PRD section 6.2; Build Handoff invariant 3).
	Retrieve(p Plan, gov *Governor) (RecordSet, Completeness, error)

	// Normalize maps a source-native RecordSet to NormalizedRecords. It MUST
	// preserve the source-native record alongside the normalized view (PRD
	// section 5.1) and populate the mandatory assembly / ontology-version / unit /
	// ambiguity context (PRD section 7.4). The returned records are the input to
	// the canonical logical-record digest (CONTRACTS.md).
	Normalize(rs RecordSet) (NormalizedRecords, error)

	// FilterSemantics returns the connector's encoded web-UI filter logic as a
	// versioned, hashed SemanticsSpec. The hash is pinned into every manifest as
	// FilterLogicHash so semantics drift is detectable and verify() can refuse a
	// drifted manifest (PRD sections 6.1, 7.1).
	FilterSemantics() SemanticsSpec
}

// SequenceExporter is an OPTIONAL connector capability, kept OFF the frozen
// Connector interface so adding it touches no existing connector. A connector
// whose records reference an external, immutable sequence payload (nucleotide /
// protein FASTA fetched by accession) implements it so `export --output-format
// fasta` can materialize real bytes through the engine rather than a side fetch.
//
// The resolver type-asserts a source's connector to SequenceExporter when an
// export requests a sequence format; a connector that does not implement it makes
// that format unavailable (the export refuses with a clear error rather than
// silently returning a metadata-only locator).
//
// The returned FASTA bytes are DERIVED data: they are NOT part of the logical-
// record digest, the manifest, or any snapshot. Sequences are immutable per
// accession.version, so the export is a pure function of the verified accession
// set the records carry — its determinism rides on the already-reconciled set,
// not on a second reproducibility anchor. The implementation MUST preserve the
// records' canonical order and MUST be complete-or-fail: if it cannot return a
// sequence for every requested record it returns an error, never a short set.
type SequenceExporter interface {
	// ExportFASTA returns the FASTA bytes for records, in their given (canonical)
	// order, fetching every sequence through gov permits like any other call. ctx
	// carries the request deadline/cancellation so a long multi-batch export aborts
	// when the caller disconnects.
	ExportFASTA(ctx context.Context, records []NormalizedRecord, gov *Governor) ([]byte, error)
}
