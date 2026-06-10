package contract

// SemanticsSpec describes a connector's encoded web-UI filter logic — the
// behavior the source's API does not expose but its web UI applies, captured as
// VERSIONED, HASHED logic (PRD sections 7.1, 7.2 step 4). This is the connector-
// local code that reproduces "what the website would have returned," and its
// hash is pinned into every manifest so a change to the filter semantics is
// detectable and so verify() can refuse a manifest whose semantics drifted.
//
// SemanticsSpec is returned by Connector.FilterSemantics. The hash here is the
// FilterLogicHash that lands in Manifest.FilterLogicHash (PRD section 6.1).
type SemanticsSpec struct {
	// Version is the monotonic version of this connector's filter-semantics
	// logic. It is bumped whenever the encoded behavior changes and is recorded
	// alongside the hash for human readability.
	Version string `json:"version" yaml:"version"`

	// Hash is the content hash of the filter-semantics logic, formatted as
	// "sha256:<hex>". It is computed by the connector over the canonical
	// representation of its encoded semantics (the rules/source/tables that drive
	// FilterSemantics) and is the value pinned into the manifest. Two engine
	// builds with identical semantics MUST produce the same hash.
	Hash string `json:"hash" yaml:"hash"`

	// Fields enumerates the normalized fields this connector can filter on,
	// together with their operators and enums. It is the basis of the per-source
	// JSON Schema the catalog publishes so an agent can validate a query locally
	// before calling (PRD section 9.3).
	Fields []SemanticField `json:"fields" yaml:"fields"`

	// BenchmarkVerified is true only once the connector's BioRetrievalBench suite
	// has confirmed the encoded semantics match the source's web UI (PRD section
	// 5.1). It is a precondition for L2+; an L1 connector reports false here.
	BenchmarkVerified bool `json:"benchmark_verified" yaml:"benchmark_verified"`
}

// SemanticField describes one filterable normalized field for catalog/JSON-
// Schema generation and local validation (PRD section 9.3).
type SemanticField struct {
	// Name is the normalized field name.
	Name string `json:"name" yaml:"name"`

	// Type is the field's JSON-Schema-compatible type ("string", "integer",
	// "number", "boolean", "array").
	Type string `json:"type" yaml:"type"`

	// Operators are the comparison operators permitted on the field (e.g. "eq",
	// "lte", "gte", "in", "range").
	Operators []string `json:"operators,omitempty" yaml:"operators,omitempty"`

	// Enum, if non-empty, constrains the field to a closed set of values so a
	// BAD_ENUM error can be raised locally (PRD section 9.3).
	Enum []string `json:"enum,omitempty" yaml:"enum,omitempty"`

	// Required marks the field as required (or part of a required combination).
	Required bool `json:"required,omitempty" yaml:"required,omitempty"`
}
