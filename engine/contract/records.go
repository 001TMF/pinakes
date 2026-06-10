package contract

// RecordSet is the raw, source-native result of Connector.Retrieve, before
// normalization. It preserves exactly what the upstream returned so the
// source-native record can be carried alongside the normalized view (PRD
// sections 5.1, 7.2 step 2). The bytes are NOT yet the reproducibility anchor —
// that is computed over the normalized logical record set (see NormalizedRecords
// and the canonical-serialization spec in CONTRACTS.md).
type RecordSet struct {
	// SourceID is the connector that produced these records.
	SourceID string `json:"source_id" yaml:"source_id"`

	// SourceVersion is the upstream source's own version/release at retrieval
	// time, recorded for the manifest and canary triage.
	SourceVersion string `json:"source_version,omitempty" yaml:"source_version,omitempty"`

	// Records is the ordered list of source-native records. Each Raw payload is
	// the verbatim upstream representation (the connector decides its codec,
	// typically the source's own JSON). Order is whatever the source returned and
	// is NOT yet the canonical order — normalization imposes the deterministic
	// record-set ordering rule.
	Records []RawRecord `json:"records" yaml:"records"`

	// RetrievalStartCount / RetrievalEndCount capture the source's authoritative
	// total at the start and end of the pagination walk, so mid-walk source
	// mutation is detectable (PRD section 6.2). When the source exposes a total
	// and these differ, retrieval must flag the mutation rather than claim
	// Complete. Zero means "not exposed by the source".
	RetrievalStartCount int64 `json:"retrieval_start_count,omitempty" yaml:"retrieval_start_count,omitempty"`
	RetrievalEndCount   int64 `json:"retrieval_end_count,omitempty" yaml:"retrieval_end_count,omitempty"`
}

// RawRecord is a single source-native record: a stable per-source accession plus
// the verbatim upstream bytes.
type RawRecord struct {
	// SourceAccession is the source's own stable identifier for the record (the
	// key cross-version diff is keyed on, PRD section 7.6).
	SourceAccession string `json:"source_accession" yaml:"source_accession"`

	// Raw is the verbatim upstream payload for this record, preserved unaltered.
	Raw []byte `json:"raw" yaml:"raw"`
}

// NormalizedRecords is the normalized, canonical result of Connector.Normalize.
// It is the artifact the reproducibility anchor is computed over: the canonical
// NDJSON logical-record digest is a SHA-256 over the Records in their canonical
// form and canonical order (PRD section 6.1; CONTRACTS.md).
//
// Per PRD section 7.4 the normalized schema carries MANDATORY assembly /
// ontology-version / unit / ambiguity context. These live on every
// NormalizedRecord and in the set-level Provenance so liftover and ID mapping
// are explicit, provenance-stamped transforms and so conflicting many-to-many
// identifier mappings are surfaced rather than silently resolved.
type NormalizedRecords struct {
	// SourceID is the connector that produced these records.
	SourceID string `json:"source_id" yaml:"source_id"`

	// Records is the list of normalized logical records. After canonicalization
	// they are sorted by the deterministic record-set ordering rule (by
	// LogicalID, then SourceAccession; see CONTRACTS.md) so the digest is stable.
	Records []NormalizedRecord `json:"records" yaml:"records"`

	// SchemaVersion is the version of the normalized domain schema these records
	// conform to. It participates in the manifest so a schema change is
	// detectable.
	SchemaVersion string `json:"schema_version" yaml:"schema_version"`

	// Provenance carries the set-level normalization provenance: the explicit,
	// stamped transforms (liftover, ID mapping) applied during normalization.
	Provenance NormalizationProvenance `json:"provenance" yaml:"provenance"`
}

// NormalizedRecord is one normalized logical record. It ALWAYS carries the
// source-native record alongside the normalized fields (PRD section 5.1) plus
// the mandatory section-7.4 context.
type NormalizedRecord struct {
	// LogicalID is the canonical, namespace-qualified logical identifier for the
	// record (e.g. "ensembl_gene:ENSG00000139618"). It is the primary key of the
	// deterministic record-set ordering rule.
	LogicalID string `json:"logical_id" yaml:"logical_id"`

	// SourceAccession is the originating source's own accession, preserved.
	SourceAccession string `json:"source_accession" yaml:"source_accession"`

	// Fields is the normalized field map. Values are kept as already-canonical
	// JSON-encoded scalars/structures so the canonical serializer's
	// encoding-normalization, float-formatting, and null/empty/missing rules
	// apply uniformly (see CONTRACTS.md).
	Fields map[string]any `json:"fields" yaml:"fields"`

	// SourceNative is the verbatim source-native record this normalized record
	// was derived from (PRD section 5.1 — "source-native record preserved"). It
	// travels in the logical record but is excluded from the canonical digest
	// input via the rules in CONTRACTS.md so source-side byte churn does not
	// break reproducibility of the normalized view.
	SourceNative []byte `json:"source_native,omitempty" yaml:"source_native,omitempty"`

	// Assembly is the genome assembly the record's coordinates are in (GRCh37 /
	// GRCh38 / T2T-CHM13). MANDATORY for any coordinate-bearing record (PRD
	// section 7.4). Empty only for records with no genomic coordinates.
	Assembly string `json:"assembly,omitempty" yaml:"assembly,omitempty"`

	// OntologyVersion is the version of the ontology/identifier authority the
	// record's terms are resolved against (e.g. Ensembl vs RefSeq vs GENCODE
	// release). MANDATORY where the record carries ontology-bound terms (PRD
	// section 7.4).
	OntologyVersion string `json:"ontology_version,omitempty" yaml:"ontology_version,omitempty"`

	// Units maps measurement field names to their unit (e.g. "mass" -> "Da").
	// MANDATORY for any record carrying a measured quantity (PRD section 7.4) so
	// a unitless number is never ambiguous.
	Units map[string]string `json:"units,omitempty" yaml:"units,omitempty"`

	// Ambiguities surfaces conflicting many-to-many identifier mappings rather
	// than silently picking a winner (PRD section 7.4). Each entry records the
	// candidate mappings, their sources, confidence, and which authority won
	// under the documented authority policy. MANDATORY where ambiguity exists.
	Ambiguities []Ambiguity `json:"ambiguities,omitempty" yaml:"ambiguities,omitempty"`
}

// Ambiguity records a surfaced many-to-many identifier-mapping conflict (PRD
// sections 7.4, 8.1; DECISIONS F10 hybrid authority).
type Ambiguity struct {
	// Field is the normalized field whose mapping is ambiguous.
	Field string `json:"field" yaml:"field"`

	// Candidates are the conflicting candidate values with their provenance.
	Candidates []AmbiguityCandidate `json:"candidates" yaml:"candidates"`

	// ResolvedBy names the authority that won under the documented per-ID-type
	// authority policy (DECISIONS F10). Empty if left unresolved and surfaced.
	ResolvedBy string `json:"resolved_by,omitempty" yaml:"resolved_by,omitempty"`
}

// AmbiguityCandidate is one candidate in an Ambiguity, with the edge provenance
// from the versioned identifier graph (PRD section 7.4).
type AmbiguityCandidate struct {
	Value         string  `json:"value" yaml:"value"`
	Source        string  `json:"source" yaml:"source"`
	SourceVersion string  `json:"source_version,omitempty" yaml:"source_version,omitempty"`
	Confidence    float64 `json:"confidence" yaml:"confidence"`
	// ValidFrom / ValidUntil bound the validity window of the mapping edge.
	ValidFrom  string `json:"valid_from,omitempty" yaml:"valid_from,omitempty"`
	ValidUntil string `json:"valid_until,omitempty" yaml:"valid_until,omitempty"`
}

// NormalizationProvenance is the set-level record of the explicit, stamped
// transforms applied during normalization (PRD section 7.4) — liftover and ID
// mapping are never implicit.
type NormalizationProvenance struct {
	// Transforms is the ordered list of transforms applied (e.g. a GRCh37->GRCh38
	// liftover with the chain file version).
	Transforms []Transform `json:"transforms,omitempty" yaml:"transforms,omitempty"`

	// IdentifierGraphVersion is the version of the versioned identifier graph
	// used to resolve cross-source IDs as-of the snapshot (PRD section 8.1).
	IdentifierGraphVersion string `json:"identifier_graph_version,omitempty" yaml:"identifier_graph_version,omitempty"`
}

// Transform is one explicit, provenance-stamped normalization transform.
type Transform struct {
	// Kind is the transform kind (e.g. "liftover", "id_mapping").
	Kind string `json:"kind" yaml:"kind"`
	// From / To describe the transform's source and target spaces (e.g.
	// "GRCh37" -> "GRCh38").
	From string `json:"from,omitempty" yaml:"from,omitempty"`
	To   string `json:"to,omitempty" yaml:"to,omitempty"`
	// Tool / Version pin the transform implementation (e.g. a liftover chain
	// file or mapping table version) for reproducibility.
	Tool    string `json:"tool,omitempty" yaml:"tool,omitempty"`
	Version string `json:"version,omitempty" yaml:"version,omitempty"`
}
