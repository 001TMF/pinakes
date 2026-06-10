// Package literature is the arXiv-backed LITERATURE domain — a separate
// spine-tip that reuses Provenir's engine primitives (the content-addressed
// snapshot store, the canonical hasher in engine/canon, the manifest/verify
// service, the Governor, and the IDL->CLI/MCP/REST surfaces) WITHOUT going
// through the biology connector contract.
//
// It is deliberately NOT a connectors/<source>.yaml plugin behind the frozen
// contract.Connector interface: that interface and contract.NormalizedRecord
// are biology-shaped (Plan/Retrieve/Normalize with assembly/ontology_version/
// units/ambiguities, count reconciliation, the identifier graph), and a paper
// exercises almost none of it. Forcing arXiv through it would put pressure on a
// frozen contract (CONTRACTS.md A). Instead this domain defines its own
// document-shaped record below. See ARXIV.md for the full decision, the
// per-paper license posture, the cost model, and the sequencing (DECISIONS F11
// / X9; BUILD_ROADMAP section 3b).
//
// FREEZE: this package touches no frozen path (engine/, idl/,
// schema/manifest.schema.json). It is a sibling domain, not contract code.
//
// This is a Stage-appropriate SKELETON: the engine runtime it plugs into does
// not exist yet (Provenir is at Stage 0). The types here capture the record
// shape so the conversion pipeline and surfaces can be built against a fixed
// target later; there is no retrieval/conversion logic yet.
package literature

// PaperRecord is one arXiv paper VERSION — the unit of the literature domain.
// The key is immutable (a given arXiv id+version never changes), which makes the
// determinism/verify story cleaner than any live API: the same record always
// canonicalizes to the same logical-record hash.
type PaperRecord struct {
	// ArxivID is the version-pinned identifier, e.g. "arxiv:2401.12345@v2". The
	// version suffix is mandatory — an unversioned id is not a reproducible record.
	ArxivID string `json:"arxiv_id" yaml:"arxiv_id"`

	// Markdown is the converted body. Figures are NOT inlined as bytes; they are
	// referenced by their content hash (see Figures), so the markdown stays small
	// and cheap for an agent to read.
	Markdown string `json:"markdown" yaml:"markdown"`

	// Figures is the ordered list of figures referenced by the markdown, each a
	// content-addressed reference (never bytes). An agent fetches the bytes for a
	// figure only when it actually needs that figure, via asset(sha256).
	Figures []FigureRef `json:"figures" yaml:"figures"`

	// License is the per-paper license bucket. It is recorded even under a blanket
	// arXiv permission because CC attribution and share-alike obligations run to
	// the author, not to arXiv (ARXIV.md section 4).
	License string `json:"license" yaml:"license"`

	// Attribution is the embedded author/citation attribution string required for
	// CC-BY / CC-BY-SA papers (mirrors connectors/spec.go requiresAttribution).
	Attribution string `json:"attribution,omitempty" yaml:"attribution,omitempty"`

	// ConverterVersion pins the LaTeX->md / PDF->md converter that produced
	// Markdown, so a converter change is detectable and old manifests verify
	// against the vendored converter (same discipline as SerializerVersion).
	ConverterVersion string `json:"converter_version" yaml:"converter_version"`
}

// FigureRef is a content-addressed reference to one figure. The bytes live once
// in the image CAS at Hash (cross-paper dedup is free); the markdown and the
// agent-facing manifest carry only the hash plus human/agent-useful context.
type FigureRef struct {
	// Hash is the content address of the image bytes, "sha256:" + lowerhex,
	// matching the manifest digest format used across the engine.
	Hash string `json:"hash" yaml:"hash"`

	// MediaType is the image MIME type (e.g. "image/png"), so a consumer can
	// decide whether to fetch without retrieving the bytes.
	MediaType string `json:"media_type,omitempty" yaml:"media_type,omitempty"`

	// Caption is the figure caption from the source, kept in the cheap markdown so
	// an agent can often reason about a figure without fetching its bytes at all.
	Caption string `json:"caption,omitempty" yaml:"caption,omitempty"`
}
