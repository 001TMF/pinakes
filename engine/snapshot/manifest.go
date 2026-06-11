package snapshot

// manifest.go defines the SnapshotManifest — the small, immutable, content-
// addressed object that IS a snapshot version (PRD section 7.6: "a snapshot = a
// pinned source version -> a set of content-addressed chunks + a manifest of
// chunk refs"). It is deliberately distinct from contract.Manifest, which is the
// re-runnable provenance record that ships with a query result. This manifest is
// the storage-layer index from a version label to its ordered chunk set.
//
// The manifest is itself stored as a content-addressed object: its bytes are the
// deterministic JSON below, its key is their SHA-256. A Version label therefore
// resolves to a manifest-object key, and the manifest resolves to the chunk keys
// — two content-addressed hops, both self-verifying. Because the manifest is
// content-addressed, two versions with identical payloads collapse to the same
// manifest object (and obviously the same chunks), the strongest possible dedup.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
)

// ManifestFormatVersion is the version of the SnapshotManifest JSON shape. It is
// embedded in every manifest so a future format change is detectable; it is
// independent of contract.ManifestSchemaVersion (a different artifact).
const ManifestFormatVersion = "1.0.0"

// ChunkRef is one entry in a snapshot manifest: a content-addressed chunk's key
// plus its length. Order in the manifest is the payload order, so concatenating
// the chunks' bytes in manifest order reconstructs the payload exactly. The
// Length is redundant with the stored object but lets a reader pre-size buffers
// and lets a manifest be validated against a target total size without fetching
// every chunk.
type ChunkRef struct {
	// Key is the bare-hex SHA-256 content key of the chunk object.
	Key string `json:"key"`
	// Length is the chunk's byte length.
	Length int `json:"length"`
}

// SnapshotManifest pins one immutable snapshot version: its source identity and
// version, the chunking config used (so the payload can be re-chunked
// identically), the ordered chunk refs, and the total payload length. It is the
// object a Version label resolves to.
type SnapshotManifest struct {
	// FormatVersion is ManifestFormatVersion at write time.
	FormatVersion string `json:"format_version"`

	// SourceID is the connector/source this snapshot materializes (e.g.
	// "clinvar"). It matches contract.RecordSet.SourceID.
	SourceID string `json:"source_id"`

	// SourceVersion is the upstream source's own release identifier this snapshot
	// pins (e.g. "2024-06"). It is recorded for provenance and surfaced via
	// contract.ServedFrom.SourceVersion; it is NOT the snapshot Version label.
	SourceVersion string `json:"source_version"`

	// ChunkerConfig is the exact content-defined chunking config the payload was
	// split under. Recording it makes re-chunking reproducible (a different config
	// would produce a different chunk set; see chunker.go).
	ChunkerConfig ChunkerConfig `json:"chunker_config"`

	// Chunks are the ordered content-addressed chunk refs. Concatenating their
	// bytes in this order reconstructs the payload byte-for-byte.
	Chunks []ChunkRef `json:"chunks"`

	// TotalLength is the payload's total byte length (the sum of chunk lengths).
	// It is a cheap integrity check against the chunk refs.
	TotalLength int64 `json:"total_length"`
}

// encode serializes the manifest to deterministic JSON: a fixed Go struct field
// order, no insignificant whitespace, and HTML escaping disabled (the keys/values
// here are ASCII identifiers and hashes, so no escaping concern, but we disable
// it so the bytes are exactly the obvious JSON). The bytes are stable across runs
// and platforms, which is required because the manifest is content-addressed —
// the same logical manifest MUST hash to the same key.
func (m SnapshotManifest) encode() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, fmt.Errorf("snapshot: encode manifest: %w", err)
	}
	// json.Encoder appends a trailing newline; keep it — it is deterministic and
	// part of the canonical manifest bytes, so the manifest key is stable.
	return buf.Bytes(), nil
}

// decodeManifest parses manifest bytes produced by encode. It is strict: an
// unknown field is rejected, so a forward-incompatible manifest fails loudly
// rather than silently dropping data.
func decodeManifest(b []byte) (SnapshotManifest, error) {
	var m SnapshotManifest
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return SnapshotManifest{}, fmt.Errorf("snapshot: decode manifest: %w", err)
	}
	return m, nil
}

// validate checks the manifest's internal consistency: the chunk lengths sum to
// TotalLength and every chunk key is well-formed. It does NOT fetch chunks; that
// integrity is checked by the content-addressed Get on read.
func (m SnapshotManifest) validate() error {
	// Format drift must fail LOUDLY, not silently degrade: a manifest written under a
	// different FormatVersion may carry differently-shaped or differently-meaning
	// fields that we would otherwise misinterpret.
	if m.FormatVersion != ManifestFormatVersion {
		return fmt.Errorf("snapshot: manifest format version %q does not match expected %q", m.FormatVersion, ManifestFormatVersion)
	}
	var sum int64
	for i, c := range m.Chunks {
		if !validKey(c.Key) {
			return fmt.Errorf("snapshot: manifest chunk %d has invalid key %q", i, c.Key)
		}
		if c.Length < 0 {
			return fmt.Errorf("snapshot: manifest chunk %d has negative length %d", i, c.Length)
		}
		// Guard the int64 accumulation against overflow so a crafted manifest cannot
		// wrap sum around to spuriously equal a tampered TotalLength.
		if sum > math.MaxInt64-int64(c.Length) {
			return fmt.Errorf("snapshot: manifest chunk lengths overflow int64 at chunk %d", i)
		}
		sum += int64(c.Length)
	}
	if sum != m.TotalLength {
		return fmt.Errorf("snapshot: manifest total_length %d != sum of chunk lengths %d", m.TotalLength, sum)
	}
	return nil
}
