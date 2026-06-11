package contract

// ManifestSchemaVersion is the version of the manifest contract itself. It is
// emitted in every Manifest and matches the $id version of
// schema/manifest.schema.json. Bumping the manifest shape requires bumping this
// and the JSON Schema together (they are frozen as a pair; see CONTRACTS.md).
const ManifestSchemaVersion = "1.0.0"

// Manifest is the re-runnable provenance record that ships with every result —
// the artifact verify() executes against (PRD sections 6.1, 9.2). It is the
// product's #3 moat: "a reproducible bio dataset is a Pinakes manifest"
// (DECISIONS, PRD section 17.1). The JSON encoding of this type is the contract
// validated by schema/manifest.schema.json; the two are frozen together.
//
// A manifest pins everything verify() needs to reproduce the result against a
// content-addressed snapshot plus vendored, pinned connector code (PRD section
// 6.1):
//
//   - EngineVersion, ConnectorSpecVersion, FilterLogicHash
//   - SerializerCodec (serializer/codec parameters)
//   - per-source SnapshotVersion(s)
//   - LogicalRecordHash (SHA-256 over the canonical NDJSON logical record set —
//     NOT the Parquet bytes; PRD section 6.1, Build Handoff invariant 2)
//   - Completeness and ServedFrom
//   - per-source license/attribution
//
// Hard determinism rules encoded by SetReproducible / Reproducible:
//
//   - A manifest produced against `latest` is reproducible:false (PRD section
//     6.1).
//   - An L1 (Proxied) source is NEVER reproducible/deterministic (PRD section
//     5.1; Build Handoff invariant 1).
//   - Determinism is claimable only for a snapshot-served result (ServedFrom).
type Manifest struct {
	// ManifestSchemaVersion is the version of the manifest contract (matches the
	// JSON Schema). Always set to ManifestSchemaVersion when emitting.
	ManifestSchemaVersion string `json:"manifest_schema_version" yaml:"manifest_schema_version"`

	// EngineVersion is the Pinakes engine version that produced the result. A
	// client/server engine mismatch is detectable from this (PRD section 8.5).
	EngineVersion string `json:"engine_version" yaml:"engine_version"`

	// ConnectorSpecVersion is the version of the connector spec/plugin that
	// produced the result. verify() executes against this exact, vendored,
	// pinned connector code (PRD section 6.1).
	ConnectorSpecVersion string `json:"connector_spec_version" yaml:"connector_spec_version"`

	// FilterLogicHash is the hash of the connector's local filter-semantics logic
	// (SemanticsSpec.Hash), formatted "sha256:<hex>". verify() refuses a manifest
	// whose filter logic has drifted (PRD section 6.1).
	FilterLogicHash string `json:"filter_logic_hash" yaml:"filter_logic_hash"`

	// SerializerCodec pins the serializer/codec parameters used to produce the
	// canonical digest input and any derived export artifact (PRD section 6.1).
	// The logical-record hash is reproducible only under these exact parameters.
	SerializerCodec SerializerCodec `json:"serializer_codec" yaml:"serializer_codec"`

	// Query is the normalized query that produced the result, so verify() can
	// re-issue the identical request against the pinned snapshot.
	Query NormalizedQuery `json:"query" yaml:"query"`

	// Sources is the per-source provenance: snapshot version, maturity, license,
	// attribution, and source version for every source that contributed (PRD
	// sections 2.2, 6.1, 13). A single-source result has one entry.
	Sources []SourceProvenance `json:"sources" yaml:"sources"`

	// LogicalRecordHash is the reproducibility anchor: a SHA-256 over the
	// canonical NDJSON logical record set, formatted "sha256:<hex>" (PRD section
	// 6.1; canonical-serialization spec in CONTRACTS.md). It is NOT a hash of the
	// Parquet/export bytes, which are a derived, non-byte-stable artifact.
	LogicalRecordHash string `json:"logical_record_hash" yaml:"logical_record_hash"`

	// SchemaVersion is the normalized domain schema version of the records
	// (NormalizedRecords.SchemaVersion), pinned so a schema change is detectable.
	SchemaVersion string `json:"schema_version" yaml:"schema_version"`

	// Completeness is the complete-or-fail result (PRD section 6.2). A manifest is
	// emitted only for a result the engine was willing to return; a failed
	// reconciliation fails the request and produces no Complete manifest.
	Completeness Completeness `json:"completeness" yaml:"completeness"`

	// ServedFrom is the freshness stamp (PRD section 6.3). Determinism is
	// claimable only when ServedFrom.DeterminismClaimable() is true.
	ServedFrom ServedFrom `json:"served_from" yaml:"served_from"`

	// Provenance is the set-level normalization provenance (liftover / ID mapping
	// transforms and the identifier-graph version; PRD section 7.4).
	Provenance NormalizationProvenance `json:"provenance" yaml:"provenance"`

	// Reproducible states whether verify() is promised to reproduce this result
	// byte-for-byte. Set it ONLY via SetReproducible so the determinism rules
	// cannot be bypassed.
	Reproducible bool `json:"reproducible" yaml:"reproducible"`
}

// SourceProvenance is the per-source provenance entry in a Manifest. Each source
// that contributed to the result carries its snapshot version, maturity, license
// posture, and embedded attribution (PRD sections 6.1, 13).
type SourceProvenance struct {
	// SourceID is the connector id (e.g. "ensembl").
	SourceID string `json:"source_id" yaml:"source_id"`

	// Maturity is the source's declared maturity level. An L1 source forces the
	// whole manifest to reproducible:false.
	Maturity MaturityLevel `json:"maturity" yaml:"maturity"`

	// SnapshotVersion is the content-addressed snapshot version this source's
	// records came from. The value "latest" (or empty) marks a non-reproducible
	// result. This is the value verify() re-runs against (PRD section 6.1).
	SnapshotVersion string `json:"snapshot_version" yaml:"snapshot_version"`

	// SourceVersion is the upstream source's own version/release identifier.
	SourceVersion string `json:"source_version,omitempty" yaml:"source_version,omitempty"`

	// License is the source's license declaration; Attribution is embedded per
	// source in exports and recorded here (PRD sections 2.2, 13).
	License License `json:"license" yaml:"license"`
}

// SerializerCodec pins the serializer/codec parameters that define the canonical
// digest input. The logical-record hash reproduces only under these exact
// parameters (PRD section 6.1). The spec these fields name is the canonical-
// serialization digest spec in CONTRACTS.md.
type SerializerCodec struct {
	// SerializerVersion is the version of the canonical serializer that produced
	// the NDJSON digest input. It participates in the cache key (PRD section
	// 7.2) and the manifest.
	SerializerVersion string `json:"serializer_version" yaml:"serializer_version"`

	// DigestAlgorithm is the hash algorithm over the canonical NDJSON; always
	// "sha256" in this contract (Build Handoff invariant 2).
	DigestAlgorithm string `json:"digest_algorithm" yaml:"digest_algorithm"`

	// CanonicalForm names the canonical record form the digest is computed over;
	// always "ndjson" — the canonical NDJSON logical record set, never Parquet
	// (PRD section 6.1).
	CanonicalForm string `json:"canonical_form" yaml:"canonical_form"`

	// UnicodeNormalization names the string normalization applied; always "NFC"
	// (UTF-8 NFC; see CONTRACTS.md).
	UnicodeNormalization string `json:"unicode_normalization" yaml:"unicode_normalization"`
}

// DefaultSerializerCodec returns the frozen serializer/codec parameters this
// contract version pins: NDJSON canonical form, SHA-256 digest, UTF-8 NFC. The
// SerializerVersion is supplied by the engine build.
func DefaultSerializerCodec(serializerVersion string) SerializerCodec {
	return SerializerCodec{
		SerializerVersion:    serializerVersion,
		DigestAlgorithm:      "sha256",
		CanonicalForm:        "ndjson",
		UnicodeNormalization: "NFC",
	}
}

// SetReproducible computes and sets the Reproducible flag from the manifest's
// own contents, enforcing every determinism rule in one place. The manifest is
// reproducible ONLY when ALL hold (PRD sections 5.1, 6.1, 6.3):
//
//   - the result was served from a pinned snapshot (ServedFrom claimable);
//   - the completeness is Complete (a best-effort/partial result is not a
//     reproducible whole answer);
//   - EVERY contributing source is L2+ (any L1 source forces false);
//   - EVERY contributing source pins a concrete snapshot version that is not the
//     reserved, non-reproducible "latest".
//
// It returns the value it set so callers can assert on it. This is the single
// authority for the reproducible flag; do not set Manifest.Reproducible directly.
func (m *Manifest) SetReproducible() bool {
	// Reconciled() (not IsComplete()) is deliberate hardening: a Complete state whose
	// reconciled count does not equal its authoritative count must never claim
	// reproducibility. This is a no-op for valid NewComplete-built manifests (count
	// already == authoritative) and only defends against hand-built/tampered states.
	repro := m.ServedFrom.DeterminismClaimable() && m.Completeness.Reconciled() && len(m.Sources) > 0
	for _, s := range m.Sources {
		if !s.Maturity.DeterminismClaimable() { // L0/L1 can never be reproducible
			repro = false
			break
		}
		if s.SnapshotVersion == "" || s.SnapshotVersion == "latest" { // `latest` is non-reproducible
			repro = false
			break
		}
	}
	m.Reproducible = repro
	return repro
}
