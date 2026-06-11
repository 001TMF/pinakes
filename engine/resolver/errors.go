package resolver

import "errors"

// Sentinel errors. Every one is a LOUD refusal: the resolver fails closed rather
// than return a result whose determinism it cannot stand behind. Callers can
// errors.Is against these; several wrap an underlying cause (e.g. snapshot
// corruption) with %w so the chain is inspectable.
var (
	// ErrUnknownSource is returned when a query (or a manifest under Verify)
	// names a source id that is not in the resolver's registry.
	ErrUnknownSource = errors.New("resolver: source is not in the registry")

	// ErrSnapshotNotFound is returned when a query pins a concrete snapshot
	// version that the store does not hold. A concrete pin can only exist if it
	// was materialized, so an absent pin is a hard error, not a silent live fall
	// back.
	ErrSnapshotNotFound = errors.New("resolver: pinned snapshot version is not in the store")

	// ErrManifestNil is returned by Verify on a nil manifest.
	ErrManifestNil = errors.New("resolver: nil manifest")

	// ErrNotReproducible is returned by Verify when the manifest is not marked
	// reproducible. Verify proves reproducibility; it has nothing to prove about a
	// result that never claimed it (latest / L1 / cache / best-effort / partial).
	ErrNotReproducible = errors.New("resolver: manifest is not reproducible — nothing to verify")

	// ErrNoSources is returned by Verify when the manifest carries no sources.
	ErrNoSources = errors.New("resolver: manifest has no sources")

	// ErrMultiSourceUnsupported is returned by Verify for a multi-source manifest.
	// The frozen manifest shape carries a single FilterLogicHash /
	// ConnectorSpecVersion / SchemaVersion / Query, so it is single-source; the
	// multi-source join and its verification are deferred (see package doc). Verify
	// refuses loudly rather than silently verify only the first source.
	ErrMultiSourceUnsupported = errors.New("resolver: multi-source manifest verification is not yet supported")

	// ErrImmatureSource is returned by Verify when a source's maturity is below L2
	// (L0/L1 can never be deterministic).
	ErrImmatureSource = errors.New("resolver: source maturity is below L2 — determinism is not claimable")

	// ErrUnpinnedSource is returned by Verify when a source's snapshot version is
	// empty or the reserved, non-reproducible "latest".
	ErrUnpinnedSource = errors.New("resolver: source snapshot version is empty or \"latest\" — not pinned")

	// ErrEngineMismatch is returned by Verify when the manifest's engine version
	// does not match this resolver's engine version.
	ErrEngineMismatch = errors.New("resolver: manifest engine version does not match this engine")

	// ErrSpecDrift is returned by Verify when the registered connector's spec
	// version no longer matches the manifest's ConnectorSpecVersion. Verify must
	// re-execute the EXACT pinned connector the manifest was built against.
	ErrSpecDrift = errors.New("resolver: connector spec version has drifted from the manifest")

	// ErrFilterDrift is returned by Verify when the connector's filter-semantics
	// hash no longer matches the manifest's FilterLogicHash (the web-UI filter
	// logic changed without a manifest rebuild).
	ErrFilterDrift = errors.New("resolver: connector filter-semantics hash has drifted from the manifest")

	// ErrSerializerDrift is returned by Verify when the engine's canonical
	// serializer version no longer matches the manifest's serializer version. Old
	// manifests must be verified against their vendored, pinned serializer.
	ErrSerializerDrift = errors.New("resolver: serializer version has drifted from the manifest")

	// ErrSchemaDrift is returned by Verify when the re-derived normalized-schema
	// version no longer matches the manifest's SchemaVersion.
	ErrSchemaDrift = errors.New("resolver: normalized schema version has drifted from the manifest")

	// ErrGraphDrift is returned by Verify when the manifest pins an identifier-
	// graph version the resolver's current graph does not match.
	ErrGraphDrift = errors.New("resolver: identifier-graph version has drifted from the manifest")

	// ErrProvenanceDrift is returned by Verify when the re-derived set-level
	// normalization provenance (identifier-graph version AND the explicit
	// normalization transforms) does not match the manifest's recorded provenance.
	// Provenance is metadata OUTSIDE the logical-record hash, so it must be
	// re-derived and compared explicitly for Verify to be airtight.
	ErrProvenanceDrift = errors.New("resolver: re-derived provenance does not match the manifest")

	// ErrManifestSchemaDrift is returned by Verify when the manifest's schema
	// version is not the engine's frozen ManifestSchemaVersion.
	ErrManifestSchemaDrift = errors.New("resolver: manifest schema version does not match the engine contract")

	// ErrQuerySnapshotMismatch is returned by Verify when the manifest's query pin
	// disagrees with its source's snapshot pin — the manifest would re-issue
	// against a different snapshot than it claims to be pinned to.
	ErrQuerySnapshotMismatch = errors.New("resolver: manifest query snapshot pin disagrees with the source pin")

	// ErrCompletenessDrift is returned by Verify when the manifest's completeness
	// does not match what the pinned snapshot re-derives — e.g. a best-effort
	// result tampered to claim Complete, which would hide data loss and break the
	// complete-or-fail invariant.
	ErrCompletenessDrift = errors.New("resolver: re-derived completeness does not match the manifest")

	// ErrServedFromDrift is returned by Verify when the manifest's served-from
	// stamp does not match the pinned snapshot's (e.g. flipped from snapshot to
	// live, or an altered source version).
	ErrServedFromDrift = errors.New("resolver: re-derived served-from does not match the manifest")

	// ErrLicenseDrift is returned by Verify when the manifest's per-source license
	// (including the required attribution) does not match the registered source —
	// attribution and posture are locked to the source, not caller-supplied.
	ErrLicenseDrift = errors.New("resolver: manifest source license does not match the registered source")

	// ErrManifestDrift is the airtight backstop: the fully re-derived expected
	// manifest is not byte-equal to the presented one in some field not covered by
	// a more specific refusal. No manifest field outside the logical hash is left
	// unguarded.
	ErrManifestDrift = errors.New("resolver: re-derived manifest does not match the presented manifest")

	// ErrHashMismatch is the terminal refusal: the re-derived logical-record hash
	// does not equal the manifest's anchor. The result does NOT reproduce.
	ErrHashMismatch = errors.New("resolver: re-derived logical-record hash does not match the manifest anchor")
)
