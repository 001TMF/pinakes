package resolver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// jsonEqual reports whether two values have identical canonical JSON encodings.
// It is the comparison substrate for Verify's re-derivation checks because the
// manifest is a JSON contract that ships over the wire: a JSON round-trip
// collapses nil vs empty slices (omitempty), so a byte comparison of the JSON is
// robust to that distinction where reflect.DeepEqual is not. The Manifest and its
// nested types contain NO Go maps, so json.Marshal is deterministic and this
// comparison is total and order-stable.
func jsonEqual(a, b any) (bool, error) {
	ab, err := json.Marshal(a)
	if err != nil {
		return false, err
	}
	bb, err := json.Marshal(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ab, bb), nil
}

// Verify proves that a manifest reproduces. It is airtight and NON-circular: it
// RE-DERIVES the entire canonical manifest from TRUSTED inputs only — the pinned
// RAW RecordSet (reloaded from the content-addressed store), the registered
// connector, and this engine — by re-running the SAME assembly Resolve uses, then
// asserts the presented manifest equals the re-derived one FIELD BY FIELD.
//
// This closes the fundamental gap that the logical-record hash covers ONLY the
// per-record fields: every OTHER DERIVED manifest field (completeness,
// served-from, provenance, license/attribution, schema/version pins, the per-
// source provenance) is metadata outside the hash and is a tamper vector unless
// re-derived and compared. The final canonical-JSON backstop guarantees every
// such derived field — present or future — is re-derived and compared.
//
// SCOPE — the one thing Verify does NOT attest: the caller's recorded Query
// (Operation, IDs, Filters, ResolveTo, Limit, Cursor, RequestedAssembly,
// OutputFormat) is INPUT, not derived — a content-addressed DATA snapshot does
// not encode the request that produced it, so these fields cannot be re-derived
// and are EXCLUDED from the backstop (comparing them would be a tautology, since
// the re-derivation is seeded from the presented query). Only the load-bearing
// Query.SnapshotVersion is verified, for consistency with the source pin. A
// passing Verify therefore attests: re-issuing this query against the pinned
// snapshot reproduces these exact records and this entire derived manifest — it
// does NOT attest that the recorded request text is the original.
//
// Refusal proceeds cheap-precondition-first (precise, early-out errors), then the
// re-derivation, then field comparisons:
//
//  1. nil manifest                         -> ErrManifestNil
//  2. not reproducible                     -> ErrNotReproducible
//  3. no sources                           -> ErrNoSources
//  4. multi-source manifest                -> ErrMultiSourceUnsupported
//  5. source maturity < L2                 -> ErrImmatureSource
//  6. source snapshot empty / "latest"    -> ErrUnpinnedSource
//  7. manifest-schema version mismatch     -> ErrManifestSchemaDrift
//  8. engine version mismatch              -> ErrEngineMismatch
//  9. serializer version mismatch          -> ErrSerializerDrift
//  10. source not in registry               -> ErrUnknownSource
//  11. connector spec version mismatch      -> ErrSpecDrift
//  12. filter-semantics hash drift          -> ErrFilterDrift
//  13. identifier-graph version unavailable -> ErrGraphDrift
//  14. RE-DERIVE (load pinned raw -> Normalize -> hash -> assemble)
//     load not found / corrupt           -> ErrSnapshotNotFound / store ErrCorrupt
//  15. logical-record hash mismatch         -> ErrHashMismatch
//  16. schema version mismatch              -> ErrSchemaDrift
//  17. completeness drift                   -> ErrCompletenessDrift
//  18. served-from drift                    -> ErrServedFromDrift
//  19. provenance drift (graph + transforms)-> ErrProvenanceDrift
//  20. serializer codec drift               -> ErrSerializerDrift
//  21. source license/attribution drift     -> ErrLicenseDrift
//  22. query pin disagrees with source pin  -> ErrQuerySnapshotMismatch
//  23. any other re-derived field differs   -> ErrManifestDrift (airtight backstop)
func (r *Resolver) Verify(ctx context.Context, m *contract.Manifest) error {
	if m == nil {
		return ErrManifestNil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// 2. Verify has nothing to prove about a result that never claimed
	// reproducibility (a reproducible:false manifest is honest, not broken).
	if !m.Reproducible {
		return ErrNotReproducible
	}

	// 3-4. Single-source manifest shape (one FilterLogicHash / spec / schema /
	// query). Multi-source verification is deferred; refuse rather than verify only
	// the first source.
	if len(m.Sources) == 0 {
		return ErrNoSources
	}
	if len(m.Sources) > 1 {
		// LOCKSTEP with assembleManifest (resolver.go): the resolver only ever emits a
		// single-source manifest today, so a >1-source manifest is either malformed or
		// from a future multi-source join that has NOT yet taught Verify to attest every
		// source (each source's FilterLogicHash / ConnectorSpecVersion / schema, plus a
		// multi-snapshot re-derivation and per-source license/served-from checks).
		// Refuse loudly rather than verify only m.Sources[0] and rubber-stamp the rest.
		// When multi-source joins land, implement that per-source attestation HERE, in
		// the same change that makes assembleManifest emit more than one source.
		return fmt.Errorf("%w: %d sources", ErrMultiSourceUnsupported, len(m.Sources))
	}
	sp := m.Sources[0]

	// 5-6. Determinism preconditions, re-checked independently of SetReproducible so
	// a tampered Reproducible:true with an L1 / unpinned source is still refused.
	if !sp.Maturity.DeterminismClaimable() {
		return fmt.Errorf("%w: source %q is %s", ErrImmatureSource, sp.SourceID, sp.Maturity)
	}
	if sp.SnapshotVersion == "" || sp.SnapshotVersion == reservedLatest {
		return fmt.Errorf("%w: source %q snapshot=%q", ErrUnpinnedSource, sp.SourceID, sp.SnapshotVersion)
	}

	// 7-9. Version compatibility with THIS engine (cheap, precise early-outs).
	if m.ManifestSchemaVersion != contract.ManifestSchemaVersion {
		return fmt.Errorf("%w: manifest=%q engine=%q", ErrManifestSchemaDrift, m.ManifestSchemaVersion, contract.ManifestSchemaVersion)
	}
	if m.EngineVersion != r.engineVersion {
		return fmt.Errorf("%w: manifest=%q engine=%q", ErrEngineMismatch, m.EngineVersion, r.engineVersion)
	}
	if m.SerializerCodec.SerializerVersion != canon.SerializerVersion {
		return fmt.Errorf("%w: manifest=%q engine=%q", ErrSerializerDrift, m.SerializerCodec.SerializerVersion, canon.SerializerVersion)
	}

	// 10-12. The pinned connector must be present and unchanged to re-execute.
	src, ok := r.sources[sp.SourceID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownSource, sp.SourceID)
	}
	if src.ConnectorSpecVersion != m.ConnectorSpecVersion {
		return fmt.Errorf("%w: manifest=%q registry=%q", ErrSpecDrift, m.ConnectorSpecVersion, src.ConnectorSpecVersion)
	}
	if got := src.Connector.FilterSemantics().Hash; got != m.FilterLogicHash {
		return fmt.Errorf("%w: manifest=%q connector=%q", ErrFilterDrift, m.FilterLogicHash, got)
	}

	// 13. If the manifest pins an identifier-graph version, the resolver's current
	// graph must provide exactly it (a precise, early refusal; the full provenance
	// comparison below is the airtight backstop for the same field).
	if gv := m.Provenance.IdentifierGraphVersion; gv != "" {
		if r.graph == nil || r.graph.Version() != gv {
			have := "<no graph>"
			if r.graph != nil {
				have = r.graph.Version()
			}
			return fmt.Errorf("%w: manifest=%q engine=%q", ErrGraphDrift, gv, have)
		}
	}

	// 14. RE-DERIVE the canonical expected manifest from the pinned raw snapshot,
	// the registry source, and this engine. A missing pin or a corrupt store is a
	// hard refusal (the store self-verifies content addressing on every Get).
	expected, err := r.rederive(ctx, m, src, sp.SnapshotVersion)
	if err != nil {
		return err
	}

	// 15-22. Field-by-field comparison against the re-derived truth, with precise
	// errors for the high-value drift categories. Scalar fields compare directly;
	// the slice-bearing fields (completeness per-source, provenance transforms) and
	// the whole-manifest backstop compare via canonical JSON so a nil-vs-empty
	// difference from a JSON round-trip is never a false rejection.
	if expected.LogicalRecordHash != m.LogicalRecordHash {
		return fmt.Errorf("%w: manifest=%q re-derived=%q", ErrHashMismatch, m.LogicalRecordHash, expected.LogicalRecordHash)
	}
	if expected.SchemaVersion != m.SchemaVersion {
		return fmt.Errorf("%w: manifest=%q re-derived=%q", ErrSchemaDrift, m.SchemaVersion, expected.SchemaVersion)
	}
	if eq, err := jsonEqual(expected.Completeness, m.Completeness); err != nil {
		return fmt.Errorf("resolver: verify completeness: %w", err)
	} else if !eq {
		return fmt.Errorf("%w: manifest=%s re-derived=%s", ErrCompletenessDrift, m.Completeness.State, expected.Completeness.State)
	}
	if expected.ServedFrom != m.ServedFrom {
		return fmt.Errorf("%w: manifest=%s re-derived=%s", ErrServedFromDrift, m.ServedFrom, expected.ServedFrom)
	}
	if eq, err := jsonEqual(expected.Provenance, m.Provenance); err != nil {
		return fmt.Errorf("resolver: verify provenance: %w", err)
	} else if !eq {
		return fmt.Errorf("%w: identifier-graph version manifest=%q re-derived=%q (and/or transforms)",
			ErrProvenanceDrift, m.Provenance.IdentifierGraphVersion, expected.Provenance.IdentifierGraphVersion)
	}
	if expected.SerializerCodec != m.SerializerCodec {
		return fmt.Errorf("%w: serializer codec parameters differ", ErrSerializerDrift)
	}
	if expected.Sources[0].License != m.Sources[0].License {
		return fmt.Errorf("%w: source %q", ErrLicenseDrift, sp.SourceID)
	}
	if m.Query.SnapshotVersion != sp.SnapshotVersion {
		return fmt.Errorf("%w: query=%q source=%q", ErrQuerySnapshotMismatch, m.Query.SnapshotVersion, sp.SnapshotVersion)
	}

	// 23. Airtight backstop over every DERIVED field: any remaining re-derived
	// field (e.g. a source's maturity or upstream source version, or a field added
	// to the manifest in the future) must match. The caller's recorded Query is
	// EXCLUDED — it is input, not derived (a data snapshot does not encode the
	// request), so comparing it here would be a tautology; its load-bearing pin was
	// verified above. Both sides are zeroed on Query so the comparison is over the
	// derived manifest only.
	ec, mc := *expected, *m
	ec.Query = contract.NormalizedQuery{}
	mc.Query = contract.NormalizedQuery{}
	if eq, err := jsonEqual(&ec, &mc); err != nil {
		return fmt.Errorf("resolver: verify manifest: %w", err)
	} else if !eq {
		return fmt.Errorf("%w (a re-derived field differs from the manifest, e.g. source maturity or source version)", ErrManifestDrift)
	}
	return nil
}
