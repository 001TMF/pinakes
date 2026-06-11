package resolver

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/idgraph"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// materializeOne resolves a single reproducible manifest and returns the resolver
// (sharing the store) plus the manifest, for Verify tests.
func materializeOne(t *testing.T) (*Resolver, *snapshot.Store, *memBackend, *contract.Manifest) {
	t.Helper()
	store, be := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if !m.Reproducible {
		t.Fatal("fixture manifest is not reproducible")
	}
	return r, store, be, m
}

func TestVerify_NilManifest(t *testing.T) {
	r, _, _, _ := materializeOne(t)
	if err := r.Verify(context.Background(), nil); !errors.Is(err, ErrManifestNil) {
		t.Fatalf("expected ErrManifestNil, got %v", err)
	}
}

func TestVerify_NotReproducible(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Reproducible = false
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrNotReproducible) {
		t.Fatalf("expected ErrNotReproducible, got %v", err)
	}
}

func TestVerify_NoSources(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources = nil
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrNoSources) {
		t.Fatalf("expected ErrNoSources, got %v", err)
	}
}

func TestVerify_MultiSourceUnsupported(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources = append(m.Sources, m.Sources[0])
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrMultiSourceUnsupported) {
		t.Fatalf("expected ErrMultiSourceUnsupported, got %v", err)
	}
}

func TestVerify_ImmatureSource(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].Maturity = contract.L1Proxied // hand-tampered: claims reproducible but L1
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrImmatureSource) {
		t.Fatalf("expected ErrImmatureSource, got %v", err)
	}
}

func TestVerify_UnpinnedSource(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].SnapshotVersion = "latest"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrUnpinnedSource) {
		t.Fatalf("expected ErrUnpinnedSource for latest, got %v", err)
	}
	m.Sources[0].SnapshotVersion = ""
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrUnpinnedSource) {
		t.Fatalf("expected ErrUnpinnedSource for empty, got %v", err)
	}
}

func TestVerify_EngineMismatch(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.EngineVersion = "pinakes-engine/other"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrEngineMismatch) {
		t.Fatalf("expected ErrEngineMismatch, got %v", err)
	}
}

func TestVerify_SerializerDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.SerializerCodec.SerializerVersion = "9.9.9"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrSerializerDrift) {
		t.Fatalf("expected ErrSerializerDrift, got %v", err)
	}
}

func TestVerify_UnknownSource(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].SourceID = "ghost"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("expected ErrUnknownSource, got %v", err)
	}
}

func TestVerify_SpecDrift(t *testing.T) {
	// Same store (so the snapshot is loadable), but the registered connector now
	// reports a different spec version than the manifest was built against.
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}

	drifted := mockSource("pdb", contract.L2Normalized, true)
	drifted.ConnectorSpecVersion = "mock/2.0.0"
	rd := NewResolver(map[string]Source{"pdb": drifted}, testGovernor(), store, nil, testEngineVersion)
	if err := rd.Verify(context.Background(), m); !errors.Is(err, ErrSpecDrift) {
		t.Fatalf("expected ErrSpecDrift, got %v", err)
	}
}

func TestVerify_FilterDrift(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}

	drifted := mockSource("pdb", contract.L2Normalized, true)
	drifted.Connector.(*mockConnector).semHash = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	rd := NewResolver(map[string]Source{"pdb": drifted}, testGovernor(), store, nil, testEngineVersion)
	if err := rd.Verify(context.Background(), m); !errors.Is(err, ErrFilterDrift) {
		t.Fatalf("expected ErrFilterDrift, got %v", err)
	}
}

func TestVerify_GraphDrift(t *testing.T) {
	store, _ := newMemStore(t)
	g1, err := idgraph.Build([]idgraph.Edge{
		{FromNamespace: "a", FromID: "x", ToNamespace: "b", ToID: "y", Source: "s", SourceVersion: "1", Confidence: 1.0},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build g1: %v", err)
	}
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, g1, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "get", AsOfSnapshot: true})
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if m.Provenance.IdentifierGraphVersion == "" {
		t.Fatal("expected a stamped graph version")
	}

	g2, err := idgraph.Build([]idgraph.Edge{
		{FromNamespace: "a", FromID: "x", ToNamespace: "b", ToID: "z", Source: "s", SourceVersion: "1", Confidence: 1.0},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build g2: %v", err)
	}
	if g1.Version() == g2.Version() {
		t.Fatal("g1 and g2 must differ for this test")
	}
	rd := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, g2, testEngineVersion)
	if err := rd.Verify(context.Background(), m); !errors.Is(err, ErrGraphDrift) {
		t.Fatalf("expected ErrGraphDrift, got %v", err)
	}
}

func TestVerify_HashMismatch(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.LogicalRecordHash = "sha256:dead00000000000000000000000000000000000000000000000000000000beef"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("expected ErrHashMismatch, got %v", err)
	}
}

func TestVerify_SchemaDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.SchemaVersion = "genomics/9.9.9"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrSchemaDrift) {
		t.Fatalf("expected ErrSchemaDrift, got %v", err)
	}
}

// TestVerify_ProvenanceDrift: a manifest tampered to drop its identifier-graph
// version (while the query still opts into as-of resolution) is refused, because
// the re-derived provenance no longer matches. The graph version is outside the
// logical hash, so only the explicit provenance comparison catches this.
func TestVerify_ProvenanceDrift(t *testing.T) {
	store, _ := newMemStore(t)
	g, err := idgraph.Build([]idgraph.Edge{
		{FromNamespace: "a", FromID: "x", ToNamespace: "b", ToID: "y", Source: "s", SourceVersion: "1", Confidence: 1.0},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, g, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "get", AsOfSnapshot: true})
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if m.Provenance.IdentifierGraphVersion == "" {
		t.Fatal("expected a stamped graph version on the as-of manifest")
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("pre-tamper Verify must pass: %v", err)
	}

	// Tamper: drop the recorded graph version but keep Query.AsOfSnapshot=true.
	// Rule 12 (graph-exists) skips on the empty version; only the provenance
	// re-derivation comparison catches the inconsistency.
	m.Provenance.IdentifierGraphVersion = ""
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrProvenanceDrift) {
		t.Fatalf("expected ErrProvenanceDrift, got %v", err)
	}
}

// TestVerify_CompletenessDrift: flipping the completeness (the complete-or-fail
// integrity field) is caught — a tampered Complete count cannot hide data loss.
func TestVerify_CompletenessDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Completeness = contract.NewComplete(99, 99) // wrong reconciled/authoritative count
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrCompletenessDrift) {
		t.Fatalf("expected ErrCompletenessDrift, got %v", err)
	}
}

// TestVerify_ServedFromDrift: flipping the served-from stamp (e.g. snapshot->live
// or an altered source version) is caught.
func TestVerify_ServedFromDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.ServedFrom = contract.Live(m.Sources[0].SourceVersion)
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrServedFromDrift) {
		t.Fatalf("expected ErrServedFromDrift, got %v", err)
	}
}

// TestVerify_LicenseDrift: tampering the per-source license/attribution is caught;
// attribution and posture are locked to the registered source.
func TestVerify_LicenseDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].License.Attribution = "forged attribution"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrLicenseDrift) {
		t.Fatalf("expected ErrLicenseDrift, got %v", err)
	}
}

// TestVerify_ManifestSchemaDrift: a manifest claiming a different manifest-schema
// version is refused.
func TestVerify_ManifestSchemaDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.ManifestSchemaVersion = "9.9.9"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrManifestSchemaDrift) {
		t.Fatalf("expected ErrManifestSchemaDrift, got %v", err)
	}
}

// TestVerify_QuerySnapshotMismatch: the manifest's query pin must agree with its
// source pin, or it would re-issue against a different snapshot than it claims.
func TestVerify_QuerySnapshotMismatch(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Query.SnapshotVersion = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrQuerySnapshotMismatch) {
		t.Fatalf("expected ErrQuerySnapshotMismatch, got %v", err)
	}
}

// TestVerify_BackstopSourceVersionDrift: a field not covered by a named check
// (the upstream source version) is still caught by the DeepEqual backstop.
func TestVerify_BackstopSourceVersionDrift(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].SourceVersion = "forged-source-version"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrManifestDrift) {
		t.Fatalf("expected ErrManifestDrift, got %v", err)
	}
}

// TestVerify_BackstopMaturityUpgrade: a maturity upgrade (L2->L3) passes the early
// "is L2+" check but is caught by the backstop against the registered source.
func TestVerify_BackstopMaturityUpgrade(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].Maturity = contract.L3Materialized // registry is L2
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrManifestDrift) {
		t.Fatalf("expected ErrManifestDrift for maturity upgrade, got %v", err)
	}
}

// TestVerify_QueryRequestFieldsAreRecordedNotAttested documents the precise
// boundary of Verify: the caller's recorded query fields (Operation, Filters,
// IDs, ...) are INPUT, not re-derivable from the data snapshot, so tampering them
// is NOT caught — while the load-bearing Query.SnapshotVersion IS. This locks the
// honest scope of the reproducibility claim (re-issue-against-pin reproduces the
// records and derived manifest; the recorded request text is not attested). If a
// future filter-replay verification is added, this test changes deliberately.
func TestVerify_QueryRequestFieldsAreRecordedNotAttested(t *testing.T) {
	r, _, _, m := materializeOne(t)
	// Non-pin request fields: tampering them does not change the pinned-read
	// records or the derived manifest, and is (documented as) not attested.
	m.Query.Operation = "get"
	m.Query.Filters = []contract.Filter{{Field: "organism", Operator: "eq", Value: "forged"}}
	m.Query.OutputFormat = "fasta"
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("non-pin query fields are recorded-only; Verify should still pass, got %v", err)
	}
	// But the load-bearing snapshot pin IS attested.
	m.Query.SnapshotVersion = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrQuerySnapshotMismatch) {
		t.Fatalf("expected ErrQuerySnapshotMismatch for a tampered query pin, got %v", err)
	}
}

// TestVerify_JSONRoundTrip: a manifest that has been marshaled to JSON and back
// (the wire/persistence path) still verifies. This guards the whole comparison
// against JSON-induced nil-vs-empty differences.
func TestVerify_JSONRoundTrip(t *testing.T) {
	r, _, _, m := materializeOne(t)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m2 contract.Manifest
	if err := json.Unmarshal(b, &m2); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := r.Verify(context.Background(), &m2); err != nil {
		t.Fatalf("Verify of a JSON-round-tripped manifest must pass: %v", err)
	}
}

// TestVerify_EmptyTransformsNoFalseRejection: a connector that emits an empty
// (non-nil) transforms slice must still verify, both in-memory and after a JSON
// round-trip that collapses the empty slice to nil. (Regression for the
// nil-vs-empty false-rejection a naive deep-equal backstop would cause.)
func TestVerify_EmptyTransformsNoFalseRejection(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	src.Connector.(*mockConnector).transforms = []contract.Transform{} // empty, non-nil
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("in-memory Verify must pass with empty transforms: %v", err)
	}
	b, _ := json.Marshal(m)
	var m2 contract.Manifest
	if err := json.Unmarshal(b, &m2); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := r.Verify(context.Background(), &m2); err != nil {
		t.Fatalf("round-tripped Verify must pass with empty transforms: %v", err)
	}
}

// TestVerify_TransformsDrift: tampering the normalization transforms (a fake
// liftover) is caught as provenance drift — the transform audit trail is locked.
func TestVerify_TransformsDrift(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	src.Connector.(*mockConnector).transforms = []contract.Transform{{Kind: "liftover", From: "GRCh37", To: "GRCh38", Tool: "chain", Version: "1"}}
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("pre-tamper Verify must pass: %v", err)
	}
	// Forge the transform: claim a different chain-file version than was applied.
	m.Provenance.Transforms = []contract.Transform{{Kind: "liftover", From: "GRCh37", To: "GRCh38", Tool: "chain", Version: "FORGED"}}
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrProvenanceDrift) {
		t.Fatalf("expected ErrProvenanceDrift for forged transform, got %v", err)
	}
}

// TestVerify_TamperedSnapshot: corrupting the stored bytes makes Verify refuse
// loudly with the store's ErrCorrupt — content-addressing is self-verifying.
func TestVerify_TamperedSnapshot(t *testing.T) {
	r, _, be, m := materializeOne(t)
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("pre-tamper Verify must pass: %v", err)
	}
	be.poison()
	err := r.Verify(context.Background(), m)
	if !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("expected snapshot.ErrCorrupt after tamper, got %v", err)
	}
}

// TestVerify_PinnedNotFoundInStore: a reproducible manifest whose snapshot is
// absent from the store is refused with ErrSnapshotNotFound (reached only after
// all the cheap precondition checks pass).
func TestVerify_PinnedNotFoundInStore(t *testing.T) {
	r, _, _, m := materializeOne(t)
	m.Sources[0].SnapshotVersion = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("expected ErrSnapshotNotFound, got %v", err)
	}
}
