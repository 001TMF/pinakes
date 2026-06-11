package resolver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/idgraph"
)

// TestKeystone_EndToEnd is the load-bearing test: a fresh L2 Complete query is
// materialized, the manifest is reproducible, and Verify re-derives a
// byte-identical logical hash. This is the reproducibility promise end to end.
func TestKeystone_EndToEnd(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "search"}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if nr == nil || m == nil {
		t.Fatal("Resolve returned nil records/manifest")
	}
	if !m.Reproducible {
		t.Fatalf("expected reproducible:true, got false (servedFrom=%s, completeness=%s)", m.ServedFrom, m.Completeness.State)
	}
	if m.ServedFrom.Kind != contract.ServedSnapshot || !m.ServedFrom.DeterminismClaimable() {
		t.Fatalf("expected snapshot serve, got %s", m.ServedFrom)
	}
	if len(m.Sources) != 1 || m.Sources[0].SnapshotVersion == "" || m.Sources[0].SnapshotVersion == "latest" {
		t.Fatalf("expected a concrete pinned snapshot version, got %+v", m.Sources)
	}
	if m.LogicalRecordHash == "" {
		t.Fatal("empty logical record hash")
	}
	if m.ManifestSchemaVersion != contract.ManifestSchemaVersion {
		t.Fatalf("manifest schema version = %q", m.ManifestSchemaVersion)
	}
	// The manifest's query must be re-issuable: it pins the concrete snapshot.
	if m.Query.SnapshotVersion != m.Sources[0].SnapshotVersion {
		t.Fatalf("manifest query pin %q != source pin %q", m.Query.SnapshotVersion, m.Sources[0].SnapshotVersion)
	}

	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify of a freshly materialized manifest must pass: %v", err)
	}
}

// TestDeterminism_ByteIdentical proves the hash is invariant across repeated
// resolves and across the materialize vs pinned-read paths.
func TestDeterminism_ByteIdentical(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	conn := src.Connector.(*mockConnector)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "search"}
	_, m1, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #1: %v", err)
	}
	_, m2, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #2: %v", err)
	}
	if m1.LogicalRecordHash != m2.LogicalRecordHash {
		t.Fatalf("hash not deterministic: %q vs %q", m1.LogicalRecordHash, m2.LogicalRecordHash)
	}
	if m1.Sources[0].SnapshotVersion != m2.Sources[0].SnapshotVersion {
		t.Fatalf("snapshot version not content-addressed-stable: %q vs %q", m1.Sources[0].SnapshotVersion, m2.Sources[0].SnapshotVersion)
	}

	// Pinned read of the materialized version: same hash, and NO new upstream call.
	before := conn.calls()
	pin := contract.NormalizedQuery{SourceID: "pdb", Operation: "search", SnapshotVersion: m1.Sources[0].SnapshotVersion}
	_, m3, err := r.Resolve(context.Background(), pin)
	if err != nil {
		t.Fatalf("pinned Resolve: %v", err)
	}
	if conn.calls() != before {
		t.Fatalf("pinned read must not call upstream Retrieve (before=%d after=%d)", before, conn.calls())
	}
	if m3.LogicalRecordHash != m1.LogicalRecordHash {
		t.Fatalf("pinned-read hash %q != materialized hash %q", m3.LogicalRecordHash, m1.LogicalRecordHash)
	}
	if !m3.Reproducible || m3.ServedFrom.Kind != contract.ServedSnapshot {
		t.Fatalf("pinned read must be reproducible snapshot serve, got reproducible=%v served=%s", m3.Reproducible, m3.ServedFrom)
	}
	if err := r.Verify(context.Background(), m3); err != nil {
		t.Fatalf("Verify pinned-read manifest: %v", err)
	}
}

// TestResolve_LatestIsLiveNonReproducible: an explicit "latest" query is served
// live and is honestly non-reproducible.
func TestResolve_LatestIsLiveNonReproducible(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "search", SnapshotVersion: "latest"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible {
		t.Fatal("a latest query must be reproducible:false")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("expected live serve, got %s", m.ServedFrom)
	}
	if err := r.Verify(context.Background(), m); !errors.Is(err, ErrNotReproducible) {
		t.Fatalf("Verify of a latest manifest must refuse with ErrNotReproducible, got %v", err)
	}
}

// TestResolve_CountMismatchDowngrades: a BestEffort (no reconciled count) result
// is never materialized and never reproducible.
func TestResolve_CountMismatchDowngrades(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, false) // complete=false -> BestEffort
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Completeness.State != contract.BestEffortState {
		t.Fatalf("expected best-effort, got %s", m.Completeness.State)
	}
	if m.Reproducible {
		t.Fatal("a best-effort result must be reproducible:false")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("expected live serve for non-materialized result, got %s", m.ServedFrom)
	}
}

// TestResolve_L1NeverReproducible: an L1 (Proxied) source can never be
// reproducible, even with a Complete retrieval.
func TestResolve_L1NeverReproducible(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("ncbi", contract.L1Proxied, true)
	r := NewResolver(map[string]Source{"ncbi": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "ncbi", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible {
		t.Fatal("an L1 source must be reproducible:false")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("expected live serve for L1, got %s", m.ServedFrom)
	}
}

// TestResolve_LicenseForbidsSnapshot: a source whose license does not permit a
// materialized snapshot (e.g. an index/proxy source) is served live.
func TestResolve_LicenseForbidsSnapshot(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("sra", contract.L2Normalized, true)
	src.License.Snapshot = false // index/proxy: redirect-not-cache
	src.License.Posture = contract.IndexProxy
	r := NewResolver(map[string]Source{"sra": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "sra", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible {
		t.Fatal("a snapshot-forbidden source must be reproducible:false")
	}
}

// TestResolve_IndexProxyNotMaterialized: an index/proxy source (redirect-only)
// is NEVER materialized into a served snapshot, even when its spec carries
// snapshot:true. This is the license-compliance gate: we may only proxy this
// data, not snapshot-and-serve it. (Regression for the adversarial finding that
// the old "Posture != GatedPassThrough" gate let IndexProxy through.)
func TestResolve_IndexProxyNotMaterialized(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("ncbi", contract.L2Normalized, true)
	src.License.Posture = contract.IndexProxy
	src.License.Redistribute = false
	src.License.Snapshot = true // even though snapshots are nominally permitted
	r := NewResolver(map[string]Source{"ncbi": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "ncbi", Operation: "search"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible || m.ServedFrom.Kind == contract.ServedSnapshot {
		t.Fatalf("index/proxy data must never be materialized; got reproducible=%v served=%s", m.Reproducible, m.ServedFrom)
	}
}

// TestResolve_NonRedistributableNotMaterialized: a source whose license does not
// permit redistribution is never materialized, even with a HostServe posture and
// snapshot:true (defense against an inconsistent/hand-built license).
func TestResolve_NonRedistributableNotMaterialized(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("weird", contract.L2Normalized, true)
	src.License.Redistribute = false // explicit: not redistributable
	src.License.Snapshot = true
	src.License.Posture = contract.HostServe
	r := NewResolver(map[string]Source{"weird": src}, testGovernor(), store, nil, testEngineVersion)

	_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "weird", Operation: "search"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible {
		t.Fatal("a non-redistributable source must never be reproducible")
	}
}

// TestResolve_GatedNeverMaterialized: gated pass-through data is never
// materialized, even if mislabeled snapshot:true.
func TestResolve_GatedNeverMaterialized(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("dbgap", contract.L2Normalized, true)
	src.License.Posture = contract.GatedPassThrough
	r := NewResolver(map[string]Source{"dbgap": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "dbgap", Operation: "search"}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Reproducible || m.ServedFrom.Kind == contract.ServedSnapshot {
		t.Fatalf("gated data must never be materialized/reproducible, got reproducible=%v served=%s", m.Reproducible, m.ServedFrom)
	}
}

// TestResolve_UnknownSource: a query for an unregistered source is refused.
func TestResolve_UnknownSource(t *testing.T) {
	store, _ := newMemStore(t)
	r := NewResolver(map[string]Source{}, testGovernor(), store, nil, testEngineVersion)
	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "ghost"})
	if !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("expected ErrUnknownSource, got %v", err)
	}
}

// TestResolve_PinnedNotFound: pinning a snapshot that was never materialized is a
// hard error, never a silent live fallback.
func TestResolve_PinnedNotFound(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	bogus := "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", SnapshotVersion: bogus})
	if !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("expected ErrSnapshotNotFound, got %v", err)
	}
}

// TestResolve_AsOfStampsGraphVersion: an as-of query records the identifier-graph
// version and still reproduces.
func TestResolve_AsOfStampsGraphVersion(t *testing.T) {
	store, _ := newMemStore(t)
	g, err := idgraph.Build([]idgraph.Edge{
		{FromNamespace: "a", FromID: "x", ToNamespace: "b", ToID: "y", Source: "s", SourceVersion: "1", Confidence: 1.0},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build graph: %v", err)
	}
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, g, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "get", AsOfSnapshot: true}
	_, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if m.Provenance.IdentifierGraphVersion != g.Version() {
		t.Fatalf("expected graph version %q, got %q", g.Version(), m.Provenance.IdentifierGraphVersion)
	}
	if !m.Reproducible {
		t.Fatal("as-of L2 complete query should be reproducible")
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify as-of manifest: %v", err)
	}
}

// TestResolve_ContextCancelled: a cancelled context is honored.
func TestResolve_ContextCancelled(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := r.Resolve(ctx, contract.NormalizedQuery{SourceID: "pdb"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// TestResolve_PlanError: a connector whose Plan fails surfaces a wrapped error
// naming the source.
func TestResolve_PlanError(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	planErr := errors.New("invalid query")
	src.Connector.(*mockConnector).planErr = planErr
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil {
		t.Fatal("expected Resolve to fail when Plan errors")
	}
	if !errors.Is(err, planErr) {
		t.Fatalf("expected wrapped Plan error, got %v", err)
	}
	if !strings.Contains(err.Error(), "resolver: plan") || !strings.Contains(err.Error(), "pdb") {
		t.Fatalf("expected error to name the plan step and source, got %v", err)
	}
}

// TestResolve_RetrieveError: a connector whose Retrieve fails surfaces a wrapped
// error naming the source.
func TestResolve_RetrieveError(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	retrieveErr := errors.New("quota exceeded")
	src.Connector.(*mockConnector).retrieveErr = retrieveErr
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil {
		t.Fatal("expected Resolve to fail when Retrieve errors")
	}
	if !errors.Is(err, retrieveErr) {
		t.Fatalf("expected wrapped Retrieve error, got %v", err)
	}
	if !strings.Contains(err.Error(), "resolver: retrieve") || !strings.Contains(err.Error(), "pdb") {
		t.Fatalf("expected error to name the retrieve step and source, got %v", err)
	}
}

// TestResolve_GovernorAcquisitionFails: when the governor's acquire hook returns
// an error (rate limit / circuit breaker), the connector propagates it and the
// resolver surfaces it wrapped.
func TestResolve_GovernorAcquisitionFails(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	govErr := errors.New("governor: rate limit exceeded")
	failingGov := contract.NewGovernor("test-tenant", func(sourceID string, weight int) error {
		return govErr
	})
	r := NewResolver(map[string]Source{"pdb": src}, failingGov, store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil {
		t.Fatal("expected Resolve to fail when governor.Acquire fails")
	}
	if !errors.Is(err, govErr) {
		t.Fatalf("expected wrapped governor error, got %v", err)
	}
	if !strings.Contains(err.Error(), "resolver: retrieve") {
		t.Fatalf("expected the governor failure to surface through the retrieve step, got %v", err)
	}
}

// TestResolve_NonFiniteFloatRejected: a connector emitting a non-finite float
// (NaN/Inf) in a normalized field is rejected at materialize-time hashing with
// canon.ErrNonFiniteFloat.
func TestResolve_NonFiniteFloatRejected(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true) // L2 + complete + permissive -> materialize path
	src.Connector.(*mockConnector).injectNonFinite = true
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil {
		t.Fatal("expected Resolve to fail when a normalized field carries a non-finite float")
	}
	if !errors.Is(err, canon.ErrNonFiniteFloat) {
		t.Fatalf("expected canon.ErrNonFiniteFloat, got %v", err)
	}
}

// TestResolve_NormalizeCountMismatchRefused: a connector that filters records in
// Normalize (changing the count) is refused LOUDLY by checkedNormalize — the
// compiling regression test for the completeness count-mismatch bug. This is the
// materialize (capable) path; the live path shares the same check.
func TestResolve_NormalizeCountMismatchRefused(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	src.Connector.(*mockConnector).normalizeFilter = true // drops a record in Normalize
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil {
		t.Fatal("expected Resolve to refuse a Normalize that changes the record count")
	}
	if !strings.Contains(err.Error(), "record-count-preserving") {
		t.Fatalf("expected the record-count-preserving refusal, got %v", err)
	}
}

// TestResolve_ConnectorWrongSourceIDRefused: a connector that stamps a SourceID
// other than its registered id is refused at the seam — records must never be
// materialized/attributed under the wrong source's maturity/license provenance.
// (Cross-model review finding.)
func TestResolve_ConnectorWrongSourceIDRefused(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	src.Connector.(*mockConnector).wrongSourceID = "ncbi" // lies about its source
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil || !strings.Contains(err.Error(), "must equal the registered source id") {
		t.Fatalf("expected a SourceID-mismatch refusal, got %v", err)
	}
}

// TestResolve_ConnectorFalseCompleteRefused: a connector that hand-builds a
// Completeness with State=Complete but mismatched reconciled/authoritative counts
// (bypassing NewComplete's panic guard) is refused LOUDLY — the engine enforces
// complete-or-fail rather than trusting the connector. (Cross-model review finding.)
func TestResolve_ConnectorFalseCompleteRefused(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	bad := contract.Completeness{State: contract.CompleteState, ReconciledCount: 1, AuthoritativeCount: 2}
	src.Connector.(*mockConnector).forceCompleteness = &bad
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	_, _, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search"})
	if err == nil || !strings.Contains(err.Error(), "invalid Complete") {
		t.Fatalf("expected an invalid-Complete refusal, got %v", err)
	}
}

// TestResolve_PinnedSnapshotWrongSourceRefused: a query for source beta that pins
// a snapshot materialized for source alpha is refused — a content-addressed
// version could be any source's bytes, and serving it would attribute alpha's
// records to beta. (Cross-model review finding.)
func TestResolve_PinnedSnapshotWrongSourceRefused(t *testing.T) {
	store, _ := newMemStore(t)
	alpha := mockSource("alpha", contract.L2Normalized, true)
	beta := mockSource("beta", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"alpha": alpha, "beta": beta}, testGovernor(), store, nil, testEngineVersion)

	_, mAlpha, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "alpha", Operation: "search"})
	if err != nil {
		t.Fatalf("materialize alpha: %v", err)
	}
	pin := mAlpha.Sources[0].SnapshotVersion
	_, _, err = r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "beta", SnapshotVersion: pin})
	if err == nil || !strings.Contains(err.Error(), "belongs to source") {
		t.Fatalf("expected a cross-source pinned-snapshot refusal, got %v", err)
	}
}
