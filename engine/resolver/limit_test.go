package resolver

import (
	"context"
	"fmt"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// limitMockSource builds a Source whose connector emits n complete, reconciled
// records in a FIXED deterministic emission order (acc "R000", "R001", ...). The
// connector's imposed-deterministic-sort contract (doc.go invariant 3) is what
// makes "the first k records" reproducible; here the mock makes that order
// explicit so a test can assert exactly which records survive truncation.
//
// SourceAccession order == LogicalID order == emission order, so the connector's
// emitted prefix is also the canonical (logical_id, source_accession) prefix — the
// truncation is unambiguous and the assertions below are precise.
func limitMockSource(id string, n int) Source {
	c := &mockConnector{
		sourceID:      id,
		semVersion:    "1.0.0",
		semHash:       "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		complete:      true,
		schemaVersion: "genomics/1.0.0",
		sourceVersion: id + "@1",
	}
	for i := 0; i < n; i++ {
		acc := fmt.Sprintf("R%03d", i)
		c.recs = append(c.recs, mockRec{
			acc: acc,
			raw: map[string]any{"name": acc, "n": i},
		})
	}
	return Source{
		ID:        id,
		Connector: c,
		Maturity:  contract.L2Normalized,
		License: contract.License{
			SPDX:         "CC0-1.0",
			Posture:      contract.HostServe,
			Redistribute: true,
			Snapshot:     true,
		},
		ConnectorSpecVersion: "mock/1.0.0",
	}
}

// expectedAccessions returns the first k accessions in the mock's emission order.
func expectedAccessions(k int) []string {
	out := make([]string, 0, k)
	for i := 0; i < k; i++ {
		out = append(out, fmt.Sprintf("R%03d", i))
	}
	return out
}

// TestLimit_TruncatesAndDowngrades is the core enforcement test: a fresh L2
// Complete search of N records with 0<Limit<N returns EXACTLY Limit records, is
// BestEffort (NOT Complete), is served LIVE (non-reproducible, no snapshot pin),
// and materializes NO snapshot. The surviving records are the first-Limit in the
// connector's deterministic emission order, and two runs are byte-identical
// (reproducible truncation). This test must FAIL if the serveFresh enforcement is
// removed (then the result would be all N records, Complete, materialized).
func TestLimit_TruncatesAndDowngrades(t *testing.T) {
	const n, limit = 5, 2
	store, be := newMemStore(t)
	src := limitMockSource("pdb", n)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	q := contract.NormalizedQuery{SourceID: "pdb", Operation: "search", Limit: limit}
	nr, m, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	// EXACTLY Limit records.
	if got := len(nr.Records); got != limit {
		t.Fatalf("expected exactly %d records under Limit, got %d", limit, got)
	}
	// BestEffort, NOT Complete.
	if m.Completeness.State != contract.BestEffortState {
		t.Fatalf("a truncated result must be best-effort, got %s", m.Completeness.State)
	}
	if m.Completeness.Reason == "" {
		t.Fatal("a best-effort result must carry a non-empty reason")
	}
	if m.Completeness.ReconciledCount != int64(limit) {
		t.Fatalf("expected reconciled count %d, got %d", limit, m.Completeness.ReconciledCount)
	}
	// Served LIVE / non-reproducible; no concrete snapshot pin.
	if m.Reproducible {
		t.Fatal("a truncated (best-effort) result must be reproducible:false")
	}
	if m.ServedFrom.Kind != contract.ServedLive {
		t.Fatalf("a truncated result must be served live, got %s", m.ServedFrom)
	}
	if sv := m.Sources[0].SnapshotVersion; sv != "" {
		t.Fatalf("a truncated result must not pin a concrete snapshot, got %q", sv)
	}
	// NO snapshot was written to the backend (the load-bearing Verify-safety claim:
	// a truncated set is never content-addressed).
	keys, err := be.List(nil)
	if err != nil {
		t.Fatalf("backend List: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("a truncated result must materialize NO snapshot, but the store has %d objects: %v", len(keys), keys)
	}

	// Surviving records are the FIRST Limit in emission order.
	want := expectedAccessions(limit)
	for i, rec := range nr.Records {
		if rec.SourceAccession != want[i] {
			t.Fatalf("record %d: expected accession %q (first-%d-in-order), got %q", i, want[i], limit, rec.SourceAccession)
		}
	}

	// Reproducible truncation: a second run with the same Limit yields a
	// byte-identical record set and an identical logical hash.
	src2 := limitMockSource("pdb", n)
	store2, _ := newMemStore(t)
	r2 := NewResolver(map[string]Source{"pdb": src2}, testGovernor(), store2, nil, testEngineVersion)
	nr2, m2, err := r2.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve #2: %v", err)
	}
	if m.LogicalRecordHash != m2.LogicalRecordHash {
		t.Fatalf("truncation not reproducible: hash %q vs %q", m.LogicalRecordHash, m2.LogicalRecordHash)
	}
	if len(nr.Records) != len(nr2.Records) {
		t.Fatalf("truncation not reproducible: %d vs %d records", len(nr.Records), len(nr2.Records))
	}
	for i := range nr.Records {
		if nr.Records[i].SourceAccession != nr2.Records[i].SourceAccession {
			t.Fatalf("truncation not reproducible at %d: %q vs %q", i, nr.Records[i].SourceAccession, nr2.Records[i].SourceAccession)
		}
	}
}

// TestLimit_NotHit: Limit >= N is a no-op — the result is Complete, materialized
// (concrete snapshot pin, reproducible), and byte-identical to the Limit=0
// (unbounded) result. This proves the ceiling does not perturb a within-limit set.
func TestLimit_NotHit(t *testing.T) {
	const n = 4
	store, be := newMemStore(t)
	src := limitMockSource("pdb", n)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	if keys, err := be.List(nil); err != nil {
		t.Fatalf("backend List: %v", err)
	} else if len(keys) != 0 {
		t.Fatalf("precondition: backend must start empty, has %d: %v", len(keys), keys)
	}

	// Unbounded baseline.
	_, mUnbounded, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search", Limit: 0})
	if err != nil {
		t.Fatalf("Resolve unbounded: %v", err)
	}
	if !mUnbounded.Reproducible || mUnbounded.Completeness.State != contract.CompleteState {
		t.Fatalf("unbounded complete set must be reproducible+Complete, got reproducible=%v state=%s", mUnbounded.Reproducible, mUnbounded.Completeness.State)
	}

	for _, limit := range []int64{int64(n), int64(n) + 3} {
		_, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search", Limit: limit})
		if err != nil {
			t.Fatalf("Resolve Limit=%d: %v", limit, err)
		}
		if m.Completeness.State != contract.CompleteState {
			t.Fatalf("Limit=%d (>=N=%d) must stay Complete, got %s", limit, n, m.Completeness.State)
		}
		if !m.Reproducible || m.ServedFrom.Kind != contract.ServedSnapshot {
			t.Fatalf("Limit=%d (>=N) must materialize a reproducible snapshot, got reproducible=%v served=%s", limit, m.Reproducible, m.ServedFrom)
		}
		if m.Sources[0].SnapshotVersion == "" || m.Sources[0].SnapshotVersion == reservedLatest {
			t.Fatalf("Limit=%d (>=N) must pin a concrete snapshot, got %q", limit, m.Sources[0].SnapshotVersion)
		}
		// Identical behavior to unbounded: same content-addressed pin + logical hash.
		if m.Sources[0].SnapshotVersion != mUnbounded.Sources[0].SnapshotVersion {
			t.Fatalf("Limit=%d (>=N) snapshot pin %q != unbounded pin %q", limit, m.Sources[0].SnapshotVersion, mUnbounded.Sources[0].SnapshotVersion)
		}
		if m.LogicalRecordHash != mUnbounded.LogicalRecordHash {
			t.Fatalf("Limit=%d (>=N) hash %q != unbounded hash %q", limit, m.LogicalRecordHash, mUnbounded.LogicalRecordHash)
		}
	}

	// Content addressing: a within-limit set materializes (so the backend is
	// non-empty). Per-resolve dedup is already proven above by the identical
	// SnapshotVersion across all three resolves (a single content-addressed pin); we
	// do NOT assert an exact backend object count here because the chunked store may
	// persist multiple physical objects (chunks/index) per logical snapshot.
	keys, err := be.List(nil)
	if err != nil {
		t.Fatalf("backend List: %v", err)
	}
	if len(keys) == 0 {
		t.Fatal("a within-limit complete set must materialize a snapshot, but the backend is empty")
	}
}

// TestLimit_ZeroUnbounded: Limit=0 leaves a large complete set fully intact and
// materialized (the explicit unbounded contract).
func TestLimit_ZeroUnbounded(t *testing.T) {
	const n = 8
	store, _ := newMemStore(t)
	src := limitMockSource("pdb", n)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	nr, m, err := r.Resolve(context.Background(), contract.NormalizedQuery{SourceID: "pdb", Operation: "search", Limit: 0})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if len(nr.Records) != n {
		t.Fatalf("Limit=0 must return all %d records, got %d", n, len(nr.Records))
	}
	if m.Completeness.State != contract.CompleteState {
		t.Fatalf("Limit=0 over a complete set must stay Complete, got %s", m.Completeness.State)
	}
	if !m.Reproducible || m.ServedFrom.Kind != contract.ServedSnapshot {
		t.Fatalf("Limit=0 complete set must materialize a reproducible snapshot, got reproducible=%v served=%s", m.Reproducible, m.ServedFrom)
	}
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify of an unbounded materialized manifest: %v", err)
	}
}

// TestLimit_VerifyRoundTripWithLimitSet: a snapshot materialized by a query whose
// Limit was set (but >= the set size, so the ceiling was never hit) still verifies
// — and a pinned RE-read of it that ALSO carries a (now smaller, ceiling-crossing)
// Limit still serves the FULL Complete snapshot, because servePinned ignores Limit.
// This is the no-Verify-regression guarantee.
func TestLimit_VerifyRoundTripWithLimitSet(t *testing.T) {
	const n = 5
	store, _ := newMemStore(t)
	src := limitMockSource("pdb", n)
	conn := src.Connector.(*mockConnector)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	// Materialize with Limit set ABOVE the set size (ceiling not hit -> Complete,
	// materialized). The manifest's stored query therefore carries this Limit.
	mq := contract.NormalizedQuery{SourceID: "pdb", Operation: "search", Limit: int64(n) + 1}
	_, m, err := r.Resolve(context.Background(), mq)
	if err != nil {
		t.Fatalf("materialize: %v", err)
	}
	if !m.Reproducible {
		t.Fatalf("a within-limit complete set must be reproducible; completeness=%s", m.Completeness.State)
	}
	if m.Query.Limit != mq.Limit {
		t.Fatalf("manifest must record the requested Limit %d, got %d", mq.Limit, m.Query.Limit)
	}

	// Verify the manifest (re-derives via servePinned from the manifest's stored
	// query, which carries Limit). No regression: it still verifies.
	if err := r.Verify(context.Background(), m); err != nil {
		t.Fatalf("Verify of a manifest whose query had Limit set must pass: %v", err)
	}

	// Pinned RE-read with a SMALLER, ceiling-crossing Limit: servePinned ignores
	// Limit, so the FULL Complete snapshot is served (all n records), no upstream
	// call, and it still verifies.
	before := conn.calls()
	pin := contract.NormalizedQuery{
		SourceID:        "pdb",
		Operation:       "search",
		Limit:           1, // would cross the ceiling on a fresh read, but pinned ignores it
		SnapshotVersion: m.Sources[0].SnapshotVersion,
	}
	nrPin, mPin, err := r.Resolve(context.Background(), pin)
	if err != nil {
		t.Fatalf("pinned re-read: %v", err)
	}
	if conn.calls() != before {
		t.Fatalf("pinned read must not call upstream (before=%d after=%d)", before, conn.calls())
	}
	if len(nrPin.Records) != n {
		t.Fatalf("pinned read must serve the FULL snapshot (%d), Limit must be ignored; got %d records", n, len(nrPin.Records))
	}
	if mPin.Completeness.State != contract.CompleteState {
		t.Fatalf("pinned read of a Complete snapshot must stay Complete, got %s", mPin.Completeness.State)
	}
	if !mPin.Reproducible {
		t.Fatal("pinned read of a Complete snapshot must be reproducible")
	}
	if mPin.LogicalRecordHash != m.LogicalRecordHash {
		t.Fatalf("pinned-read hash %q != materialized hash %q (Limit must not perturb a pinned read)", mPin.LogicalRecordHash, m.LogicalRecordHash)
	}
	if err := r.Verify(context.Background(), mPin); err != nil {
		t.Fatalf("Verify of the pinned re-read manifest: %v", err)
	}
}
