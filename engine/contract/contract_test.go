package contract

import (
	"errors"
	"strings"
	"testing"
)

// TestUnsatisfiableQuery asserts the caller-error classifier preserves both the
// ErrUnsatisfiableQuery sentinel (so idl.Translate maps it to a 422) and the original
// cause (so the actionable reason survives), and is nil-safe.
func TestUnsatisfiableQuery(t *testing.T) {
	if UnsatisfiableQuery(nil) != nil {
		t.Fatal("UnsatisfiableQuery(nil) must return nil")
	}
	cause := errors.New("a region search requires a non-empty species filter")
	got := UnsatisfiableQuery(cause)
	if !errors.Is(got, ErrUnsatisfiableQuery) {
		t.Fatal("wrapped error must satisfy errors.Is(ErrUnsatisfiableQuery)")
	}
	if !errors.Is(got, cause) {
		t.Fatal("wrapped error must preserve the original cause for errors.Is")
	}
	if !strings.Contains(got.Error(), "species") {
		t.Fatalf("message must carry the actionable reason, got %q", got.Error())
	}
}

// reproManifest builds a baseline reproducible manifest (snapshot-served,
// complete, single L3 source on a pinned snapshot) that the tests then perturb.
func reproManifest() Manifest {
	return Manifest{
		ManifestSchemaVersion: ManifestSchemaVersion,
		EngineVersion:         "0.0.1",
		ConnectorSpecVersion:  "1",
		FilterLogicHash:       "sha256:" + zeros64,
		SerializerCodec:       DefaultSerializerCodec("1"),
		Query:                 NormalizedQuery{SourceID: "pdb", Operation: "get", SnapshotVersion: "v7"},
		Sources: []SourceProvenance{{
			SourceID:        "pdb",
			Maturity:        L3Materialized,
			SnapshotVersion: "v7",
			License:         License{SPDX: "CC0-1.0", Posture: HostServe, Redistribute: true, Snapshot: true},
		}},
		LogicalRecordHash: "sha256:" + zeros64,
		SchemaVersion:     "1",
		Completeness:      NewComplete(38, 38),
		ServedFrom:        NewSnapshot("v7", "release-7"),
	}
}

const zeros64 = "0000000000000000000000000000000000000000000000000000000000000000"

func TestSetReproducible_HappyPath(t *testing.T) {
	m := reproManifest()
	if !m.SetReproducible() {
		t.Fatal("snapshot-served, complete, L3, pinned snapshot must be reproducible")
	}
}

func TestSetReproducible_LiveIsNeverReproducible(t *testing.T) {
	m := reproManifest()
	m.ServedFrom = Live("release-7")
	if m.SetReproducible() {
		t.Fatal("a live result must never be reproducible (PRD section 6.3)")
	}
}

func TestSetReproducible_CacheIsNeverReproducible(t *testing.T) {
	for _, fresh := range []bool{true, false} {
		m := reproManifest()
		m.ServedFrom = Cache(fresh, "release-7")
		if m.SetReproducible() {
			t.Fatalf("a cache(fresh=%v) result must never be reproducible", fresh)
		}
	}
}

func TestSetReproducible_LatestIsNonReproducible(t *testing.T) {
	m := reproManifest()
	// Snapshot stamp but the source pins `latest`: must be false (PRD section 6.1).
	m.Sources[0].SnapshotVersion = "latest"
	m.ServedFrom = NewSnapshot("latest", "release-7")
	if m.SetReproducible() {
		t.Fatal("a result against `latest` must be reproducible:false (PRD section 6.1)")
	}
}

func TestSetReproducible_L1IsNeverReproducible(t *testing.T) {
	m := reproManifest()
	m.Sources[0].Maturity = L1Proxied
	if m.SetReproducible() {
		t.Fatal("an L1 source must never be reproducible (Build Handoff invariant 1)")
	}
}

func TestSetReproducible_BestEffortIsNotReproducible(t *testing.T) {
	m := reproManifest()
	m.Completeness = NewBestEffort(38, "no authoritative total exposed by source")
	if m.SetReproducible() {
		t.Fatal("a best-effort result is not a reproducible whole answer")
	}
}

func TestNewComplete_RequiresReconciliation(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewComplete with count != authoritative must panic (complete-or-fail)")
		}
	}()
	_ = NewComplete(37, 38)
}

func TestServedFrom_String(t *testing.T) {
	cases := map[ServedFrom]string{
		NewSnapshot("v7", ""): "snapshot@v7",
		Cache(true, ""):       "cache(fresh)",
		Cache(false, ""):      "cache(stale)",
		Live(""):              "live",
	}
	for sf, want := range cases {
		if got := sf.String(); got != want {
			t.Errorf("ServedFrom.String() = %q, want %q", got, want)
		}
	}
}

func TestServedFrom_DeterminismClaimable(t *testing.T) {
	if !NewSnapshot("v7", "").DeterminismClaimable() {
		t.Error("snapshot with version must be determinism-claimable")
	}
	if NewSnapshot("", "").DeterminismClaimable() {
		t.Error("snapshot without version must not be determinism-claimable")
	}
	for _, sf := range []ServedFrom{Cache(true, ""), Cache(false, ""), Live("")} {
		if sf.DeterminismClaimable() {
			t.Errorf("%s must not be determinism-claimable", sf)
		}
	}
}

func TestMaturity_DeterminismClaimable(t *testing.T) {
	if L0Registered.DeterminismClaimable() || L1Proxied.DeterminismClaimable() {
		t.Error("L0/L1 must not be determinism-claimable")
	}
	if !L2Normalized.DeterminismClaimable() || !L3Materialized.DeterminismClaimable() {
		t.Error("L2/L3 must be determinism-claimable")
	}
}
