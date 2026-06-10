package snapshot

import (
	"bytes"
	"errors"
	"testing"

	"github.com/provenir-bio/provenir/engine/contract"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return s
}

func TestStore_WriteReadRoundTrip(t *testing.T) {
	s := newTestStore(t)
	payload := deterministicBytes(10, 300*1024)

	var wst OpStats
	snap, err := s.WriteSnapshot(payload, WriteOptions{
		Version:       "v1",
		SourceID:      "clinvar",
		SourceVersion: "2024-06",
	}, &wst)
	if err != nil {
		t.Fatalf("WriteSnapshot: %v", err)
	}
	if snap.Version != "v1" || snap.SourceVersion != "2024-06" {
		t.Fatalf("unexpected snapshot metadata: %+v", snap)
	}
	if len(snap.Manifest.Chunks) == 0 {
		t.Fatal("snapshot has no chunks")
	}

	var rst OpStats
	got, err := s.ReadSnapshot("v1", &rst)
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("read payload is not byte-identical to written payload")
	}
}

func TestStore_ReadByServedFromForm(t *testing.T) {
	s := newTestStore(t)
	payload := []byte("the website would have returned this")
	if _, err := s.WriteSnapshot(payload, WriteOptions{Version: "v7", SourceID: "pdb"}, nil); err != nil {
		t.Fatal(err)
	}
	// Resolve via the rendered "snapshot@v7" form (contract.ServedFrom.String).
	got, err := s.ReadSnapshot("snapshot@v7", nil)
	if err != nil {
		t.Fatalf("ReadSnapshot(snapshot@v7): %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("round-trip via snapshot@<version> mismatch")
	}
}

func TestStore_EmptyPayloadRoundTrip(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.WriteSnapshot(nil, WriteOptions{Version: "empty", SourceID: "x"}, nil); err != nil {
		t.Fatalf("WriteSnapshot(empty): %v", err)
	}
	got, err := s.ReadSnapshot("empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("empty snapshot read back %d bytes", len(got))
	}
}

func TestStore_ImmutableVersionLabel(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.WriteSnapshot([]byte("a"), WriteOptions{Version: "v1", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	_, err := s.WriteSnapshot([]byte("b"), WriteOptions{Version: "v1", SourceID: "x"}, nil)
	if !errors.Is(err, ErrVersionExists) {
		t.Fatalf("re-writing a version label must fail with ErrVersionExists, got %v", err)
	}
}

func TestStore_RejectsReservedLatestAsLabel(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.WriteSnapshot([]byte("a"), WriteOptions{Version: "latest", SourceID: "x"}, nil); err == nil {
		t.Fatal("writing the reserved label \"latest\" must be rejected")
	}
}

func TestStore_ResolveLatestPointsAtNewest(t *testing.T) {
	s := newTestStore(t)
	for _, v := range []string{"v1", "v2", "v3"} {
		if _, err := s.WriteSnapshot([]byte("payload-"+v), WriteOptions{Version: v, SourceID: "x"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := s.Resolve("latest", nil)
	if err != nil {
		t.Fatalf("Resolve(latest): %v", err)
	}
	if snap.Version != "v3" {
		t.Fatalf("latest resolved to %q, want v3", snap.Version)
	}
	got, err := s.ReadSnapshot("latest", nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "payload-v3" {
		t.Fatalf("latest read %q, want payload-v3", got)
	}
}

func TestStore_ResolveMissingVersion(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Resolve("nope", nil); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("Resolve of unknown version must return ErrVersionNotFound, got %v", err)
	}
}

// TestStore_DedupAcrossNearIdenticalVersions is the headline property: two
// versions that differ only in a small middle region must SHARE the vast majority
// of their chunk objects, so the store does not duplicate a full snapshot for a
// frequently-updating source (PRD section 7.6).
func TestStore_DedupAcrossNearIdenticalVersions(t *testing.T) {
	s := newTestStore(t)
	base := deterministicBytes(20, 1<<20) // 1 MiB

	mid := len(base) / 2
	v2 := make([]byte, 0, len(base)+64)
	v2 = append(v2, base[:mid]...)
	v2 = append(v2, deterministicBytes(21, 64)...)
	v2 = append(v2, base[mid:]...)

	snap1, err := s.WriteSnapshot(base, WriteOptions{Version: "v1", SourceID: "clinvar"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Count distinct objects after v1.
	objsAfterV1 := countObjects(t, s)

	snap2, err := s.WriteSnapshot(v2, WriteOptions{Version: "v2", SourceID: "clinvar"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	objsAfterV2 := countObjects(t, s)

	// Shared chunk keys between the two manifests.
	set1 := keySet(snap1.ChunkKeys())
	shared := 0
	for _, k := range snap2.ChunkKeys() {
		if _, ok := set1[k]; ok {
			shared++
		}
	}
	ratio := float64(shared) / float64(len(snap2.ChunkKeys()))
	if ratio < 0.80 {
		t.Fatalf("near-identical versions shared only %.2f of chunks (want >=0.80)", ratio)
	}

	// The number of NEW objects added by v2 must be far smaller than a full second
	// copy: new objects = new chunks + 1 manifest. A full duplicate would add
	// ~len(chunks)+1 objects.
	added := objsAfterV2 - objsAfterV1
	fullCopy := len(snap2.ChunkKeys()) + 1
	if added >= fullCopy {
		t.Fatalf("v2 added %d objects, a full copy would be %d — no dedup happened", added, fullCopy)
	}
	if float64(added) > 0.5*float64(fullCopy) {
		t.Fatalf("v2 added %d objects (>50%% of a full copy %d) — weak dedup", added, fullCopy)
	}
}

func TestStore_IdenticalPayloadCollapsesToSameManifest(t *testing.T) {
	s := newTestStore(t)
	payload := deterministicBytes(30, 200*1024)
	snap1, err := s.WriteSnapshot(payload, WriteOptions{Version: "a", SourceID: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	snap2, err := s.WriteSnapshot(append([]byte(nil), payload...), WriteOptions{Version: "b", SourceID: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if snap1.ManifestKey != snap2.ManifestKey {
		t.Fatalf("identical payloads must produce the same content-addressed manifest key: %s vs %s",
			snap1.ManifestKey, snap2.ManifestKey)
	}
}

func TestStore_ServedFromIsDeterminismClaimable(t *testing.T) {
	s := newTestStore(t)
	snap, err := s.WriteSnapshot([]byte("repro"), WriteOptions{
		Version: "v7", SourceID: "pdb", SourceVersion: "release-7",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sf := snap.ServedFrom()
	if !sf.DeterminismClaimable() {
		t.Fatal("a snapshot-served stamp must be determinism-claimable (PRD section 6.3)")
	}
	if sf.String() != "snapshot@v7" {
		t.Fatalf("ServedFrom.String() = %q, want snapshot@v7", sf.String())
	}
	if sf.SourceVersion != "release-7" {
		t.Fatalf("ServedFrom.SourceVersion = %q, want release-7", sf.SourceVersion)
	}
}

// TestStore_SnapshotPinnedManifestIsReproducible wires the store's ServedFrom and
// version into a contract.Manifest and asserts the determinism rules hold, so the
// snapshot store integrates correctly with the frozen reproducibility contract.
func TestStore_SnapshotPinnedManifestIsReproducible(t *testing.T) {
	s := newTestStore(t)
	snap, err := s.WriteSnapshot([]byte("payload"), WriteOptions{
		Version: "v7", SourceID: "pdb", SourceVersion: "release-7",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := contract.Manifest{
		ManifestSchemaVersion: contract.ManifestSchemaVersion,
		SerializerCodec:       contract.DefaultSerializerCodec("1"),
		Sources: []contract.SourceProvenance{{
			SourceID:        snap.SourceID,
			Maturity:        contract.L3Materialized,
			SnapshotVersion: snap.Version,
			SourceVersion:   snap.SourceVersion,
			License:         contract.License{SPDX: "CC0-1.0", Posture: contract.HostServe},
		}},
		Completeness: contract.NewComplete(1, 1),
		ServedFrom:   snap.ServedFrom(),
	}
	if !m.SetReproducible() {
		t.Fatal("a snapshot-pinned, complete, L3 manifest must be reproducible")
	}

	// And a manifest pinned to the reserved "latest" must NOT be reproducible.
	latest, err := s.ResolveLatest(nil)
	if err != nil {
		t.Fatal(err)
	}
	m.Sources[0].SnapshotVersion = "latest"
	m.ServedFrom = contract.NewSnapshot("latest", latest.SourceVersion)
	if m.SetReproducible() {
		t.Fatal("a result pinned to \"latest\" must be reproducible:false (PRD section 6.1)")
	}
}

func TestStore_ListVersions(t *testing.T) {
	s := newTestStore(t)
	for _, v := range []string{"v1", "v2"} {
		if _, err := s.WriteSnapshot([]byte(v), WriteOptions{Version: v, SourceID: "x"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	vs, err := s.ListVersions()
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(vs))
	}
	if vs[0].Version != "v1" || vs[1].Version != "v2" {
		t.Fatalf("versions out of write order: %+v", vs)
	}
	if vs[0].Seq >= vs[1].Seq {
		t.Fatalf("sequence not monotonic: %d >= %d", vs[0].Seq, vs[1].Seq)
	}
}

func TestStore_PersistsAcrossReopen(t *testing.T) {
	root := t.TempDir()
	s1, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	payload := deterministicBytes(40, 128*1024)
	if _, err := s1.WriteSnapshot(payload, WriteOptions{Version: "v1", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	// Reopen a fresh Store over the same root.
	s2, err := NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s2.ReadSnapshot("v1", nil)
	if err != nil {
		t.Fatalf("reopened store cannot read v1: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("reopened store read mismatch")
	}
}

// countObjects returns the number of distinct objects in the store's backend.
func countObjects(t *testing.T, s *Store) int {
	t.Helper()
	keys, err := s.backend.List(nil)
	if err != nil {
		t.Fatal(err)
	}
	return len(keys)
}

func keySet(keys []string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}
