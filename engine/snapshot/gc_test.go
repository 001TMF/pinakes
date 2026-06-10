package snapshot

import (
	"errors"
	"sort"
	"testing"
)

func writeVersions(t *testing.T, s *Store, versions []WriteOptions, payloads [][]byte) {
	t.Helper()
	for i, opt := range versions {
		if _, err := s.WriteSnapshot(payloads[i], opt, nil); err != nil {
			t.Fatalf("write %q: %v", opt.Version, err)
		}
	}
}

func TestGC_KeepsNewestNAndDropsRest(t *testing.T) {
	s := newTestStore(t)
	opts := []WriteOptions{
		{Version: "v1", SourceID: "x"},
		{Version: "v2", SourceID: "x"},
		{Version: "v3", SourceID: "x"},
		{Version: "v4", SourceID: "x"},
	}
	payloads := [][]byte{
		deterministicBytes(1, 50000),
		deterministicBytes(2, 50000),
		deterministicBytes(3, 50000),
		deterministicBytes(4, 50000),
	}
	writeVersions(t, s, opts, payloads)

	var st OpStats
	res, err := s.GC(NewRetentionPolicy(2), &st)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	sort.Strings(res.KeptVersions)
	if got := res.KeptVersions; len(got) != 2 || got[0] != "v3" || got[1] != "v4" {
		t.Fatalf("GC kept %v, want [v3 v4]", got)
	}
	sort.Strings(res.DeletedVersions)
	if got := res.DeletedVersions; len(got) != 2 || got[0] != "v1" || got[1] != "v2" {
		t.Fatalf("GC deleted %v, want [v1 v2]", got)
	}
	// Deleted versions no longer resolve.
	if _, err := s.Resolve("v1", nil); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("v1 should be gone, got %v", err)
	}
	// Kept versions still read correctly.
	got, err := s.ReadSnapshot("v4", nil)
	if err != nil {
		t.Fatalf("v4 should still read: %v", err)
	}
	if string(got) != string(payloads[3]) {
		t.Fatal("v4 payload corrupted after GC")
	}
	if st.TotalOps() == 0 {
		t.Fatal("GC should record op cost")
	}
}

func TestGC_AlwaysKeepsReleaseBoundaries(t *testing.T) {
	s := newTestStore(t)
	opts := []WriteOptions{
		{Version: "v1", SourceID: "x", ReleaseBoundary: true}, // old but pinned
		{Version: "v2", SourceID: "x"},
		{Version: "v3", SourceID: "x"},
		{Version: "v4", SourceID: "x"},
	}
	payloads := [][]byte{
		deterministicBytes(11, 40000),
		deterministicBytes(12, 40000),
		deterministicBytes(13, 40000),
		deterministicBytes(14, 40000),
	}
	writeVersions(t, s, opts, payloads)

	// Keep newest 1 non-boundary + all boundaries → {v4, v1}.
	res, err := s.GC(NewRetentionPolicy(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	kept := keySet(res.KeptVersions)
	if _, ok := kept["v1"]; !ok {
		t.Fatal("release boundary v1 must be kept regardless of age")
	}
	if _, ok := kept["v4"]; !ok {
		t.Fatal("newest non-boundary v4 must be kept")
	}
	if _, ok := kept["v2"]; ok {
		t.Fatal("v2 should have been GC'd")
	}
	// Boundary still reads.
	got, err := s.ReadSnapshot("v1", nil)
	if err != nil {
		t.Fatalf("boundary v1 must still read: %v", err)
	}
	if string(got) != string(payloads[0]) {
		t.Fatal("boundary payload corrupted after GC")
	}
}

// TestGC_DoesNotDeleteSharedChunks is the safety property: GC must NOT delete a
// chunk that a surviving version still references, even though a deleted version
// also referenced it. With near-identical payloads, the deleted version shares
// most chunks with the survivor; those must remain.
func TestGC_DoesNotDeleteSharedChunks(t *testing.T) {
	s := newTestStore(t)
	base := deterministicBytes(50, 1<<20)
	mid := len(base) / 2
	v2 := append(append(append([]byte(nil), base[:mid]...), deterministicBytes(51, 64)...), base[mid:]...)

	snapV1, err := s.WriteSnapshot(base, WriteOptions{Version: "v1", SourceID: "clinvar"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapV2, err := s.WriteSnapshot(v2, WriteOptions{Version: "v2", SourceID: "clinvar"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// GC keeping only the newest 1 → drops v1, keeps v2.
	if _, err := s.GC(NewRetentionPolicy(1), nil); err != nil {
		t.Fatal(err)
	}

	// v2 must read back byte-perfect: every chunk it shares with v1 must survive.
	got, err := s.ReadSnapshot("v2", nil)
	if err != nil {
		t.Fatalf("v2 unreadable after dropping v1 — a shared chunk was deleted: %v", err)
	}
	if string(got) != string(v2) {
		t.Fatal("v2 payload corrupted after GC of shared-chunk version")
	}

	// The chunks unique to v1 (around the edit) should be gone; chunks shared with
	// v2 must remain. Verify at least the shared ones are present.
	v2set := keySet(snapV2.ChunkKeys())
	allKeys, err := s.backend.List(nil)
	if err != nil {
		t.Fatal(err)
	}
	present := keySet(allKeys)
	for _, k := range snapV1.ChunkKeys() {
		if _, sharedWithV2 := v2set[k]; sharedWithV2 {
			if _, ok := present[k]; !ok {
				t.Fatalf("GC deleted shared chunk %s still referenced by v2", k)
			}
		}
	}
}

func TestGC_KeepNZeroKeepsOnlyBoundaries(t *testing.T) {
	s := newTestStore(t)
	opts := []WriteOptions{
		{Version: "v1", SourceID: "x"},
		{Version: "v2", SourceID: "x", ReleaseBoundary: true},
		{Version: "v3", SourceID: "x"},
	}
	payloads := [][]byte{
		deterministicBytes(61, 30000),
		deterministicBytes(62, 30000),
		deterministicBytes(63, 30000),
	}
	writeVersions(t, s, opts, payloads)

	res, err := s.GC(NewRetentionPolicy(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.KeptVersions) != 1 || res.KeptVersions[0] != "v2" {
		t.Fatalf("KeepN=0 should keep only the boundary v2, kept %v", res.KeptVersions)
	}
}

func TestGC_FullReclaimDropsBoundariesWhenOptedOut(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.WriteSnapshot([]byte("a"), WriteOptions{Version: "v1", SourceID: "x", ReleaseBoundary: true}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteSnapshot([]byte("b"), WriteOptions{Version: "v2", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	// Explicitly opt out of keeping boundaries, keep newest 1 → drops v1.
	policy := RetentionPolicy{KeepN: 1, KeepReleaseBoundaries: false}
	res, err := s.GC(policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.KeptVersions) != 1 || res.KeptVersions[0] != "v2" {
		t.Fatalf("opt-out reclaim should keep only v2, kept %v", res.KeptVersions)
	}
}

func TestGC_Idempotent(t *testing.T) {
	s := newTestStore(t)
	for _, v := range []string{"v1", "v2", "v3"} {
		if _, err := s.WriteSnapshot(deterministicBytes(int64(len(v)), 20000), WriteOptions{Version: v, SourceID: "x"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.GC(NewRetentionPolicy(1), nil); err != nil {
		t.Fatal(err)
	}
	objsAfterFirst := countObjects(t, s)
	res, err := s.GC(NewRetentionPolicy(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.DeletedVersions) != 0 {
		t.Fatalf("second GC should delete nothing, deleted %v", res.DeletedVersions)
	}
	if countObjects(t, s) != objsAfterFirst {
		t.Fatal("second GC changed the object count")
	}
}

func TestGC_NextSeqPreservedAfterGC(t *testing.T) {
	s := newTestStore(t)
	for _, v := range []string{"v1", "v2"} {
		if _, err := s.WriteSnapshot([]byte(v), WriteOptions{Version: v, SourceID: "x"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.GC(NewRetentionPolicy(1), nil); err != nil { // drops v1
		t.Fatal(err)
	}
	// A new write must get a Seq higher than the GC'd v1, so ordering stays sound.
	if _, err := s.WriteSnapshot([]byte("v3"), WriteOptions{Version: "v3", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	vs, err := s.ListVersions()
	if err != nil {
		t.Fatal(err)
	}
	// Newest must be v3.
	newest := vs[0]
	for _, v := range vs {
		if v.Seq > newest.Seq {
			newest = v
		}
	}
	if newest.Version != "v3" {
		t.Fatalf("after GC+write, newest is %q want v3", newest.Version)
	}
}
