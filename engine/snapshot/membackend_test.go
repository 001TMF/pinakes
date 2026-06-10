package snapshot

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
)

// memBackend is an in-memory Backend used to prove the Backend seam: the Store
// works against ANY Backend, so a future R2/S3 backend (PRD section 8.3) drops in
// the same way. It also lets the op-accounting tests assert exact op counts
// without filesystem noise. It is test-only and lives in a _test.go file so it
// never ships.
type memBackend struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newMemBackend() *memBackend { return &memBackend{objects: map[string][]byte{}} }

func (b *memBackend) Put(key string, content []byte, st *OpStats) (bool, error) {
	if !validKey(key) {
		return false, fmt.Errorf("snapshot: invalid object key %q", key)
	}
	if hashKey(content) != key {
		return false, ErrCorrupt
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	st.addExists()
	if _, ok := b.objects[key]; ok {
		return true, nil
	}
	b.objects[key] = append([]byte(nil), content...)
	st.addPut(int64(len(content)))
	return false, nil
}

func (b *memBackend) Get(key string, st *OpStats) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if hashKey(c) != key {
		return nil, ErrCorrupt
	}
	st.addGet(int64(len(c)))
	return append([]byte(nil), c...), nil
}

func (b *memBackend) Has(key string, st *OpStats) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st.addExists()
	_, ok := b.objects[key]
	return ok, nil
}

func (b *memBackend) List(st *OpStats) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st.addList()
	keys := make([]string, 0, len(b.objects))
	for k := range b.objects {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, nil
}

func (b *memBackend) Delete(key string, st *OpStats) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	st.addDelete()
	delete(b.objects, key)
	return nil
}

// compile-time assertion that memBackend satisfies the seam.
var _ Backend = (*memBackend)(nil)

func TestStore_WorksOverArbitraryBackend(t *testing.T) {
	be := newMemBackend()
	s, err := NewStoreWithBackend(t.TempDir(), be, DefaultChunkerConfig())
	if err != nil {
		t.Fatal(err)
	}
	payload := deterministicBytes(70, 256*1024)
	if _, err := s.WriteSnapshot(payload, WriteOptions{Version: "v1", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadSnapshot("v1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("round-trip over mem backend failed")
	}
	// GC works over the seam too.
	if _, err := s.WriteSnapshot(deterministicBytes(71, 256*1024), WriteOptions{Version: "v2", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GC(NewRetentionPolicy(1), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Resolve("v1", nil); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("v1 should be GC'd over the mem backend, got %v", err)
	}
}

func TestOpStats_WriteAccountsPerOperation(t *testing.T) {
	be := newMemBackend()
	s, err := NewStoreWithBackend(t.TempDir(), be, DefaultChunkerConfig())
	if err != nil {
		t.Fatal(err)
	}
	payload := deterministicBytes(80, 300*1024)

	var st OpStats
	snap, err := s.WriteSnapshot(payload, WriteOptions{Version: "v1", SourceID: "x"}, &st)
	if err != nil {
		t.Fatal(err)
	}
	nChunks := len(snap.Manifest.Chunks)
	// Each chunk Put + the manifest Put = nChunks+1 writes, each preceded by one
	// existence check.
	wantWrites := nChunks + 1
	if st.Puts != wantWrites {
		t.Fatalf("Puts=%d, want %d (chunks=%d + manifest)", st.Puts, wantWrites, nChunks)
	}
	if st.Exists != wantWrites {
		t.Fatalf("Exists=%d, want %d (one check per Put)", st.Exists, wantWrites)
	}
	if st.BytesWritten <= 0 {
		t.Fatal("BytesWritten should be positive")
	}
	if st.TotalOps() != st.Puts+st.Exists {
		t.Fatalf("TotalOps=%d, want %d", st.TotalOps(), st.Puts+st.Exists)
	}
}

func TestOpStats_DedupWriteCostsFewerOps(t *testing.T) {
	be := newMemBackend()
	s, err := NewStoreWithBackend(t.TempDir(), be, DefaultChunkerConfig())
	if err != nil {
		t.Fatal(err)
	}
	payload := deterministicBytes(90, 400*1024)

	if _, err := s.WriteSnapshot(payload, WriteOptions{Version: "v1", SourceID: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	// Re-write the SAME payload under a new label: every chunk already exists, so
	// the only WRITE op should be the manifest is also already present → zero new
	// writes, only existence checks.
	var st OpStats
	if _, err := s.WriteSnapshot(append([]byte(nil), payload...), WriteOptions{Version: "v2", SourceID: "x"}, &st); err != nil {
		t.Fatal(err)
	}
	if st.Puts != 0 {
		t.Fatalf("re-writing identical payload should perform 0 new writes, got %d", st.Puts)
	}
	if st.Exists == 0 {
		t.Fatal("re-write should still perform existence checks")
	}
}

func TestOpStats_AddAndTotal(t *testing.T) {
	a := &OpStats{Puts: 1, Gets: 2, Exists: 3, Lists: 1, Deletes: 1, BytesWritten: 10, BytesRead: 20}
	b := &OpStats{Puts: 4, Gets: 1, Exists: 1, Lists: 0, Deletes: 2, BytesWritten: 5, BytesRead: 5}
	a.Add(b)
	if a.Puts != 5 || a.Gets != 3 || a.Exists != 4 || a.Lists != 1 || a.Deletes != 3 {
		t.Fatalf("Add folded wrong: %+v", a)
	}
	if a.BytesWritten != 15 || a.BytesRead != 25 {
		t.Fatalf("Add bytes wrong: %+v", a)
	}
	if a.TotalOps() != 5+3+4+1+3 {
		t.Fatalf("TotalOps wrong: %d", a.TotalOps())
	}
	// nil-tolerant.
	var nilStats *OpStats
	nilStats.Add(a) // no panic
	a.Add(nil)      // no panic
	if nilStats.TotalOps() != 0 {
		t.Fatal("nil OpStats TotalOps should be 0")
	}
}

func TestOpStats_ReadAccountsGets(t *testing.T) {
	s := newTestStore(t)
	snap, err := s.WriteSnapshot(deterministicBytes(100, 200*1024), WriteOptions{Version: "v1", SourceID: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var st OpStats
	if _, err := s.ReadSnapshot("v1", &st); err != nil {
		t.Fatal(err)
	}
	// One Get for the manifest + one Get per chunk.
	wantGets := len(snap.Manifest.Chunks) + 1
	if st.Gets != wantGets {
		t.Fatalf("ReadSnapshot Gets=%d, want %d", st.Gets, wantGets)
	}
}
