package snapshot

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func newTestBackend(t *testing.T) *FSBackend {
	t.Helper()
	be, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	return be
}

func TestBackend_PutGetRoundTrip(t *testing.T) {
	be := newTestBackend(t)
	content := []byte("hello, content-addressed world")
	key := hashKey(content)

	var st OpStats
	existed, err := be.Put(key, content, &st)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if existed {
		t.Fatal("first Put should report not-existed")
	}
	got, err := be.Get(key, &st)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != string(content) {
		t.Fatalf("round-trip mismatch: %q != %q", got, content)
	}
	if st.Puts != 1 || st.Gets != 1 {
		t.Fatalf("op accounting wrong: %+v", st)
	}
}

func TestBackend_PutIsIdempotentDedup(t *testing.T) {
	be := newTestBackend(t)
	content := []byte("dedup me")
	key := hashKey(content)

	var st OpStats
	if _, err := be.Put(key, content, &st); err != nil {
		t.Fatal(err)
	}
	existed, err := be.Put(key, content, &st)
	if err != nil {
		t.Fatal(err)
	}
	if !existed {
		t.Fatal("second Put of identical bytes must report alreadyExisted")
	}
	// Exactly one write op; two existence checks (one per Put).
	if st.Puts != 1 {
		t.Fatalf("expected 1 write op, got %d", st.Puts)
	}
	if st.Exists != 2 {
		t.Fatalf("expected 2 existence checks, got %d", st.Exists)
	}
}

func TestBackend_PutRejectsWrongKey(t *testing.T) {
	be := newTestBackend(t)
	content := []byte("abc")
	wrongKey := hashKey([]byte("xyz"))
	if _, err := be.Put(wrongKey, content, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Put with mismatched key must return ErrCorrupt, got %v", err)
	}
}

func TestBackend_GetMissing(t *testing.T) {
	be := newTestBackend(t)
	_, err := be.Get(hashKey([]byte("nope")), nil)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get of absent key must return ErrNotFound, got %v", err)
	}
}

func TestBackend_GetDetectsCorruption(t *testing.T) {
	root := t.TempDir()
	be, err := NewFSBackend(root)
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("integrity matters")
	key := hashKey(content)
	if _, err := be.Put(key, content, nil); err != nil {
		t.Fatal(err)
	}
	// Corrupt the on-disk bytes under the key.
	path := filepath.Join(root, "objects", key[:2], key)
	if err := os.WriteFile(path, []byte("tampered tampered tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := be.Get(key, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Get of tampered object must return ErrCorrupt, got %v", err)
	}
}

func TestBackend_HasAndDelete(t *testing.T) {
	be := newTestBackend(t)
	content := []byte("transient")
	key := hashKey(content)

	if has, _ := be.Has(key, nil); has {
		t.Fatal("Has should be false before Put")
	}
	if _, err := be.Put(key, content, nil); err != nil {
		t.Fatal(err)
	}
	if has, _ := be.Has(key, nil); !has {
		t.Fatal("Has should be true after Put")
	}
	if err := be.Delete(key, nil); err != nil {
		t.Fatal(err)
	}
	if has, _ := be.Has(key, nil); has {
		t.Fatal("Has should be false after Delete")
	}
	// Deleting again is not an error (idempotent).
	if err := be.Delete(key, nil); err != nil {
		t.Fatalf("re-delete should be a no-op, got %v", err)
	}
}

func TestBackend_ListSortedAndFiltered(t *testing.T) {
	be := newTestBackend(t)
	want := map[string]struct{}{}
	for _, s := range []string{"a", "b", "c", "d"} {
		k := hashKey([]byte(s))
		want[k] = struct{}{}
		if _, err := be.Put(k, []byte(s), nil); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := be.List(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != len(want) {
		t.Fatalf("List returned %d keys, want %d", len(keys), len(want))
	}
	for i := 1; i < len(keys); i++ {
		if keys[i-1] >= keys[i] {
			t.Fatalf("List not ascending at %d: %s >= %s", i, keys[i-1], keys[i])
		}
		if _, ok := want[keys[i]]; !ok {
			t.Fatalf("List returned unexpected key %s", keys[i])
		}
	}
}

func TestBackend_RejectsBadKey(t *testing.T) {
	be := newTestBackend(t)
	for _, bad := range []string{"", "short", "sha256:" + hashKey([]byte("x")), "../escape", "G" + hashKey([]byte("x"))[1:]} {
		if _, err := be.Put(bad, []byte("x"), nil); err == nil {
			t.Fatalf("Put should reject malformed key %q", bad)
		}
		if _, err := be.Get(bad, nil); err == nil {
			t.Fatalf("Get should reject malformed key %q", bad)
		}
	}
}

func TestBackend_ConcurrentPutSameKey(t *testing.T) {
	be := newTestBackend(t)
	content := deterministicBytes(7, 4096)
	key := hashKey(content)

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := be.Put(key, append([]byte(nil), content...), nil); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Put error: %v", err)
	}
	got, err := be.Get(key, nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(content) {
		t.Fatal("concurrent Put corrupted content")
	}
}

func TestBackend_NilOpStatsTolerated(t *testing.T) {
	be := newTestBackend(t)
	content := []byte("nil stats ok")
	key := hashKey(content)
	if _, err := be.Put(key, content, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := be.Get(key, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := be.Has(key, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := be.List(nil); err != nil {
		t.Fatal(err)
	}
	if err := be.Delete(key, nil); err != nil {
		t.Fatal(err)
	}
}
