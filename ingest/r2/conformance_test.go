package r2

import (
	"errors"
	"sync"
	"testing"

	"github.com/pinakes/pinakes/engine/snapshot"
)

// runBackendConformance exercises the full snapshot.Backend behavioral contract —
// content-addressing, idempotent dedup, the sentinels, and the exact OpStats
// accounting — against whatever backend newBackend produces. It is run against
// BOTH snapshot.FSBackend (the reference) and this package's R2 Backend (over the
// in-memory fake, and over a real store in the integration test). Identical
// assertions passing on both is the parity proof: the R2 backend is a behaviorally
// and cost-accounting-identical drop-in for the filesystem backend.
//
// newBackend must return a FRESH, empty backend on each call; subtests do not
// share state.
func runBackendConformance(t *testing.T, newBackend func(t *testing.T) snapshot.Backend) {
	t.Helper()

	t.Run("PutGetRoundTrip", func(t *testing.T) {
		be := newBackend(t)
		content := []byte("hello, content-addressed world")
		key := hashKey(content)

		var st snapshot.OpStats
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
		// One write (preceded by one existence check), then one read.
		if st.Puts != 1 || st.Gets != 1 || st.Exists != 1 {
			t.Fatalf("op accounting wrong: %+v", st)
		}
		if st.BytesWritten != int64(len(content)) || st.BytesRead != int64(len(content)) {
			t.Fatalf("byte accounting wrong: %+v (want %d each)", st, len(content))
		}
	})

	t.Run("PutIsIdempotentDedup", func(t *testing.T) {
		be := newBackend(t)
		content := []byte("dedup me")
		key := hashKey(content)

		var st snapshot.OpStats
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
		if st.Puts != 1 {
			t.Fatalf("expected exactly 1 write op, got %d", st.Puts)
		}
		if st.Exists != 2 {
			t.Fatalf("expected 2 existence checks (one per Put), got %d", st.Exists)
		}
	})

	t.Run("PutRejectsWrongKey", func(t *testing.T) {
		be := newBackend(t)
		content := []byte("abc")
		wrongKey := hashKey([]byte("xyz"))
		if _, err := be.Put(wrongKey, content, nil); !errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatalf("Put with mismatched key must return ErrCorrupt, got %v", err)
		}
	})

	t.Run("GetMissing", func(t *testing.T) {
		be := newBackend(t)
		var st snapshot.OpStats
		_, err := be.Get(hashKey([]byte("nope")), &st)
		if !errors.Is(err, snapshot.ErrNotFound) {
			t.Fatalf("Get of absent key must return ErrNotFound, got %v", err)
		}
		// A not-found read bills no Get op (matches FSBackend).
		if st.Gets != 0 {
			t.Fatalf("not-found Get should bill 0 Get ops, got %d", st.Gets)
		}
	})

	t.Run("HasAndDeleteLifecycle", func(t *testing.T) {
		be := newBackend(t)
		content := []byte("transient")
		key := hashKey(content)

		if has, _ := be.Has(key, nil); has {
			t.Fatal("Has should be false before Put")
		}
		if _, err := be.Put(key, content, nil); err != nil {
			t.Fatal(err)
		}
		var st snapshot.OpStats
		if has, err := be.Has(key, &st); err != nil || !has {
			t.Fatalf("Has should be true after Put (has=%v err=%v)", has, err)
		}
		if st.Exists != 1 {
			t.Fatalf("Has should bill exactly 1 existence op, got %d", st.Exists)
		}
		if err := be.Delete(key, &st); err != nil {
			t.Fatal(err)
		}
		if st.Deletes != 1 {
			t.Fatalf("Delete should bill exactly 1 delete op, got %d", st.Deletes)
		}
		if has, _ := be.Has(key, nil); has {
			t.Fatal("Has should be false after Delete")
		}
		// Deleting again is a no-op, not an error.
		if err := be.Delete(key, nil); err != nil {
			t.Fatalf("re-delete should be a no-op, got %v", err)
		}
	})

	t.Run("ListSortedAndOnlyContentKeys", func(t *testing.T) {
		be := newBackend(t)
		want := map[string]struct{}{}
		for _, s := range []string{"a", "b", "c", "d", "e"} {
			k := hashKey([]byte(s))
			want[k] = struct{}{}
			if _, err := be.Put(k, []byte(s), nil); err != nil {
				t.Fatal(err)
			}
		}
		var st snapshot.OpStats
		keys, err := be.List(&st)
		if err != nil {
			t.Fatal(err)
		}
		if st.Lists != 1 {
			t.Fatalf("List must bill exactly 1 op, got %d", st.Lists)
		}
		if len(keys) != len(want) {
			t.Fatalf("List returned %d keys, want %d", len(keys), len(want))
		}
		for i := 1; i < len(keys); i++ {
			if keys[i-1] >= keys[i] {
				t.Fatalf("List not strictly ascending at %d: %s >= %s", i, keys[i-1], keys[i])
			}
		}
		for _, k := range keys {
			if _, ok := want[k]; !ok {
				t.Fatalf("List returned unexpected key %s", k)
			}
		}
	})

	t.Run("RejectsMalformedKeys", func(t *testing.T) {
		be := newBackend(t)
		bads := []string{
			"",
			"short",
			"sha256:" + hashKey([]byte("x")),
			"../escape",
			"G" + hashKey([]byte("x"))[1:], // non-hex leading char
			hashKey([]byte("x")) + "0",     // 65 chars
		}
		for _, bad := range bads {
			if _, err := be.Put(bad, []byte("x"), nil); err == nil {
				t.Fatalf("Put should reject malformed key %q", bad)
			}
			if _, err := be.Get(bad, nil); err == nil {
				t.Fatalf("Get should reject malformed key %q", bad)
			}
			if _, err := be.Has(bad, nil); err == nil {
				t.Fatalf("Has should reject malformed key %q", bad)
			}
			if err := be.Delete(bad, nil); err == nil {
				t.Fatalf("Delete should reject malformed key %q", bad)
			}
		}
	})

	t.Run("ConcurrentPutSameKeyAccountingParity", func(t *testing.T) {
		be := newBackend(t)
		content := detBytes(7, 4096)
		key := hashKey(content)

		const n = 16
		// One OpStats per goroutine (never shared — sharing a single *OpStats
		// across goroutines is a documented caller error), folded after the join.
		stats := make([]snapshot.OpStats, n)
		notExisted := make([]bool, n)
		errs := make(chan error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				existed, err := be.Put(key, append([]byte(nil), content...), &stats[i])
				if err != nil {
					errs <- err
					return
				}
				notExisted[i] = !existed
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent Put error: %v", err)
		}

		var total snapshot.OpStats
		for i := range stats {
			total.Add(&stats[i])
		}
		// The parity guarantee: N racing Puts of ONE new key bill exactly one write
		// and one payload's worth of bytes — identical to FSBackend's serialized
		// writes. (This is the assertion the original suite was structurally blind
		// to because it passed nil OpStats.)
		if total.Puts != 1 {
			t.Fatalf("concurrent same-key Put must bill exactly 1 write (FS parity), got %d", total.Puts)
		}
		if total.BytesWritten != int64(len(content)) {
			t.Fatalf("concurrent same-key Put must bill BytesWritten=%d once, got %d", len(content), total.BytesWritten)
		}
		nFalse := 0
		for _, f := range notExisted {
			if f {
				nFalse++
			}
		}
		if nFalse != 1 {
			t.Fatalf("exactly one Put should report not-existed, got %d", nFalse)
		}

		got, err := be.Get(key, nil)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(content) {
			t.Fatal("concurrent Put corrupted content")
		}
	})

	t.Run("NilOpStatsTolerated", func(t *testing.T) {
		be := newBackend(t)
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
	})
}

// detBytes makes deterministic, content-stable bytes for tests (no rand, so runs
// are reproducible under -count and -race).
func detBytes(seed byte, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i*7+1)
	}
	return b
}
