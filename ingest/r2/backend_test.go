package r2

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/pinakes/pinakes/engine/snapshot"
)

// TestConformance_RBackendOverFake runs the full snapshot.Backend contract against
// the R2 Backend wired to the in-memory fake — hermetic, race-safe, no network.
func TestConformance_R2BackendOverFake(t *testing.T) {
	runBackendConformance(t, func(t *testing.T) snapshot.Backend {
		return newWithAPI(context.Background(), newFakeS3(), "test-bucket", "")
	})
}

// TestConformance_R2BackendWithPrefix proves the KeyPrefix namespace is fully
// transparent: the exact same contract holds when every object is stored under a
// prefix and List must strip it back off.
func TestConformance_R2BackendWithPrefix(t *testing.T) {
	runBackendConformance(t, func(t *testing.T) snapshot.Backend {
		return newWithAPI(context.Background(), newFakeS3(), "test-bucket", "lit/")
	})
}

// TestConformance_FSBackendParity runs the IDENTICAL contract against the
// reference filesystem backend. Both this and the R2-over-fake test passing the
// same assertions is the parity proof (WORK_DESIGNATION.md: "prove parity with the
// existing fsbackend").
func TestConformance_FSBackendParity(t *testing.T) {
	runBackendConformance(t, func(t *testing.T) snapshot.Backend {
		be, err := snapshot.NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		return be
	})
}

// TestGetDetectsStoreCorruption proves Get is self-checking: if the store returns
// bytes that do NOT hash to the requested key (bit-rot, tampering, a buggy store),
// Get fails with ErrCorrupt rather than handing back wrong data. This is the
// content-addressing integrity guarantee, and it cannot be expressed in the shared
// conformance suite because the corruption mechanism is backend-specific.
func TestGetDetectsStoreCorruption(t *testing.T) {
	fake := newFakeS3()
	be := newWithAPI(context.Background(), fake, "b", "pre/")

	good := []byte("integrity matters")
	key := hashKey(good)
	if _, err := be.Put(key, good, nil); err != nil {
		t.Fatal(err)
	}
	// Tamper with the stored bytes under the PHYSICAL key (prefix + key).
	fake.poison("pre/"+key, []byte("tampered tampered tampered"))

	_, err := be.Get(key, nil)
	if !errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("Get of tampered object must return ErrCorrupt, got %v", err)
	}
}

// TestListFiltersStrayObjects proves List ignores objects that are not bare 64-hex
// content keys, so a bucket that also holds (say) a manifest index or a stray file
// never pollutes the key listing.
func TestListFiltersStrayObjects(t *testing.T) {
	fake := newFakeS3()
	be := newWithAPI(context.Background(), fake, "b", "")

	realKey := hashKey([]byte("real"))
	if _, err := be.Put(realKey, []byte("real"), nil); err != nil {
		t.Fatal(err)
	}
	fake.store("not-a-content-key", []byte("junk"))
	fake.store("README.txt", []byte("hello"))
	fake.store(realKey+"-suffix", []byte("almost"))

	keys, err := be.List(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != realKey {
		t.Fatalf("List should return only the one content key, got %v", keys)
	}
}

// TestListPaginatesAndBillsOneOp proves the backend follows ListObjectsV2
// continuation tokens to enumerate a bucket larger than one page, AND still bills
// exactly one List op (the documented accounting model).
func TestListPaginatesAndBillsOneOp(t *testing.T) {
	fake := newFakeS3()
	fake.pageSize = 2 // force several pages
	be := newWithAPI(context.Background(), fake, "b", "")

	want := map[string]struct{}{}
	for i := 0; i < 7; i++ {
		k := hashKey([]byte(fmt.Sprintf("paged-%d", i)))
		want[k] = struct{}{}
		if _, err := be.Put(k, []byte(fmt.Sprintf("paged-%d", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	var st snapshot.OpStats
	keys, err := be.List(&st)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != len(want) {
		t.Fatalf("paginated List returned %d keys, want %d", len(keys), len(want))
	}
	for _, k := range keys {
		if _, ok := want[k]; !ok {
			t.Fatalf("unexpected key %s", k)
		}
	}
	for i := 1; i < len(keys); i++ {
		if keys[i-1] >= keys[i] {
			t.Fatalf("paginated List not ascending at %d: %s >= %s", i, keys[i-1], keys[i])
		}
	}
	if st.Lists != 1 {
		t.Fatalf("paginated List must still bill exactly 1 op, got %d", st.Lists)
	}
}

// TestTransportErrorsPropagate proves a real store failure (not a not-found) is
// surfaced loudly and is NOT mistaken for ErrNotFound/ErrCorrupt — no silent
// failure. A forced error on each operation must come back as an error.
func TestTransportErrorsPropagate(t *testing.T) {
	boom := errors.New("network is on fire")

	t.Run("Get", func(t *testing.T) {
		fake := newFakeS3()
		fake.getErr = boom
		be := newWithAPI(context.Background(), fake, "b", "")
		_, err := be.Get(hashKey([]byte("x")), nil)
		if err == nil || errors.Is(err, snapshot.ErrNotFound) || errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatalf("transport error must surface as a plain error, got %v", err)
		}
	})

	t.Run("PutHeadFails", func(t *testing.T) {
		fake := newFakeS3()
		fake.headErr = boom
		be := newWithAPI(context.Background(), fake, "b", "")
		content := []byte("y")
		_, err := be.Put(hashKey(content), content, nil)
		if err == nil {
			t.Fatal("Put must fail when the existence check fails")
		}
	})

	t.Run("PutWriteFails", func(t *testing.T) {
		fake := newFakeS3()
		fake.putErr = boom
		be := newWithAPI(context.Background(), fake, "b", "")
		content := []byte("z")
		var st snapshot.OpStats
		_, err := be.Put(hashKey(content), content, &st)
		if err == nil {
			t.Fatal("Put must fail when the write fails")
		}
		// A failed write bills no Put op (the Exists check did happen).
		if st.Puts != 0 {
			t.Fatalf("failed write should bill 0 Put ops, got %d", st.Puts)
		}
		if st.Exists != 1 {
			t.Fatalf("the existence check before a failed write should still be billed, got %d", st.Exists)
		}
	})

	t.Run("ListFails", func(t *testing.T) {
		fake := newFakeS3()
		fake.listErr = boom
		be := newWithAPI(context.Background(), fake, "b", "")
		if _, err := be.List(nil); err == nil {
			t.Fatal("List must fail when the underlying list fails")
		}
	})

	t.Run("DeleteFails", func(t *testing.T) {
		fake := newFakeS3()
		fake.delErr = boom
		be := newWithAPI(context.Background(), fake, "b", "")
		if err := be.Delete(hashKey([]byte("d")), nil); err == nil {
			t.Fatal("Delete must fail when the underlying delete fails")
		}
	})
}

// TestConfigValidation proves an incomplete Config is rejected loudly at New,
// naming every missing field, before any client is built.
func TestConfigValidation(t *testing.T) {
	_, err := New(context.Background(), Config{Endpoint: "http://x", Bucket: "b"})
	if err == nil {
		t.Fatal("New must reject a Config missing credentials")
	}
	// New with a complete config must succeed offline (no network at construction).
	be, err := New(context.Background(), Config{
		Endpoint:        "http://localhost:9000",
		Region:          "us-east-1",
		Bucket:          "b",
		AccessKeyID:     "id",
		SecretAccessKey: "secret",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("New with complete config should not error offline: %v", err)
	}
	if be == nil {
		t.Fatal("New returned nil backend")
	}
}
