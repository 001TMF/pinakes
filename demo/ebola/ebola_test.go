package ebola

// Offline reproducibility proof for the committed Ebola demo snapshot. Every test
// runs with ALL upstream HTTP denied (denyTransport), so a pass proves the result
// is served and re-derived entirely from the committed snapshot — no network.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/surface/provider"
)

// denyTransport fails every HTTP attempt and counts it, so a test can assert the
// pinned path made ZERO upstream calls.
type denyTransport struct{ calls atomic.Int64 }

func (d *denyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	d.calls.Add(1)
	return nil, fmt.Errorf("offline demo: upstream call to %q is denied", r.URL.Host)
}

// offlineEngine builds the in-process engine pointed at the COMMITTED demo
// snapshot, with all network denied. The returned *denyTransport lets a test
// assert no upstream call happened.
func offlineEngine(t *testing.T) (*provider.Engine, *denyTransport) {
	t.Helper()
	root, err := filepath.Abs("state")
	if err != nil {
		t.Fatalf("resolve state dir: %v", err)
	}
	deny := &denyTransport{}
	cfg := provider.DefaultConfig()
	cfg.StateRoot = root
	cfg.HTTPClient = &http.Client{Transport: deny}
	eng, err := provider.NewEngine(cfg)
	if err != nil {
		t.Fatalf("build offline engine: %v", err)
	}
	return eng, deny
}

// loadManifest reads the committed manifest.json into a typed contract.Manifest.
func loadManifest(t *testing.T) contract.Manifest {
	t.Helper()
	b, err := os.ReadFile("manifest.json")
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	var m contract.Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("parse manifest.json: %v", err)
	}
	return m
}

func goldenHash(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "expected_hash.txt"))
	if err != nil {
		t.Fatalf("read golden hash: %v", err)
	}
	return strings.TrimSpace(string(b))
}

// TestManifestIsCompleteAndPinned asserts the committed manifest carries the demo's
// load-bearing claims: the golden hash, a Complete (reconciled == authoritative)
// count, a real content-addressed pin (not "latest"), and reproducible:true.
func TestManifestIsCompleteAndPinned(t *testing.T) {
	m := loadManifest(t)

	if got, want := m.LogicalRecordHash, goldenHash(t); got != want {
		t.Errorf("logical_record_hash drift:\n want %s\n  got %s", want, got)
	}
	if m.Completeness.State != contract.CompleteState {
		t.Errorf("completeness state = %v, want CompleteState (the set must be provably complete)", m.Completeness.State)
	}
	if m.Completeness.ReconciledCount == 0 || m.Completeness.ReconciledCount != m.Completeness.AuthoritativeCount {
		t.Errorf("not complete: reconciled %d != authoritative %d",
			m.Completeness.ReconciledCount, m.Completeness.AuthoritativeCount)
	}
	if !m.Reproducible {
		t.Error("manifest.Reproducible is false; the demo must be a reproducible (materializable) result")
	}
	if len(m.Sources) == 0 || m.Sources[0].SnapshotVersion == "" || m.Sources[0].SnapshotVersion == "latest" {
		t.Errorf("source snapshot_version must be a concrete pin, got %q",
			func() string {
				if len(m.Sources) == 0 {
					return "<no sources>"
				}
				return m.Sources[0].SnapshotVersion
			}())
	}
}

// TestVerifyReproducesOffline proves verify() re-derives the whole manifest from
// the pinned RAW snapshot with NO upstream call.
func TestVerifyReproducesOffline(t *testing.T) {
	eng, deny := offlineEngine(t)
	m := loadManifest(t)

	if err := eng.GetResolver().Verify(context.Background(), &m); err != nil {
		t.Fatalf("verify failed on the committed snapshot: %v", err)
	}
	if n := deny.calls.Load(); n != 0 {
		t.Errorf("verify made %d upstream call(s); a pinned verify must be fully offline", n)
	}
}

// TestPinnedSearchIsByteIdentical proves the SAME pinned query resolves to the SAME
// logical-record hash twice, offline — the literal answer to "identical query,
// different result set". The connector imposes order on an API that has none, so a
// pinned re-run cannot diverge.
func TestPinnedSearchIsByteIdentical(t *testing.T) {
	eng, deny := offlineEngine(t)
	m := loadManifest(t)

	// Re-issue the manifest's own query, pinned to the committed snapshot.
	q := m.Query
	q.SnapshotVersion = m.Sources[0].SnapshotVersion

	golden := goldenHash(t)
	for i := 0; i < 2; i++ {
		_, got, err := eng.GetResolver().Resolve(context.Background(), q)
		if err != nil {
			t.Fatalf("pinned resolve %d failed: %v", i, err)
		}
		if got.LogicalRecordHash != golden {
			t.Errorf("pinned resolve %d hash drift:\n want %s\n  got %s", i, golden, got.LogicalRecordHash)
		}
		if got.Completeness.State != contract.CompleteState {
			t.Errorf("pinned resolve %d not Complete: %v", i, got.Completeness.State)
		}
	}
	if n := deny.calls.Load(); n != 0 {
		t.Errorf("pinned search made %d upstream call(s); it must serve from the snapshot only", n)
	}
}

// TestTamperedManifestFailsLoudly proves reproducibility is not decorative: a
// manifest claiming a logical-record hash the pinned snapshot does not re-derive is
// REFUSED with the terminal ErrHashMismatch — offline.
func TestTamperedManifestFailsLoudly(t *testing.T) {
	eng, deny := offlineEngine(t)
	m := loadManifest(t)

	// Claim a logical-record hash the snapshot will not reproduce.
	m.LogicalRecordHash = "sha256:" + strings.Repeat("0", 64)

	err := eng.GetResolver().Verify(context.Background(), &m)
	if !errors.Is(err, resolver.ErrHashMismatch) {
		t.Fatalf("verify must refuse a tampered logical_record_hash with ErrHashMismatch, got: %v", err)
	}
	if n := deny.calls.Load(); n != 0 {
		t.Errorf("tamper verify made %d upstream call(s); must be offline", n)
	}
}

// TestTamperedSnapshotFailsLoudly proves an ALTERED snapshot cannot pass verify:
// corrupting the pinned RAW snapshot makes the re-derived result (its hash and its
// reconciled count) diverge from the manifest, so verify refuses it loudly — the
// concrete proof that "a short or altered set never passes as complete", offline.
func TestTamperedSnapshotFailsLoudly(t *testing.T) {
	src, err := filepath.Abs("state")
	if err != nil {
		t.Fatal(err)
	}
	// Copy the committed snapshot to a temp root and corrupt its stored objects.
	dst := filepath.Join(t.TempDir(), "state")
	if err := os.CopyFS(dst, os.DirFS(src)); err != nil {
		t.Fatalf("copy snapshot: %v", err)
	}
	corruptObjects(t, filepath.Join(dst, "objects"))

	deny := &denyTransport{}
	cfg := provider.DefaultConfig()
	cfg.StateRoot = dst
	cfg.HTTPClient = &http.Client{Transport: deny}
	eng, err := provider.NewEngine(cfg)
	if err != nil {
		t.Fatalf("build engine on corrupted snapshot: %v", err)
	}

	m := loadManifest(t)
	if err := eng.GetResolver().Verify(context.Background(), &m); err == nil {
		t.Fatal("verify ACCEPTED a manifest against a corrupted snapshot; it must fail loudly")
	}
	if n := deny.calls.Load(); n != 0 {
		t.Errorf("snapshot-tamper verify made %d upstream call(s); must be offline", n)
	}
}

// corruptObjects flips one byte in every stored content-addressed object so the
// pinned snapshot can no longer re-derive its manifest (every object in this store
// belongs to the single demo snapshot).
func corruptObjects(t *testing.T, objectsDir string) {
	t.Helper()
	n := 0
	err := filepath.Walk(objectsDir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil || len(b) == 0 {
			return err
		}
		b[0] ^= 0xff
		n++
		return os.WriteFile(p, b, 0o644)
	})
	if err != nil || n == 0 {
		t.Fatalf("corrupt objects under %s: err=%v corrupted=%d", objectsDir, err, n)
	}
}
