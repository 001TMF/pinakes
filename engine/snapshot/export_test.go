package snapshot

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWriteExport_WritesContentAddressedFile(t *testing.T) {
	root := t.TempDir()
	s, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	data := []byte(">KM1\nACGTACGT\n")
	path, err := s.WriteExport("abc123", ".fasta", data)
	if err != nil {
		t.Fatalf("WriteExport: %v", err)
	}
	if !filepath.IsAbs(path) {
		t.Fatalf("WriteExport must return an absolute path, got %q", path)
	}
	want := filepath.Join(root, "exports", "abc123.fasta")
	if abs, _ := filepath.Abs(want); path != abs {
		t.Fatalf("export path = %q, want %q", path, abs)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read export: %v", err)
	}
	if string(got) != string(data) {
		t.Fatalf("export content = %q, want %q", got, data)
	}
}

func TestWriteExport_Idempotent(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	p1, err := s.WriteExport("k", ".fasta", []byte("first"))
	if err != nil {
		t.Fatalf("WriteExport 1: %v", err)
	}
	p2, err := s.WriteExport("k", ".fasta", []byte("second"))
	if err != nil {
		t.Fatalf("WriteExport 2: %v", err)
	}
	if p1 != p2 {
		t.Fatalf("same key must map to the same path: %q vs %q", p1, p2)
	}
	got, _ := os.ReadFile(p2)
	if string(got) != "second" {
		t.Fatalf("re-export must overwrite, got %q", got)
	}
}

func TestWriteExport_RejectsBadKey(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	for _, k := range []string{"", "a/b", "../escape", ".", ".."} {
		if _, err := s.WriteExport(k, ".fasta", []byte("x")); err == nil {
			t.Fatalf("WriteExport must reject key %q", k)
		}
	}
	// A malicious extension must not escape the exports tree either.
	for _, ext := range []string{"fasta", "../../etc/x", ".a/b", "..fa"} {
		if _, err := s.WriteExport("k", ext, []byte("x")); err == nil {
			t.Fatalf("WriteExport must reject ext %q", ext)
		}
	}
	// Empty ext is allowed (no extension).
	if _, err := s.WriteExport("noext", "", []byte("x")); err != nil {
		t.Fatalf("WriteExport must allow empty ext: %v", err)
	}
}
