package snapshot

// export.go materializes DERIVED export artifacts (e.g. a FASTA file built from a
// verified accession set) under the store root's "exports" tree. An export is not
// a content-addressed snapshot object and never enters the version index or the
// reproducibility anchor: it is a pure function of the verified logical-record set
// it was built from (the resolver keys it by that set's logical-record hash, so a
// re-export of the same verified result is idempotent). Keeping it under the store
// root — a sibling of objects/ — means a store is still fully self-describing on
// disk and the same retention root covers derived artifacts.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// WriteExport writes data as a derived export artifact named key+ext under
// <root>/exports/ and returns its absolute path. The write is atomic (temp file in
// the same directory, fsync, rename), matching the object backend's durability.
// key must be non-empty and a single path element (no separators) so a caller
// hash can never escape the exports tree; ext is an optional extension including
// the leading dot (e.g. ".fasta").
func (s *Store) WriteExport(key, ext string, data []byte) (string, error) {
	if key == "" {
		return "", errors.New("snapshot: WriteExport requires a non-empty key")
	}
	if strings.ContainsAny(key, `/\`) || key == "." || key == ".." {
		return "", fmt.Errorf("snapshot: WriteExport key %q must be a single path element", key)
	}
	// ext must be empty or a dot-prefixed, separator-free suffix so it cannot escape
	// the exports tree (e.g. "../../etc") when joined onto key.
	if ext != "" && (!strings.HasPrefix(ext, ".") || strings.ContainsAny(ext, `/\`) || strings.Contains(ext, "..")) {
		return "", fmt.Errorf("snapshot: WriteExport ext %q must be empty or a dot-prefixed extension", ext)
	}

	dir := filepath.Join(s.root, "exports")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("snapshot: create exports dir: %w", err)
	}
	path := filepath.Join(dir, key+ext)

	tmp, err := os.CreateTemp(dir, ".tmp-export-*")
	if err != nil {
		return "", fmt.Errorf("snapshot: create temp export: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return "", fmt.Errorf("snapshot: write temp export: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", fmt.Errorf("snapshot: sync temp export: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("snapshot: close temp export: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return "", fmt.Errorf("snapshot: rename export into place: %w", err)
	}

	abs, err := filepath.Abs(path)
	if err != nil {
		return path, nil // path is already usable; absolute form is best-effort
	}
	return abs, nil
}
