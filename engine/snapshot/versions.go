package snapshot

// versions.go is the version index: the small, mutable mapping from a human/
// cursor-facing snapshot Version label (e.g. "v7") to the content-addressed
// manifest-object key it resolves to, plus the metadata retention needs (write
// order and release-boundary pins). Everything the index points AT is immutable
// and content-addressed; the index itself is the one mutable piece of the store,
// so it is written atomically and guarded by a lock.
//
// The index is intentionally tiny (one line per version) and lives next to the
// objects under the store root, so a store is fully self-describing on disk: the
// objects ARE the data, the index just labels them. An R2-backed store would
// keep this same index in a small metadata object or a row in Postgres (PRD
// section 8.1 "metadata DB"); the shape is identical.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// ErrVersionNotFound is returned when a Version label is not in the index.
var ErrVersionNotFound = errors.New("snapshot: version not found")

// ErrVersionExists is returned by writes that refuse to overwrite an existing
// version, enforcing snapshot immutability: a written version is never mutated
// (PRD section 7.6).
var ErrVersionExists = errors.New("snapshot: version already exists (snapshots are immutable)")

// versionEntry is one row of the index.
type versionEntry struct {
	// Version is the label (e.g. "v7"). Unique within a store.
	Version string `json:"version"`
	// ManifestKey is the content key of the SnapshotManifest object this version
	// resolves to.
	ManifestKey string `json:"manifest_key"`
	// Seq is a monotonic write sequence number, assigned at write time. Retention
	// keeps the newest-by-Seq versions; it is independent of the label text so a
	// non-numeric label ("release-2024-06") still orders correctly by write time.
	Seq int64 `json:"seq"`
	// ReleaseBoundary marks a version that retention must always keep (a pinned
	// source release boundary; PRD section 7.6). GC never deletes a boundary.
	ReleaseBoundary bool `json:"release_boundary"`
	// SourceID / SourceVersion are denormalized from the manifest for cheap
	// listing/triage without fetching every manifest object.
	SourceID      string `json:"source_id"`
	SourceVersion string `json:"source_version"`
}

// versionIndex is the in-memory form of the index: all entries plus the next
// sequence number. It is loaded, mutated, and persisted under the store lock.
type versionIndex struct {
	NextSeq int64          `json:"next_seq"`
	Entries []versionEntry `json:"entries"`
}

// indexPath is the on-disk location of the index under the store root.
func indexPath(root string) string { return filepath.Join(root, "versions.json") }

// loadIndex reads the index, returning an empty index if the file does not yet
// exist (a fresh store).
func loadIndex(root string) (*versionIndex, error) {
	b, err := os.ReadFile(indexPath(root))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &versionIndex{NextSeq: 1}, nil
		}
		return nil, fmt.Errorf("snapshot: read version index: %w", err)
	}
	var idx versionIndex
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&idx); err != nil {
		return nil, fmt.Errorf("snapshot: decode version index: %w", err)
	}
	if idx.NextSeq == 0 {
		idx.NextSeq = 1
	}
	return &idx, nil
}

// save persists the index atomically (temp file + rename) so a crash never
// leaves a torn index. Entries are written in ascending Seq order so the file is
// stable and diff-friendly.
func (idx *versionIndex) save(root string) error {
	sort.Slice(idx.Entries, func(i, j int) bool { return idx.Entries[i].Seq < idx.Entries[j].Seq })
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(idx); err != nil {
		return fmt.Errorf("snapshot: encode version index: %w", err)
	}
	dir := root
	tmp, err := os.CreateTemp(dir, ".versions-*.tmp")
	if err != nil {
		return fmt.Errorf("snapshot: create temp index: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return fmt.Errorf("snapshot: write temp index: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("snapshot: sync temp index: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("snapshot: close temp index: %w", err)
	}
	if err := os.Rename(tmpName, indexPath(root)); err != nil {
		return fmt.Errorf("snapshot: rename index into place: %w", err)
	}
	return nil
}

// find returns the entry for version and its slice index, or ok=false.
func (idx *versionIndex) find(version string) (versionEntry, int, bool) {
	for i, e := range idx.Entries {
		if e.Version == version {
			return e, i, true
		}
	}
	return versionEntry{}, -1, false
}

// add appends a new entry, assigning it the next sequence number. It refuses a
// duplicate label (ErrVersionExists) to preserve immutability.
func (idx *versionIndex) add(e versionEntry) error {
	if _, _, ok := idx.find(e.Version); ok {
		return fmt.Errorf("%w: %q", ErrVersionExists, e.Version)
	}
	e.Seq = idx.NextSeq
	idx.NextSeq++
	idx.Entries = append(idx.Entries, e)
	return nil
}
