package snapshot

// store.go is the public face of the snapshot store. It composes the three lower
// layers — the content-defined Chunker, the content-addressed Backend, and the
// mutable version index — into the operations PRD section 7.6 requires:
//
//   - WriteSnapshot: content-defined-chunk a payload, store each unique chunk
//     (dedup is automatic — a chunk already present is a no-op Put), store the
//     manifest object, and label it with an immutable Version.
//   - ReadSnapshot / ReadVersion: resolve a Version to its manifest and stream
//     the chunks back, reconstructing the payload byte-for-byte.
//   - Resolve: turn "snapshot@<version>" (or a bare version) into its chunk set
//     and a contract.ServedFrom stamp the resolver can put on a response.
//   - GC: apply a RetentionPolicy, deleting unreferenced chunks/manifests.
//
// Every public method takes (and threads) an *OpStats so the per-operation object
// -store cost is visible and budgetable (PRD section 7.6). A nil *OpStats skips
// accounting. The store serializes its own mutations (writes, GC, version-index
// updates) under a mutex; reads of immutable objects need no lock.

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/pinakes/pinakes/engine/contract"
)

// servedFromPrefix is the textual prefix of a snapshot served-from stamp
// ("snapshot@<version>"; see contract.ServedFrom.String and PRD section 6.3).
const servedFromPrefix = "snapshot@"

// Store is a content-addressed, versioned snapshot store over a Backend. The
// zero value is not usable; construct it with NewStore.
//
// CONCURRENCY INVARIANT: a single *Store is safe for concurrent use by many
// goroutines (its mutex serializes writes, GC, and version-index mutations). It
// is NOT safe to operate TWO *Store instances over the same root concurrently:
// the mutex is per-instance, so two Stores racing load-modify-save on the version
// index (versions.json) can lose a write (last-writer-wins), making an otherwise-
// successful WriteSnapshot unreachable. Use exactly one *Store per root per
// process. Coordinating multiple processes over a shared root would require an
// external/file lock around the version-index update — deferred until a multi-
// writer deployment exists (the content chunks are immutable and content-
// addressed, so only the small mutable index needs that coordination).
type Store struct {
	root    string
	backend Backend
	cfg     ChunkerConfig

	mu sync.Mutex // serializes writes, GC, and version-index mutations (per-instance)
}

// NewStore opens (creating directories as needed) a filesystem-backed store
// rooted at root, using the default chunker config. It is a convenience over
// NewStoreWithBackend + NewFSBackend for the common local case.
func NewStore(root string) (*Store, error) {
	be, err := NewFSBackend(root)
	if err != nil {
		return nil, err
	}
	return NewStoreWithBackend(root, be, DefaultChunkerConfig())
}

// NewStoreWithBackend builds a store over an arbitrary Backend (the seam for an
// R2/S3 backend; PRD section 8.3) and an explicit chunker config. root is the
// location of the small mutable version index; the bulk objects live in the
// backend. cfg must be valid (see ChunkerConfig.validate).
func NewStoreWithBackend(root string, backend Backend, cfg ChunkerConfig) (*Store, error) {
	if backend == nil {
		return nil, errors.New("snapshot: nil backend")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Store{root: root, backend: backend, cfg: cfg}, nil
}

// WriteOptions controls a WriteSnapshot. Version is the immutable label; the rest
// is provenance and retention metadata.
type WriteOptions struct {
	// Version is the snapshot label to assign (e.g. "v7"). It MUST NOT be empty
	// and MUST NOT be the reserved "latest" — "latest" names the current version
	// dynamically (see ResolveLatest) and is explicitly the non-reproducible
	// pin (contract.NormalizedQuery.SnapshotVersion; PRD section 6.1). It MUST be
	// unique: re-using a label is rejected, enforcing immutability.
	Version string
	// SourceID / SourceVersion record which source release this snapshot pins.
	SourceID      string
	SourceVersion string
	// ReleaseBoundary marks this version as a retention-protected release
	// boundary that GC must always keep (PRD section 7.6).
	ReleaseBoundary bool
}

// reservedLatest is the reserved version label that always names the current
// (newest) version and is explicitly non-reproducible (PRD section 6.1; Build
// Handoff invariant 1). It can never be written as a concrete label.
const reservedLatest = "latest"

// WriteSnapshot materializes payload as an immutable snapshot version. It
// content-defined-chunks the payload, Puts each chunk (already-present chunks are
// free dedup no-ops), Puts the manifest object, records the Version in the index,
// and returns the resolved snapshot.
//
// Dedup is automatic and cross-version: any chunk whose bytes already exist (from
// a prior, near-identical version) is not re-written, so two versions that differ
// only in part of the payload share every unchanged chunk (PRD section 7.6).
func (s *Store) WriteSnapshot(payload []byte, opts WriteOptions, st *OpStats) (Snapshot, error) {
	if opts.Version == "" {
		return Snapshot{}, errors.New("snapshot: WriteSnapshot requires a non-empty Version")
	}
	if opts.Version == reservedLatest {
		return Snapshot{}, fmt.Errorf("snapshot: %q is reserved and cannot be written as a concrete version", reservedLatest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	idx, err := loadIndex(s.root)
	if err != nil {
		return Snapshot{}, err
	}
	if _, _, ok := idx.find(opts.Version); ok {
		return Snapshot{}, fmt.Errorf("%w: %q", ErrVersionExists, opts.Version)
	}

	// 1. Content-defined chunk the payload.
	spans, err := Chunk(payload, s.cfg)
	if err != nil {
		return Snapshot{}, err
	}

	// 2. Store each chunk content-addressed; build the ordered chunk refs.
	refs := make([]ChunkRef, 0, len(spans))
	var total int64
	for _, sp := range spans {
		chunk := payload[sp.Start:sp.End]
		key := hashKey(chunk)
		if _, err := s.backend.Put(key, chunk, st); err != nil {
			return Snapshot{}, fmt.Errorf("snapshot: store chunk: %w", err)
		}
		refs = append(refs, ChunkRef{Key: key, Length: len(chunk)})
		total += int64(len(chunk))
	}

	// 3. Build, store, and label the manifest object.
	man := SnapshotManifest{
		FormatVersion: ManifestFormatVersion,
		SourceID:      opts.SourceID,
		SourceVersion: opts.SourceVersion,
		ChunkerConfig: s.cfg,
		Chunks:        refs,
		TotalLength:   total,
	}
	manBytes, err := man.encode()
	if err != nil {
		return Snapshot{}, err
	}
	manKey := hashKey(manBytes)
	if _, err := s.backend.Put(manKey, manBytes, st); err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: store manifest: %w", err)
	}

	// 4. Record the immutable version label.
	entry := versionEntry{
		Version:         opts.Version,
		ManifestKey:     manKey,
		ReleaseBoundary: opts.ReleaseBoundary,
		SourceID:        opts.SourceID,
		SourceVersion:   opts.SourceVersion,
	}
	if err := idx.add(entry); err != nil {
		return Snapshot{}, err
	}
	if err := idx.save(s.root); err != nil {
		return Snapshot{}, err
	}

	return Snapshot{
		Version:       opts.Version,
		ManifestKey:   manKey,
		SourceID:      opts.SourceID,
		SourceVersion: opts.SourceVersion,
		Manifest:      man,
	}, nil
}

// Snapshot is a resolved snapshot version: its label, the manifest-object key it
// resolves to, its source provenance, and the decoded manifest (chunk set). It
// is the value Resolve / WriteSnapshot return.
type Snapshot struct {
	Version       string
	ManifestKey   string
	SourceID      string
	SourceVersion string
	Manifest      SnapshotManifest
}

// ChunkKeys returns the ordered content keys of the snapshot's chunks, the
// "set of content-addressed chunks" a version resolves to. RESERVED API: test-only
// today, it is the chunk-enumeration the object-store (R2) backend and snapshot GC
// (Stage 4) walk a snapshot's content with — not dead code (issue #15).
func (s Snapshot) ChunkKeys() []string {
	keys := make([]string, len(s.Manifest.Chunks))
	for i, c := range s.Manifest.Chunks {
		keys[i] = c.Key
	}
	return keys
}

// ServedFrom returns the freshness stamp for a result served from this snapshot:
// a snapshot-served, determinism-claimable stamp pinned to the version, carrying
// the source's own version (contract.ServedFrom; PRD section 6.3). This is the
// only construction in the store that yields a determinism-claimable stamp,
// matching the invariant that determinism is claimable ONLY for a pinned snapshot.
func (s Snapshot) ServedFrom() contract.ServedFrom {
	return contract.NewSnapshot(s.Version, s.SourceVersion)
}

// Resolve turns a snapshot reference into a resolved Snapshot. The reference may
// be the rendered "snapshot@<version>" form (contract.ServedFrom.String) or a
// bare version label; both resolve identically. The reserved "latest" resolves
// to the newest written version (and the caller is reminded, via the returned
// snapshot's ServedFrom, that "latest" is NOT determinism-claimable — see
// ResolveLatest).
//
// Resolve reads the version index (no op counted: the index is store metadata,
// not a billed object) and fetches+verifies the manifest object (one Get op).
func (s *Store) Resolve(ref string, st *OpStats) (Snapshot, error) {
	version := strings.TrimPrefix(ref, servedFromPrefix)
	if version == "" {
		return Snapshot{}, errors.New("snapshot: empty snapshot reference")
	}
	if version == reservedLatest {
		return s.ResolveLatest(st)
	}

	// Hold the mutex THROUGH the resolveEntry() manifest fetch so a concurrent GC
	// cannot delete the manifest object between the index read and the fetch (a
	// TOCTOU that would surface as a confusing ErrNotFound for a version the index
	// still listed). This serializes reads behind the store mutex, which is fine for
	// the fast FS backend; a future high-latency backend may instead warrant a
	// non-blocking re-validate-after-fetch so a slow Get does not stall writers.
	// (resolveEntry must not re-lock the mutex, or this deadlocks.) The chunk-read
	// path (readChunks) remains a known GC-coordination item: it is unlocked and a
	// racing GC there surfaces as a loud ErrNotFound, never silent corruption.
	s.mu.Lock()
	defer s.mu.Unlock()
	idx, err := loadIndex(s.root)
	if err != nil {
		return Snapshot{}, err
	}
	entry, _, ok := idx.find(version)
	if !ok {
		return Snapshot{}, fmt.Errorf("%w: %q", ErrVersionNotFound, version)
	}
	return s.resolveEntry(entry, st)
}

// ResolveLatest resolves the reserved "latest" pointer to the newest written
// version. The returned Snapshot still carries its concrete Version label, but a
// caller that pinned "latest" gets a non-reproducible result by contract: the
// engine records "latest" (or empty) in the manifest, which forces
// reproducible:false (contract.Manifest.SetReproducible). ResolveLatest exists so
// the store can serve the current version without the caller knowing its label;
// it does NOT make "latest" reproducible.
func (s *Store) ResolveLatest(st *OpStats) (Snapshot, error) {
	// Same TOCTOU guard as Resolve: hold the mutex through resolveEntry() so a
	// concurrent GC cannot delete the manifest between the index read and the fetch.
	// resolveEntry must not re-lock the mutex. See Resolve for the full rationale
	// (FS-backend serialization is acceptable; readChunks remains unlocked).
	s.mu.Lock()
	defer s.mu.Unlock()
	idx, err := loadIndex(s.root)
	if err != nil {
		return Snapshot{}, err
	}
	if len(idx.Entries) == 0 {
		return Snapshot{}, fmt.Errorf("%w: no versions written", ErrVersionNotFound)
	}
	// Newest by write sequence.
	latest := idx.Entries[0]
	for _, e := range idx.Entries[1:] {
		if e.Seq > latest.Seq {
			latest = e
		}
	}
	return s.resolveEntry(latest, st)
}

// resolveEntry fetches and decodes the manifest object an index entry points at,
// validates it, and assembles a Snapshot.
func (s *Store) resolveEntry(entry versionEntry, st *OpStats) (Snapshot, error) {
	manBytes, err := s.backend.Get(entry.ManifestKey, st)
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: load manifest for %q: %w", entry.Version, err)
	}
	man, err := decodeManifest(manBytes)
	if err != nil {
		return Snapshot{}, err
	}
	if err := man.validate(); err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Version:       entry.Version,
		ManifestKey:   entry.ManifestKey,
		SourceID:      entry.SourceID,
		SourceVersion: entry.SourceVersion,
		Manifest:      man,
	}, nil
}

// ReadSnapshot resolves ref and reconstructs its payload byte-for-byte by
// fetching each chunk in manifest order and concatenating. Each chunk Get is
// self-verifying (content-addressed), so a corrupted or missing chunk fails
// loudly. It is the read half of the WriteSnapshot round-trip.
func (s *Store) ReadSnapshot(ref string, st *OpStats) ([]byte, error) {
	snap, err := s.Resolve(ref, st)
	if err != nil {
		return nil, err
	}
	return s.readChunks(snap, st)
}

// readChunks fetches every chunk of snap in order and concatenates them. It
// pre-sizes the buffer from the manifest's TotalLength so the read does not
// re-grow, and verifies the reconstructed length matches.
func (s *Store) readChunks(snap Snapshot, st *OpStats) ([]byte, error) {
	buf := bytes.NewBuffer(make([]byte, 0, snap.Manifest.TotalLength))
	for i, c := range snap.Manifest.Chunks {
		chunk, err := s.backend.Get(c.Key, st)
		if err != nil {
			return nil, fmt.Errorf("snapshot: read chunk %d of %q: %w", i, snap.Version, err)
		}
		if len(chunk) != c.Length {
			return nil, fmt.Errorf("snapshot: chunk %d of %q length %d != manifest %d",
				i, snap.Version, len(chunk), c.Length)
		}
		buf.Write(chunk)
	}
	if int64(buf.Len()) != snap.Manifest.TotalLength {
		return nil, fmt.Errorf("snapshot: reconstructed %q length %d != manifest total %d",
			snap.Version, buf.Len(), snap.Manifest.TotalLength)
	}
	return buf.Bytes(), nil
}

// ListVersions returns a snapshot of the version index as VersionInfo values, in
// ascending write order. It reads only store metadata (no billed object op).
func (s *Store) ListVersions() ([]VersionInfo, error) {
	s.mu.Lock()
	idx, err := loadIndex(s.root)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	out := make([]VersionInfo, 0, len(idx.Entries))
	for _, e := range idx.Entries {
		out = append(out, VersionInfo{
			Version:         e.Version,
			ManifestKey:     e.ManifestKey,
			Seq:             e.Seq,
			ReleaseBoundary: e.ReleaseBoundary,
			SourceID:        e.SourceID,
			SourceVersion:   e.SourceVersion,
		})
	}
	return out, nil
}

// VersionInfo is the public, read-only view of one version-index entry.
type VersionInfo struct {
	Version         string
	ManifestKey     string
	Seq             int64
	ReleaseBoundary bool
	SourceID        string
	SourceVersion   string
}
