package snapshot

// fsbackend.go is the local-filesystem implementation of Backend. It is the
// backend that ships now; the R2/S3 backend is a later drop-in behind the same
// interface (PRD section 8.3). It writes one file per object under a sharded
// directory layout, named by the object's content key.
//
// Two filesystem-specific correctness properties:
//
//   - Atomic, durable writes. An object is written to a temp file in the same
//     directory and renamed into place, so a reader never observes a half-written
//     object and a crash mid-write leaves either the old object (none, since
//     content-addressed) or the complete object — never a torn one.
//   - Self-verifying reads/writes. Both Put and Get re-hash the bytes against the
//     key and fail with ErrCorrupt on mismatch, so on-disk bit-rot or a caller's
//     wrong key is caught immediately (content-addressed storage is the integrity
//     mechanism; CONTRACTS.md A.3).

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// FSBackend is a content-addressed object store backed by a local directory. It
// is safe for concurrent use: a per-key mutex set serializes writes to the same
// object (different objects proceed in parallel), and reads need no lock because
// objects are immutable once present.
type FSBackend struct {
	root string

	mu    sync.Mutex
	locks map[string]*sync.Mutex // per-key write locks, lazily created
}

// NewFSBackend creates (if needed) the object directory under root and returns a
// ready FSBackend. root holds a flat "objects" tree, sharded by the first two
// hex chars of each key to keep any one directory small (object stores have no
// such limit, but a local FS does — this keeps the FS backend honest for large
// stores while leaving the key scheme identical to what an R2 backend would use).
func NewFSBackend(root string) (*FSBackend, error) {
	objDir := filepath.Join(root, "objects")
	if err := os.MkdirAll(objDir, 0o755); err != nil {
		return nil, fmt.Errorf("snapshot: create object dir: %w", err)
	}
	return &FSBackend{root: root, locks: make(map[string]*sync.Mutex)}, nil
}

// keyLock returns the per-key write mutex, creating it on first use.
func (b *FSBackend) keyLock(key string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	m, ok := b.locks[key]
	if !ok {
		m = &sync.Mutex{}
		b.locks[key] = m
	}
	return m
}

// objectPath maps a content key to its on-disk path: objects/<aa>/<key>, where
// <aa> is the first two hex chars. validKey has already guaranteed the key is
// pure hex, so the path cannot escape the object tree.
func (b *FSBackend) objectPath(key string) string {
	return filepath.Join(b.root, "objects", key[:2], key)
}

// Put writes content under key after verifying key == sha256(content). It is
// idempotent: if the object already exists it writes nothing and reports
// alreadyExisted. The existence check is always counted as an op; a write op is
// counted only when bytes are actually written.
func (b *FSBackend) Put(key string, content []byte, st *OpStats) (bool, error) {
	if !validKey(key) {
		return false, fmt.Errorf("snapshot: invalid object key %q", key)
	}
	if got := hashKey(content); got != key {
		return false, fmt.Errorf("%w: key=%s computed=%s", ErrCorrupt, key, got)
	}

	lk := b.keyLock(key)
	lk.Lock()
	defer lk.Unlock()

	path := b.objectPath(key)
	st.addExists()
	if _, err := os.Stat(path); err == nil {
		return true, nil // already present; content-addressed dedup no-op.
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("snapshot: stat object: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return false, fmt.Errorf("snapshot: create shard dir: %w", err)
	}
	// Write to a temp file in the same dir, then atomically rename into place.
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-"+key[:8]+"-*")
	if err != nil {
		return false, fmt.Errorf("snapshot: create temp object: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if _, err := tmp.Write(content); err != nil {
		tmp.Close()
		return false, fmt.Errorf("snapshot: write temp object: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return false, fmt.Errorf("snapshot: sync temp object: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("snapshot: close temp object: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return false, fmt.Errorf("snapshot: rename object into place: %w", err)
	}
	st.addPut(int64(len(content)))
	return false, nil
}

// Get reads key, re-verifying the bytes hash to key (ErrCorrupt on mismatch). A
// missing object returns ErrNotFound.
func (b *FSBackend) Get(key string, st *OpStats) ([]byte, error) {
	if !validKey(key) {
		return nil, fmt.Errorf("snapshot: invalid object key %q", key)
	}
	content, err := os.ReadFile(b.objectPath(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, fmt.Errorf("snapshot: read object: %w", err)
	}
	if got := hashKey(content); got != key {
		return nil, fmt.Errorf("%w: key=%s computed=%s", ErrCorrupt, key, got)
	}
	st.addGet(int64(len(content)))
	return content, nil
}

// Has reports existence without reading the bytes.
func (b *FSBackend) Has(key string, st *OpStats) (bool, error) {
	if !validKey(key) {
		return false, fmt.Errorf("snapshot: invalid object key %q", key)
	}
	st.addExists()
	_, err := os.Stat(b.objectPath(key))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("snapshot: stat object: %w", err)
}

// List walks the object tree and returns every key in ascending order. Only
// well-formed object names are returned; temp files and stray entries are
// skipped, so a List during a concurrent Put never surfaces a partial object.
func (b *FSBackend) List(st *OpStats) ([]string, error) {
	st.addList()
	objRoot := filepath.Join(b.root, "objects")
	var keys []string
	err := filepath.WalkDir(objRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if validKey(name) {
			keys = append(keys, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("snapshot: list objects: %w", err)
	}
	sort.Strings(keys)
	return keys, nil
}

// Delete removes key. A missing object is not an error, so GC is idempotent.
func (b *FSBackend) Delete(key string, st *OpStats) error {
	if !validKey(key) {
		return fmt.Errorf("snapshot: invalid object key %q", key)
	}
	lk := b.keyLock(key)
	lk.Lock()
	defer lk.Unlock()

	st.addDelete()
	if err := os.Remove(b.objectPath(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("snapshot: delete object: %w", err)
	}
	return nil
}

// hashKey returns the bare lowercase-hex SHA-256 of content — the content key
// under which it is stored. This is the SAME SHA-256 the contract uses for the
// logical-record digest (CONTRACTS.md B.9), minus the "sha256:" prefix, because
// object keys are bare hex (see keyRe).
func hashKey(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}
