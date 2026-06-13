package snapshot

// backend.go defines the storage seam: the Backend interface every object store
// implements, plus the per-operation accounting that surrounds it. The local
// filesystem backend (fsbackend.go) ships now; a Cloudflare R2 / S3 backend
// (PRD section 8.3) is a future drop-in that satisfies this same interface. This
// package NEVER calls a cloud API — Backend is the only coupling point, and a
// cloud implementation lives in its own package behind it.

import (
	"errors"
	"regexp"
)

// ErrNotFound is returned by Backend.Get / Stat when a key is absent. It is a
// sentinel so callers can errors.Is it (e.g. to distinguish a GC race from a
// real corruption).
var ErrNotFound = errors.New("snapshot: object not found")

// ErrCorrupt is returned when stored bytes do not hash to the key they were
// stored under — content-addressed storage is self-verifying, so a mismatch is a
// hard, loud integrity failure, never silently tolerated (CONTRACTS.md A.3).
var ErrCorrupt = errors.New("snapshot: object content does not match its key (corruption)")

// keyRe validates an object key as a bare lowercase hex SHA-256: exactly 64 hex
// chars, no "sha256:" prefix and no slashes. Keys are the SHA-256 of object
// content; constraining the shape lets a filesystem backend map a key to a path
// safely (no traversal) and lets any backend reject a malformed key early.
var keyRe = regexp.MustCompile(`^[0-9a-f]{64}$`)

// validKey reports whether k is a well-formed content key (bare 64-char hex).
func validKey(k string) bool { return keyRe.MatchString(k) }

// Backend is the content-addressed object store seam (PRD sections 7.6, 8.3).
// Objects are keyed by the lowercase-hex SHA-256 of their own bytes, so every
// object is immutable and its name proves its content. Implementations must be
// safe for concurrent use by multiple goroutines.
//
// The five methods are exactly the object-store primitives the snapshot store
// needs; nothing here assumes a filesystem, so an R2/S3 backend implements the
// same set. Each method takes an *OpStats (may be nil) and increments it by the
// number of underlying store operations it performed, because object stores bill
// per operation and the store surfaces that cost (PRD section 7.6).
//
// Single production impl today (FSBackend) plus memBackend in tests. The interface
// is kept deliberately — not premature — because the second impl is concretely
// planned (the R2/S3 backend at Stage 4) and the op-billing seam is its whole point
// (issue #13).
type Backend interface {
	// Put stores content under key, which MUST be the lowercase-hex SHA-256 of
	// content. Because the key IS the content hash, Put is idempotent: storing
	// the same bytes twice is a no-op (the second Put returns alreadyExisted=true
	// and writes nothing). Implementations verify key matches content and return
	// ErrCorrupt on mismatch. It counts one op for the existence check and one for
	// the write when a write actually happens.
	Put(key string, content []byte, st *OpStats) (alreadyExisted bool, err error)

	// Get returns the bytes stored under key, or ErrNotFound. Implementations
	// re-verify the bytes hash to key and return ErrCorrupt on mismatch, so a Get
	// is self-checking. Counts one op.
	Get(key string, st *OpStats) ([]byte, error)

	// Has reports whether key exists without transferring its bytes. Counts one
	// op (object stores bill a HEAD/exists check).
	Has(key string, st *OpStats) (bool, error)

	// List returns every key currently stored, in ascending key order so callers
	// get a deterministic listing. Counts one op (a list is a single billed
	// operation in this accounting model, matching a single LIST call; large
	// stores would paginate, but the op-cost shape is the same).
	List(st *OpStats) ([]string, error)

	// Delete removes key. Deleting an absent key is not an error (idempotent), so
	// GC can be re-run safely. Counts one op.
	Delete(key string, st *OpStats) error
}

// OpStats accumulates per-operation accounting across Backend calls so a caller
// can see and budget the object-store op cost of a write, read, GC, or resolve
// (PRD section 7.6: "object stores charge per operation"). It also tracks bytes
// moved so storage/egress can be estimated. A nil *OpStats is accepted
// everywhere and simply skips accounting, so accounting is opt-in and never
// forces a caller to thread a counter it does not want.
type OpStats struct {
	// Puts is the number of write operations actually performed (a deduped Put
	// that wrote nothing still counts its existence-check op under Exists, not
	// here).
	Puts int
	// Gets is the number of read operations.
	Gets int
	// Exists is the number of existence/HEAD checks (Has, and the pre-write check
	// inside Put).
	Exists int
	// Lists is the number of list operations.
	Lists int
	// Deletes is the number of delete operations.
	Deletes int
	// BytesWritten / BytesRead total the payload bytes moved, for storage and
	// egress estimation. They are not billed per-op but are useful budget signal.
	BytesWritten int64
	BytesRead    int64
}

// addPut, addGet, addExists, addList, addDelete are the single mutation points
// for OpStats; each tolerates a nil receiver so backends can call them
// unconditionally.
func (s *OpStats) addPut(n int64) {
	if s == nil {
		return
	}
	s.Puts++
	s.BytesWritten += n
}

func (s *OpStats) addGet(n int64) {
	if s == nil {
		return
	}
	s.Gets++
	s.BytesRead += n
}

func (s *OpStats) addExists() {
	if s == nil {
		return
	}
	s.Exists++
}

func (s *OpStats) addList() {
	if s == nil {
		return
	}
	s.Lists++
}

func (s *OpStats) addDelete() {
	if s == nil {
		return
	}
	s.Deletes++
}

// TotalOps returns the total number of billed operations recorded, which is the
// number an object store would charge for. BytesWritten/BytesRead are not ops.
func (s *OpStats) TotalOps() int {
	if s == nil {
		return 0
	}
	return s.Puts + s.Gets + s.Exists + s.Lists + s.Deletes
}

// Add folds other into s, so a caller can accumulate the op cost of several
// store calls into one budget. A nil receiver or nil other is a no-op.
func (s *OpStats) Add(other *OpStats) {
	if s == nil || other == nil {
		return
	}
	s.Puts += other.Puts
	s.Gets += other.Gets
	s.Exists += other.Exists
	s.Lists += other.Lists
	s.Deletes += other.Deletes
	s.BytesWritten += other.BytesWritten
	s.BytesRead += other.BytesRead
}
