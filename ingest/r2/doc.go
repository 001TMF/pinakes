// Package r2 is the Cloudflare R2 / S3-compatible implementation of the
// snapshot.Backend seam (engine/snapshot/backend.go). It is a drop-in for the
// local-filesystem backend (snapshot.FSBackend): the snapshot Store, the GC, the
// resolver, and the literature domain all work against ANY snapshot.Backend, so
// selecting this backend at runtime moves the content-addressed object store from
// local disk to R2 with zero change to the engine.
//
// This package lives OUTSIDE engine/ on purpose. It is owned by the
// ingestion/cloud stream (WORK_DESIGNATION.md, Stream B); engine/** is owned by
// the core stream. The ONLY coupling point is the snapshot.Backend interface plus
// its sentinels (snapshot.ErrNotFound, snapshot.ErrCorrupt) and snapshot.OpStats.
// Nothing in engine/ imports this package.
//
// # Content-addressing is preserved, loudly
//
// Objects are keyed by the bare lowercase-hex SHA-256 of their own bytes, exactly
// as in the filesystem backend. Every Put verifies key == sha256(content) BEFORE
// uploading (mismatch => snapshot.ErrCorrupt), and every Get re-hashes the
// downloaded bytes against the key (mismatch => snapshot.ErrCorrupt). So a wrong
// key, a tampered object, or in-transit/at-rest bit-rot is caught immediately and
// never tolerated silently (CONTRACTS.md A.3). The integrity guarantee does not
// depend on the store: even if R2 hands back the wrong bytes, Get fails loudly.
//
// # The AWS SDK is isolated behind a narrow seam
//
// All S3 traffic goes through the unexported objectAPI interface (five methods:
// PutObject/GetObject/HeadObject/ListObjectsV2/DeleteObject). The production path
// satisfies it with an *s3.Client (R2 is S3-compatible: an account endpoint,
// region "auto", path-style addressing). Unit tests satisfy it with an in-memory
// fake, so the backend's content-addressing and op-accounting logic is proven
// hermetically under -race with no network and no Docker. The thin SDK wiring
// (signing, endpoint, XML, error shapes, pagination) is proven by the build-tagged
// integration test (integration_test.go) against a real MinIO or R2 bucket.
//
// # Op-accounting is bug-for-bug identical to the filesystem backend
//
// snapshot.OpStats bills per underlying store operation. This backend mirrors
// FSBackend's accounting EXACTLY so the two are interchangeable for cost
// estimation (proven by running one shared conformance suite against both):
//
//   - Put: one Exists (the pre-write HeadObject), counted unconditionally; plus
//     one Put (and BytesWritten) only when a write actually happens. A deduped Put
//     (object already present) writes nothing and counts only the Exists.
//   - Get: one Get (and BytesRead), counted only after the bytes are read AND
//     verified — a ErrNotFound or ErrCorrupt Get counts no Get op, matching FS.
//   - Has: one Exists.
//   - List: exactly one List, even when the underlying ListObjectsV2 must follow
//     several continuation tokens to enumerate a large bucket (the accounting model
//     treats a full listing as one billed op; backend.go documents this).
//   - Delete: one Delete; deleting an absent key is not an error (idempotent).
//
// A nil *OpStats is accepted everywhere and skips accounting, like the engine.
//
// # Concurrency
//
// The backend is safe for concurrent use by multiple goroutines. Like FSBackend,
// it serializes writes of the SAME key with a per-key lock (a fixed shard array,
// so memory stays bounded even across millions of keys), which keeps the OpStats
// accounting identical to FSBackend under concurrency: N racing Puts of one new
// key still bill exactly one Put + one BytesWritten, and exactly one reports
// alreadyExisted=false. Writes of different keys proceed in parallel.
//
// That lock is in-process only. ACROSS processes (e.g. many ingest workers on
// separate machines) writes are not serialized — there, correctness rests on
// content-addressing alone: a concurrent double-write of the same key stores
// identical bytes, so it never corrupts data (it may bill more than one Put across
// processes, an over-estimate of cost, never an under-count and never wrong bytes).
//
// OpStats is per-call accounting owned by the caller; a single *OpStats must NOT
// be shared across goroutines (use one per goroutine and fold with OpStats.Add).
// Neither this backend nor FSBackend guards a caller-shared *OpStats — that is a
// property of the engine seam, not of this implementation.
package r2
