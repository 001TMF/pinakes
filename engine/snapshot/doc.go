// Package snapshot implements Provenir's content-addressed snapshot store: the
// L3 materialization layer that is the core scaling mechanism, not a post-GA
// nicety (PRD sections 6.1, 7.6, 8.1; Build Handoff invariant 1). Querying a
// pinned snapshot bypasses the upstream rate ceiling entirely (PRD section 9.5),
// and a pinned snapshot is the only thing a reproducible manifest may anchor to
// (contract.ServedFrom.DeterminismClaimable; contract.Manifest.SetReproducible).
//
// The store is built entirely AGAINST the frozen contract package and never
// modifies it (CONTRACTS.md FREEZE POLICY). It owns four concerns from PRD
// section 7.6 ("Snapshot store policy"):
//
//   - Content-ADDRESSED storage. Every stored object is keyed by the SHA-256 of
//     its own bytes (contract digest algorithm; CONTRACTS.md B.9). An object is
//     immutable: its name IS its content, so a Put of identical bytes is a no-op
//     and integrity is self-verifying on Get.
//
//   - Content-DEFINED chunking. A snapshot's payload is split at boundaries
//     chosen by the data itself (a rolling Gear hash; see chunker.go), not at
//     fixed offsets. A small edit to a large, frequently-updating source
//     (ClinVar, ClinicalTrials) shifts only the chunks around the edit; every
//     other chunk keeps its hash and is shared with the prior version. This is
//     what stops a daily re-crawl from duplicating a full snapshot.
//
//   - Immutable versioned snapshots. A snapshot version pins one source release
//     to an ordered set of content-addressed chunk refs plus a small manifest
//     (SnapshotManifest). The manifest is itself content-addressed and stored as
//     an object; a Version is a human/cursor-facing label that resolves to a
//     manifest hash. Writing a version is atomic from a reader's point of view
//     and a written version is never mutated.
//
//   - Retention + GC, with per-operation accounting. A RetentionPolicy keeps the
//     newest N versions plus any pinned release boundaries and lets GC delete the
//     rest, sweeping only chunks no surviving manifest still references. Because
//     object stores bill per operation (PRD section 7.6), every Backend call is
//     counted in OpStats so a caller can see and budget the op cost of a write,
//     read, or GC.
//
// The Backend interface (Put/Get/Has/List/Delete by content hash) is the seam to
// object storage. A local-filesystem Backend ships now (FSBackend); the same
// interface is the drop-in seam for a Cloudflare R2 / S3 backend later (PRD
// section 8.3) — this package never calls any cloud API.
package snapshot
