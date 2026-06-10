package snapshot

// gc.go implements the retention policy and garbage collection (PRD section 7.6:
// "a retention policy (keep N versions plus release boundaries, garbage-collect
// the rest)"). The mechanism is a precise mark-and-sweep over a content-addressed
// store:
//
//  1. RetentionPolicy.selectSurvivors picks which version labels to KEEP: every
//     release boundary (always), plus the newest KeepN non-boundary versions by
//     write order. Everything else is a deletion candidate.
//  2. GC marks the set of chunk keys AND manifest keys reachable from the
//     surviving versions (the live set), then sweeps the backend: any object not
//     in the live set is deleted. Because chunks are content-addressed and shared
//     across versions, a chunk is deleted ONLY when no surviving manifest still
//     references it — a near-identical dropped version that shared chunks with a
//     kept version frees nothing it still needs. This is the whole point of CDC +
//     content addressing: GC is safe and exact, never reference-counted by hand.
//
// GC is conservative-by-construction: it can only delete what it proves
// unreachable from a surviving label, so a bug in the candidate selection at
// worst keeps too much (wastes storage), never deletes a live chunk. The version
// index is rewritten to drop the deleted labels, and the per-op cost of the whole
// sweep is recorded in OpStats.

import (
	"fmt"
	"sort"
)

// RetentionPolicy decides which snapshot versions survive a GC (PRD section 7.6).
type RetentionPolicy struct {
	// KeepN is the number of most-recent NON-boundary versions to keep (by write
	// order). Release boundaries are kept in ADDITION to these and do not count
	// against KeepN. A KeepN of 0 keeps only the release boundaries. A negative
	// KeepN is treated as 0.
	KeepN int
	// KeepReleaseBoundaries, when true (the default intent of the policy), always
	// keeps versions marked ReleaseBoundary regardless of KeepN. It is a field so
	// a caller can explicitly opt OUT (rare; e.g. a hard storage reclaim), but the
	// PRD policy keeps boundaries, so the zero value of RetentionPolicy{KeepN:0}
	// would drop boundaries — callers should set this true. NewRetentionPolicy
	// does so.
	KeepReleaseBoundaries bool
}

// NewRetentionPolicy returns the PRD-default policy: keep the newest keepN
// non-boundary versions AND always keep release boundaries (PRD section 7.6).
func NewRetentionPolicy(keepN int) RetentionPolicy {
	if keepN < 0 {
		keepN = 0
	}
	return RetentionPolicy{KeepN: keepN, KeepReleaseBoundaries: true}
}

// GCResult reports what a GC did, for logging, tests, and op-cost visibility.
type GCResult struct {
	// KeptVersions / DeletedVersions are the version labels retained and removed.
	KeptVersions    []string
	DeletedVersions []string
	// LiveObjects is the number of objects (chunks + manifests) reachable from the
	// surviving versions and therefore retained.
	LiveObjects int
	// DeletedObjects is the number of objects swept (unreferenced chunks +
	// orphaned manifests).
	DeletedObjects int
}

// selectSurvivors partitions the index entries into survivors (keep) and
// candidates (delete) under the policy. Survivors are: all release boundaries (if
// KeepReleaseBoundaries) plus the newest KeepN non-boundary entries by Seq.
func (p RetentionPolicy) selectSurvivors(entries []versionEntry) (survivors, candidates []versionEntry) {
	keepN := p.KeepN
	if keepN < 0 {
		keepN = 0
	}
	// Sort a copy by Seq descending so "newest" is first.
	byNewest := make([]versionEntry, len(entries))
	copy(byNewest, entries)
	sort.Slice(byNewest, func(i, j int) bool { return byNewest[i].Seq > byNewest[j].Seq })

	nonBoundaryKept := 0
	for _, e := range byNewest {
		keep := false
		if e.ReleaseBoundary && p.KeepReleaseBoundaries {
			keep = true
		} else if nonBoundaryKept < keepN {
			keep = true
			nonBoundaryKept++
		}
		if keep {
			survivors = append(survivors, e)
		} else {
			candidates = append(candidates, e)
		}
	}
	return survivors, candidates
}

// GC applies the retention policy: it computes the surviving versions, marks
// every object reachable from them, sweeps every other object out of the backend,
// and rewrites the version index to drop the deleted labels. It returns a
// GCResult and threads op cost into st.
//
// GC is serialized against writes (it takes the store lock), so it never races a
// concurrent WriteSnapshot — a chunk a write is about to reference cannot be
// swept out from under it, because the write holds the same lock and its version
// is in the index before GC runs (or the write runs after GC and re-Puts any
// chunk GC removed, which is just a cache miss, not corruption).
func (s *Store) GC(policy RetentionPolicy, st *OpStats) (GCResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	idx, err := loadIndex(s.root)
	if err != nil {
		return GCResult{}, err
	}

	survivors, candidates := policy.selectSurvivors(idx.Entries)

	// MARK: the live set is every manifest key of a survivor plus every chunk key
	// those manifests reference. Fetching each surviving manifest is one Get op
	// apiece; this is the unavoidable cost of an exact sweep and is accounted.
	live := make(map[string]struct{})
	for _, e := range survivors {
		live[e.ManifestKey] = struct{}{}
		manBytes, err := s.backend.Get(e.ManifestKey, st)
		if err != nil {
			return GCResult{}, fmt.Errorf("snapshot: GC mark: load manifest for %q: %w", e.Version, err)
		}
		man, err := decodeManifest(manBytes)
		if err != nil {
			return GCResult{}, err
		}
		for _, c := range man.Chunks {
			live[c.Key] = struct{}{}
		}
	}

	// SWEEP: delete every stored object not in the live set.
	allKeys, err := s.backend.List(st)
	if err != nil {
		return GCResult{}, err
	}
	deletedObjects := 0
	for _, k := range allKeys {
		if _, ok := live[k]; ok {
			continue
		}
		if err := s.backend.Delete(k, st); err != nil {
			return GCResult{}, fmt.Errorf("snapshot: GC sweep: delete %s: %w", k, err)
		}
		deletedObjects++
	}

	// Rewrite the index to drop deleted labels, preserving NextSeq so future
	// sequence numbers never collide with a reclaimed one.
	deletedVersions := make(map[string]struct{}, len(candidates))
	res := GCResult{LiveObjects: len(live), DeletedObjects: deletedObjects}
	for _, e := range candidates {
		deletedVersions[e.Version] = struct{}{}
		res.DeletedVersions = append(res.DeletedVersions, e.Version)
	}
	kept := idx.Entries[:0:0] // new backing array; do not alias the old slice
	for _, e := range idx.Entries {
		if _, gone := deletedVersions[e.Version]; gone {
			continue
		}
		kept = append(kept, e)
		res.KeptVersions = append(res.KeptVersions, e.Version)
	}
	idx.Entries = kept
	if err := idx.save(s.root); err != nil {
		return GCResult{}, err
	}

	// Stable, ascending output for deterministic tests/logging.
	sort.Strings(res.KeptVersions)
	sort.Strings(res.DeletedVersions)
	return res, nil
}
