package contract

// ServedFrom is the freshness stamp every response carries (PRD section 6.3).
// Because the Governor may serve cache under upstream pressure, the caller must
// always be told WHERE the bytes came from. The single load-bearing rule:
//
//	determinism is ONLY ever claimable for a pinned snapshot.
//
// A cache(stale) response is never silently presented as fresh, and a live
// response is never reproducible. Use NewSnapshot / Cache / Live to construct
// values and DeterminismClaimable to gate the manifest's reproducible flag.
type ServedFrom struct {
	// Kind is the serving mode.
	Kind ServedFromKind `json:"kind" yaml:"kind"`

	// SnapshotVersion is the content-addressed snapshot identifier, set only when
	// Kind == ServedSnapshot (e.g. "v7" or a content hash). It is the anchor the
	// reproducibility claim is pinned to; empty for every other kind.
	SnapshotVersion string `json:"snapshot_version,omitempty" yaml:"snapshot_version,omitempty"`

	// SourceVersion is the upstream source's own version/release identifier at
	// the time of serving (e.g. an Ensembl release number). It is recorded for
	// all kinds where the source exposes one, for audit and canary triage.
	SourceVersion string `json:"source_version,omitempty" yaml:"source_version,omitempty"`
}

// ServedFromKind enumerates the four serving modes. The textual forms match the
// PRD exactly: snapshot@<version> | cache(fresh) | cache(stale) | live.
type ServedFromKind uint8

const (
	// ServedSnapshot means the result came from a pinned, content-addressed
	// snapshot. This is the ONLY kind for which determinism is claimable. Its
	// rendered form is "snapshot@<version>".
	ServedSnapshot ServedFromKind = iota

	// ServedCacheFresh means the result came from the snapshot-bound result cache
	// and the cache entry is within its freshness window. Rendered "cache(fresh)".
	// Not deterministic: a cache entry can be evicted/rebuilt.
	ServedCacheFresh

	// ServedCacheStale means the Governor served cache under upstream pressure
	// (429/outage) and the entry is past its freshness window. Rendered
	// "cache(stale)". It is NEVER presented silently as fresh. Not deterministic.
	ServedCacheStale

	// ServedLive means the result was proxied live from the upstream source.
	// Rendered "live". NEVER deterministic — live sources reorder and mutate.
	ServedLive
)

// String renders the kind in the canonical short form, WITHOUT the snapshot
// version. Prefer (ServedFrom).String for the full "snapshot@<version>" form.
func (k ServedFromKind) String() string {
	switch k {
	case ServedSnapshot:
		return "snapshot"
	case ServedCacheFresh:
		return "cache(fresh)"
	case ServedCacheStale:
		return "cache(stale)"
	case ServedLive:
		return "live"
	default:
		return "unknown"
	}
}

// Valid reports whether k is a defined serving kind.
func (k ServedFromKind) Valid() bool { return k <= ServedLive }

// NewSnapshot constructs a snapshot-served stamp pinned to version. This is the
// only constructor that yields a determinism-claimable stamp.
func NewSnapshot(snapshotVersion, sourceVersion string) ServedFrom {
	return ServedFrom{Kind: ServedSnapshot, SnapshotVersion: snapshotVersion, SourceVersion: sourceVersion}
}

// Cache constructs a cache-served stamp. fresh selects cache(fresh) vs
// cache(stale).
func Cache(fresh bool, sourceVersion string) ServedFrom {
	k := ServedCacheStale
	if fresh {
		k = ServedCacheFresh
	}
	return ServedFrom{Kind: k, SourceVersion: sourceVersion}
}

// Live constructs a live-proxied stamp.
func Live(sourceVersion string) ServedFrom {
	return ServedFrom{Kind: ServedLive, SourceVersion: sourceVersion}
}

// DeterminismClaimable reports whether a determinism/reproducibility claim is
// permitted for a result with this stamp. It is true ONLY for a snapshot-served
// result carrying a non-empty SnapshotVersion. The manifest's reproducible flag
// must be false whenever this is false (PRD section 6.3).
func (s ServedFrom) DeterminismClaimable() bool {
	return s.Kind == ServedSnapshot && s.SnapshotVersion != ""
}

// String renders the full canonical stamp: "snapshot@<version>" for snapshot
// serving, otherwise the kind's own short form (PRD section 6.3).
func (s ServedFrom) String() string {
	if s.Kind == ServedSnapshot {
		return "snapshot@" + s.SnapshotVersion
	}
	return s.Kind.String()
}
