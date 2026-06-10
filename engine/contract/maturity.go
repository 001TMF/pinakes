package contract

// MaturityLevel is the declared integration maturity of a source connector. It
// is a first-class, honest catalog field: it tells a caller exactly how much of
// the determinism promise applies to results from that source (PRD section 5.1).
//
// The level is monotonic in trust: L0 < L1 < L2 < L3. Sources climb the ladder
// continuously, prioritized by usage telemetry. The crucial honesty rule: an L1
// source MUST NOT wear the word "deterministic" or "reproducible" — see
// (MaturityLevel).DeterminismClaimable and DECISIONS / Build Handoff invariant 1.
type MaturityLevel uint8

const (
	// L0Registered is a catalog entry only — the source is documented but not
	// yet queryable. No retrieval, therefore no determinism claim of any kind.
	L0Registered MaturityLevel = iota

	// L1Proxied is best-effort, semantics-unverified live proxying. The source
	// is queryable via CLI/MCP/API and paginated as completely as its API
	// allows, but its manifest flags semantics as unverified and results are
	// proxied live to the source.
	//
	// L1 carries NO determinism claim. It is explicitly NOT reproducible and is
	// NOT guaranteed to match the source's web-UI filter semantics. Live sources
	// reorder and mutate (NCBI Entrez orders by "an arbitrary measure of
	// relevance"), so an L1 manifest is ALWAYS reproducible:false. This is a hard
	// invariant: an L1 result must never be marked deterministic (Build Handoff
	// invariant 1; PRD section 5.1).
	L1Proxied

	// L2Normalized adds cross-source identifier mapping, a unified schema (with
	// the source-native record preserved), web-UI filter semantics that are
	// encoded and benchmark-verified, and result caching bound to a source
	// snapshot version.
	//
	// The accuracy SLO applies. Results are reproducible AGAINST THE BOUND
	// SNAPSHOT VERSION — a query against a pinned L2 snapshot is reproducible; a
	// query against `latest` is not (see ServedFrom and Manifest.Reproducible).
	L2Normalized

	// L3Materialized adds versioned, content-addressed offline snapshots,
	// byte-exact reproducibility of the normalized logical record set, and
	// cross-version diff.
	//
	// This is the FULL determinism guarantee: an identical query against a pinned
	// snapshot plus pinned connector code yields a byte-identical normalized
	// record set and manifest (PRD sections 1.1, 5.1, 6.1). Marketing leads with
	// this depth, not the raw source count.
	L3Materialized
)

// String returns the short canonical code for the level ("L0".."L3"). It is
// used in catalog output and is stable; do not change these strings.
func (m MaturityLevel) String() string {
	switch m {
	case L0Registered:
		return "L0"
	case L1Proxied:
		return "L1"
	case L2Normalized:
		return "L2"
	case L3Materialized:
		return "L3"
	default:
		return "L?"
	}
}

// Name returns the human-readable name of the level (e.g. "Materialized").
func (m MaturityLevel) Name() string {
	switch m {
	case L0Registered:
		return "Registered"
	case L1Proxied:
		return "Proxied"
	case L2Normalized:
		return "Normalized"
	case L3Materialized:
		return "Materialized"
	default:
		return "Unknown"
	}
}

// Queryable reports whether the source can be queried at all. L0 is a catalog
// entry only.
func (m MaturityLevel) Queryable() bool { return m >= L1Proxied }

// DeterminismClaimable reports whether a determinism / reproducibility claim is
// even POSSIBLE at this maturity level. It is a necessary, not sufficient,
// condition: the result must also have been served from a pinned snapshot (see
// ServedFrom.DeterminismClaimable) before a manifest may be marked reproducible.
//
// L0 and L1 can NEVER claim determinism. L2 and L3 can, but only for snapshot-
// served results — never for `latest`.
func (m MaturityLevel) DeterminismClaimable() bool { return m >= L2Normalized }

// Valid reports whether m is a defined maturity level.
func (m MaturityLevel) Valid() bool { return m <= L3Materialized }

// ParseMaturityLevel parses a short code ("L0".."L3", case-insensitive) into a
// MaturityLevel. It is the inverse of String and is used when loading connector
// specs.
func ParseMaturityLevel(s string) (MaturityLevel, bool) {
	switch s {
	case "L0", "l0":
		return L0Registered, true
	case "L1", "l1":
		return L1Proxied, true
	case "L2", "l2":
		return L2Normalized, true
	case "L3", "l3":
		return L3Materialized, true
	default:
		return 0, false
	}
}
