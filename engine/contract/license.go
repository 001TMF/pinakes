package contract

// LicensePosture is how Pinakes is permitted to handle a source's data. The
// engine ENFORCES the posture: it gates whether data may be snapshotted and
// served, must be isolated from any metered proprietary bundle, may only be
// indexed and proxied, or may never be re-served at all (PRD section 13).
//
// Counsel must confirm the posture before the unified schema is architected for
// a source. Each connector declares an SPDX license plus a copyleft flag in its
// License spec; the posture is derived from and validated against them.
type LicensePosture uint8

const (
	// HostServe (permissive): the open license permits redistribution with
	// attribution, so Pinakes may snapshot and serve the data. Examples: PDB
	// (CC0), AlphaFold / UniProt / Reactome / Gene Ontology (CC-BY-4.0),
	// Ensembl (Apache-2.0). Attribution still travels embedded in exports.
	HostServe LicensePosture = iota

	// CopyleftIsolated (share-alike): a share-alike obligation attaches to
	// derivative databases, so the source MUST be isolated from any metered
	// proprietary bundle and never co-mingled into a unified blob metered as our
	// own. Examples: ChEMBL (CC-BY-SA 3.0), gnomAD (ODbL).
	//
	// The engine builds the isolated-namespace fence regardless; co-metering
	// these sources is gated on a counsel derivative-work ruling (DECISIONS X3).
	CopyleftIsolated

	// IndexProxy: the data is free but heavy and/or submitter-IP-encumbered, so
	// Pinakes indexes the metadata and streams/redirects the raw bytes from
	// source (prefer redirect-not-cache). Examples: SRA, GEO, PRIDE, EMDB, and
	// NCBI-sourced records (for which we prefer redirect, never cache).
	IndexProxy

	// GatedPassThrough: controlled-access / DUA data. Authorization is the
	// user's own, exercised inside the user's own cloud; the data is NEVER
	// re-served by Pinakes. Examples: TCGA controlled, dbGaP-backed.
	//
	// HARD RULE: gated data never transits multi-tenant infrastructure; no
	// controlled payload ever lands in cache, logs, or manifests (PRD section
	// 12.2; Build Handoff invariant 4). A gated source hard-disables cache writes
	// and disk spill in code.
	GatedPassThrough
)

// String returns the canonical token for the posture.
func (p LicensePosture) String() string {
	switch p {
	case HostServe:
		return "host_serve"
	case CopyleftIsolated:
		return "copyleft_isolated"
	case IndexProxy:
		return "index_proxy"
	case GatedPassThrough:
		return "gated_pass_through"
	default:
		return "unknown"
	}
}

// Valid reports whether p is a defined posture.
func (p LicensePosture) Valid() bool { return p <= GatedPassThrough }

// Redistributable and Cacheable are RESERVED frozen license API. They have no
// caller in the local engine yet (which never re-serves or caches), but are the
// deliberate predicate companions to Materializable for the hosted serve/cache
// layer (Stage 4). Recorded here so a dead-code audit (issue #15) does not mistake
// reserved frozen-contract API for rot.
//
// Redistributable reports whether the engine may snapshot-and-serve the data
// under this posture. Only HostServe permits unconditional redistribution;
// CopyleftIsolated may be served but only from an isolated namespace (decided by
// the source's License.Redistribute flag and a counsel ruling), IndexProxy is
// proxy-only, and GatedPassThrough is never re-served.
func (p LicensePosture) Redistributable() bool { return p == HostServe }

// Cacheable reports whether results from this posture may be written to the
// shared result cache. Gated data must NEVER be cached (Build Handoff invariant
// 4); index/proxy NCBI-sourced data prefers redirect-not-cache and is decided
// per-connector, so the conservative engine default here is false for both
// IndexProxy and GatedPassThrough.
func (p LicensePosture) Cacheable() bool { return p == HostServe || p == CopyleftIsolated }

// License is the per-source license declaration carried in the connector spec
// and surfaced, per source, inside every exported artifact and manifest (PRD
// sections 2.2, 13). Attribution travels INSIDE the export, not only in the
// sidecar manifest.
type License struct {
	// SPDX is the SPDX license identifier, e.g. "CC0-1.0", "CC-BY-4.0",
	// "CC-BY-SA-3.0", "Apache-2.0", "ODbL-1.0".
	SPDX string `json:"spdx" yaml:"spdx"`

	// Posture is the redistribution posture the engine enforces. It is derived
	// from and must be consistent with Redistribute and Copyleft.
	Posture LicensePosture `json:"posture" yaml:"posture"`

	// Copyleft is true for share-alike licenses (CC-BY-SA, ODbL) whose
	// obligations may attach to derivative databases. A copyleft source must be
	// CopyleftIsolated or GatedPassThrough — never HostServe.
	Copyleft bool `json:"copyleft" yaml:"copyleft"`

	// Redistribute records whether the source's license permits us to
	// redistribute (snapshot and serve) its data at all.
	Redistribute bool `json:"redistribute" yaml:"redistribute"`

	// Snapshot records whether materialized offline snapshots (L3) are permitted
	// for this source. IndexProxy sources are typically snapshot:false.
	Snapshot bool `json:"snapshot" yaml:"snapshot"`

	// Attribution is the exact attribution string that must be embedded, per
	// source, inside every exported artifact (PRD section 2.2). Required for
	// CC-BY / CC-BY-SA / ODbL sources.
	Attribution string `json:"attribution,omitempty" yaml:"attribution,omitempty"`
}
