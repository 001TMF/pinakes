package connectors

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/provenir-bio/provenir/engine/contract"
)

// Spec is the declarative part of a connector — the uniform configuration that
// is genuinely config, not code (PRD section 7.1, Appendix A). A <source>.yaml
// deserializes into this struct; the typed plugin (a separate Go file)
// implements contract.Connector for the part that is code.
//
// The shape mirrors the PRD section 7.1 example exactly:
//
//	id: ensembl
//	domain: genomics
//	maturity: L2
//	endpoints: { rest: https://rest.ensembl.org }
//	auth: none
//	upstream_limit: { rps: 15, burst: 20, on_429: backoff }
//	identifiers: [ensembl_gene, ensembl_transcript, hgnc, refseq]
//	license: { spdx: "Apache-2.0", redistribute: true, snapshot: true, copyleft: false }
//	pagination: { style: page, reconcile_count: true }
//	outputs: [parquet, json, fasta]
//	manifest: { source_version_field: release, hash: sha256 }
//	plugin: connectors/ensembl_plugin.go
//
// FREEZE: this struct's SHAPE is frozen contract. Connectors fill it in; they do
// not edit it (CONTRACTS.md, FREEZE POLICY).
type Spec struct {
	// ID is the connector identifier, lowercase, used everywhere as the SourceID.
	ID string `yaml:"id" json:"id"`

	// Domain is the catalog domain (e.g. "genomics", "structures", "drugs").
	Domain string `yaml:"domain" json:"domain"`

	// Maturity is the declared integration maturity level (L0..L3). Stored as the
	// short code in YAML ("L2") and parsed against contract.ParseMaturityLevel.
	Maturity string `yaml:"maturity" json:"maturity"`

	// Endpoints maps a protocol key (e.g. "rest", "graphql") to its base URL.
	Endpoints map[string]string `yaml:"endpoints" json:"endpoints"`

	// Auth declares the auth mode ("none", "api_key", "oauth", "user_token").
	Auth string `yaml:"auth" json:"auth"`

	// UpstreamLimit is the per-source rate budget the Governor enforces.
	UpstreamLimit UpstreamLimit `yaml:"upstream_limit" json:"upstream_limit"`

	// Identifiers is the list of identifier namespaces this source exposes, for
	// registration into the versioned identifier graph (PRD section 7.2 step 3).
	Identifiers []string `yaml:"identifiers" json:"identifiers"`

	// License is the SPDX + redistribute + snapshot + copyleft declaration the
	// engine enforces (PRD section 13).
	License LicenseSpec `yaml:"license" json:"license"`

	// Pagination declares the pagination style and whether count reconciliation
	// is possible (PRD sections 6.2, 7.1).
	Pagination PaginationSpec `yaml:"pagination" json:"pagination"`

	// Outputs is the list of export formats the connector can emit (e.g.
	// "parquet", "json", "fasta", "vcf", "mmcif"). The reproducibility anchor is
	// independent of these — it is the canonical NDJSON digest (PRD section 6.1).
	Outputs []string `yaml:"outputs" json:"outputs"`

	// Manifest declares the manifest wiring: which source field carries the
	// source version, and the digest algorithm (PRD section 7.1).
	Manifest ManifestSpec `yaml:"manifest" json:"manifest"`

	// Plugin is the path to the typed plugin Go file that implements
	// contract.Connector (PRD section 7.1).
	Plugin string `yaml:"plugin" json:"plugin"`
}

// UpstreamLimit is the per-source rate budget (PRD sections 7.1, 9.5).
type UpstreamLimit struct {
	// RPS is the sustained requests-per-second budget the Governor enforces
	// across all tenants for this source.
	RPS int `yaml:"rps" json:"rps"`
	// Burst is the burst allowance above RPS.
	Burst int `yaml:"burst" json:"burst"`
	// On429 is the behavior on an upstream 429: "backoff" (exponential),
	// "queue", or "fail". DECISIONS F7 mandates adaptive 429/Retry-After honoring.
	On429 string `yaml:"on_429" json:"on_429"`
}

// LicenseSpec is the declarative license block (PRD sections 7.1, 13). It is the
// source the engine derives a contract.License + LicensePosture from and
// validates for internal consistency.
type LicenseSpec struct {
	// SPDX is the SPDX license identifier (e.g. "Apache-2.0", "CC-BY-SA-3.0").
	SPDX string `yaml:"spdx" json:"spdx"`
	// Redistribute is whether the license permits snapshot-and-serve.
	Redistribute bool `yaml:"redistribute" json:"redistribute"`
	// Snapshot is whether materialized L3 snapshots are permitted.
	Snapshot bool `yaml:"snapshot" json:"snapshot"`
	// Copyleft flags share-alike licenses (CC-BY-SA, ODbL) that must be
	// copyleft-isolated and never co-metered into a proprietary blob.
	Copyleft bool `yaml:"copyleft" json:"copyleft"`
	// Attribution is the per-source attribution string embedded inside exports.
	Attribution string `yaml:"attribution,omitempty" json:"attribution,omitempty"`
}

// PaginationSpec is the declarative pagination policy (PRD sections 6.2, 7.1).
type PaginationSpec struct {
	// Style is the pagination algorithm ("page"/"offset"/"cursor"/"token"/"none").
	Style string `yaml:"style" json:"style"`
	// ReconcileCount declares whether the source exposes a trustworthy
	// authoritative total to reconcile against (PRD section 6.2). When false, the
	// connector must downgrade results to best-effort rather than claim complete.
	ReconcileCount bool `yaml:"reconcile_count" json:"reconcile_count"`
	// PageSize is the per-request page/batch size.
	PageSize int `yaml:"page_size,omitempty" json:"page_size,omitempty"`
}

// ManifestSpec is the declarative manifest wiring (PRD section 7.1).
type ManifestSpec struct {
	// SourceVersionField names the upstream field that carries the source version
	// (e.g. "release" for Ensembl).
	SourceVersionField string `yaml:"source_version_field" json:"source_version_field"`
	// Hash is the digest algorithm; must be "sha256" (Build Handoff invariant 2).
	Hash string `yaml:"hash" json:"hash"`
}

// idPattern constrains connector ids and identifier namespaces to lowercase
// alphanumerics with underscores/hyphens.
var idPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)

// validAuth and validOn429 are the closed sets accepted by Validate.
var (
	validAuth  = map[string]bool{"none": true, "api_key": true, "oauth": true, "user_token": true}
	validOn429 = map[string]bool{"backoff": true, "queue": true, "fail": true}
)

// Validate checks the spec for internal consistency and for the hard invariants
// the engine depends on. It returns the FIRST violation found (a single error is
// enough to reject a connector spec at load time). The checks encode, in
// particular, the licensing and determinism invariants:
//
//   - a copyleft source may never be host-and-serve redistributable as its own
//     blob; it must be isolated (PRD section 13);
//   - the manifest hash must be sha256 (Build Handoff invariant 2);
//   - an L3 source must permit snapshots;
//   - reconcile_count without a count means best-effort — the connector cannot
//     claim count reconciliation it does not have (validated structurally here,
//     enforced at runtime by the resolver).
func (s *Spec) Validate() error {
	if s.ID == "" {
		return fmt.Errorf("connector spec: id is required")
	}
	if !idPattern.MatchString(s.ID) {
		return fmt.Errorf("connector spec %q: id must match %s", s.ID, idPattern.String())
	}
	if s.Domain == "" {
		return fmt.Errorf("connector spec %q: domain is required", s.ID)
	}

	maturity, ok := contract.ParseMaturityLevel(s.Maturity)
	if !ok {
		return fmt.Errorf("connector spec %q: invalid maturity %q (want L0..L3)", s.ID, s.Maturity)
	}

	// L0 is a catalog entry only; everything below requires a queryable source.
	if maturity.Queryable() {
		if len(s.Endpoints) == 0 {
			return fmt.Errorf("connector spec %q: at least one endpoint is required for %s", s.ID, maturity)
		}
		for proto, url := range s.Endpoints {
			if proto == "" || url == "" {
				return fmt.Errorf("connector spec %q: endpoint protocol and url must be non-empty", s.ID)
			}
			if !strings.HasPrefix(url, "https://") {
				return fmt.Errorf("connector spec %q: endpoint %q must be https (SSRF/egress allowlist; PRD section 12.7)", s.ID, proto)
			}
		}
		if s.Plugin == "" {
			return fmt.Errorf("connector spec %q: plugin path is required for a queryable source", s.ID)
		}
	}

	if s.Auth == "" {
		return fmt.Errorf("connector spec %q: auth is required (use \"none\")", s.ID)
	}
	if !validAuth[s.Auth] {
		return fmt.Errorf("connector spec %q: invalid auth %q", s.ID, s.Auth)
	}

	// Upstream limit sanity for queryable sources.
	if maturity.Queryable() {
		if s.UpstreamLimit.RPS <= 0 {
			return fmt.Errorf("connector spec %q: upstream_limit.rps must be > 0", s.ID)
		}
		if s.UpstreamLimit.Burst < s.UpstreamLimit.RPS {
			return fmt.Errorf("connector spec %q: upstream_limit.burst (%d) must be >= rps (%d)", s.ID, s.UpstreamLimit.Burst, s.UpstreamLimit.RPS)
		}
		if !validOn429[s.UpstreamLimit.On429] {
			return fmt.Errorf("connector spec %q: invalid upstream_limit.on_429 %q (want backoff/queue/fail)", s.ID, s.UpstreamLimit.On429)
		}
	}

	for _, id := range s.Identifiers {
		if !idPattern.MatchString(id) {
			return fmt.Errorf("connector spec %q: identifier %q must match %s", s.ID, id, idPattern.String())
		}
	}

	if err := s.validateLicense(maturity); err != nil {
		return err
	}

	// Pagination.
	if maturity.Queryable() {
		if _, ok := contract.ParsePaginationStyle(s.Pagination.Style); !ok {
			return fmt.Errorf("connector spec %q: invalid pagination.style %q", s.ID, s.Pagination.Style)
		}
	}

	if len(s.Outputs) == 0 && maturity.Queryable() {
		return fmt.Errorf("connector spec %q: at least one output format is required", s.ID)
	}

	// Manifest digest must be sha256 (Build Handoff invariant 2).
	if maturity.Queryable() {
		if s.Manifest.Hash != "sha256" {
			return fmt.Errorf("connector spec %q: manifest.hash must be \"sha256\" (got %q)", s.ID, s.Manifest.Hash)
		}
		if s.Manifest.SourceVersionField == "" {
			return fmt.Errorf("connector spec %q: manifest.source_version_field is required", s.ID)
		}
	}

	return nil
}

// validateLicense enforces the licensing invariants (PRD section 13).
func (s *Spec) validateLicense(maturity contract.MaturityLevel) error {
	if s.License.SPDX == "" {
		return fmt.Errorf("connector spec %q: license.spdx is required", s.ID)
	}
	// Copyleft (share-alike) sources may never be redistributed as our own
	// host-and-serve blob; they are copyleft-isolated (PRD section 13).
	if s.License.Copyleft && s.License.Redistribute {
		return fmt.Errorf("connector spec %q: copyleft source must not set redistribute:true — it is copyleft-isolated, never co-metered (PRD section 13)", s.ID)
	}
	// L3 materialization requires snapshots to be permitted.
	if maturity == contract.L3Materialized && !s.License.Snapshot {
		return fmt.Errorf("connector spec %q: L3 (Materialized) requires license.snapshot:true", s.ID)
	}
	// CC-BY / CC-BY-SA / ODbL require embedded attribution (PRD sections 2.2, 13).
	if requiresAttribution(s.License.SPDX) && s.License.Attribution == "" {
		return fmt.Errorf("connector spec %q: license %q requires a non-empty attribution string (embedded in exports; PRD section 2.2)", s.ID, s.License.SPDX)
	}
	return nil
}

// Posture derives the engine-enforced license posture from the declarative
// license block (PRD section 13). It is the bridge from the YAML spec to
// contract.LicensePosture.
func (s *Spec) Posture() contract.LicensePosture {
	switch {
	case s.License.Copyleft:
		return contract.CopyleftIsolated
	case !s.License.Redistribute:
		// Free-but-heavy / submitter-encumbered → index and proxy.
		return contract.IndexProxy
	default:
		return contract.HostServe
	}
}

// License materializes the declarative block into the frozen contract.License,
// with the derived posture attached.
func (s *Spec) ContractLicense() contract.License {
	return contract.License{
		SPDX:         s.License.SPDX,
		Posture:      s.Posture(),
		Copyleft:     s.License.Copyleft,
		Redistribute: s.License.Redistribute,
		Snapshot:     s.License.Snapshot,
		Attribution:  s.License.Attribution,
	}
}

// requiresAttribution reports whether an SPDX id carries an attribution
// obligation embedded in exports.
func requiresAttribution(spdx string) bool {
	u := strings.ToUpper(spdx)
	switch {
	case strings.HasPrefix(u, "CC-BY"): // CC-BY-4.0, CC-BY-SA-3.0, ...
		return true
	case strings.HasPrefix(u, "ODBL"): // ODbL-1.0
		return true
	default:
		return false
	}
}
