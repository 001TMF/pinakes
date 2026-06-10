package connectors

import "testing"

// validSpec is a minimal spec that passes Validate (mirrors ensembl.yaml).
func validSpec() Spec {
	return Spec{
		ID:            "ensembl",
		Domain:        "genomics",
		Maturity:      "L2",
		Endpoints:     map[string]string{"rest": "https://rest.ensembl.org"},
		Auth:          "none",
		UpstreamLimit: UpstreamLimit{RPS: 15, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"ensembl_gene", "hgnc"},
		License:       LicenseSpec{SPDX: "Apache-2.0", Redistribute: true, Snapshot: true, Copyleft: false},
		Pagination:    PaginationSpec{Style: "page", ReconcileCount: true},
		Outputs:       []string{"parquet", "json"},
		Manifest:      ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:        "connectors/ensembl_plugin.go",
	}
}

func TestValidate_Valid(t *testing.T) {
	s := validSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
}

func TestValidate_CopyleftCannotRedistribute(t *testing.T) {
	s := validSpec()
	s.ID = "chembl"
	s.License = LicenseSpec{SPDX: "CC-BY-SA-3.0", Redistribute: true, Snapshot: true, Copyleft: true, Attribution: "ChEMBL"}
	if err := s.Validate(); err == nil {
		t.Fatal("copyleft + redistribute:true must be rejected (PRD section 13)")
	}
}

func TestValidate_AttributionRequiredForCCBY(t *testing.T) {
	s := validSpec()
	s.ID = "uniprot"
	s.License = LicenseSpec{SPDX: "CC-BY-4.0", Redistribute: true, Snapshot: true}
	if err := s.Validate(); err == nil {
		t.Fatal("CC-BY without attribution must be rejected (PRD section 2.2)")
	}
	s.License.Attribution = "UniProt"
	if err := s.Validate(); err != nil {
		t.Fatalf("CC-BY with attribution must pass: %v", err)
	}
}

func TestValidate_ManifestHashMustBeSHA256(t *testing.T) {
	s := validSpec()
	s.Manifest.Hash = "md5"
	if err := s.Validate(); err == nil {
		t.Fatal("manifest.hash != sha256 must be rejected (Build Handoff invariant 2)")
	}
}

func TestValidate_L3RequiresSnapshot(t *testing.T) {
	s := validSpec()
	s.ID = "pdb"
	s.Maturity = "L3"
	s.License = LicenseSpec{SPDX: "CC0-1.0", Redistribute: true, Snapshot: false, Copyleft: false}
	if err := s.Validate(); err == nil {
		t.Fatal("L3 with snapshot:false must be rejected")
	}
}

func TestValidate_EndpointsMustBeHTTPS(t *testing.T) {
	s := validSpec()
	s.Endpoints = map[string]string{"rest": "http://rest.ensembl.org"}
	if err := s.Validate(); err == nil {
		t.Fatal("non-https endpoint must be rejected (PRD section 12.7)")
	}
}

func TestValidate_BurstMustExceedRPS(t *testing.T) {
	s := validSpec()
	s.UpstreamLimit = UpstreamLimit{RPS: 20, Burst: 15, On429: "backoff"}
	if err := s.Validate(); err == nil {
		t.Fatal("burst < rps must be rejected")
	}
}

func TestPosture_Derivation(t *testing.T) {
	cases := []struct {
		spec LicenseSpec
		want string
	}{
		{LicenseSpec{SPDX: "Apache-2.0", Redistribute: true}, "host_serve"},
		{LicenseSpec{SPDX: "CC-BY-SA-3.0", Copyleft: true, Attribution: "x"}, "copyleft_isolated"},
		{LicenseSpec{SPDX: "Public-Domain", Redistribute: false}, "index_proxy"},
	}
	for _, c := range cases {
		s := validSpec()
		s.License = c.spec
		if got := s.Posture().String(); got != c.want {
			t.Errorf("posture for %s = %q, want %q", c.spec.SPDX, got, c.want)
		}
	}
}
