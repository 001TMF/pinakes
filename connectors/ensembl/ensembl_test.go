package ensembl

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// ensemblSpec returns the connectors.Spec equivalent to connectors/ensembl.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the engine.
func ensemblSpec() connectors.Spec {
	return connectors.Spec{
		ID:            "ensembl",
		Domain:        "genomics",
		Maturity:      "L2",
		Endpoints:     map[string]string{"rest": "https://rest.ensembl.org"},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 15, Burst: 20, On429: "backoff"},
		Identifiers:   []string{"ensembl_gene", "ensembl_transcript", "hgnc", "refseq"},
		License: connectors.LicenseSpec{
			SPDX: "Apache-2.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "page", ReconcileCount: true, PageSize: 1000},
		Outputs:    []string{"parquet", "json", "fasta"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "release", Hash: "sha256"},
		Plugin:     "connectors/ensembl/ensembl.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(ensemblSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// recordingGovernor records the outcomes the connector reports so tests can prove
// the Governor saw OutcomeThrottled / OutcomeFailed for the right HTTP statuses.
type recordingGovernor struct {
	mu        sync.Mutex
	outcomes  []contract.Outcome
	acquires  int
	failAfter int // if >0, the Nth acquire (1-based) returns an error
}

func (g *recordingGovernor) governor() *contract.Governor {
	return contract.NewReportingGovernor("test", func(sourceID string, weight int) (contract.ReportFunc, error) {
		g.mu.Lock()
		g.acquires++
		n := g.acquires
		g.mu.Unlock()
		if g.failAfter > 0 && n >= g.failAfter {
			return nil, errors.New("governor: budget exhausted")
		}
		return func(o contract.Outcome, _ time.Duration) {
			g.mu.Lock()
			g.outcomes = append(g.outcomes, o)
			g.mu.Unlock()
		}, nil
	})
}

func (g *recordingGovernor) saw(o contract.Outcome) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, x := range g.outcomes {
		if x == o {
			return true
		}
	}
	return false
}

// noGov is the zero-value Governor used where outcome inspection is not needed.
func noGov() *contract.Governor { return contract.NewGovernor("test", nil) }

// stdSearchDoer wires a fake serving info/data, the 2-gene overlap region, and
// both gene lookup bodies — the happy Complete region-search path.
func stdSearchDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.set("GET", infoDataURL, 200, loadFixture(t, "info_data.json"), nil)
	f.set("GET", overlapURL("human", "13:32300000-32420000", "gene"), 200, loadFixture(t, "overlap_2genes.json"), nil)
	f.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, "lookup_ENSG00000139618_raw1.json"), nil)
	f.set("GET", lookupURL("ENSG00000157764"), 200, loadFixture(t, "lookup_ENSG00000157764.json"), nil)
	return f
}

// searchPlan builds the canonical region-search plan used across Retrieve tests.
func searchPlan(t *testing.T, c *Connector) contract.Plan {
	t.Helper()
	q := contract.NormalizedQuery{
		SourceID:  "ensembl",
		Operation: "search",
		Filters: []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:32300000-32420000"},
		},
	}
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

// --- spec -------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := ensemblSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("ensembl spec must pass Validate: %v", err)
	}
	// Apache-2.0, non-copyleft, redistribute -> HostServe -> materializable.
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- canonicalization: THE load-bearing deviation ---------------------------

// TestCanonicalize_KeyOrderChurnCollapsesToOneHash is the keystone unit test: the
// 3 REAL /lookup/id bodies captured live (each with a DIFFERENT JSON key order,
// proven by 3 different verbatim sha256) must all canonicalize to byte-identical
// output and therefore ONE hash. This is the whole reason the Ensembl connector
// deviates from PDB's verbatim-bytes pattern.
func TestCanonicalize_KeyOrderChurnCollapsesToOneHash(t *testing.T) {
	raw1 := loadFixture(t, "lookup_ENSG00000139618_raw1.json")
	raw2 := loadFixture(t, "lookup_ENSG00000139618_raw2.json")
	raw3 := loadFixture(t, "lookup_ENSG00000139618_raw3.json")

	// The captured verbatim bodies MUST differ byte-for-byte (key order randomized),
	// or the fixtures do not actually demonstrate the hazard.
	if string(raw1) == string(raw2) && string(raw2) == string(raw3) {
		t.Fatal("fixtures do not exhibit key-order churn: capture 3 separate /lookup/id requests")
	}

	c1, err := canonicalizeJSON(raw1)
	if err != nil {
		t.Fatalf("canonicalize raw1: %v", err)
	}
	c2, err := canonicalizeJSON(raw2)
	if err != nil {
		t.Fatalf("canonicalize raw2: %v", err)
	}
	c3, err := canonicalizeJSON(raw3)
	if err != nil {
		t.Fatalf("canonicalize raw3: %v", err)
	}

	if string(c1) != string(c2) || string(c2) != string(c3) {
		t.Fatalf("canonicalization did not collapse key-order churn:\nc1=%s\nc2=%s\nc3=%s", c1, c2, c3)
	}
	if canon.HashBytes(c1) != canon.HashBytes(c2) || canon.HashBytes(c2) != canon.HashBytes(c3) {
		t.Fatal("canonical hashes differ across the three key-order permutations")
	}

	// Regenerate the canonical golden fixture from the live-captured raw on demand,
	// so the stored canonical form always matches the connector's encoder.
	goldenPath := filepath.Join("testdata", "lookup_ENSG00000139618_canonical.json")
	if os.Getenv("ENSEMBL_UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, c1, 0o644); err != nil {
			t.Fatalf("write canonical golden: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read canonical golden (run with ENSEMBL_UPDATE_GOLDEN=1 to create): %v", err)
	}
	if string(golden) != string(c1) {
		t.Fatalf("canonical golden drift:\ngolden=%s\ngot=%s", golden, c1)
	}

	// Canonical form must be sorted-key: assembly_name comes before id comes before
	// version in ascending key order.
	if a, i := indexOf(string(c1), `"assembly_name"`), indexOf(string(c1), `"id"`); a < 0 || i < 0 || a > i {
		t.Fatalf("canonical keys not ascending: %s", c1)
	}
	// version (19) is an integer and must survive as the integer literal 19, never
	// a float (UseNumber path).
	if !containsAny(string(c1), `"version":19`) {
		t.Fatalf("version must canonicalize as integer 19; got %s", c1)
	}
}

// TestCanonicalize_NullIsMissing proves a top-level JSON null (the shape Ensembl
// uses for an absent lookup) yields (nil, nil) so the id is treated as missing.
func TestCanonicalize_NullIsMissing(t *testing.T) {
	out, err := canonicalizeJSON([]byte("null"))
	if err != nil {
		t.Fatalf("canonicalize null: %v", err)
	}
	if out != nil {
		t.Fatalf("a null body must canonicalize to nil (missing), got %s", out)
	}
}

// --- Plan: region search, 5 Mb cap, get/resolve, no upstream call -----------

func TestPlan_RegionSearchNoUpstreamCall(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	p := searchPlan(t, c)
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "ensembl" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	if p.Pagination.Style != contract.PaginatePage || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Species != "human" || st.Region != "13:32300000-32420000" || st.Feature != "gene" {
		t.Fatalf("plan steps did not capture the region search: %+v", st)
	}
	// The plan must SNAPSHOT the policy so Retrieve honors it, not live config.
	if st.BatchSize != 1000 || !st.Reconcile {
		t.Fatalf("plan must snapshot batch_size/reconcile, got %+v", st)
	}
}

// TestPlan_CallerErrorsAreUnsatisfiable asserts every caller-fixable region-search
// rejection wraps contract.ErrUnsatisfiableQuery, so the surfaces render a 422
// "fix your query" (idl.CodeUnsatisfiableQuery) rather than a 500. Without the wrap
// these plain fmt.Errorf values fell through idl.Translate to CodeInternal — telling
// an agent to retry a permanently-bad query.
func TestPlan_CallerErrorsAreUnsatisfiable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	cases := []struct {
		name    string
		filters []contract.Filter
	}{
		{"missing species", []contract.Filter{{Field: "region", Operator: "eq", Value: "13:1-1000"}}},
		{"missing region", []contract.Filter{{Field: "species", Operator: "eq", Value: "human"}}},
		{"unknown field", []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}}},
		{"oversize region", []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:1-6000000"},
		}},
		{"bad feature enum", []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:1-1000"},
			{Field: "feature", Operator: "eq", Value: "exon"},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.Plan(contract.NormalizedQuery{
				SourceID: "ensembl", Operation: "search", Filters: tc.filters,
			})
			if err == nil {
				t.Fatalf("%s: expected a caller error", tc.name)
			}
			if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
				t.Fatalf("%s: err must wrap contract.ErrUnsatisfiableQuery (=> 422 UNSATISFIABLE_QUERY), got %v", tc.name, err)
			}
		})
	}
}

func TestPlan_RejectsOversizeRegion(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// 0..6,000,000 spans 6,000,001 bp > the 5 Mb /overlap/region cap.
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ensembl", Operation: "search",
		Filters: []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:1-6000000"},
		},
	})
	if err == nil {
		t.Fatal("an oversize region (>5 Mb) must be rejected at Plan, never silently truncated")
	}
	if !containsAny(err.Error(), "5000000", "smaller") {
		t.Fatalf("rejection should name the 5 Mb cap, got %v", err)
	}
}

func TestPlan_RegionSearchRequiresSpeciesAndRegion(t *testing.T) {
	c := newConn(t, newFakeDoer())
	// Region without species.
	if _, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ensembl", Operation: "search",
		Filters: []contract.Filter{{Field: "region", Operator: "eq", Value: "13:1-1000"}},
	}); err == nil {
		t.Fatal("region search without species must be rejected")
	}
	// Species without region.
	if _, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ensembl", Operation: "search",
		Filters: []contract.Filter{{Field: "species", Operator: "eq", Value: "human"}},
	}); err == nil {
		t.Fatal("region search without region must be rejected")
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ensembl", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_BadFeatureEnumRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "ensembl", Operation: "search",
		Filters: []contract.Filter{
			{Field: "species", Operator: "eq", Value: "human"},
			{Field: "region", Operator: "eq", Value: "13:1-1000"},
			{Field: "feature", Operator: "eq", Value: "exon"}, // not in {gene,transcript}
		},
	})
	if err == nil {
		t.Fatal("a feature outside the enum must be rejected")
	}
}

func TestPlan_GetUsesIDsNoRegion(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ensembl", Operation: "get", IDs: []string{"ENSG00000139618", "ENSG00000157764"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 || st.Region != "" || st.Species != "" {
		t.Fatalf("get plan must carry IDs and no region, got %+v", st)
	}
}

// --- Retrieve: complete / forced-sort / dedup / drift / missing / 429 / 500 -

func TestRetrieve_CompleteReconciles(t *testing.T) {
	f := stdSearchDoer(t)
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(searchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected reconciled 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	// SourceVersion is the derived release from /info/data.
	if rs.SourceVersion != "ensembl-116" {
		t.Fatalf("unexpected SourceVersion: %q", rs.SourceVersion)
	}
	// Forced id-sort: ENSG00000139618 < ENSG00000157764, regardless of the overlap
	// array order (the fixture lists BRAF first).
	if rs.Records[0].SourceAccession != "ENSG00000139618" || rs.Records[1].SourceAccession != "ENSG00000157764" {
		t.Fatalf("records not in forced ascending id order: %q, %q", rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
	// Stored Raw must be the CANONICAL form (sorted keys), not the verbatim body.
	if string(rs.Records[0].Raw) != string(loadFixture(t, "lookup_ENSG00000139618_canonical.json")) {
		t.Fatalf("stored Raw is not the canonical form:\n%s", rs.Records[0].Raw)
	}
}

// TestRetrieve_ForcedSortIndependentOfUpstreamOrder proves the walk order (and
// thus the materialized hash) is identical whether the overlap array lists the
// genes in one order or the reverse — AND that a re-listed id is deduped (the
// reordered fixture contains a benign duplicate of BRCA2).
func TestRetrieve_ForcedSortIndependentOfUpstreamOrder(t *testing.T) {
	build := func(overlapFixture string) contract.RecordSet {
		f := newFakeDoer()
		f.set("GET", infoDataURL, 200, loadFixture(t, "info_data.json"), nil)
		f.set("GET", overlapURL("human", "13:32300000-32420000", "gene"), 200, loadFixture(t, overlapFixture), nil)
		f.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, "lookup_ENSG00000139618_raw1.json"), nil)
		f.set("GET", lookupURL("ENSG00000157764"), 200, loadFixture(t, "lookup_ENSG00000157764.json"), nil)
		c := newConn(t, f)
		rs, comp, err := c.Retrieve(searchPlan(t, c), noGov())
		if err != nil {
			t.Fatalf("Retrieve(%s): %v", overlapFixture, err)
		}
		if comp.State != contract.CompleteState {
			t.Fatalf("Retrieve(%s) expected Complete, got %s", overlapFixture, comp.State)
		}
		return rs
	}
	a := build("overlap_2genes.json")
	b := build("overlap_2genes_reordered.json") // reverse order + a duplicate BRCA2

	if len(a.Records) != 2 || len(b.Records) != 2 {
		t.Fatalf("dedup failed: a=%d b=%d records (the duplicate must collapse)", len(a.Records), len(b.Records))
	}
	for i := range a.Records {
		if a.Records[i].SourceAccession != b.Records[i].SourceAccession {
			t.Fatalf("forced sort not order-independent at %d: %q vs %q", i, a.Records[i].SourceAccession, b.Records[i].SourceAccession)
		}
		if string(a.Records[i].Raw) != string(b.Records[i].Raw) {
			t.Fatalf("Raw differs across upstream orderings at %d", i)
		}
	}
}

func TestRetrieve_ReleaseDriftDowngrades(t *testing.T) {
	f := stdSearchDoer(t)
	// info/data returns 116 at the start, then 117 at the end-of-walk re-check.
	f.setSequence("GET", infoDataURL, []fakeResp{
		{status: 200, body: loadFixture(t, "info_data.json")},
		{status: 200, body: loadFixture(t, "info_data_117.json")},
	})
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(searchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a mid-walk release drift must downgrade to BestEffort, got %s", comp.State)
	}
	if !containsAny(comp.Reason, "mutated") {
		t.Fatalf("reason should name the mutation, got %q", comp.Reason)
	}
	// The records are still returned; only completeness downgrades.
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records even on drift, got %d", len(rs.Records))
	}
}

func TestRetrieve_MissingLookupDowngrades(t *testing.T) {
	f := stdSearchDoer(t)
	// One gene 404s on /lookup -> fetched 1 of authoritative 2 -> BestEffort.
	f.set("GET", lookupURL("ENSG00000157764"), 404, nil, nil)
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(searchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing lookup must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_NullLookupBodyIsMissing(t *testing.T) {
	f := stdSearchDoer(t)
	// A 200 with a JSON null body is a present-looking id with no data -> skip.
	f.set("GET", lookupURL("ENSG00000157764"), 200, []byte("null"), nil)
	c := newConn(t, f)
	rs, comp, err := c.Retrieve(searchPlan(t, c), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a null lookup body must downgrade to BestEffort, got %s", comp.State)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetByIDsDedupsAndCompletes(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", infoDataURL, 200, loadFixture(t, "info_data.json"), nil)
	f.set("GET", lookupURL("ENSG00000139618"), 200, loadFixture(t, "lookup_ENSG00000139618_raw1.json"), nil)
	c := newConn(t, f)
	// A caller-supplied duplicate on get is benign: dedupe silently, stay Complete.
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "ensembl", Operation: "get", IDs: []string{"ENSG00000139618", "ENSG00000139618"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a deduped present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("a caller duplicate must collapse to one fetched record, got %d", len(rs.Records))
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := stdSearchDoer(t)
	// The BRCA2 lookup returns 429 (Retry-After 0 to keep the test fast) then 200.
	f.throttleThen("GET", lookupURL("ENSG00000139618"), "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	_, comp, err := c.Retrieve(searchPlan(t, c), rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after throttle: %v", err)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("governor must have observed OutcomeThrottled for the 429")
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after successful retry, got %s", comp.State)
	}
}

func TestRetrieve_500Fails(t *testing.T) {
	f := stdSearchDoer(t)
	f.set("GET", lookupURL("ENSG00000157764"), 500, nil, nil) // hard outage on one lookup
	rg := &recordingGovernor{}
	c := newConn(t, f)
	if _, _, err := c.Retrieve(searchPlan(t, c), rg.governor()); err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdSearchDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire (info/data)
	c := newConn(t, f)
	if _, _, err := c.Retrieve(searchPlan(t, c), rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

// --- Normalize: deterministic, UseNumber-integer, units, logical id ---------

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := canonicalRawSet(t, map[string]string{"ENSG00000139618": "lookup_ENSG00000139618_raw1.json"})

	nr1, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	nr2, _ := c.Normalize(rs)
	h1, err := canon.Hash(nr1)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(nr2)
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}

	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	// start (32315086) must canonicalize as the integer, never a float (UseNumber).
	if !containsAny(s, `"start":32315086`) {
		t.Fatalf("start must serialize as an integer (UseNumber path); canon = %s", s)
	}
	if containsAny(s, `"start":3.2315086e`, `"start":32315086.0`) {
		t.Fatalf("start leaked a float encoding; canon = %s", s)
	}
}

// TestNormalize_KeyOrderInRawDoesNotMoveHash proves the WHOLE POINT end to end:
// normalizing the canonicalized form of three different-key-order raw bodies
// yields one hash. (Normalize runs over the canonical bytes the connector stores.)
func TestNormalize_KeyOrderInRawDoesNotMoveHash(t *testing.T) {
	c := newConn(t, newFakeDoer())
	var hashes []string
	for _, f := range []string{
		"lookup_ENSG00000139618_raw1.json",
		"lookup_ENSG00000139618_raw2.json",
		"lookup_ENSG00000139618_raw3.json",
	} {
		rs := canonicalRawSet(t, map[string]string{"ENSG00000139618": f})
		h, err := canon.Hash(mustNormalize(t, c, rs))
		if err != nil {
			t.Fatalf("hash %s: %v", f, err)
		}
		hashes = append(hashes, h)
	}
	if hashes[0] != hashes[1] || hashes[1] != hashes[2] {
		t.Fatalf("key order leaked into the normalized hash: %v", hashes)
	}
}

func TestNormalize_LogicalIDUnitsAssembly(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := canonicalRawSet(t, map[string]string{"ENSG00000139618": "lookup_ENSG00000139618_raw1.json"})
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "ensembl:ENSG00000139618" {
		t.Fatalf("LogicalID = %q, want ensembl:ENSG00000139618", r.LogicalID)
	}
	if r.Units["start"] != "bp" || r.Units["end"] != "bp" {
		t.Fatalf("coordinate units missing: %+v", r.Units)
	}
	if r.Assembly != "GRCh38" {
		t.Fatalf("Assembly = %q, want GRCh38", r.Assembly)
	}
	if r.Fields["display_name"] != "BRCA2" || r.Fields["chromosome"] != "13" {
		t.Fatalf("projected fields wrong: %+v", r.Fields)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the canonical raw body")
	}
	if nr.SchemaVersion != "genomics/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := mustCanon(t, loadFixture(t, "lookup_ENSG00000139618_raw1.json"))
	rs := contract.RecordSet{
		SourceID: "ensembl",
		Records: []contract.RawRecord{
			{SourceAccession: "ENSG00000139618", Raw: body},
			{SourceAccession: "ENSG00000139618", Raw: body}, // duplicate (logical_id, accession)
		},
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrDuplicateRecord) {
		t.Fatalf("expected canon.ErrDuplicateRecord, got %v", err)
	}
}

// --- FilterSemantics --------------------------------------------------------

func TestFilterSemantics_HashStable(t *testing.T) {
	c1 := newConn(t, newFakeDoer())
	c2 := newConn(t, newFakeDoer())
	s1 := c1.FilterSemantics()
	s2 := c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash not stable across New: %q vs %q", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" || s1.Version != "1.0.0" {
		t.Fatalf("unexpected semantics %+v", s1)
	}
	if s1.BenchmarkVerified {
		t.Fatal("BenchmarkVerified must be false until a live BioRetrievalBench run flips it")
	}
	want := canon.HashBytes(mustJSON(defaultRules()))
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[0].Role = "changed"
	if canon.HashBytes(mustJSON(mutated)) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ----------------------------------------------------------------

// canonicalRawSet builds a RecordSet whose Raw bytes are the CANONICAL form of the
// named fixtures — mirroring what Retrieve stores — so Normalize tests operate on
// the same bytes the connector produces.
func canonicalRawSet(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: mustCanon(t, loadFixture(t, file))})
	}
	return contract.RecordSet{SourceID: "ensembl", Records: recs}
}

func mustCanon(t *testing.T, raw []byte) []byte {
	t.Helper()
	b, err := canonicalizeJSON(raw)
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	return b
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if indexOf(s, sub) >= 0 {
			return true
		}
	}
	return false
}

// indexOf is a tiny strings.Index without importing strings in every file.
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
