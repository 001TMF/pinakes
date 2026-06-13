package gnomad

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// gnomadSpec returns the connectors.Spec equivalent to connectors/gnomad.yaml. It
// is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative YAML
// shape is exercised in CI without adding a YAML dependency to the engine.
func gnomadSpec() connectors.Spec {
	return connectors.Spec{
		ID:       "gnomad",
		Domain:   "variants",
		Maturity: "L2",
		Endpoints: map[string]string{
			"graphql": "https://gnomad.broadinstitute.org/api",
		},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"gnomad_str", "ensembl_gene"},
		License: connectors.LicenseSpec{
			SPDX: "CC0-1.0", Redistribute: true, Snapshot: true, Copyleft: false,
		},
		Pagination: connectors.PaginationSpec{Style: "none", ReconcileCount: true},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "dataset", Hash: "sha256"},
		Plugin:     "connectors/gnomad/gnomad.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(gnomadSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// recordingGovernor wraps a reporting Governor and records the outcomes the
// connector reports, so tests can prove the Governor saw OutcomeThrottled /
// OutcomeFailed for the right HTTP statuses.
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

// stdListDoer wires a fake serving the 2-id STR list plus both detail bodies.
func stdListDoer(t *testing.T) *fakeDoer {
	f := newFakeDoer()
	f.setList(200, loadFixture(t, "str_list_2ids.json"))
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	f.setDetail("AFF2", 200, loadFixture(t, "str_detail_AFF2.json"))
	return f
}

func retrievePlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return p
}

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := gnomadSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("gnomad spec must pass Validate: %v", err)
	}
	// Posture must be HostServe (CC0 -> redistribute, non-copyleft) so the result
	// is materializable and reproducible. (The "ODbL/copyleft" hint was wrong.)
	if got := s.Posture(); got != contract.HostServe {
		t.Fatalf("expected HostServe posture, got %s", got)
	}
	if l := s.ContractLicense(); !l.Redistribute || !l.Snapshot {
		t.Fatalf("expected redistributable+snapshot license, got %+v", l)
	}
}

// --- Plan: stores dataset, never retrieves ---------------------------------

func TestPlan_DefaultsDatasetNoRetrieve(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)

	p, err := c.Plan(contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan called upstream %d times; it must not retrieve", f.callCount())
	}
	if p.SourceID != "gnomad" {
		t.Fatalf("Plan SourceID = %q", p.SourceID)
	}
	// Single-shot: PaginateNone, reconcile on.
	if p.Pagination.Style != contract.PaginateNone || !p.Pagination.ReconcileCount {
		t.Fatalf("Plan pagination = %+v (want none + reconcile)", p.Pagination)
	}
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		t.Fatalf("decode steps: %v", err)
	}
	if st.Dataset != "gnomad_r4" {
		t.Fatalf("Plan must default the dataset to gnomad_r4, got %q", st.Dataset)
	}
	if len(st.IDs) != 0 {
		t.Fatalf("search plan must carry no IDs, got %v", st.IDs)
	}
	if !st.Reconcile {
		t.Fatal("Plan must snapshot Reconcile=true so a stored plan executes as planned")
	}
}

func TestPlan_DatasetFilterPinned(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gnomad", Operation: "search",
		Filters: []contract.Filter{{Field: "dataset", Operator: "eq", Value: "gnomad_r3"}},
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if st.Dataset != "gnomad_r3" {
		t.Fatalf("dataset filter must pin the dataset, got %q", st.Dataset)
	}
}

func TestPlan_GetUsesIDs(t *testing.T) {
	c := newConn(t, newFakeDoer())
	p, err := c.Plan(contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"ABCD3", "AFF2"}})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	if len(st.IDs) != 2 {
		t.Fatalf("get plan must carry the id list, got %v", st.IDs)
	}
}

func TestPlan_UnknownFilterFieldRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gnomad", Operation: "search",
		Filters: []contract.Filter{{Field: "nonsense", Operator: "eq", Value: "x"}},
	})
	if err == nil {
		t.Fatal("unknown filter field must be rejected, not silently dropped")
	}
}

func TestPlan_DatasetOutsideEnumRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gnomad", Operation: "search",
		Filters: []contract.Filter{{Field: "dataset", Operator: "eq", Value: "gnomad_r99"}},
	})
	if err == nil {
		t.Fatal("a dataset value outside the DatasetId enum must be a hard error")
	}
}

func TestPlan_WrongOperatorRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{
		SourceID: "gnomad", Operation: "search",
		Filters: []contract.Filter{{Field: "dataset", Operator: "in", Value: "gnomad_r4"}},
	})
	if err == nil {
		t.Fatal("a wrong operator must be a hard error")
	}
}

// --- FROZEN query strings: the determinism keystone ------------------------

func TestFrozenQuery_ListAndDetailSentVerbatim(t *testing.T) {
	f := stdListDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	if _, _, err := c.Retrieve(p, noGov()); err != nil {
		t.Fatalf("Retrieve: %v", err)
	}

	bodies := f.sentBodies()
	if len(bodies) == 0 {
		t.Fatal("no requests sent")
	}
	// The first request is the list query; the rest are detail queries. Each body
	// MUST embed the compile-time-frozen query string verbatim. A query edit would
	// reorder Raw bytes and move the hash, so this guards the determinism keystone.
	sawList, sawDetail := false, false
	for _, b := range bodies {
		var req struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal([]byte(b), &req); err != nil {
			t.Fatalf("request body is not valid JSON: %v", err)
		}
		switch req.Query {
		case strListQuery:
			sawList = true
		case strDetailQuery:
			sawDetail = true
		default:
			t.Fatalf("a request used a query string that is NOT the frozen constant:\n%s", req.Query)
		}
	}
	if !sawList || !sawDetail {
		t.Fatalf("expected both the frozen list and detail queries to be sent (list=%v detail=%v)", sawList, sawDetail)
	}
}

func TestFrozenQuery_RawIsInnerObjectOnly(t *testing.T) {
	// The RawRecord.Raw must be the inner data.short_tandem_repeat object, never
	// the {"data":…}/{"errors":…} envelope.
	f := stdListDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	rs, _, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) == 0 {
		t.Fatal("no records")
	}
	for _, rr := range rs.Records {
		s := string(rr.Raw)
		if strings.Contains(s, "\"data\"") || strings.Contains(s, "\"errors\"") {
			t.Fatalf("Raw must be the inner object only, not the envelope: %s", s)
		}
		// The inner object starts at the STR fields.
		if !strings.Contains(s, "\"reference_repeat_unit\"") {
			t.Fatalf("Raw does not look like the inner STR object: %s", s)
		}
	}
}

// --- canonicalization: the pin-stability deviation -------------------------

// TestCanonicalize_KeyOrderChurnCollapsesToOneHash is the keystone unit test: the
// SAME logical inner STR object served with DIFFERENT JSON object-key orderings must
// canonicalize to byte-identical output and therefore ONE hash. GraphQL returns keys
// in field-listing order today, but that order is not contractually stable; without
// canonicalization a re-ordered key set would churn the content-addressed
// SnapshotVersion even though the logical record is identical. This is the whole
// reason the gnomAD connector canonicalizes Raw.
//
// It is non-vacuous: the two fixtures' verbatim inner bytes DIFFER (asserted below),
// so were the canonicalization removed at the Raw-build site, the stored Raw — and
// thus the SnapshotVersion — would differ across the two orderings and the
// TestRetrieve_KeyOrderChurnSameRawAndVersion gate below would fail.
func TestCanonicalize_KeyOrderChurnCollapsesToOneHash(t *testing.T) {
	a := innerObject(t, "str_detail_ABCD3.json")
	b := innerObject(t, "str_detail_ABCD3_reordered.json")

	// The captured verbatim inner objects MUST differ byte-for-byte (key order
	// permuted), or the fixtures do not actually demonstrate the hazard.
	if string(a) == string(b) {
		t.Fatal("fixtures do not exhibit key-order churn: the reordered fixture must permute object keys")
	}

	ca, err := canonicalizeJSON(a)
	if err != nil {
		t.Fatalf("canonicalize a: %v", err)
	}
	cb, err := canonicalizeJSON(b)
	if err != nil {
		t.Fatalf("canonicalize b: %v", err)
	}
	if string(ca) != string(cb) {
		t.Fatalf("canonicalization did not collapse key-order churn:\nca=%s\ncb=%s", ca, cb)
	}
	if canon.HashBytes(ca) != canon.HashBytes(cb) {
		t.Fatal("canonical hashes differ across the two key-order permutations")
	}
	// Canonical form must be sorted-key: gene < id < main_reference_region.
	if g, i := strings.Index(string(ca), `"gene"`), strings.Index(string(ca), `"id"`); g < 0 || i < 0 || g > i {
		t.Fatalf("canonical keys not ascending: %s", ca)
	}
	// reference_start (94418421) is an integer and must survive as the integer literal,
	// never a float (UseNumber path).
	if !strings.Contains(string(ca), `"start":94418421`) {
		t.Fatalf("start must canonicalize as integer 94418421; got %s", ca)
	}
	if strings.Contains(string(ca), "94418421.0") || strings.Contains(string(ca), "9.4418421e") {
		t.Fatalf("a coordinate leaked a float encoding; canon = %s", ca)
	}
}

// TestCanonicalize_NullIsMissing proves a top-level JSON null yields (nil, nil) so the
// id is treated as missing (the existing not-found-skip invariant holds either way).
func TestCanonicalize_NullIsMissing(t *testing.T) {
	out, err := canonicalizeJSON([]byte("null"))
	if err != nil {
		t.Fatalf("canonicalize null: %v", err)
	}
	if out != nil {
		t.Fatalf("a null body must canonicalize to nil (missing), got %s", out)
	}
}

// TestRetrieve_KeyOrderChurnSameRawAndVersion is the end-to-end determinism gate: the
// SAME logical record served with two DIFFERENT object-key orderings must yield
// byte-identical RawRecord.Raw AND an identical RecordSet.SourceVersion across the two
// orderings — so a key-order permutation can never move the snapshot version. This
// FAILS if canonicalization is removed at the Raw-build site (the two stored Raws would
// then be the differing verbatim bytes).
func TestRetrieve_KeyOrderChurnSameRawAndVersion(t *testing.T) {
	retrieveWith := func(detailFixture string) contract.RecordSet {
		f := newFakeDoer()
		f.setDetail("ABCD3", 200, loadFixture(t, detailFixture))
		c := newConn(t, f)
		p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"ABCD3"}})
		rs, _, err := c.Retrieve(p, noGov())
		if err != nil {
			t.Fatalf("Retrieve(%s): %v", detailFixture, err)
		}
		if len(rs.Records) != 1 {
			t.Fatalf("Retrieve(%s): expected 1 record, got %d", detailFixture, len(rs.Records))
		}
		return rs
	}

	// Sanity: the two fixtures' inner objects differ byte-for-byte before canon.
	if string(innerObject(t, "str_detail_ABCD3.json")) == string(innerObject(t, "str_detail_ABCD3_reordered.json")) {
		t.Fatal("the two fixtures must differ in key order to make this test non-vacuous")
	}

	canonical := retrieveWith("str_detail_ABCD3.json")
	scrambled := retrieveWith("str_detail_ABCD3_reordered.json")

	if string(canonical.Records[0].Raw) != string(scrambled.Records[0].Raw) {
		t.Fatalf("Raw bytes are not key-order-invariant:\ncanonical=%s\nscrambled=%s",
			canonical.Records[0].Raw, scrambled.Records[0].Raw)
	}
	if canonical.SourceVersion != scrambled.SourceVersion {
		t.Fatalf("SourceVersion drifted across key orderings: %q vs %q",
			canonical.SourceVersion, scrambled.SourceVersion)
	}
}

// --- Retrieve: complete / not-found-downgrade / 429 / 500 / single-shot ----

func TestRetrieve_CompleteReconciles(t *testing.T) {
	f := stdListDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("expected reconciled 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	// Single-shot whole list: start == end == authority by construction.
	if rs.RetrievalStartCount != 2 || rs.RetrievalEndCount != 2 {
		t.Fatalf("expected start=end=2, got start=%d end=%d", rs.RetrievalStartCount, rs.RetrievalEndCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	// SourceVersion is the dataset enum (data-derived, no server header).
	if rs.SourceVersion != "gnomad_r4" {
		t.Fatalf("SourceVersion must be the dataset enum gnomad_r4, got %q", rs.SourceVersion)
	}
}

func TestRetrieve_NotFoundDowngrades(t *testing.T) {
	// The list reports 2 ids but one detail is not-found (HTTP 200 + data:null +
	// errors). fetched 1 of 2 -> BestEffort. The not-found is read from the
	// PAYLOAD, not the HTTP status (which is 200).
	f := newFakeDoer()
	f.setList(200, loadFixture(t, "str_list_2ids.json"))
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	f.setDetail("AFF2", 200, loadFixture(t, "str_detail_notfound.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a not-found-on-one-detail result must downgrade to BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(rs.Records))
	}
	// The surviving record's Raw must NOT carry the errors envelope.
	if strings.Contains(string(rs.Records[0].Raw), "\"errors\"") {
		t.Fatal("an error envelope leaked into Raw")
	}
}

func TestRetrieve_GetByIDComplete(t *testing.T) {
	f := newFakeDoer()
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"ABCD3"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("get of a present id must be Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(rs.Records))
	}
}

func TestRetrieve_GetDedupsCallerDuplicate(t *testing.T) {
	// A caller-supplied duplicate id is benign: dedupe silently and stay Complete(1,1).
	f := newFakeDoer()
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"ABCD3", "ABCD3"}})

	rs, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.AuthoritativeCount != 1 {
		t.Fatalf("a caller duplicate must dedupe to Complete(1,1), got %s auth=%d", comp.State, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 1 {
		t.Fatalf("expected 1 deduped record, got %d", len(rs.Records))
	}
}

func TestRetrieve_DefensiveSortWalksAlphabetical(t *testing.T) {
	// The list fixture is already sorted; feed an UNSORTED get id list and prove
	// the per-entry walk order is re-sorted by id (defensive determinism).
	f := newFakeDoer()
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	f.setDetail("AFF2", 200, loadFixture(t, "str_detail_AFF2.json"))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "get", IDs: []string{"AFF2", "ABCD3"}})

	rs, _, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if len(rs.Records) != 2 || rs.Records[0].SourceAccession != "ABCD3" || rs.Records[1].SourceAccession != "AFF2" {
		t.Fatalf("records must be walked in sorted-by-id order, got %q,%q",
			rs.Records[0].SourceAccession, rs.Records[1].SourceAccession)
	}
}

func TestRetrieve_429ThrottlesThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.setList(200, loadFixture(t, "str_list_2ids.json"))
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	f.setDetail("AFF2", 200, loadFixture(t, "str_detail_AFF2.json"))
	// The ABCD3 detail POST returns 429 once (Retry-After 0 to keep the test fast).
	f.throttleDetailThen("ABCD3", "0")
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})

	_, comp, err := c.Retrieve(p, rg.governor())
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
	f := newFakeDoer()
	f.setList(200, loadFixture(t, "str_list_2ids.json"))
	f.setDetail("ABCD3", 200, loadFixture(t, "str_detail_ABCD3.json"))
	f.setDetail("AFF2", 500, nil) // hard outage on one detail
	rg := &recordingGovernor{}
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})

	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a 5xx must surface as an error, never a silent drop")
	}
	if !rg.saw(contract.OutcomeFailed) {
		t.Fatal("governor must have observed OutcomeFailed for the 5xx")
	}
}

func TestRetrieve_ListUnavailableFails(t *testing.T) {
	// The list query returns 200 with data.short_tandem_repeats:null + errors.
	// The whole collection is unavailable -> hard failure, never a silent empty Complete.
	f := newFakeDoer()
	f.setList(200, []byte(`{"errors":[{"message":"boom"}],"data":{"short_tandem_repeats":null}}`))
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	if _, _, err := c.Retrieve(p, noGov()); err == nil {
		t.Fatal("an unavailable collection (null data + errors) must be an error, never empty Complete")
	}
}

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := stdListDoer(t)
	rg := &recordingGovernor{failAfter: 1} // fail the very first acquire
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	if _, _, err := c.Retrieve(p, rg.governor()); err == nil {
		t.Fatal("a governor acquire error must propagate")
	}
}

func TestRetrieve_HonorsPlanReconcileFlag(t *testing.T) {
	// A plan with Reconcile=false (snapshotted policy) must downgrade to BestEffort
	// even when every detail is fetched — Retrieve reads the plan, not live config.
	f := stdListDoer(t)
	c := newConn(t, f)
	p := retrievePlan(t, c, contract.NormalizedQuery{SourceID: "gnomad", Operation: "search"})
	var st planSteps
	_ = json.Unmarshal(p.Steps, &st)
	st.Reconcile = false
	st.Dataset = "gnomad_r4"
	steps, _ := json.Marshal(st)
	p.Steps = steps

	_, comp, err := c.Retrieve(p, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a plan with reconcile=false must downgrade to BestEffort, got %s", comp.State)
	}
}

// --- Normalize: deterministic, UseNumber-integer, slice-stable, NaN, dup ---

func TestNormalize_Deterministic_UseNumber(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromInner(t, map[string]string{"ABCD3": "str_detail_ABCD3.json"})

	nr1 := mustNormalize(t, c, rs)
	nr2 := mustNormalize(t, c, rs)
	h1, err := canon.Hash(nr1)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	h2, _ := canon.Hash(nr2)
	if h1 != h2 {
		t.Fatalf("Normalize not deterministic: %q vs %q", h1, h2)
	}

	// reference_start (94418421) must canonicalize as the integer, not a float.
	canonBytes, err := canon.Marshal(nr1)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(canonBytes)
	if !strings.Contains(s, "\"reference_start\":94418421") {
		t.Fatalf("reference_start must serialize as integer (UseNumber path); canon = %s", s)
	}
	if strings.Contains(s, "94418421.0") || strings.Contains(s, "9.4418421e") {
		t.Fatalf("a coordinate leaked a float encoding; canon = %s", s)
	}
}

func TestNormalize_SliceOrderStable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	canonical := rawSetFromInner(t, map[string]string{"ABCD3": "str_detail_multiregion.json"})
	scrambled := rawSetFromInner(t, map[string]string{"ABCD3": "str_detail_multiregion_scrambled.json"})

	hc, err := canon.Hash(mustNormalize(t, c, canonical))
	if err != nil {
		t.Fatalf("hash canonical: %v", err)
	}
	hs, err := canon.Hash(mustNormalize(t, c, scrambled))
	if err != nil {
		t.Fatalf("hash scrambled: %v", err)
	}
	if hc != hs {
		t.Fatalf("source reference_regions order leaked into the hash: canonical=%q scrambled=%q", hc, hs)
	}
}

func TestNormalize_PoisonCoordinateRejectedLoudly(t *testing.T) {
	// A poisoned coordinate token ("1e400") must be LOUDLY refused, never silently
	// masked into a wrong-but-stable digest. Coordinates are kept as json.Number;
	// canon's appendJSONNumber tries integer, then uint, then ParseFloat — "1e400"
	// overflows ParseFloat (range error) and canon rejects it via ErrUnsupportedType
	// (the genuine integer-field path). A truly-finite float would instead surface
	// ErrNonFiniteFloat; both are loud refusals, which is the invariant under test.
	c := newConn(t, newFakeDoer())
	poisoned := rawSetFromInner(t, map[string]string{"ABCD3": "str_detail_nonfinite.json"})
	nr := mustNormalize(t, c, poisoned)
	_, err := canon.Hash(nr)
	if err == nil {
		t.Fatal("a poisoned 1e400 coordinate must be refused, not silently hashed")
	}
	if !errors.Is(err, canon.ErrUnsupportedType) && !errors.Is(err, canon.ErrNonFiniteFloat) {
		t.Fatalf("expected a loud canon refusal (ErrUnsupportedType/ErrNonFiniteFloat), got %v", err)
	}
}

func TestNormalize_DuplicateIDRejected(t *testing.T) {
	c := newConn(t, newFakeDoer())
	body := innerObject(t, "str_detail_ABCD3.json")
	rs := contract.RecordSet{
		SourceID: "gnomad",
		Records: []contract.RawRecord{
			{SourceAccession: "ABCD3", Raw: body},
			{SourceAccession: "ABCD3", Raw: body}, // duplicate (logical_id, accession)
		},
	}
	nr := mustNormalize(t, c, rs)
	if _, err := canon.Hash(nr); !errors.Is(err, canon.ErrDuplicateRecord) {
		t.Fatalf("expected canon.ErrDuplicateRecord, got %v", err)
	}
}

func TestNormalize_LogicalIDAndUnits(t *testing.T) {
	c := newConn(t, newFakeDoer())
	rs := rawSetFromInner(t, map[string]string{"ABCD3": "str_detail_ABCD3.json"})
	nr := mustNormalize(t, c, rs)
	if len(nr.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(nr.Records))
	}
	r := nr.Records[0]
	if r.LogicalID != "gnomad:ABCD3" {
		t.Fatalf("LogicalID = %q, want gnomad:ABCD3", r.LogicalID)
	}
	if r.Units["reference_start"] != "bp" || r.Units["reference_stop"] != "bp" {
		t.Fatalf("coordinate units missing: %+v", r.Units)
	}
	if len(r.SourceNative) == 0 {
		t.Fatal("SourceNative must carry the verbatim raw body")
	}
	if nr.SchemaVersion != "variants/1.0.0" {
		t.Fatalf("SchemaVersion = %q", nr.SchemaVersion)
	}
	if r.Fields["gene_ensembl_id"] != "ENSG00000117528" {
		t.Fatalf("gene_ensembl_id cross-ref missing: %+v", r.Fields)
	}
}

// --- FilterSemantics: hash stable, ordered, unverified ---------------------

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
	// The hash MUST be canon.HashBytes over the json.Marshal of the ordered rule
	// slice — recompute it independently here.
	b, _ := json.Marshal(defaultRules())
	want := canon.HashBytes(b)
	if s1.Hash != want {
		t.Fatalf("semantics hash not over the ordered rule slice: got %q want %q", s1.Hash, want)
	}
	// A change to any rule must change the hash (drift detection).
	mutated := defaultRules()
	mutated[0].Op = "neq"
	mb, _ := json.Marshal(mutated)
	if canon.HashBytes(mb) == s1.Hash {
		t.Fatal("mutating a rule must change the semantics hash")
	}
}

// --- helpers ---------------------------------------------------------------

// innerObject loads a full GraphQL response fixture and extracts the inner
// data.short_tandem_repeat object bytes — exactly what Retrieve stores in Raw.
func innerObject(t *testing.T, name string) []byte {
	t.Helper()
	var env struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(loadFixture(t, name), &env); err != nil {
		t.Fatalf("decode fixture %q: %v", name, err)
	}
	inner := env.Data["short_tandem_repeat"]
	if len(inner) == 0 {
		t.Fatalf("fixture %q has no data.short_tandem_repeat object", name)
	}
	return inner
}

func rawSetFromInner(t *testing.T, idToFile map[string]string) contract.RecordSet {
	t.Helper()
	recs := make([]contract.RawRecord, 0, len(idToFile))
	for id, file := range idToFile {
		recs = append(recs, contract.RawRecord{SourceAccession: id, Raw: innerObject(t, file)})
	}
	return contract.RecordSet{SourceID: "gnomad", Records: recs}
}

func mustNormalize(t *testing.T, c *Connector, rs contract.RecordSet) contract.NormalizedRecords {
	t.Helper()
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	return nr
}
