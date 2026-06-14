package rhea

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// --- test spec + fake transport ---------------------------------------------

const testBase = "https://www.rhea-db.org"

func testSpec(reconcile bool, pageSize int) connectors.Spec {
	return connectors.Spec{
		ID:        sourceID,
		Domain:    "reactions",
		Maturity:  "L2",
		Endpoints: map[string]string{"rest": testBase},
		Auth:      "none",
		Pagination: connectors.PaginationSpec{
			Style:          "offset",
			ReconcileCount: reconcile,
			PageSize:       pageSize,
		},
	}
}

// fakeResp is one canned HTTP response.
type fakeResp struct {
	status int
	body   string
	header http.Header
}

// fakeDoer maps a request URL to a QUEUE of responses, so repeated probes to the SAME
// URL (the drain's confirming probes) can return different bodies — that is how the
// mid-walk mutation tests inject an A->B (or A->B->A) change. When a URL's queue is
// exhausted the LAST response repeats (the steady state). It records every URL it saw.
type fakeDoer struct {
	queues  map[string][]fakeResp
	calls   []string
	fallErr error // if set, Do returns this transport error
}

func newFakeDoer() *fakeDoer { return &fakeDoer{queues: map[string][]fakeResp{}} }

// set installs a single steady-state response for a URL.
func (f *fakeDoer) set(u string, status int, body string) *fakeDoer {
	f.queues[u] = []fakeResp{{status: status, body: body}}
	return f
}

// queue installs a SEQUENCE of responses for a URL (probe 0 gets [0], probe 1 gets [1],
// ...; the last repeats once exhausted).
func (f *fakeDoer) queue(u string, rs ...fakeResp) *fakeDoer {
	f.queues[u] = rs
	return f
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	if f.fallErr != nil {
		return nil, f.fallErr
	}
	u := req.URL.String()
	f.calls = append(f.calls, u)
	q, ok := f.queues[u]
	if !ok || len(q) == 0 {
		// An unstubbed URL is a test bug; surface it loudly as a 599 so the connector errors.
		return &http.Response{
			StatusCode: 599,
			Body:       io.NopCloser(strings.NewReader(`{"error":"unstubbed url: ` + u + `"}`)),
			Header:     http.Header{},
		}, nil
	}
	var r fakeResp
	if len(q) == 1 {
		r = q[0]
	} else {
		r = q[0]
		f.queues[u] = q[1:] // advance; the final element repeats because len==1 next time
	}
	h := r.header
	if h == nil {
		h = http.Header{}
	}
	return &http.Response{
		StatusCode: r.status,
		Body:       io.NopCloser(strings.NewReader(r.body)),
		Header:     h,
	}, nil
}

// searchURL builds the exact URL the connector requests for a search/by-id query.
// url.Values.Encode sorts keys, so this mirrors c.searchPage's construction.
func searchURL(query string, limit int64) string {
	q := url.Values{}
	q.Set("query", query)
	q.Set("columns", idColumns)
	q.Set("format", "json")
	q.Set("limit", strconv.FormatInt(limit, 10))
	return testBase + rheaPath + "?" + q.Encode()
}

func loadFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return string(b)
}

// testGov is the zero-value Governor (grants immediately, no-op report).
func testGov() *contract.Governor { return contract.NewGovernor("t", nil) }

// planAndRetrieve runs Plan then Retrieve for a query, returning the records and verdict.
func planAndRetrieve(t *testing.T, c *Connector, q contract.NormalizedQuery) (contract.RecordSet, contract.Completeness, error) {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	return c.Retrieve(p, testGov())
}

func idsOf(rs contract.RecordSet) []string {
	out := make([]string, 0, len(rs.Records))
	for _, r := range rs.Records {
		out = append(out, r.SourceAccession)
	}
	return out
}

// --- Complete reconcile -----------------------------------------------------

func TestSearch_CompleteReconcile(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	body := loadFixture(t, "search_caffeine_drained.json")
	f.set(searchURL("caffeine", limit), http.StatusOK, body)

	c, err := New(testSpec(true, int(limit)), f)
	if err != nil {
		t.Fatal(err)
	}
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("want Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 || comp.AuthoritativeCount != 2 {
		t.Fatalf("want 2/2, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if got := idsOf(rs); !equalStrings(got, []string{"10280", "47148"}) {
		t.Fatalf("ids: got %v", got)
	}
}

// --- Not-drained (count == limit) => UNKNOWN total, BestEffort, never Complete ---

func TestSearch_NotDrained_Unknown(t *testing.T) {
	limit := int64(3) // fixture has count 3 == limit -> not drained
	f := newFakeDoer()
	f.set(searchURL("transport", limit), http.StatusOK, loadFixture(t, "search_notdrained.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "transport"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("want BestEffort (UNKNOWN total), got %s", comp.State)
	}
	if comp.AuthoritativeCount != 0 {
		t.Fatalf("UNKNOWN total must not be reported as authoritative; got %d", comp.AuthoritativeCount)
	}
	if !strings.Contains(comp.Reason, "not drained") && !strings.Contains(comp.Reason, "UNKNOWN") {
		t.Fatalf("reason should explain the unknown total: %q", comp.Reason)
	}
}

// --- Known-zero result => Complete(0,0), not a false BestEffort or panic ---

func TestSearch_KnownZero_Complete(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("nonexistentterm", limit), http.StatusOK, loadFixture(t, "search_empty.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "nonexistentterm"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 0 {
		t.Fatalf("want Complete(0,0), got %s count=%d", comp.State, comp.ReconciledCount)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("want 0 records, got %d", len(rs.Records))
	}
}

// --- Absent count => UNKNOWN, never Complete(0,0) ---

func TestSearch_AbsentCount_Unknown(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("x", limit), http.StatusOK, loadFixture(t, "search_absent_count.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "x"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("absent count must be UNKNOWN -> BestEffort, got %s", comp.State)
	}
	if comp.State == contract.CompleteState && comp.ReconciledCount == 0 {
		t.Fatalf("must never falsely Complete(0,0) on absent count")
	}
}

// --- Mid-walk mutation: A->B and A->B->A across confirming probes -> downgrade ---

func TestSearch_TotalMutation_AB(t *testing.T) {
	limit := int64(5000)
	u := searchURL("caffeine", limit)
	// probe 0: count 2; probe 1: count 3 (a row appeared between probes). Both "drain"
	// (count < limit) but the count diverged -> totalMutated -> downgrade.
	probe0 := loadFixture(t, "search_caffeine_drained.json")
	probe1 := mutatedCount(t, probe0, 3, withExtraRow("62540"))
	f := newFakeDoer().queue(u,
		fakeResp{status: http.StatusOK, body: probe0},
		fakeResp{status: http.StatusOK, body: probe1},
	)
	c, _ := New(testSpec(true, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("A->B mutation must downgrade, got %s", comp.State)
	}
	if !strings.Contains(comp.Reason, "mutat") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should cite mutation/instability: %q", comp.Reason)
	}
}

func TestSearch_TotalMutation_ABA(t *testing.T) {
	limit := int64(5000)
	u := searchURL("caffeine", limit)
	probeA := loadFixture(t, "search_caffeine_drained.json")    // count 2
	probeB := mutatedCount(t, probeA, 3, withExtraRow("62540")) // count 3
	// A->B->A: probe2 reverts to the original count 2. A connector comparing only the
	// first and last probe would miss this; the per-probe latch catches it.
	f := newFakeDoer().queue(u,
		fakeResp{status: http.StatusOK, body: probeA},
		fakeResp{status: http.StatusOK, body: probeB},
		fakeResp{status: http.StatusOK, body: probeA},
	)
	c, _ := New(testSpec(true, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("A->B->A mutation must downgrade, got %s", comp.State)
	}
}

// --- Trailing-empty-page total mutation: a probe drains to a KNOWN different count ---
//
// A later confirming probe reports a DIFFERENT drained count with NO new id (the count
// reported on a terminal/short page diverged). This is the trailing-empty-page case: the
// total that mutates is observed on the terminal page, and the latch must downgrade.

func TestSearch_TrailingPageTotalMutation(t *testing.T) {
	limit := int64(5000)
	u := searchURL("caffeine", limit)
	probe0 := loadFixture(t, "search_caffeine_drained.json") // count 2, 2 rows
	// probe1: same 2 rows but count reported as 5 (a divergent KNOWN total on the
	// terminal page). Still drains (5 < limit) but count != total -> downgrade.
	probe1 := mutatedCount(t, probe0, 5)
	f := newFakeDoer().queue(u,
		fakeResp{status: http.StatusOK, body: probe0},
		fakeResp{status: http.StatusOK, body: probe1},
	)
	c, _ := New(testSpec(true, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("trailing-page total mutation must downgrade, got %s", comp.State)
	}
}

// --- Re-listed id (within a single response: count 3, 2 distinct) -> downgrade ---

func TestSearch_RelistedID(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("dup", limit), http.StatusOK, loadFixture(t, "search_relisted.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "dup"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("re-listed id must downgrade, got %s", comp.State)
	}
	// the duplicate is stored/counted ONCE
	if len(rs.Records) != 2 {
		t.Fatalf("want 2 distinct records, got %d", len(rs.Records))
	}
	if !strings.Contains(comp.Reason, "re-listed") && !strings.Contains(comp.Reason, "unstable") {
		t.Fatalf("reason should cite re-listing: %q", comp.Reason)
	}
}

// --- Shortfall: count 3 (drained) but only 2 distinct stored -> fetched != total ---
// (Covered by TestSearch_RelistedID: count 3, 2 distinct -> fetched 2 != total 3.)

// --- SEARCH-FILTER VERIFICATION: an extraneous row (wrong status) -> downgrade ---

func TestSearch_FilterExtraneous_Downgrade(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	// status=approved search; the fixture returns one approved + one preliminary row.
	f.set(searchURL("*", limit), http.StatusOK, loadFixture(t, "search_filter_extraneous.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "status", Operator: "eq", Value: "approved"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("an extraneous (filter-violating) row must downgrade, got %s", comp.State)
	}
	// the preliminary row is NOT stored
	if !equalStrings(idsOf(rs), []string{"10280"}) {
		t.Fatalf("extraneous row must be skipped; got %v", idsOf(rs))
	}
	if !strings.Contains(comp.Reason, "matching the planned filters") {
		t.Fatalf("reason should cite the filter mismatch: %q", comp.Reason)
	}
}

// --- Over-rejection guard: every row matches the filter -> still Complete ---

func TestSearch_FilterMatch_Complete(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("*", limit), http.StatusOK, loadFixture(t, "search_filter_match.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "status", Operator: "eq", Value: "approved"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("all-matching rows must still Complete (no over-rejection), got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 2 {
		t.Fatalf("want 2 matching, got %d", comp.ReconciledCount)
	}
	if !equalStrings(idsOf(rs), []string{"10280", "47148"}) {
		t.Fatalf("ids: %v", idsOf(rs))
	}
}

// --- get/resolve: dedup + body-id verification + Complete ---

func TestGet_DedupComplete(t *testing.T) {
	f := newFakeDoer()
	f.set(searchURL("RHEA:10280", defaultDrainLimit), http.StatusOK, loadFixture(t, "byid_10280.json"))
	f.set(searchURL("RHEA:47148", defaultDrainLimit), http.StatusOK, loadFixture(t, "byid_47148.json"))

	c, _ := New(testSpec(true, 0), f)
	// repeat 10280 and pass it both as RHEA:10280 and bare 10280 -> deduped to one fetch.
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get",
		IDs: []string{"RHEA:10280", "10280", "RHEA:47148"},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState || comp.ReconciledCount != 2 {
		t.Fatalf("want Complete(2,2), got %s count=%d (%s)", comp.State, comp.ReconciledCount, comp.Reason)
	}
	if !equalStrings(idsOf(rs), []string{"10280", "47148"}) {
		t.Fatalf("ids: %v", idsOf(rs))
	}
	// the deduped id was fetched exactly once
	n := 0
	for _, u := range f.calls {
		if u == searchURL("RHEA:10280", defaultDrainLimit) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("deduped id should be fetched once, fetched %d times", n)
	}
}

// --- get: a missing id (0-result) -> skipped -> downgrade ---

func TestGet_Missing_Downgrade(t *testing.T) {
	f := newFakeDoer()
	f.set(searchURL("RHEA:10280", defaultDrainLimit), http.StatusOK, loadFixture(t, "byid_10280.json"))
	f.set(searchURL("RHEA:99999999", defaultDrainLimit), http.StatusOK, loadFixture(t, "search_empty.json"))

	c, _ := New(testSpec(true, 0), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get",
		IDs: []string{"10280", "99999999"},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a missing id must downgrade, got %s", comp.State)
	}
	if !equalStrings(idsOf(rs), []string{"10280"}) {
		t.Fatalf("only the present id should be stored; got %v", idsOf(rs))
	}
}

// --- get: a substituted body (id != requested) -> skipped -> downgrade ---

func TestGet_Substituted_Downgrade(t *testing.T) {
	f := newFakeDoer()
	// the request asks for 12345 but the body's own id is 99999 (a merged reaction).
	f.set(searchURL("RHEA:12345", defaultDrainLimit), http.StatusOK, loadFixture(t, "byid_substituted.json"))

	c, _ := New(testSpec(true, 0), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get", IDs: []string{"12345"},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("a substituted body must downgrade, got %s", comp.State)
	}
	if len(rs.Records) != 0 {
		t.Fatalf("a substituted body must not be stored under the requested id; got %v", idsOf(rs))
	}
	if !strings.Contains(comp.Reason, "different id") && !strings.Contains(comp.Reason, "substituted") {
		t.Fatalf("reason should cite substitution: %q", comp.Reason)
	}
}

// --- get: a non-200 (non-400) body is never stored, surfaces as a hard error ---
//
// A 404/5xx is an UNEXPECTED non-200: a hard error (the body is NEVER canonicalized).
// A 400 is NOT covered here — it is a caller-fixable bad query mapped to a 422; see
// TestGet_BadRequest_Unsatisfiable / TestSearch_BadRequest_Unsatisfiable.

func TestGet_Non200_NeverStored(t *testing.T) {
	f := newFakeDoer()
	f.set(searchURL("RHEA:10280", defaultDrainLimit), http.StatusOK, loadFixture(t, "byid_10280.json"))
	f.set(searchURL("RHEA:42", defaultDrainLimit), http.StatusNotFound, `{"error":"bad"}`)

	c, _ := New(testSpec(true, 0), f)
	_, _, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get", IDs: []string{"10280", "42"},
	})
	// A 404 is an unexpected non-200 -> hard error (the body is NEVER canonicalized).
	if err == nil {
		t.Fatalf("a non-200 body should surface as a hard error, got nil")
	}
	// A genuine outage-class status (404) is NOT a caller-fixable 422.
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("a 404 is a hard error, not a 422: %v", err)
	}
}

// --- get: an upstream 400 on a well-formed id => UnsatisfiableQuery (422), not 500 ---
//
// Regression for the 400->422 fix: Rhea rejecting the query with a 400 is a
// caller-fixable bad query. It MUST surface as contract.ErrUnsatisfiableQuery (idl
// maps that to a 422 "fix your query"), NOT a generic hard error that idl maps to a
// 500 "transient — retry". Fails pre-fix (the old default case returned a bare
// "unexpected status 400" error with no ErrUnsatisfiableQuery in its chain).

func TestGet_BadRequest_Unsatisfiable(t *testing.T) {
	f := newFakeDoer()
	f.set(searchURL("RHEA:42", defaultDrainLimit), http.StatusBadRequest, `{"error":"bad query"}`)

	c, _ := New(testSpec(true, 0), f)
	rs, _, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get", IDs: []string{"42"},
	})
	if err == nil {
		t.Fatalf("an upstream 400 must surface an error, got nil")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an upstream 400 must be a 422 (UnsatisfiableQuery), got %v", err)
	}
	// The body is never canonicalized into a record.
	if len(rs.Records) != 0 {
		t.Fatalf("a 400 body must never be stored; got %v", idsOf(rs))
	}
}

// --- search: an upstream 400 => UnsatisfiableQuery (422), not 500 ---

func TestSearch_BadRequest_Unsatisfiable(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("caffeine", limit), http.StatusBadRequest, `{"error":"bad query"}`)

	c, _ := New(testSpec(true, int(limit)), f)
	_, _, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err == nil {
		t.Fatalf("an upstream 400 on a search must surface an error, got nil")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("an upstream 400 on a search must be a 422 (UnsatisfiableQuery), got %v", err)
	}
}

// --- Plan: empty get ids => 422 ---

func TestPlan_EmptyGetIDs_422(t *testing.T) {
	c, _ := New(testSpec(true, 0), newFakeDoer())
	for _, ids := range [][]string{nil, {}, {"", "  "}} {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: ids})
		if err == nil {
			t.Fatalf("empty get ids %v must be rejected at Plan", ids)
		}
		if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("empty get ids must be a 422 (UnsatisfiableQuery), got %v", err)
		}
	}
}

// --- Retrieve: a REPLAYED empty-ids plan => 422 (never falls through to a walk) ---

func TestRetrieve_ReplayedEmptyIDs_422(t *testing.T) {
	c, _ := New(testSpec(true, 0), newFakeDoer())
	// Hand-craft a stored plan with empty IDs and empty Query (a replay that never
	// re-runs Plan). The 3-way dispatch must reject it at Retrieve.
	st := planSteps{Limit: c.limit, Reconcile: true, IDs: []string{}, Query: ""}
	steps, _ := json.Marshal(st)
	p := contract.Plan{SourceID: sourceID, Steps: steps}
	_, _, err := c.Retrieve(p, testGov())
	if err == nil {
		t.Fatalf("a replayed empty-ids/empty-query plan must be rejected at Retrieve")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("replayed empty plan must be a 422, got %v", err)
	}
}

// --- get: a malformed (non-numeric) id => 422 ---

func TestGet_MalformedID_422(t *testing.T) {
	c, _ := New(testSpec(true, 0), newFakeDoer())
	// Plan accepts it (it's non-empty); Retrieve's dedupNonEmpty rejects the non-numeric id.
	p, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"not-a-number"}})
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	_, _, err = c.Retrieve(p, testGov())
	if err == nil {
		t.Fatalf("a malformed id must be rejected")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("malformed id must be a 422, got %v", err)
	}
}

// --- plan-snapshot reconcile honored: a plan with Reconcile=true replays Complete
//     even if the connector's LIVE config has reconcile=false (and vice-versa) ---

func TestRetrieve_PlanSnapshotReconcile(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("caffeine", limit), http.StatusOK, loadFixture(t, "search_caffeine_drained.json"))

	// Live connector has reconcile=FALSE, but the STORED plan was snapshotted with
	// Reconcile=TRUE. The replay must honor the PLAN (Complete), not live config.
	c, _ := New(testSpec(false, int(limit)), f)
	st := planSteps{Limit: limit, Reconcile: true, Query: "caffeine"}
	steps, _ := json.Marshal(st)
	p := contract.Plan{SourceID: sourceID, Steps: steps}
	_, comp, err := c.Retrieve(p, testGov())
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("plan snapshotted reconcile=true must Complete despite live reconcile=false; got %s (%s)", comp.State, comp.Reason)
	}

	// Inverse: live reconcile=TRUE, but a stored plan snapshotted reconcile=FALSE must
	// replay BestEffort (honor the plan).
	c2, _ := New(testSpec(true, int(limit)), f)
	st2 := planSteps{Limit: limit, Reconcile: false, Query: "caffeine"}
	steps2, _ := json.Marshal(st2)
	_, comp2, err := c2.Retrieve(contract.Plan{SourceID: sourceID, Steps: steps2}, testGov())
	if err != nil {
		t.Fatalf("retrieve2: %v", err)
	}
	if comp2.State != contract.BestEffortState {
		t.Fatalf("plan snapshotted reconcile=false must be BestEffort despite live reconcile=true; got %s", comp2.State)
	}
}

// --- key-order determinism: a permuted-key body produces the SAME canonical Raw,
//     hash, and normalized digest as the canonical body ---

func TestDeterminism_KeyOrder(t *testing.T) {
	limit := int64(5000)
	canonBody := loadFixture(t, "search_caffeine_drained.json")
	permBody := loadFixture(t, "search_caffeine_drained_permuted.json")

	f1 := newFakeDoer().set(searchURL("caffeine", limit), http.StatusOK, canonBody)
	f2 := newFakeDoer().set(searchURL("caffeine", limit), http.StatusOK, permBody)
	c1, _ := New(testSpec(true, int(limit)), f1)
	c2, _ := New(testSpec(true, int(limit)), f2)

	q := contract.NormalizedQuery{SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}}}
	rs1, _, err := planAndRetrieve(t, c1, q)
	if err != nil {
		t.Fatal(err)
	}
	rs2, _, err := planAndRetrieve(t, c2, q)
	if err != nil {
		t.Fatal(err)
	}

	// Same emitted order and byte-identical canonical Raw per id.
	if !equalStrings(idsOf(rs1), idsOf(rs2)) {
		t.Fatalf("id order differs: %v vs %v", idsOf(rs1), idsOf(rs2))
	}
	for i := range rs1.Records {
		if !bytes.Equal(rs1.Records[i].Raw, rs2.Records[i].Raw) {
			t.Fatalf("canonical Raw for %s differs under key permutation:\n %s\n %s",
				rs1.Records[i].SourceAccession, rs1.Records[i].Raw, rs2.Records[i].Raw)
		}
	}
	// And the normalized digest is identical.
	n1, err := c1.Normalize(rs1)
	if err != nil {
		t.Fatal(err)
	}
	n2, err := c2.Normalize(rs2)
	if err != nil {
		t.Fatal(err)
	}
	h1, err := canon.Hash(n1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := canon.Hash(n2)
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("normalized digest differs under key permutation: %s vs %s", h1, h2)
	}
	// SourceVersion (content watermark) is also permutation-stable.
	if rs1.SourceVersion != rs2.SourceVersion {
		t.Fatalf("SourceVersion differs under key permutation: %s vs %s", rs1.SourceVersion, rs2.SourceVersion)
	}
}

// --- forced NUMERIC sort over an out-of-order page ("9" < "10280" < "62540") ---

func TestSearch_ForcedNumericSort(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("mix", limit), http.StatusOK, loadFixture(t, "search_outoforder.json"))

	c, _ := New(testSpec(true, int(limit)), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "mix"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("want Complete, got %s (%s)", comp.State, comp.Reason)
	}
	// Numeric (not lexical) ascending order: 9, 10280, 62540 (lexical would put 10280 < 62540 < 9).
	if !equalStrings(idsOf(rs), []string{"9", "10280", "62540"}) {
		t.Fatalf("forced numeric sort failed: got %v", idsOf(rs))
	}
	// Normalize re-imposes the same order independent of input slice order.
	shuffled := contract.RecordSet{SourceID: sourceID, Records: reverse(rs.Records)}
	n, err := c.Normalize(shuffled)
	if err != nil {
		t.Fatal(err)
	}
	gotN := make([]string, 0, len(n.Records))
	for _, r := range n.Records {
		gotN = append(gotN, r.SourceAccession)
	}
	if !equalStrings(gotN, []string{"9", "10280", "62540"}) {
		t.Fatalf("Normalize must re-impose numeric order: got %v", gotN)
	}
}

// --- caller-fixable filter problems are 422, not 500 ---

func TestPlan_BadFilters_422(t *testing.T) {
	c, _ := New(testSpec(true, 0), newFakeDoer())
	cases := []contract.Filter{
		{Field: "unknown_field", Operator: "eq", Value: "x"},
		{Field: "query", Operator: "lte", Value: "x"},       // wrong operator
		{Field: "query", Operator: "eq", Value: ""},         // blank value
		{Field: "balanced", Operator: "eq", Value: "maybe"}, // non-boolean
	}
	for _, f := range cases {
		_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search", Filters: []contract.Filter{f}})
		if err == nil {
			t.Fatalf("filter %+v should be rejected", f)
		}
		if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("filter %+v must be a 422, got %v", f, err)
		}
	}
}

// --- reconcile disabled => BestEffort even on a drained set ---

func TestSearch_ReconcileDisabled_BestEffort(t *testing.T) {
	limit := int64(5000)
	f := newFakeDoer()
	f.set(searchURL("caffeine", limit), http.StatusOK, loadFixture(t, "search_caffeine_drained.json"))

	c, _ := New(testSpec(false, int(limit)), f)
	_, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "search",
		Filters: []contract.Filter{{Field: "query", Operator: "eq", Value: "caffeine"}},
	})
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("reconcile disabled must be BestEffort, got %s", comp.State)
	}
}

// --- 429 throttle then success => the request succeeds (throttle is not an outage) ---

func TestGet_ThrottleThenSuccess(t *testing.T) {
	f := newFakeDoer().queue(searchURL("RHEA:10280", defaultDrainLimit),
		fakeResp{status: http.StatusTooManyRequests, body: ``, header: http.Header{"Retry-After": []string{"0"}}},
		fakeResp{status: http.StatusOK, body: loadFixture(t, "byid_10280.json")},
	)
	c, _ := New(testSpec(true, 0), f)
	rs, comp, err := planAndRetrieve(t, c, contract.NormalizedQuery{
		SourceID: sourceID, Operation: "get", IDs: []string{"10280"},
	})
	if err != nil {
		t.Fatalf("retrieve after throttle: %v", err)
	}
	if comp.State != contract.CompleteState || !equalStrings(idsOf(rs), []string{"10280"}) {
		t.Fatalf("throttle-then-success should Complete(1,1); got %s ids=%v", comp.State, idsOf(rs))
	}
}

// --- FilterSemantics hash is stable and over an ORDERED slice ---

func TestFilterSemantics_StableHash(t *testing.T) {
	c1, _ := New(testSpec(true, 0), newFakeDoer())
	c2, _ := New(testSpec(true, 0), newFakeDoer())
	s1, s2 := c1.FilterSemantics(), c2.FilterSemantics()
	if s1.Hash != s2.Hash {
		t.Fatalf("semantics hash must be stable: %s vs %s", s1.Hash, s2.Hash)
	}
	if s1.Hash == "" || !strings.HasPrefix(s1.Hash, "sha256:") {
		t.Fatalf("semantics hash should be sha256-prefixed: %q", s1.Hash)
	}
	// independently recompute over the ordered rule slice
	b, _ := json.Marshal(defaultRules())
	if want := canon.HashBytes(b); want != s1.Hash {
		t.Fatalf("semantics hash not taken over the ordered rule slice: got %s want %s", s1.Hash, want)
	}
}

// --- New rejects a nil doer and a spec without a rest endpoint ---

func TestNew_Guards(t *testing.T) {
	if _, err := New(testSpec(true, 0), nil); err == nil {
		t.Fatalf("New must reject a nil doer")
	}
	bad := testSpec(true, 0)
	bad.Endpoints = map[string]string{}
	if _, err := New(bad, newFakeDoer()); err == nil {
		t.Fatalf("New must reject a spec without a rest endpoint")
	}
}

// --- helpers ----------------------------------------------------------------

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func reverse(in []contract.RawRecord) []contract.RawRecord {
	out := make([]contract.RawRecord, len(in))
	for i := range in {
		out[len(in)-1-i] = in[i]
	}
	return out
}

// mutatedCount re-serializes a search-envelope fixture with a different "count" and,
// optionally, extra rows appended (via opts). It lets the mutation tests derive a
// divergent probe response from a base fixture without a separate file.
func mutatedCount(t *testing.T, body string, newCount int64, opts ...func(*searchEnvelope)) string {
	t.Helper()
	var env searchEnvelope
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		t.Fatalf("mutatedCount unmarshal: %v", err)
	}
	env.Count = newCount
	for _, o := range opts {
		o(&env)
	}
	out, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("mutatedCount marshal: %v", err)
	}
	return string(out)
}

type searchEnvelope struct {
	Count   int64             `json:"count"`
	Results []json.RawMessage `json:"results"`
}

// withExtraRow appends a minimal valid result row with the given numeric id.
func withExtraRow(id string) func(*searchEnvelope) {
	return func(e *searchEnvelope) {
		row := map[string]any{
			"id": id, "equation": "extra = extra", "htmlequation": "<a>x</a>",
			"status": "approved", "comment": "", "balanced": true, "transport": false,
		}
		b, _ := json.Marshal(row)
		e.Results = append(e.Results, json.RawMessage(b))
	}
}
