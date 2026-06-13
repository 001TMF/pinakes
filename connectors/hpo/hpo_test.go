package hpo

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// hpoSpec returns the connectors.Spec equivalent to surface/provider/specs/hpo.yaml.
// It is asserted to pass Spec.Validate in TestSpec_Validates, so the declarative
// YAML shape is exercised in CI without adding a YAML dependency to the test.
func hpoSpec() connectors.Spec {
	return connectors.Spec{
		ID:            "hpo",
		Domain:        "phenotypes",
		Maturity:      "L2",
		Endpoints:     map[string]string{"rest": "https://ontology.jax.org"},
		Auth:          "none",
		UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 10, On429: "backoff"},
		Identifiers:   []string{"hpo"},
		License: connectors.LicenseSpec{
			SPDX:         "LicenseRef-HPO",
			Redistribute: false,
			Snapshot:     false,
			Copyleft:     false,
			Attribution:  "Human Phenotype Ontology (HPO), used under the HPO License (https://hpo.jax.org/app/license).",
		},
		Pagination: connectors.PaginationSpec{Style: "none", ReconcileCount: true},
		Outputs:    []string{"json"},
		Manifest:   connectors.ManifestSpec{SourceVersionField: "id", Hash: "sha256"},
		Plugin:     "connectors/hpo/hpo.go",
	}
}

func newConn(t *testing.T, doer httpDoer) *Connector {
	t.Helper()
	c, err := New(hpoSpec(), doer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// recordingGovernor wraps a reporting Governor and records the outcomes the
// connector reports, so tests can prove the Governor saw OutcomeThrottled for 429.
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

// --- spec ------------------------------------------------------------------

func TestSpec_Validates(t *testing.T) {
	s := hpoSpec()
	if err := s.Validate(); err != nil {
		t.Fatalf("hpo spec must pass Validate: %v", err)
	}
	// Conservative posture: redistribute:false => IndexProxy (we do not host-and-
	// serve the raw ontology as our own snapshot).
	if got := s.Posture(); got != contract.IndexProxy {
		t.Fatalf("expected IndexProxy posture, got %s", got)
	}
}

func TestNew_RequiresDoerAndEndpoint(t *testing.T) {
	if _, err := New(hpoSpec(), nil); err == nil {
		t.Fatal("New must reject a nil doer")
	}
	bad := hpoSpec()
	bad.Endpoints = map[string]string{}
	if _, err := New(bad, newFakeDoer()); err == nil {
		t.Fatal("New must reject a spec with no rest endpoint")
	}
}

// --- Plan does not retrieve -------------------------------------------------

func TestPlan_DoesNotRetrieve(t *testing.T) {
	f := newFakeDoer()
	c := newConn(t, f)
	if _, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "search"}); err != nil {
		t.Fatalf("Plan search: %v", err)
	}
	if _, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"HP:0000118"}}); err != nil {
		t.Fatalf("Plan get: %v", err)
	}
	if f.callCount() != 0 {
		t.Fatalf("Plan must not call upstream; saw %d calls", f.callCount())
	}
}

// --- Complete reconcile (search / list) -------------------------------------

func TestRetrieve_Search_CompleteReconcile(t *testing.T) {
	f := newFakeDoer()
	// Both the start listing and the end re-list serve the same 3-term array.
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	c := newConn(t, f)

	plan := mustPlan(t, c, contract.NormalizedQuery{SourceID: sourceID, Operation: "search"})
	rs, comp, err := c.Retrieve(plan, noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.ReconciledCount != 3 || comp.AuthoritativeCount != 3 {
		t.Fatalf("expected 3/3, got %d/%d", comp.ReconciledCount, comp.AuthoritativeCount)
	}
	if len(rs.Records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(rs.Records))
	}
	// Emitted records are sorted by id.
	assertSortedByID(t, rs)
	if rs.Records[0].SourceAccession != "HP:0000118" {
		t.Fatalf("expected first record HP:0000118, got %q", rs.Records[0].SourceAccession)
	}
	// SourceVersion is the lexicographic-max id.
	if rs.SourceVersion != "HP:0001250" {
		t.Fatalf("expected SourceVersion HP:0001250, got %q", rs.SourceVersion)
	}
	// The list endpoint was hit exactly twice (start + end re-list); no per-id GET.
	if got := f.callCount(); got != 2 {
		t.Fatalf("expected exactly 2 upstream calls, got %d (%v)", got, f.requestURLs())
	}
}

// --- BestEffort: shortfall (end re-list shrank) -----------------------------

func TestRetrieve_Search_ShortfallDowngrades(t *testing.T) {
	f := newFakeDoer()
	// Start listing has 3 terms; the end re-list has only 2 (a term vanished
	// mid-walk). Counts differ -> BestEffort.
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list_short.json"))
	c := newConn(t, f)

	_, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("expected BestEffort, got %s", comp.State)
	}
	if comp.Reason == "" {
		t.Fatal("BestEffort must carry a reason")
	}
}

// --- BestEffort: A->B->A membership swap (stable count, swapped id) ----------

func TestRetrieve_Search_ABA_MutationDowngrades(t *testing.T) {
	f := newFakeDoer()
	// Start and end re-list both have 3 terms, but one id (HP:0001250) is swapped
	// for HP:0002086 in the end re-list: same count, different membership.
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list_aba.json"))
	c := newConn(t, f)

	_, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("expected BestEffort on A->B->A swap, got %s (%s)", comp.State, comp.Reason)
	}
	if !contains(comp.Reason, "A->B->A") && !contains(comp.Reason, "id set changed") {
		t.Fatalf("reason should mention the membership swap, got %q", comp.Reason)
	}
}

// --- BestEffort: re-listed duplicate id within one response -----------------

func TestRetrieve_Search_RelistedDuplicateDowngrades(t *testing.T) {
	f := newFakeDoer()
	// terms_list_dup.json has HP:0000118 twice (3 listed, 2 unique). The end re-list
	// returns the same body, so the id SET is stable, but the dup blocks Complete.
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list_dup.json"))
	c := newConn(t, f)

	rs, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("expected BestEffort on re-listed id, got %s (%s)", comp.State, comp.Reason)
	}
	// The emitted set is de-duped: 2 unique records (first occurrence wins).
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 de-duped records, got %d", len(rs.Records))
	}
	assertNoDuplicateIDs(t, rs)
}

// --- BestEffort: reconcile disabled -----------------------------------------

func TestRetrieve_Search_ReconcileDisabled(t *testing.T) {
	s := hpoSpec()
	s.Pagination.ReconcileCount = false
	f := newFakeDoer()
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	c, err := New(s, f)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("reconcile disabled must downgrade to BestEffort, got %s", comp.State)
	}
}

// --- out-of-order list is forced into id order ------------------------------

func TestRetrieve_Search_ForcedSort(t *testing.T) {
	f := newFakeDoer()
	// Source returns the terms out of id order; the connector must impose a sort.
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list_unsorted.json"))
	c := newConn(t, f)

	rs, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	assertSortedByID(t, rs)
	want := []string{"HP:0000118", "HP:0000925", "HP:0001250"}
	for i, id := range want {
		if rs.Records[i].SourceAccession != id {
			t.Fatalf("record %d: want %q, got %q", i, id, rs.Records[i].SourceAccession)
		}
	}
}

// --- get / resolve: happy path + dedup --------------------------------------

func TestRetrieve_Get_CompleteAndDedup(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", termURL("HP:0000118"), 200, loadFixture(t, "term_HP_0000118.json"))
	f.set("GET", termURL("HP:0001250"), 200, loadFixture(t, "term_HP_0001250.json"))
	c := newConn(t, f)

	// Duplicate id in the request must be de-duped to a single authoritative entry.
	q := contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"HP:0001250", "HP:0000118", "HP:0001250"}}
	rs, comp, err := c.Retrieve(mustPlan(t, c, q), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete, got %s (%s)", comp.State, comp.Reason)
	}
	if comp.AuthoritativeCount != 2 {
		t.Fatalf("dedup should make authoritative=2, got %d", comp.AuthoritativeCount)
	}
	if len(rs.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(rs.Records))
	}
	assertSortedByID(t, rs)
	assertNoDuplicateIDs(t, rs)
}

// --- get: a missing id (404) downgrades -------------------------------------

func TestRetrieve_Get_MissingIDDowngrades(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", termURL("HP:0000118"), 200, loadFixture(t, "term_HP_0000118.json"))
	f.set("GET", termURL("HP:0001250"), 404, nil)
	c := newConn(t, f)

	q := contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"HP:0000118", "HP:0001250"}}
	rs, comp, err := c.Retrieve(mustPlan(t, c, q), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if comp.State != contract.BestEffortState {
		t.Fatalf("expected BestEffort on a 404 id, got %s", comp.State)
	}
	if len(rs.Records) != 1 || rs.Records[0].SourceAccession != "HP:0000118" {
		t.Fatalf("expected only HP:0000118 fetched, got %+v", rs.Records)
	}
}

// --- caller-fixable id errors -> 422 ----------------------------------------

func TestPlan_BlankID_Is422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{"   "}}
	_, err := c.Plan(q)
	if err == nil {
		t.Fatal("blank id must error")
	}
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("blank id must map to UnsatisfiableQuery (422), got %v", err)
	}
}

func TestPlan_MalformedID_Is422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	for _, bad := range []string{"0000118", "HP:118", "HP:00001188", "MP:0000118", "HP:ABCDEFG"} {
		q := contract.NormalizedQuery{SourceID: sourceID, Operation: "get", IDs: []string{bad}}
		_, err := c.Plan(q)
		if err == nil {
			t.Fatalf("malformed id %q must error", bad)
		}
		if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
			t.Fatalf("malformed id %q must map to UnsatisfiableQuery (422), got %v", bad, err)
		}
	}
}

func TestPlan_EmptyGet_Is422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	_, err := c.Plan(contract.NormalizedQuery{SourceID: sourceID, Operation: "get"})
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("get with no ids must be 422, got %v", err)
	}
}

func TestPlan_SearchWithFilters_Is422(t *testing.T) {
	c := newConn(t, newFakeDoer())
	q := contract.NormalizedQuery{
		SourceID:  sourceID,
		Operation: "search",
		Filters:   []contract.Filter{{Field: "name", Operator: "eq", Value: "Seizure"}},
	}
	_, err := c.Plan(q)
	if !errors.Is(err, contract.ErrUnsatisfiableQuery) {
		t.Fatalf("HPO supports no search filters; must be 422, got %v", err)
	}
}

// --- throttle (429) -> OutcomeThrottled + recovery --------------------------

func TestRetrieve_ThrottleThenSucceeds(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	f.throttleThen("GET", listURL())
	rg := &recordingGovernor{}
	c := newConn(t, f)

	_, comp, err := c.Retrieve(mustPlan(t, c, searchQ()), rg.governor())
	if err != nil {
		t.Fatalf("Retrieve after 429: %v", err)
	}
	if comp.State != contract.CompleteState {
		t.Fatalf("expected Complete after a transient 429, got %s (%s)", comp.State, comp.Reason)
	}
	if !rg.saw(contract.OutcomeThrottled) {
		t.Fatal("Governor must observe OutcomeThrottled for the 429")
	}
}

// --- governor acquire error propagates --------------------------------------

func TestRetrieve_GovernorAcquireErrorPropagates(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	rg := &recordingGovernor{failAfter: 1}
	c := newConn(t, f)
	if _, _, err := c.Retrieve(mustPlan(t, c, searchQ()), rg.governor()); err == nil {
		t.Fatal("a governor acquire failure must propagate from Retrieve")
	}
}

// --- key-order determinism: canonical Raw is permutation-invariant ----------

func TestCanonicalize_KeyOrderInvariant(t *testing.T) {
	rawA, err := canonicalizeJSON(loadFixture(t, "term_order_a.json"))
	if err != nil {
		t.Fatalf("canonicalize A: %v", err)
	}
	rawB, err := canonicalizeJSON(loadFixture(t, "term_order_b.json"))
	if err != nil {
		t.Fatalf("canonicalize B: %v", err)
	}
	if !bytes.Equal(rawA, rawB) {
		t.Fatalf("key-order permutations did not canonicalize identically:\n A=%s\n B=%s", rawA, rawB)
	}
}

// --- key-order determinism: identical logical hash across the whole pipeline -

func TestNormalize_HashIsKeyOrderInvariant(t *testing.T) {
	c := newConn(t, newFakeDoer())
	hashFor := func(fixture string) string {
		canonical, err := canonicalizeJSON(loadFixture(t, fixture))
		if err != nil {
			t.Fatalf("canonicalize %s: %v", fixture, err)
		}
		acc, err := extractID(canonical)
		if err != nil {
			t.Fatalf("extractID %s: %v", fixture, err)
		}
		rs := contract.RecordSet{
			SourceID:      sourceID,
			SourceVersion: acc,
			Records:       []contract.RawRecord{{SourceAccession: acc, Raw: canonical}},
		}
		nr, err := c.Normalize(rs)
		if err != nil {
			t.Fatalf("Normalize %s: %v", fixture, err)
		}
		return canon.HashBytes(nr.Records[0].SourceNative)
	}
	if hashFor("term_order_a.json") != hashFor("term_order_b.json") {
		t.Fatal("normalized SourceNative hash must be identical for key-order permutations")
	}
}

// --- HASH PURITY: a record's hash must not depend on set membership ----------
//
// This is the non-vacuous purity test the contract demands (engine/contract/doc.go
// invariant 1): the per-record logical hash depends ONLY on the normalized Raw bytes,
// NOT on the set-level SourceVersion. We hash the SAME canonical Raw for HP:0000118
// inside two different-membership RecordSets:
//
//   - a single-record set {HP:0000118}: max-id watermark = HP:0000118
//   - a two-record set {HP:0000118, HP:0001250}: max-id watermark = HP:0001250
//
// canon folds a non-empty ontology_version into the per-record digest, so before the
// fix (OntologyVersion = rs.SourceVersion) these two hashes DIFFERED — the identical
// term hashed differently across a get-subset vs a full-search walk, defeating
// cross-query reproducibility. With OntologyVersion left empty they MUST be equal.
func TestNormalize_HashIsSetMembershipInvariant(t *testing.T) {
	c := newConn(t, newFakeDoer())

	mkRaw := func(fixture string) contract.RawRecord {
		canonical, err := canonicalizeJSON(loadFixture(t, fixture))
		if err != nil {
			t.Fatalf("canonicalize %s: %v", fixture, err)
		}
		acc, err := extractID(canonical)
		if err != nil {
			t.Fatalf("extractID %s: %v", fixture, err)
		}
		return contract.RawRecord{SourceAccession: acc, Raw: canonical}
	}

	target := mkRaw("term_HP_0000118.json")
	other := mkRaw("term_HP_0001250.json") // lexicographically GREATER id -> shifts the watermark

	// hashOf normalizes the set, isolates the HP:0000118 record, and returns the
	// per-record canonical hash. Each record's canonical bytes are appended
	// independently of its siblings, so the single-record canon.Hash of the isolated
	// record is exactly that record's contribution to the logical-record hash — which
	// MUST be identical regardless of what else shares the set.
	hashOf := func(records []contract.RawRecord) string {
		rs := contract.RecordSet{
			SourceID:      sourceID,
			SourceVersion: deterministicSourceVersion(records),
			Records:       records,
		}
		nr, err := c.Normalize(rs)
		if err != nil {
			t.Fatalf("Normalize: %v", err)
		}
		for _, r := range nr.Records {
			if r.SourceAccession == "HP:0000118" {
				h, err := canon.Hash(contract.NormalizedRecords{
					SourceID:      nr.SourceID,
					SchemaVersion: nr.SchemaVersion,
					Records:       []contract.NormalizedRecord{r},
				})
				if err != nil {
					t.Fatalf("canon.Hash: %v", err)
				}
				return h
			}
		}
		t.Fatal("HP:0000118 not found in normalized set")
		return ""
	}

	single := hashOf([]contract.RawRecord{target})
	withOther := hashOf([]contract.RawRecord{target, other})

	// Sanity: the two sets really do produce different watermarks, so this test would
	// have caught the original membership-fragile stamping.
	if deterministicSourceVersion([]contract.RawRecord{target}) == deterministicSourceVersion([]contract.RawRecord{target, other}) {
		t.Fatal("test setup invalid: the two sets must yield different SourceVersion watermarks")
	}
	if single != withOther {
		t.Fatalf("HASH PURITY violated: HP:0000118 hashes differently by set membership (%s vs %s)", single, withOther)
	}
}

// --- Normalize projects stable fields and sorts -----------------------------

func TestNormalize_ProjectsAndSorts(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list_unsorted.json"))
	c := newConn(t, f)
	rs, _, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	nr, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if nr.SchemaVersion != schemaVersion {
		t.Fatalf("schema version: want %q got %q", schemaVersion, nr.SchemaVersion)
	}
	// Records sorted by id.
	for i := 1; i < len(nr.Records); i++ {
		if nr.Records[i-1].SourceAccession > nr.Records[i].SourceAccession {
			t.Fatalf("normalized records not sorted by id at %d", i)
		}
	}
	first := nr.Records[0]
	if first.LogicalID != "hpo:HP:0000118" {
		t.Fatalf("logical id: got %q", first.LogicalID)
	}
	if first.Fields["hpo_id"] != "HP:0000118" {
		t.Fatalf("hpo_id field: got %v", first.Fields["hpo_id"])
	}
	// OntologyVersion is deliberately left empty: canon hashes ontology_version, and
	// the set-level SourceVersion (max-id watermark) is membership-fragile, so stamping
	// it would break HASH PURITY (contract invariant 1). The watermark stays on
	// rs.SourceVersion (unhashed, attested by Verify), not on the per-record field.
	if first.OntologyVersion != "" {
		t.Fatalf("OntologyVersion must be empty to keep the per-record hash pure, got %q", first.OntologyVersion)
	}
}

// --- Normalize is a pure function of Raw (determinism) -----------------------

func TestNormalize_Deterministic(t *testing.T) {
	f := newFakeDoer()
	f.set("GET", listURL(), 200, loadFixture(t, "terms_list.json"))
	c := newConn(t, f)
	rs, _, err := c.Retrieve(mustPlan(t, c, searchQ()), noGov())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	a, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize a: %v", err)
	}
	b, err := c.Normalize(rs)
	if err != nil {
		t.Fatalf("Normalize b: %v", err)
	}
	if len(a.Records) != len(b.Records) {
		t.Fatalf("record count differs: %d vs %d", len(a.Records), len(b.Records))
	}
	for i := range a.Records {
		if canon.HashBytes(a.Records[i].SourceNative) != canon.HashBytes(b.Records[i].SourceNative) {
			t.Fatalf("record %d hash not stable across Normalize calls", i)
		}
	}
}

// --- FilterSemantics hash is stable -----------------------------------------

func TestFilterSemantics_Stable(t *testing.T) {
	c := newConn(t, newFakeDoer())
	a := c.FilterSemantics()
	b := c.FilterSemantics()
	if a.Hash != b.Hash {
		t.Fatal("FilterSemantics hash must be stable")
	}
	if a.Hash == "" || a.Version == "" {
		t.Fatal("FilterSemantics must carry a version and hash")
	}
	if len(a.Fields) != 1 || a.Fields[0].Name != "hpo_id" {
		t.Fatalf("expected the hpo_id field, got %+v", a.Fields)
	}
}

// --- helpers ----------------------------------------------------------------

func searchQ() contract.NormalizedQuery {
	return contract.NormalizedQuery{SourceID: sourceID, Operation: "search"}
}

func mustPlan(t *testing.T, c *Connector, q contract.NormalizedQuery) contract.Plan {
	t.Helper()
	p, err := c.Plan(q)
	if err != nil {
		t.Fatalf("Plan(%s): %v", q.Operation, err)
	}
	return p
}

func assertSortedByID(t *testing.T, rs contract.RecordSet) {
	t.Helper()
	for i := 1; i < len(rs.Records); i++ {
		if rs.Records[i-1].SourceAccession > rs.Records[i].SourceAccession {
			t.Fatalf("records not sorted by id at index %d: %q > %q", i, rs.Records[i-1].SourceAccession, rs.Records[i].SourceAccession)
		}
	}
}

func assertNoDuplicateIDs(t *testing.T, rs contract.RecordSet) {
	t.Helper()
	seen := map[string]bool{}
	for _, r := range rs.Records {
		if seen[r.SourceAccession] {
			t.Fatalf("duplicate id in emitted set: %q", r.SourceAccession)
		}
		seen[r.SourceAccession] = true
	}
}

func contains(s, sub string) bool { return bytes.Contains([]byte(s), []byte(sub)) }
