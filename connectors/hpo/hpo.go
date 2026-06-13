// Package hpo is the Human Phenotype Ontology (HPO) connector: a by-id-list
// connector implementing contract.Connector over the JAX HPO Ontology API
// (ontology.jax.org). It exposes HPO terms (e.g. HP:0000118) by id.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// HPO-specific deltas:
//
//   - Archetype: by-id list (mirrors pdb). The HPO term-listing endpoint
//     GET /api/hp/terms returns the COMPLETE set of terms in ONE shot as a bare
//     JSON array — there is no server pagination, no cursor, and no total field.
//     That single array IS both the authoritative id list AND the authoritative
//     total (total = len(array)). The connector therefore "drains to exhaustion"
//     trivially (one call returns everything) and re-lists once at the END of the
//     walk; the start list and the end list must agree on the id SET and the count,
//     else the result downgrades to BestEffort. This 2-sample bracket catches a
//     mutation (a membership swap or a re-listed/duplicate id) that PERSISTS to the
//     end sample; a mutation that lands and then reverts entirely between the only
//     two observations is irreducibly unobservable with two samples (the inherent
//     limit of a single-shot, no-cursor list endpoint).
//   - get/resolve id verification: each /api/hp/terms/{id} body's own id must equal
//     the requested id; a merged/redirected term (a body whose id differs) is skipped
//     so it never backfills the count, and two requested ids resolving to the same
//     accession (a collision) likewise downgrade.
//   - RawRecord: the per-term object (canonicalized, sorted-key). For search the
//     verbatim array element is the Raw; for get/resolve the GET /api/hp/terms/{id}
//     body is the Raw. Both are canonicalized so a key-order permutation of the
//     same logical term hashes identically.
//   - SourceAccession: the term "id" (the stable HP:NNNNNNN curie).
//   - Total: len(GET /api/hp/terms). Pagination: none (single-shot list).
//     SourceVersion: the lexicographic-max term id over the records (Raw-derived,
//     order-stable), so Verify re-derives the same watermark from the stored bytes.
//     This watermark is a SET-LEVEL attestation only — it is NOT stamped as a
//     per-record OntologyVersion, because canon folds ontology_version into the
//     per-record digest and the max-id watermark shifts with set membership (get
//     subset vs full search); stamping it would give the same Raw two hashes across
//     query paths. HPO exposes no per-term ontology release, so OntologyVersion is
//     left empty (omitted by canon) to keep the per-record hash a pure function of
//     the Raw bytes. See engine/contract/doc.go invariant 1.
//   - Sort: no server total-order is available, so the connector imposes a
//     defensive client-side sort by the unique id before emit AND in Normalize.
//   - Caller-fixable: a blank or malformed id (not matching HP:\d{7}) is a 422
//     (contract.UnsatisfiableQuery), never a wasted upstream call. A 404 from
//     /api/hp/terms/{id} (well-formed but absent term) lets the caller skip + the
//     shortfall downgrades to BestEffort.
package hpo

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "hpo"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "phenotypes/1.0.0"

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// hpIDPattern is the canonical HPO term id shape (HP: + 7 digits). A query id that
// does not match is a caller-fixable error (422), surfaced before any upstream call.
var hpIDPattern = regexp.MustCompile(`^HP:[0-9]{7}$`)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys fixtures by method+URL and synthesizes 404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for the JAX HPO API. The SemanticsSpec
// is precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // REST API base, e.g. https://ontology.jax.org
	doer      httpDoer
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base and precomputes the filter-semantics spec. doer
// must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("hpo: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("hpo: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	return &Connector{
		rest:      rest,
		doer:      doer,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// Operation is the resolved verb: "search" (list all terms) or "get"/"resolve"
	// (the explicit id list).
	Operation string `json:"operation"`
	// IDs is the explicit identifier list for a get/resolve. Empty for a search.
	IDs []string `json:"ids,omitempty"`
	// Reconcile snapshots the policy at plan time.
	Reconcile bool `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative (total = len(IDs)); each id
// is validated against the HP:NNNNNNN shape so a blank/malformed id is a 422 rather
// than a wasted upstream call. For search there are no filters to translate — the
// HPO term list is enumerated wholesale and ordered client-side by id.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		ids, err := normalizeIDs(q.IDs)
		if err != nil {
			// Caller-fixable: blank/malformed id. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("hpo: plan: %w", err))
		}
		st.Operation = "get"
		st.IDs = ids
	default: // "search" (and any unknown verb is treated as a wholesale list)
		st.Operation = "search"
		// HPO exposes no server-side filter parameters on the term list; an attempt
		// to filter is a caller-fixable error so a filter is never silently dropped.
		if len(q.Filters) > 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("hpo: plan: source supports no search filters (got %d)", len(q.Filters)))
		}
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("hpo: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateNone,
			ReconcileCount: c.reconcile,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor, honoring complete-or-fail (see
// shared rule): Complete only when the fetched count reconciles against the
// authoritative total AND the term set did not mutate across the walk (start list
// == end list by id-set and count); otherwise BestEffort with a reason.
// NewComplete PANICS on count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("hpo: retrieve: decode steps: %w", err)
	}

	if st.Operation == "get" {
		return c.retrieveByID(st, gov)
	}
	return c.retrieveList(st, gov)
}

// retrieveList walks the wholesale term list. The list endpoint is single-shot, so
// the "drain to exhaustion" is one GET; the connector then RE-lists once and
// compares the start and end id sets + counts to catch a mid-walk A->B->A mutation
// or a re-listed/duplicated id. The per-record Raw is the canonicalized array
// element (no second per-id fetch is needed — the list element is the full term).
func (c *Connector) retrieveList(st planSteps, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	startTerms, err := c.listTerms(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	startCount := int64(len(startTerms))

	// Build the canonical Raw records from the FIRST listing, keyed and de-duped by
	// id, and detect any re-listed (duplicate) id within the single response.
	raws, dupInStart, err := canonicalizeTerms(startTerms)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	// Re-list to confirm the set is whole-walk stable (catches A->B->A and a count
	// that drifted under the walk). Only the id set + count matter here; the bytes
	// of the second listing are never hashed.
	endTerms, err := c.listTerms(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	endCount := int64(len(endTerms))
	totalMutated := !sameIDSet(startTerms, endTerms)

	// Defensive client-side sort by the unique id before emit (no server order).
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	// Reconciled iff: reconcile enabled, the set was stable across the walk (count
	// AND id-set), no duplicate id was re-listed, and the de-duped fetched count
	// equals the authoritative total.
	if c.reconcile && !totalMutated && startCount == endCount && !dupInStart && fetched == startCount {
		return rs, contract.NewComplete(fetched, startCount), nil
	}

	var reason string
	switch {
	case !c.reconcile:
		reason = fmt.Sprintf("hpo: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case startCount != endCount:
		reason = fmt.Sprintf("hpo: term-list total mutated mid-walk (%d->%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case totalMutated:
		reason = fmt.Sprintf("hpo: term-list id set changed mid-walk (stable count %d but A->B->A membership swap); fetched %d — not reconciled", startCount, fetched)
	case dupInStart:
		reason = fmt.Sprintf("hpo: term list re-listed a duplicate id; %d unique of %d listed — count not reconciled", fetched, startCount)
	default:
		reason = fmt.Sprintf("hpo: fetched %d of %d — count not reconciled", fetched, startCount)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// retrieveByID fetches each requested term by id via GET /api/hp/terms/{id}. The id
// list is the authoritative set (total = len(unique ids)). A 404 for a well-formed
// id means the term is absent: it is skipped and the resulting shortfall downgrades
// to BestEffort (never a false Complete).
func (c *Connector) retrieveByID(st planSteps, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	// Plan already validated + de-duped the ids; the authoritative total is the
	// number of UNIQUE requested ids.
	ids := st.IDs
	authority := int64(len(ids))

	// requested is the de-duped requested-id set. complete-or-fail must reconcile the
	// returned id SET against this, not merely |fetched| against |requested|: a body
	// whose own id is NOT the one we asked for (a merged/redirected term, or the server
	// echoing a different accession) must not backfill a missing requested id into a
	// false Complete over the wrong record.
	requested := make(map[string]bool, len(ids))
	for _, id := range ids {
		requested[id] = true
	}

	raws := make([]contract.RawRecord, 0, len(ids))
	seen := make(map[string]bool, len(ids))
	var mismatch, dup bool
	for _, id := range ids {
		body, status, err := c.getTerm(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// Absent term: skip it; the shortfall downgrades below.
			continue
		}
		canonical, err := canonicalizeJSON(body)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("hpo: get %q: canonicalize: %w", id, err)
		}
		acc, err := extractID(canonical)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("hpo: get %q: %w", id, err)
		}
		if acc != id {
			// GET /api/hp/terms/{id} returned a body whose own id is DIFFERENT from the
			// id requested (a merged/redirected term, or an echoed wrong accession).
			// Storing it under the requested id would let an extraneous term backfill the
			// count, so flag and skip (the requested id becomes a shortfall -> downgrade).
			mismatch = true
			continue
		}
		if seen[acc] {
			// Two distinct requested ids resolved to the SAME accession: the response is
			// not a clean 1:1 over the requested set, so dedupe (never count twice) and
			// downgrade.
			dup = true
			continue
		}
		seen[acc] = true
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Defensive client-side sort by the unique id before emit.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: authority,
		RetrievalEndCount:   authority,
	}

	fetched := int64(len(raws))
	switch {
	case c.reconcile && !mismatch && !dup && fetched == authority:
		// Reconciled: every requested id resolved to a body whose own id matched, with
		// no substitution and no collision — a true requested-id reconciliation.
		return rs, contract.NewComplete(fetched, authority), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("hpo: reconcile_count disabled; fetched %d of %d requested", fetched, authority)), nil
	case mismatch:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("hpo: a requested id resolved to a different accession (merged/redirected term); fetched %d of %d — count not reconciled", fetched, authority)), nil
	case dup:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("hpo: two requested ids resolved to the same accession; fetched %d unique of %d — count not reconciled", fetched, authority)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("hpo: fetched %d of %d requested ids (some 404/missing) — count not reconciled", fetched, authority)), nil
	}
}

// --- HTTP ------------------------------------------------------------------

// termObject is the typed view over the STABLE per-term fields. Numbers are kept as
// json.Number so canon preserves the integer-vs-float distinction. The whole object
// is canonicalized for the Raw; this struct is used only for projection in Normalize
// and for the id probe.
type termObject struct {
	ID                    string        `json:"id"`
	Name                  string        `json:"name"`
	Definition            string        `json:"definition"`
	Comment               string        `json:"comment"`
	DescendantCount       json.Number   `json:"descendantCount"`
	Synonyms              []string      `json:"synonyms"`
	Xrefs                 []string      `json:"xrefs"`
	PublicationReferences []string      `json:"publicationReferences"`
	Translations          []translation `json:"translations"`
}

type translation struct {
	Language   string `json:"language"`
	Name       string `json:"name"`
	Definition string `json:"definition"`
	Status     string `json:"status"`
}

// listTerms performs GET /api/hp/terms under a Governor permit and returns the
// verbatim bare-array elements (each a raw JSON object). The list endpoint is
// single-shot (no pagination), so this is the whole term set. Outcome routing
// follows the shared rule.
func (c *Connector) listTerms(gov *contract.Governor) ([]json.RawMessage, error) {
	url := c.rest + "/api/hp/terms"
	payload, status, err := c.doGet(gov, url, "list terms")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("hpo: list terms: unexpected status %d", status)
	}
	var terms []json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(payload))
	if err := dec.Decode(&terms); err != nil {
		return nil, fmt.Errorf("hpo: list terms: decode array: %w", err)
	}
	return terms, nil
}

// getTerm fetches one /api/hp/terms/{id} body under a Governor permit. It returns
// the verbatim body bytes (pre-canonicalization), the HTTP status, and an error.
// A 404 returns (nil, 404, nil) so the caller skips the absent id and downgrades.
func (c *Connector) getTerm(gov *contract.Governor, id string) ([]byte, int, error) {
	url := c.rest + "/api/hp/terms/" + id
	payload, status, err := c.doGet(gov, url, "get term "+id)
	if err != nil {
		return nil, status, err
	}
	switch status {
	case http.StatusOK:
		return payload, status, nil
	case http.StatusNotFound:
		return nil, status, nil
	default:
		return nil, status, fmt.Errorf("hpo: get term %q: unexpected status %d", id, status)
	}
}

// doGet performs one GET under a Governor permit with throttle-aware retry. It
// returns the body bytes and status for a 200/404, and an error for transport
// failures or 5xx. 429 -> OutcomeThrottled + capped backoff; 404 is reported as a
// success outcome (it is a known-absent signal, not an outage). The returned status
// is meaningful only when err is nil.
func (c *Connector) doGet(gov *contract.Governor, url, what string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("hpo: %s: governor acquire: %w", what, err)
		}
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("hpo: %s: build request: %w", what, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("hpo: %s: transport: %w", what, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("hpo: %s: read body: %w", what, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Known-absent term: a downgrade signal, not an outage.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("hpo: %s: throttled (429) after %d retries", what, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("hpo: %s: upstream %d", what, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("hpo: %s: unexpected status %d", what, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, parsed
// Retry-After duration (0 if absent/unparseable), and any read error.
func readBody(resp *http.Response) ([]byte, int, time.Duration, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	var ra time.Duration
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
			ra = time.Duration(secs) * time.Second
		}
	}
	if resp.StatusCode == http.StatusNoContent {
		return nil, resp.StatusCode, ra, nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, ra, err
	}
	return b, resp.StatusCode, ra, nil
}

// backoff: sleep before a throttle retry (honors Retry-After, else capped exponential); the only time-dependent call, and never influences the hash.
func backoff(attempt int, retryAfter time.Duration) {
	d := retryAfter
	if d <= 0 {
		d = baseBackoff << attempt
	}
	if d > maxBackoff {
		d = maxBackoff
	}
	time.Sleep(d)
}

// --- list -> records helpers ------------------------------------------------

// canonicalizeTerms turns the bare-array term elements into de-duped, canonical
// RawRecords keyed by id. It returns the records, whether a DUPLICATE id was
// re-listed within the single response (a re-listed-id signal that blocks Complete),
// and any hard error (a blank id within the listing is unkeyable and fails loudly).
// The first occurrence of a duplicate id wins; subsequent ones are dropped so the
// emitted set is unique, but dup=true downgrades the result.
func canonicalizeTerms(terms []json.RawMessage) ([]contract.RawRecord, bool, error) {
	seen := make(map[string]struct{}, len(terms))
	raws := make([]contract.RawRecord, 0, len(terms))
	dup := false
	for _, t := range terms {
		canonical, err := canonicalizeJSON(t)
		if err != nil {
			return nil, false, fmt.Errorf("hpo: list: canonicalize term: %w", err)
		}
		acc, err := extractID(canonical)
		if err != nil {
			return nil, false, fmt.Errorf("hpo: list: %w", err)
		}
		if _, ok := seen[acc]; ok {
			dup = true
			continue
		}
		seen[acc] = struct{}{}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return raws, dup, nil
}

// sameIDSet reports whether two term listings carry the same SET of ids (ignoring
// order and duplicate multiplicity). It is the A->B->A / membership-swap detector:
// a start and end listing with the same count but different membership are NOT the
// same set. A decode error on either side yields false (treated as a mutation,
// downgrading conservatively rather than asserting stability).
func sameIDSet(a, b []json.RawMessage) bool {
	sa, err := idSet(a)
	if err != nil {
		return false
	}
	sb, err := idSet(b)
	if err != nil {
		return false
	}
	if len(sa) != len(sb) {
		return false
	}
	for id := range sa {
		if _, ok := sb[id]; !ok {
			return false
		}
	}
	return true
}

// idSet extracts the set of ids from a term listing.
func idSet(terms []json.RawMessage) (map[string]struct{}, error) {
	s := make(map[string]struct{}, len(terms))
	for _, t := range terms {
		var probe struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(t, &probe); err != nil {
			return nil, err
		}
		if probe.ID == "" {
			return nil, fmt.Errorf("hpo: list term is missing the unique \"id\" field")
		}
		s[probe.ID] = struct{}{}
	}
	return s, nil
}

// --- Normalize -------------------------------------------------------------

// Normalize maps the source-native RecordSet to NormalizedRecords as a pure
// function of rs.Records[*].Raw (see shared rule). It decodes each canonical Raw
// into the stable term projection, sorts every emitted slice by a Raw-derived key,
// stamps the HPO ontology version, and sorts the output records by id. SourceNative
// carries the verbatim canonical Raw (excluded from the digest by canon).
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var t termObject
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&t); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("hpo: normalize %q: %w", rr.SourceAccession, err)
		}

		synonyms := append([]string(nil), t.Synonyms...)
		sort.Strings(synonyms)
		xrefs := append([]string(nil), t.Xrefs...)
		sort.Strings(xrefs)
		pubs := append([]string(nil), t.PublicationReferences...)
		sort.Strings(pubs)
		langs := translationLanguages(t.Translations)
		sort.Strings(langs)

		fields := map[string]any{
			"hpo_id":                 t.ID,
			"name":                   t.Name,
			"definition":             t.Definition,
			"comment":                t.Comment,
			"descendant_count":       jsonNumberOrNil(t.DescendantCount),
			"synonyms":               toAnySlice(synonyms),
			"xrefs":                  toAnySlice(xrefs),
			"publication_references": toAnySlice(pubs),
			"translation_languages":  toAnySlice(langs),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// OntologyVersion is deliberately LEFT EMPTY for HPO. The set-level
			// RecordSet.SourceVersion is a Raw-derived watermark (the lexicographic-max
			// term id over THIS set), not a real per-term ontology release; canon folds
			// a non-empty ontology_version into the per-record digest (engine/canon/
			// canon.go), so stamping it here would make a record's hash depend on what
			// ELSE is in the set — the identical term would hash differently when fetched
			// via get (watermark = max of requested ids) vs in a full-search walk
			// (watermark = max id across the ontology), violating HASH PURITY (contract
			// invariant 1: the per-record hash depends ONLY on the normalized Raw bytes;
			// the set-level SourceVersion is attested by Verify, not hashed). The HPO API
			// exposes no per-term release field to pin instead, so an empty
			// ontology_version (omitted by canon) keeps the per-record hash pure while the
			// snapshot watermark is still carried, unhashed, on rs.SourceVersion.
		})
	}
	// Defensive deterministic order: sort emitted records by the unique id.
	sort.Slice(out, func(i, j int) bool { return out[i].SourceAccession < out[j].SourceAccession })

	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: schemaVersion,
		Provenance:    contract.NormalizationProvenance{},
	}, nil
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// translationLanguages returns the language codes of the term's translations. The
// caller sorts the copy so the emitted slice order is Raw-derived, never source order.
func translationLanguages(ts []translation) []string {
	out := make([]string, 0, len(ts))
	for _, tr := range ts {
		out = append(out, tr.Language)
	}
	return out
}

// deterministicSourceVersion derives the RecordSet.SourceVersion as an order-stable
// function of the Raw bodies: the lexicographic MAX term id over the records. HPO's
// term list carries no per-term release field, so the highest-numbered id present is
// used as a stable, Raw-derived watermark Verify re-derives from the stored bytes.
// An empty record set yields "" (no records, no version).
func deterministicSourceVersion(raws []contract.RawRecord) string {
	var max string
	for _, rr := range raws {
		if rr.SourceAccession > max {
			max = rr.SourceAccession
		}
	}
	return max
}

// --- id handling -----------------------------------------------------------

// normalizeIDs validates, trims, and de-duplicates a get/resolve id list. A blank or
// malformed id (not HP:NNNNNNN) is a hard, caller-fixable error so a bad id never
// becomes a wasted upstream call. The returned list preserves first-seen order; the
// caller sorts before emit. An empty list is an error (a get with no ids is unposable).
func normalizeIDs(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, fmt.Errorf("get/resolve requires at least one id")
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		id := trimSpace(raw)
		if id == "" {
			return nil, fmt.Errorf("blank id is not a valid HPO term id")
		}
		if !hpIDPattern.MatchString(id) {
			return nil, fmt.Errorf("malformed HPO term id %q (want HP:NNNNNNN)", id)
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

// trimSpace strips leading/trailing ASCII whitespace without pulling in unicode
// tables; HPO ids are ASCII.
func trimSpace(s string) string {
	start := 0
	for start < len(s) && isSpace(s[start]) {
		start++
	}
	end := len(s)
	for end > start && isSpace(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

// extractID reads the unique "id" field from a canonical term object. It is the
// SourceAccession (the HP:NNNNNNN curie). A missing/blank id is a hard error (every
// term carries an id; without it the record is unkeyable).
func extractID(raw []byte) (string, error) {
	var probe struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return "", fmt.Errorf("decode id: %w", err)
	}
	if probe.ID == "" {
		return "", fmt.Errorf("term is missing the unique \"id\" field")
	}
	return probe.ID, nil
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeJSON decodes one term object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively sorted,
// producing byte-identical output for any key-order permutation of the same logical
// term. The HPO API does not contractually guarantee object key order, so hashing
// the verbatim body could churn the snapshot; the canonical form is what is stored
// as RawRecord.Raw, content-addressed, hashed, and re-derived by Verify. This is a
// connector-local, dependency-free canonicalizer (a copy of the openfda/ensembl
// helper; intentionally NOT shared across connectors and NOT added to engine/).
//
// A JSON null element decodes to nil and returns (nil, nil): the caller skips it.
func canonicalizeJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if v == nil {
		return nil, nil
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// encodeCanonical writes v to buf as deterministic JSON: object keys are sorted
// ascending by their raw string bytes, arrays preserve their element order, and
// scalars are emitted via json.Marshal (total and deterministic for json.Number,
// string, bool, nil).
func encodeCanonical(buf *bytes.Buffer, v any) error {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, err := marshalNoEscape(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteByte(':')
			if err := encodeCanonical(buf, t[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	case []any:
		buf.WriteByte('[')
		for i, e := range t {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := encodeCanonical(buf, e); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	default:
		// Scalars: string, json.Number, bool, nil. Emitted deterministically with
		// HTML-escaping DISABLED so a string value containing <, >, or & is preserved
		// verbatim in the canonical Raw.
		b, err := marshalNoEscape(t)
		if err != nil {
			return fmt.Errorf("encode scalar %T: %w", t, err)
		}
		buf.Write(b)
		return nil
	}
}

// marshalNoEscape JSON-encodes v with HTML-escaping disabled and the trailing
// newline json.Encoder appends trimmed, so it is a drop-in for json.Marshal inside
// the canonicalizer that does not rewrite <, >, & in string values/keys.
func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// --- small canon-friendly helpers ------------------------------------------

// toAnySlice widens a []string into the []any canon's appendValue accepts as an
// ordered array (order is preserved verbatim, so the caller must pre-sort).
func toAnySlice(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing field becomes an explicit canon null rather than a spurious
// zero. An empty json.Number ("") is treated as absent.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// --- filter semantics ------------------------------------------------------

// HPO exposes a controlled get-by-id surface and no server-side search filters, so
// the semantics table publishes exactly one filterable field — the term id — used
// for get/resolve. The Hash is taken over the ORDERED rule slice (see shared rule).
type rule struct {
	Field string   `json:"field"`
	Op    string   `json:"op"`
	Type  string   `json:"type"`
	Enum  []string `json:"enum,omitempty"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal.
func defaultRules() []rule {
	return []rule{
		{Field: "hpo_id", Op: "in", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics; its Hash is
// taken over the ordered rule slice (see shared rule). BenchmarkVerified is false
// until a live BioRetrievalBench run confirms the encoded semantics.
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("hpo: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list.
func rulesToFields(rules []rule) []contract.SemanticField {
	out := make([]contract.SemanticField, 0, len(rules))
	for _, r := range rules {
		out = append(out, contract.SemanticField{
			Name:      r.Field,
			Type:      r.Type,
			Operators: []string{r.Op},
			Enum:      r.Enum,
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
