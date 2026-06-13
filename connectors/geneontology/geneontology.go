// Package geneontology is the Gene Ontology connector for the "ontology" domain
// over the EBI QuickGO REST API (www.ebi.ac.uk/QuickGO/services). It exposes GO
// terms by id (e.g. GO:0008150) and walks the full GO term list, page by page.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// gene-ontology-specific deltas:
//   - Two operations over ONE endpoint family:
//   - get/resolve: GET /ontology/go/terms/{id1,id2,...} — a SINGLE request whose
//     results[] carries the requested terms (one row per id). Missing ids are
//     simply absent from results (no error); fetched < requested -> BestEffort.
//     A malformed id (e.g. "NOTAGO") is a caller-fixable HTTP 400 -> 422.
//   - search/list: GET /ontology/go/terms?page=N — walk numbered pages 1..total.
//     numberOfHits is the authoritative record total; pageInfo.total is the page
//     count. There are no query filters in this connector (the term list is the
//     whole ontology), so a `search` with any filter is unsatisfiable.
//   - Total: numberOfHits — a BODY field, authoritative. Absent/unparseable =>
//     UNKNOWN (never 0), so we never falsely Complete(0,0).
//   - Pagination: page/limit. QuickGO fixes the server page size at 25 regardless
//     of any requested limit, and reports the page count in pageInfo.total; the
//     walk DRAINS pages 1..pageInfo.total (never stopping early at len>=numberOfHits,
//     which would miss an under-reported total or a mid-walk mutation). A page that
//     does not advance/terminate the walk -> not-drained -> BestEffort.
//   - IMPOSED SORT: QuickGO exposes no server sort param, so the walk order is the
//     source's order; Retrieve re-imposes a defensive client-side ascending sort by
//     the unique GO id before emit, and Normalize sorts again — so the emitted order
//     is reproducible regardless of page-boundary or source-order quirks.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, numberOfHits was known
//     and STABLE across the walk, the page set was fully drained, no id re-listed
//     across pages, and fetched == numberOfHits. Any shortfall, an unknown/mutated
//     total, a re-listed id, or a non-drained page set -> BestEffort with a reason.
//     For get/resolve the deduped requested-id list is the authoritative total.
//   - Canonicalized Raw: each term object is re-serialized with recursively sorted
//     keys (UseNumber, preserving integer-vs-float) before storage, so the stored
//     bytes are byte-identical for any key-order permutation of the same term.
//   - OntologyVersion: GO terms are ontology-bound, so every NormalizedRecord stamps
//     the data-derived SourceVersion as its OntologyVersion (PRD section 7.4).
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (honors Retry-After if
//     present); 400 (invalid id) -> caller-fixable 422; any 5xx -> OutcomeFailed.
//   - Auth: none. License: GO is CC-BY 4.0 — attribution REQUIRED (set in the spec).
package geneontology

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "gene-ontology"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "ontology/1.0.0"

// termsPath is the QuickGO GO-terms endpoint, relative to the rest base. The list
// form takes ?page=N; the by-id form appends "/{id1,id2,...}".
const termsPath = "/ontology/go/terms"

// defaultPageSize is the requested limit. QuickGO fixes the served page size at 25
// regardless, so the walk is driven by pageInfo.total (the page count), not by this
// value; it is sent for completeness and clamped to the QuickGO maximum.
const defaultPageSize int64 = 25

// maxLimit is QuickGO's hard cap on the ?limit= page size.
const maxLimit int64 = 600

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (numberOfHits huge, pages never empty, never reaching the reported total) cannot
// loop forever. The GO ontology is < ~60k terms, so this is generous.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. A 429 may carry Retry-After (honored); otherwise capped exponential.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake
// keys fixtures by method+URL and synthesizes 400/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for QuickGO Gene Ontology. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // QuickGO services base, e.g. https://www.ebi.ac.uk/QuickGO/services
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the requested page size to QuickGO's limit
// cap, and precomputes the (empty) filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("geneontology: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("geneontology: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxLimit {
		ps = defaultPageSize
	}
	return &Connector{
		rest:      rest,
		doer:      doer,
		pageSize:  ps,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. It
// snapshots the policy at plan time so a stored plan executes EXACTLY as planned.
type planSteps struct {
	// IDs is the explicit GO-id list for a `get`/`resolve`. Empty for a `search`
	// (which lists the whole ontology).
	IDs []string `json:"ids,omitempty"`
	// List requests the full term-list walk (a `search` with no filters).
	List bool `json:"list,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the GO-id list is authoritative (total = len(ids) after dedup).
// For search the connector lists the entire GO term ontology — it exposes no
// filterable fields, so a `search` carrying ANY filter is unsatisfiable (a caller
// asking to filter GO terms by a field this connector does not model is a
// caller-fixable 422, never a silently-dropped filter).
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		// A get/resolve with no ids is unposable — reject it as caller-fixable (422)
		// rather than letting an empty id list fall through to the full-ontology list
		// walk (which could otherwise return a Complete for a request that asked for
		// nothing in particular).
		if len(q.IDs) == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("geneontology: %s requires at least one GO id (e.g. GO:0008150)", q.Operation))
		}
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a list request)
		if len(q.Filters) != 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("geneontology: search exposes no filterable fields; got %d filter(s) — use get/resolve by GO id, or an unfiltered search to list all terms", len(q.Filters)))
		}
		st.List = true
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("geneontology: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginatePage,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and walks to completion with
// count reconciliation, honoring complete-or-fail. It returns CompleteState only
// when reconcile is on, numberOfHits was known and STABLE across the walk, the page
// set was fully drained, no id re-listed, and fetched == numberOfHits; otherwise
// BestEffort with a reason. NewComplete PANICS on count!=authoritative, so the
// guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("geneontology: retrieve: decode steps: %w", err)
	}
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxLimit {
		pageSize = c.pageSize
	}

	if len(st.IDs) > 0 {
		return c.retrieveByID(st, gov)
	}
	return c.retrieveList(st, pageSize, gov)
}

// retrieveByID handles the get/resolve path: a SINGLE GET to /terms/{ids} over the
// deduped requested-id list (which is the authoritative total). Terms missing
// upstream are simply absent from results — fetched < requested downgrades to
// BestEffort (never a false Complete). A malformed id is a caller-fixable 422.
func (c *Connector) retrieveByID(st planSteps, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	ids, derr := dedupNonEmpty(st.IDs)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("geneontology: retrieve: %w", derr))
	}
	authoritative := int64(len(ids))

	page, err := c.fetchByID(gov, ids)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	// requested is the deduped requested-id set: complete-or-fail must reconcile the
	// returned id SET against this, not just |returned| against |requested|. A returned
	// id absent from this set (a spurious/echoed extra, or a secondary/merged GO id
	// that QuickGO resolved to a DIFFERENT primary id) can otherwise backfill the count
	// and construct a false Complete over the wrong record set.
	requested := make(map[string]bool, len(ids))
	for _, id := range ids {
		requested[id] = true
	}

	var (
		raws       []contract.RawRecord
		seen       = make(map[string]bool)
		dup        bool
		extraneous string // first returned id that was NOT in the requested set ("" if none)
	)
	appendRecords(&raws, seen, page.records, &dup, requested, &extraneous)
	// Re-impose an ascending GO-id sort over the unique-id key so the emitted order
	// is reproducible regardless of the source's results[] order.
	sortByAccession(raws)

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: authoritative,
		RetrievalEndCount:   authoritative,
	}

	fetched := int64(len(raws))
	switch {
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case dup:
		// QuickGO echoed a requested id twice in results[]; we de-duplicated it but
		// cannot reconcile a count against an unstable response.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: a term id was re-listed in results; fetched %d unique of %d requested — count not reconciled", fetched, authoritative)), nil
	case extraneous != "":
		// A returned id was NOT requested (a spurious/echoed extra, or a secondary/merged
		// GO id resolved to a different primary). Identity-blind cardinality would let it
		// backfill a missing requested id into a false Complete over the wrong record set,
		// so reconcile on the id SET: any non-requested returned id => BestEffort, naming
		// the substituted/unexpected id.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: returned id %s was not requested (spurious or secondary/merged-id resolution); fetched %d of %d — count not reconciled", extraneous, fetched, authoritative)), nil
	case fetched == authoritative:
		// fetched == authoritative AND no extraneous id AND no dup => the returned id set
		// equals the requested id set (each returned id is in the requested set, and the
		// cardinalities match), a true requested-id reconciliation.
		return rs, contract.NewComplete(fetched, authoritative), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: fetched %d of %d requested term(s) (some ids missing upstream) — count not reconciled", fetched, authoritative)), nil
	}
}

// retrieveList handles the search/list path: walk numbered pages 1..pageInfo.total
// of /terms?page=N, draining the page set to exhaustion. numberOfHits is the
// authoritative record total. Complete only when the total was known and stable,
// the page set fully drained, no id re-listed, and fetched == numberOfHits.
func (c *Connector) retrieveList(st planSteps, pageSize int64, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64 // numberOfHits at first / last record-bearing page
		startKnown, endKnown bool
		startPages           int64 // pageInfo.total reported on the first page
		startPagesKnown      bool
		dup                  bool // an id re-appeared across pages -> unstable
		notDrained           bool // the page set could not be drained to completion
		totalMutated         bool // numberOfHits changed on ANY page vs the first (catches A->B->A)
	)

	page := int64(1)
	for {
		if page > hardPageCap {
			notDrained = true
			break
		}
		pr, err := c.fetchListPage(gov, page, pageSize)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if page == 1 {
			// The FIRST page carries the authoritative numberOfHits (anchors start +
			// end so a known-zero ontology is Complete(0,0)) and the page count.
			startTotal, startKnown = pr.total, pr.totalKnown
			endTotal, endKnown = pr.total, pr.totalKnown
			startPages, startPagesKnown = pr.pageTotal, pr.pageTotalKnown
		}
		// Track ANY mid-walk total change vs the first page's numberOfHits — this
		// catches an A->B->A mutation that start==end alone would miss (a release that
		// lands and is rolled back under the walk).
		if page > 1 && startKnown && pr.totalKnown && pr.total != startTotal {
			totalMutated = true
		}
		if len(pr.records) == 0 {
			// An empty page terminates the walk. On page 1 (or when the server's own
			// pageInfo.total says no more pages exist) that is an honest empty
			// ontology/exhausted set. But an empty page that arrives BEFORE the claimed
			// page count means the server delivered fewer pages than its pageInfo.total
			// claims — the set was NOT drained to the claim, so we must NOT let the bare
			// break bypass the drain proof below (which is only reached for non-empty
			// pages). Mark it undrained so an in-range empty page downgrades to BestEffort
			// instead of constructing a false Complete when fetched coincidentally equals
			// numberOfHits at the empty page.
			if pr.pageTotalKnown && page < pr.pageTotal {
				notDrained = true
			}
			break
		}
		endTotal, endKnown = pr.total, pr.totalKnown
		// requested==nil: the list path enumerates the whole ontology, so every id is
		// legitimate (no requested-set membership check applies).
		appendRecords(&raws, seen, pr.records, &dup, nil, nil)

		// DRAIN the page set: advance to the next page until pageInfo.total is reached.
		// We deliberately do NOT stop early at len(raws) >= numberOfHits — an
		// under-reported numberOfHits or a mid-walk mutation must be caught by walking
		// every page the server says exists.
		if pr.pageTotalKnown {
			if page >= pr.pageTotal {
				break // drained: walked every reported page
			}
		} else {
			// No page count to drain against: we cannot prove the set was fully walked.
			notDrained = true
			break
		}
		page++
	}

	// Defensive ascending GO-id sort: the unique id is a total order, so the emitted
	// order is reproducible regardless of page-boundary or source-order quirks.
	sortByAccession(raws)

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	// stableTotal requires BOTH start==end AND no intermediate mutation, so an
	// A->B->A flip (start==end but B seen mid-walk) is NOT treated as stable.
	stableTotal := startKnown && endKnown && startTotal == endTotal && !totalMutated
	// pagesConsistent: the number of records the page count implies must not be
	// smaller than the reported total — if pageInfo.total says fewer pages than
	// numberOfHits needs, the set is not drainable to the total. (A whole-walk-stable
	// guard catching an under-reported page count.)
	pagesConsistent := !startPagesKnown || pageSize <= 0 || startPages*pageSize >= startTotal

	switch {
	case c.reconcile && startKnown && !dup && !notDrained && stableTotal && pagesConsistent && fetched == startTotal:
		// Reconciled: total known, stable, page set drained, no re-list, fetched matches.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: numberOfHits absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case dup:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: unstable enumeration (a term id re-listed across pages); fetched %d unique — count not reconciled", fetched)), nil
	case !stableTotal:
		if totalMutated && startTotal == endTotal {
			// A->B->A: the total returned to its starting value but changed mid-walk.
			return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: numberOfHits mutated mid-walk and returned to %d (A->B->A); fetched %d — count not reconciled", startTotal, fetched)), nil
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: numberOfHits mutated mid-walk (%d->%d); fetched %d — count not reconciled", startTotal, endTotal, fetched)), nil
	case notDrained:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: page set not drained (no pageInfo.total to walk to exhaustion); fetched %d of %d — count not reconciled", fetched, startTotal)), nil
	case !pagesConsistent:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: pageInfo.total (%d pages * %d) under-reports numberOfHits (%d); fetched %d — count not reconciled", startPages, pageSize, startTotal, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("geneontology: fetched %d of %d — count not reconciled", fetched, startTotal)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession) to raws, setting
// dup=true if an id re-appears (a re-listed term signals an unstable enumeration; we
// never count or store it twice). When requested is non-nil (the get/resolve path),
// any returned id NOT in requested is flagged: the FIRST such id is recorded into
// *extraneous (a spurious/echoed extra, or a secondary/merged GO id resolved to a
// different primary), so reconciliation gates on the id SET, not just cardinality.
// requested==nil (the list path enumerates the whole ontology) skips the membership
// check — every id is legitimate there. The record is still stored regardless, so a
// substituted/extra term surfaces in the (BestEffort) RecordSet rather than vanishing.
func appendRecords(raws *[]contract.RawRecord, seen map[string]bool, recs []contract.RawRecord, dup *bool, requested map[string]bool, extraneous *string) {
	for _, rr := range recs {
		if seen[rr.SourceAccession] {
			*dup = true
			continue
		}
		if requested != nil && !requested[rr.SourceAccession] && extraneous != nil && *extraneous == "" {
			*extraneous = rr.SourceAccession
		}
		seen[rr.SourceAccession] = true
		*raws = append(*raws, rr)
	}
}

// sortByAccession imposes the defensive ascending GO-id order over the records. The
// GO id is unique, so this is a total order with no tiebreak.
func sortByAccession(raws []contract.RawRecord) {
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })
}

// --- upstream calls ---------------------------------------------------------

// pageResult is the decoded view of one QuickGO response: the authoritative record
// total (numberOfHits), the page count (pageInfo.total), and the canonicalized
// per-record bytes (already projected to RawRecords). The page count / current page
// are TRANSIENT pagination state and are NEVER hashed.
type pageResult struct {
	total          int64
	totalKnown     bool
	pageTotal      int64
	pageTotalKnown bool
	records        []contract.RawRecord
}

// fetchByID performs the SINGLE GET /terms/{id1,id2,...} for the get/resolve path.
// A 400 (invalid id) is a caller-fixable error -> 422. The ids are joined verbatim;
// the connector imposes order on the RESULTS, not the request.
func (c *Connector) fetchByID(gov *contract.Governor, ids []string) (pageResult, error) {
	// Path-segment-encode each id so a ":" stays literal but any stray unsafe byte is
	// escaped; join with commas (QuickGO's multi-id separator).
	encoded := make([]string, len(ids))
	for i, id := range ids {
		encoded[i] = pathEscapeSegment(id)
	}
	u := c.rest + termsPath + "/" + strings.Join(encoded, ",")
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusBadRequest {
		// QuickGO rejects a malformed GO id with 400 — caller-fixable. 422.
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("geneontology: get/resolve: QuickGO rejected an id as invalid (%s)", strings.Join(ids, ",")))
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("geneontology: get/resolve: unexpected status %d", status)
	}
	return decodeBody(body)
}

// fetchListPage performs ONE list GET /terms?page=N&limit=L for the search path.
func (c *Connector) fetchListPage(gov *contract.Governor, page, limit int64) (pageResult, error) {
	q := url.Values{}
	q.Set("page", strconv.FormatInt(page, 10))
	q.Set("limit", strconv.FormatInt(limit, 10))
	u := c.rest + termsPath + "?" + q.Encode()
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusBadRequest {
		// A page past the end yields a 400 on QuickGO; treat as an honest empty page
		// (the drain check below decides Complete vs BestEffort).
		return pageResult{}, nil
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("geneontology: list: unexpected status %d", status)
	}
	return decodeBody(body)
}

// quickGOEnvelope is the typed view over the QuickGO terms response envelope. Only
// the stable fields are decoded: numberOfHits (authoritative total), pageInfo.total
// (page count, transient), and the raw results objects. numberOfHits is kept as
// *json.Number so an absent/unparseable total surfaces as UNKNOWN, never 0.
type quickGOEnvelope struct {
	NumberOfHits *json.Number `json:"numberOfHits"`
	PageInfo     *struct {
		Total *json.Number `json:"total"`
	} `json:"pageInfo"`
	Results []json.RawMessage `json:"results"`
}

// decodeBody decodes the QuickGO envelope, extracts numberOfHits + pageInfo.total,
// and canonicalizes each result term into a RawRecord keyed by its unique GO id.
func decodeBody(body []byte) (pageResult, error) {
	var env quickGOEnvelope
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("geneontology: decode response: %w", err)
	}

	var pr pageResult
	if env.NumberOfHits != nil {
		if v, err := strconv.ParseInt(env.NumberOfHits.String(), 10, 64); err == nil && v >= 0 {
			pr.total, pr.totalKnown = v, true
		}
	}
	if env.PageInfo != nil && env.PageInfo.Total != nil {
		if v, err := strconv.ParseInt(env.PageInfo.Total.String(), 10, 64); err == nil && v >= 0 {
			pr.pageTotal, pr.pageTotalKnown = v, true
		}
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Results))
	for i, raw := range env.Results {
		acc, err := extractID(raw)
		if err != nil {
			return pageResult{}, fmt.Errorf("geneontology: result[%d]: %w", i, err)
		}
		canonical, err := canonicalizeJSON(raw)
		if err != nil {
			return pageResult{}, fmt.Errorf("geneontology: canonicalize %q: %w", acc, err)
		}
		if canonical == nil {
			continue // a null result element (shouldn't happen) is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// get performs one GET under a Governor permit. A 400 is reported success (a
// caller-fixable signal the caller handles, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped
// backoff); any other 5xx is OutcomeFailed. It returns the body, status, and the
// parsed Retry-After (always 0 here; retained for symmetry with the fleet).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, time.Duration, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("geneontology: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("geneontology: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("geneontology: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("geneontology: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusBadRequest:
			// Caller-fixable (invalid id) / past-the-end page: not an outage. The
			// caller decides whether it is a 422 or an honest empty page.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, retryAfter, fmt.Errorf("geneontology: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("geneontology: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("geneontology: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// Retry-After (0 if absent/unparseable), and any read error.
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
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, ra, err
	}
	return b, resp.StatusCode, ra, nil
}

// backoff: sleep before a throttle retry (honors Retry-After, else capped
// exponential); the only time-dependent call, and never influences the hash.
func backoff(attempt int, retryAfter time.Duration) {
	d := retryAfter
	if d <= 0 {
		d = baseBackoff << attempt
		if d <= 0 {
			d = maxBackoff
		}
	}
	if d > maxBackoff {
		d = maxBackoff
	}
	time.Sleep(d)
}

// pathEscapeSegment percent-encodes a single path segment so an embedded unsafe
// byte cannot break the URL, while leaving the GO id's ":" and "," handling to the
// caller (the comma separator is added outside this function). It mirrors
// url.PathEscape but keeps ":" literal (valid in a path segment) so the canonical
// "GO:0008150" form is preserved verbatim.
func pathEscapeSegment(s string) string {
	esc := url.PathEscape(s)
	return strings.ReplaceAll(esc, "%3A", ":")
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeJSON decodes one term object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively
// sorted, producing byte-identical output for any key-order permutation of the same
// logical term. The canonical form is what is stored as RawRecord.Raw,
// content-addressed, hashed, and re-derived by Verify. A JSON null element returns
// (nil, nil): the caller skips it.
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
// string, bool, nil). This is a connector-local, dependency-free canonicalizer
// (intentionally NOT imported across connectors and NOT added to engine/).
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
		// verbatim in the canonical Raw. The decoded field value is identical either
		// way, so the logical-record hash is unaffected.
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

// extractID reads the unique "id" field (the GO accession) from a raw term object.
// It is the SourceAccession. A missing/blank id is a hard error (every GO term
// carries an id; without it the term is unkeyable).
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

// --- Normalize --------------------------------------------------------------

// termDoc is the typed view over the STABLE QuickGO term paths. Decoding into a
// typed struct (NOT a blind map) means key churn outside these paths cannot move
// the logical-record hash. The rich relation arrays (children, history, synonyms,
// xRefs) stay in the verbatim canonical Raw (which is hashed) but are projected
// only where stable and useful for an agent (name/aspect/obsolete/definition + a
// sorted synonym name list).
type termDoc struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Aspect     string `json:"aspect"`
	IsObsolete bool   `json:"isObsolete"`
	Usage      string `json:"usage"`
	Comment    string `json:"comment"`
	Definition *struct {
		Text string `json:"text"`
	} `json:"definition"`
	Synonyms []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"synonyms"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE term paths, sorts every emitted slice
// by a Raw-derived key, stamps the data-derived SourceVersion as OntologyVersion
// (GO terms are ontology-bound), carries the verbatim canonical Raw as SourceNative,
// and reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d termDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("geneontology: normalize %q: %w", rr.SourceAccession, err)
		}

		var definition any
		if d.Definition != nil {
			definition = emptyToNil(d.Definition.Text)
		}
		// Synonym names, de-duplicated and sorted so the emitted slice order is
		// Raw-derived, never source-order dependent.
		synonyms := sortedUniqueSynonyms(d.Synonyms)

		fields := map[string]any{
			"id":          d.ID,
			"name":        emptyToNil(d.Name),
			"aspect":      emptyToNil(d.Aspect),
			"is_obsolete": d.IsObsolete,
			"usage":       emptyToNil(d.Usage),
			"comment":     emptyToNil(d.Comment),
			"definition":  definition,
		}
		if len(synonyms) > 0 {
			fields["synonyms"] = synonyms
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// GO terms are ontology-bound: stamp the resolved ontology version (PRD 7.4)
			// so the term set is pinned to the GO release the bytes were snapshotted at.
			OntologyVersion: rs.SourceVersion,
			// GO terms carry no measured numeric quantities to unit-stamp.
		})
	}
	// Defensive: sort emitted records by LogicalID (the deterministic record-set
	// ordering key) so the slice order is reproducible independent of input order.
	sort.Slice(out, func(i, j int) bool { return out[i].LogicalID < out[j].LogicalID })

	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: schemaVersion,
		Provenance:    contract.NormalizationProvenance{},
	}, nil
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE,
// order-stable function of the canonicalized Raw bodies. QuickGO's GO release is
// exposed only on a separate /ontology/go/about endpoint (response metadata, not a
// per-record hashable field), so — like openfda/pubchem — the watermark is a digest
// over the id-sorted "id\n<sha256(raw)>\n" lines. It reads no clock and no map
// order, so Verify re-derives it from the stored bytes. An empty set yields "".
func deterministicSourceVersion(raws []contract.RawRecord) string {
	if len(raws) == 0 {
		return ""
	}
	type entry struct {
		id     string
		digest string
	}
	es := make([]entry, 0, len(raws))
	for _, rr := range raws {
		es = append(es, entry{id: rr.SourceAccession, digest: canon.HashBytes(rr.Raw)})
	}
	sort.Slice(es, func(i, j int) bool { return es[i].id < es[j].id })
	var buf []byte
	for _, e := range es {
		buf = append(buf, []byte(e.id+"\n")...)
		buf = append(buf, []byte(e.digest+"\n")...)
	}
	return canon.HashBytes(buf)
}

// dedupNonEmpty de-duplicates the get/resolve id list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty GO id (e.g. GO:0008150)")
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, nil
}

// sortedUniqueSynonyms projects the term's synonyms into a sorted, de-duplicated
// []any of names so the emitted slice order is Raw-derived. Empty -> nil.
func sortedUniqueSynonyms(syns []struct {
	Name string `json:"name"`
	Type string `json:"type"`
}) []any {
	if len(syns) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(syns))
	names := make([]string, 0, len(syns))
	for _, s := range syns {
		if s.Name == "" || seen[s.Name] {
			continue
		}
		seen[s.Name] = true
		names = append(names, s.Name)
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	out := make([]any, len(names))
	for i, n := range names {
		out[i] = n
	}
	return out
}

// emptyToNil maps an empty string to nil so a missing field becomes an explicit
// canon null rather than a present empty string.
func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// --- filter semantics -------------------------------------------------------

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. This
// connector exposes NO filterable fields — GO terms are addressed by id (get/resolve)
// or listed in full (unfiltered search) — so the field set is empty and the Hash is
// taken over the empty ordered slice (never a map). BenchmarkVerified is false until
// a live BioRetrievalBench run confirms the encoded semantics.
func buildSemantics() contract.SemanticsSpec {
	fields := defaultFields()
	b, err := json.Marshal(fields)
	if err != nil {
		// defaultFields contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("geneontology: marshal semantics fields: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            fields,
		BenchmarkVerified: false,
	}
}

// defaultFields is the ORDERED semantic-field slice. It is empty: this connector
// has no searchable filters. The slice (not a map) is what the Hash is taken over,
// so it never leaks Go map order.
func defaultFields() []contract.SemanticField {
	return []contract.SemanticField{}
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
