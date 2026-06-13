// Package cbioportal is the cBioPortal (www.cbioportal.org/api) connector for the
// "cancer_genomics" domain over the /studies REST endpoint (the catalog of cancer
// genomic studies, each keyed by a stable studyId such as "acc_tcga"). It is an
// offset/page archetype (closest siblings: openfda, pubchem): one GET returns a
// page of study objects plus an authoritative total in a RESPONSE HEADER, walked
// by pageNumber/pageSize.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// cBioPortal-specific deltas:
//   - Endpoint: /studies (projection=SUMMARY). The per-record "studyId" is the
//     unique, stable study identifier (one row per study). SourceAccession = studyId.
//   - Total: the authoritative total is the "total-count" RESPONSE HEADER (cBioPortal
//     emits "total-count" and "x-total-count" on the list endpoints). It is a HEADER,
//     so it is read ONLY to drive reconciliation and is NEVER hashed and NEVER stored
//     in a RawRecord (HASH PURITY). An absent/unparseable header is UNKNOWN (never 0),
//     so we never falsely Complete(0,0). A 404 on a list page is treated as an honest
//     empty page (the API uses 404 for "not found"); on get/resolve a 404 is a
//     known-missing study (skip), which downgrades.
//   - IMPOSED SORT: forced server-side sortBy=studyId&direction=ASC. studyId is
//     unique, so studyId:ASC is a TOTAL order — no client-side tiebreak is needed,
//     and the walk/emit order is reproducible. A defensive client-side ascending sort
//     by SourceAccession is still applied before emit AND in Normalize.
//   - Pagination: pageNumber/pageSize (0-based page index). The walk stops once the
//     collected count reaches the header total (when known) or a short/empty page
//     terminates it.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, the header total was
//     known and STABLE across the walk, no studyId was re-listed, and fetched ==
//     total. Any shortfall, an unknown/mutated total, or a re-listed id -> BestEffort
//     with a specific reason. NewComplete PANICS on count!=authoritative, so the
//     guards in Retrieve are load-bearing.
//   - get/resolve: GET /studies/{studyId} per id; authoritative = len(distinct ids).
//     A blank id is caller-fixable (422); a 404 is a known-missing study (skip ->
//     fetched < authoritative -> BestEffort).
//   - Canonicalized Raw: each study object's verbatim bytes are re-serialized with
//     recursively sorted keys (UseNumber, preserving integer-vs-float) before
//     storage, so nested-object key order cannot churn the snapshot/hash.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (Retry-After honored if
//     present); 404 -> known-zero/known-missing; any other 5xx -> OutcomeFailed +
//     hard error.
//   - Auth: none (the public cBioPortal API requires no key).
package cbioportal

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
const sourceID = "cbioportal"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "cancer_genomics/1.0.0"

// studiesPath is the cBioPortal studies list endpoint, relative to the rest base.
const studiesPath = "/studies"

// forcedSortBy / forcedDirection are the imposed server-side total ordering.
// studyId is the unique study id, so studyId:ASC totally orders the result set —
// the single ordering that makes the page walk reproducible. uniqueField below
// names the field for the rule-table documentation/semantics.
const (
	forcedSortBy    = "studyId"
	forcedDirection = "ASC"
)

// summaryProjection is the projection that returns the SUMMARY study objects (and
// the total-count header). DETAILED is heavier and unnecessary for the catalog
// projection we expose.
const summaryProjection = "SUMMARY"

// maxPageSize clamps the pageSize. cBioPortal's documented cap is 10,000,000; we
// clamp generously so a misconfigured spec cannot request an absurd page while
// still allowing a single-page walk of the whole (~hundreds) study catalog.
const maxPageSize int64 = 100000

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (total huge, pages never empty) cannot loop forever. The real study catalog is
// in the low hundreds, so this is generous.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (cBioPortal 429 may carry a Retry-After; if present it is honored,
// else the schedule is capped exponential.)
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 404/429/500 plus the total-count header.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for cBioPortal /studies. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its
// hash is stable for the lifetime of the connector.
type Connector struct {
	rest      string // cBioPortal base, e.g. https://www.cbioportal.org/api
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to [1,maxPageSize], and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("cbioportal: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("cbioportal: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = maxPageSize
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
	// Keyword is the cBioPortal `keyword=` filter for a `search` (matches study name
	// and cancer type). Empty for get/resolve and for a no-filter list-all search.
	Keyword string `json:"keyword,omitempty"`
	// IDs is the explicit studyId list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the studyId list is authoritative (total = len(ids) after dedup;
// each id is fetched via /studies/{studyId}). For search it translates the
// normalized filters into ONE cBioPortal `keyword=` value via the same ordered
// rule table FilterSemantics publishes. The forced sortBy=studyId&direction=ASC is
// connector POLICY applied in Retrieve (the same on every request), so there is
// nothing query-specific to inject here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		kw, err := buildKeyword(q.Filters)
		if err != nil {
			// Caller-fixable: an unknown field, wrong operator, or blank value. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("cbioportal: plan: %w", err))
		}
		st.Keyword = kw
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("cbioportal: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateOffset,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and paginates to completion with
// count reconciliation, honoring complete-or-fail. It returns CompleteState only
// when reconcile is on, the total-count header was known and STABLE across the
// walk, no studyId was re-listed, and fetched == total; otherwise BestEffort with
// a reason. NewComplete PANICS on count!=authoritative, so the guards below are
// load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("cbioportal: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	if len(st.IDs) > 0 {
		return c.retrieveByID(gov, st.IDs)
	}
	return c.retrieveSearch(gov, st.Keyword, pageSize)
}

// retrieveSearch walks /studies by pageNumber with the forced studyId:ASC sort,
// reconciling fetched count against the total-count header.
func (c *Connector) retrieveSearch(gov *contract.Governor, keyword string, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown, endKnown bool
		unstable             bool // a studyId re-appeared across pages -> unstable enumeration
		totalMutated         bool // any record-bearing page reported a total != startTotal
	)

	pages := 0
	for pageNum := int64(0); ; pageNum++ {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		page, perr := c.studiesPage(gov, keyword, pageNum, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if pageNum == 0 {
			// The FIRST page's total-count header is the authoritative total; it
			// anchors BOTH start and end (so a known-zero first page is Complete(0,0),
			// not an unknown-end downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal, endKnown = page.total, page.totalKnown
		}
		if len(page.records) == 0 {
			// An empty page terminates the walk. On a SUBSEQUENT (past-the-end) page its
			// echoed total is not a usable continuation, so the end-total is not taken
			// from it — it stays at the last record-bearing page's value.
			break
		}
		endTotal, endKnown = page.total, page.totalKnown
		// Track total stability across EVERY record-bearing page, not just the start/end
		// bookends. An A->B->A round-trip (an intermediate page reporting a DIFFERENT
		// authoritative total that the last record-bearing page then restores) would slip
		// past a bookend-only equality check and falsely Complete; flag any deviation from
		// startTotal so it downgrades to BestEffort (determinism contract point 2).
		if startKnown != page.totalKnown || (page.totalKnown && page.total != startTotal) {
			totalMutated = true
		}
		appendRecords(&raws, seen, page.records, &unstable)
		// Stop the walk once we have collected the whole reported total.
		if page.totalKnown && int64(len(raws)) >= page.total {
			break
		}
		// A short page (fewer than pageSize) with no known total also terminates the
		// walk: there is no further page to fetch.
		if !page.totalKnown && int64(len(page.records)) < pageSize {
			break
		}
	}

	// The records are already in studyId:ASC order from the forced server sort, but
	// re-impose the ascending studyId sort defensively so the emitted order is
	// reproducible regardless of any page-boundary quirk. studyId is the unique
	// SourceAccession, so this is a total order with no tiebreak.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	// stableTotal requires the total to be known and EQUAL on every record-bearing page
	// (not merely the start/end bookends), so an A->B->A round-trip mutation cannot
	// masquerade as stable.
	stableTotal := startKnown && endKnown && startTotal == endTotal && !totalMutated
	switch {
	case c.reconcile && startKnown && !unstable && stableTotal && fetched == startTotal:
		// Reconciled: total known, stable, fully enumerated, fetched matches it.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: total-count header absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: unstable enumeration (a studyId re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		// endTotal can equal startTotal in an A->B->A round-trip (an intermediate page
		// reported a different total that the last record-bearing page restored), so
		// report the start total and that a mutation was observed rather than a bare
		// start->end delta that could read as start->start.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: total-count header mutated mid-walk (start %d, last %d; an intermediate page differed); fetched %d — count not reconciled", startTotal, endTotal, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// retrieveByID fetches /studies/{studyId} per deduped id. The deduped id set is the
// authoritative total (len); a 404 on an id is a known-missing study (skipped), so
// a missing id downgrades to BestEffort rather than failing the whole request.
func (c *Connector) retrieveByID(gov *contract.Governor, ids []string) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("cbioportal: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	raws := make([]contract.RawRecord, 0, len(deduped))
	for _, id := range deduped {
		body, status, err := c.studyByID(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// Missing study upstream: skip it. fetched < authoritative downgrades below.
			continue
		}
		acc, canonical, cerr := canonicalizeStudy(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("cbioportal: get %q: %w", id, cerr)
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Defensive ascending studyId sort (a /studies/{id} walk is in id order already,
	// but re-impose it so emit order never depends on the request order).
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: authoritative,
		RetrievalEndCount:   authoritative,
	}

	fetched := int64(len(raws))
	switch {
	case c.reconcile && fetched == authoritative:
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("cbioportal: fetched %d of %d requested studies (some studyId 404/missing) — count not reconciled", fetched, authoritative)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession/studyId) to raws,
// flagging unstable=true if an id re-appears (a re-listed record across pages
// signals an unstable enumeration; we never count or store it twice).
func appendRecords(raws *[]contract.RawRecord, seen map[string]bool, recs []contract.RawRecord, unstable *bool) {
	for _, rr := range recs {
		if seen[rr.SourceAccession] {
			*unstable = true
			continue
		}
		seen[rr.SourceAccession] = true
		*raws = append(*raws, rr)
	}
}

// --- upstream calls ---------------------------------------------------------

// pageResult is the decoded view of one /studies page: the authoritative total
// (from the total-count HEADER), whether it was present, and the canonicalized
// per-record bytes (already projected to RawRecords keyed by studyId). The total
// is TRANSIENT — header-derived — and never hashed or stored in a RawRecord.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
}

// studiesPage performs ONE pageNumber/pageSize /studies GET under a Governor permit,
// with the forced sortBy=studyId&direction=ASC and projection=SUMMARY. A 404 is an
// honest empty page (the API uses 404 for not-found); the total stays UNKNOWN there.
func (c *Connector) studiesPage(gov *contract.Governor, keyword string, pageNum, pageSize int64) (pageResult, error) {
	q := url.Values{}
	q.Set("pageNumber", strconv.FormatInt(pageNum, 10))
	q.Set("pageSize", strconv.FormatInt(pageSize, 10))
	q.Set("sortBy", forcedSortBy)
	q.Set("direction", forcedDirection)
	q.Set("projection", summaryProjection)
	if keyword != "" {
		q.Set("keyword", keyword)
	}
	u := c.rest + studiesPath + "?" + q.Encode()

	body, status, total, totalKnown, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusNotFound {
		// Honest empty page (the API uses 404 for not-found). Total stays UNKNOWN
		// unless the header was present.
		return pageResult{total: total, totalKnown: totalKnown}, nil
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("cbioportal: studies: unexpected status %d", status)
	}

	// The body is a JSON array of study objects.
	var arr []json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&arr); err != nil {
		return pageResult{}, fmt.Errorf("cbioportal: studies: decode response: %w", err)
	}

	pr := pageResult{total: total, totalKnown: totalKnown}
	pr.records = make([]contract.RawRecord, 0, len(arr))
	for i, raw := range arr {
		acc, canonical, cerr := canonicalizeStudy(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("cbioportal: studies: result[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null array element (shouldn't happen) is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// studyByID performs ONE /studies/{studyId} GET under a Governor permit. The
// verbatim body bytes (canonicalized by the caller) are the RawRecord payload. A
// 404 returns (nil, 404, nil) so the caller skips the missing study and downgrades.
func (c *Connector) studyByID(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + studiesPath + "/" + url.PathEscape(id)
	body, status, _, _, err := c.get(gov, u)
	if err != nil {
		return nil, status, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. cBioPortal specifics: a 404 is
// reported success (a known-zero/known-missing signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped
// backoff); any other 5xx is OutcomeFailed. It returns the body, status, and the
// parsed total-count HEADER (TRANSIENT — drives reconciliation only, never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, int64, bool, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, false, fmt.Errorf("cbioportal: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, false, fmt.Errorf("cbioportal: GET %s: build request: %w", u, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, false, fmt.Errorf("cbioportal: GET %s: transport: %w", u, err)
		}
		payload, status, total, totalKnown, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, false, fmt.Errorf("cbioportal: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, total, totalKnown, nil
		case status == http.StatusNotFound:
			// Missing/zero result: not an error, a known-zero/known-missing signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, total, totalKnown, nil
		case status == http.StatusTooManyRequests:
			// cBioPortal over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, 0, false, fmt.Errorf("cbioportal: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, 0, false, fmt.Errorf("cbioportal: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, 0, false, fmt.Errorf("cbioportal: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// total-count header (value + present flag — the authoritative total, TRANSIENT and
// never hashed), the parsed Retry-After (0 if absent), and any read error. Both
// "total-count" and "x-total-count" are accepted (cBioPortal emits both).
func readBody(resp *http.Response) ([]byte, int, int64, bool, time.Duration, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	total, totalKnown := parseTotalCount(resp.Header)

	var ra time.Duration
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
			ra = time.Duration(secs) * time.Second
		}
	}

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, total, totalKnown, ra, err
	}
	return b, resp.StatusCode, total, totalKnown, ra, nil
}

// parseTotalCount reads the cBioPortal authoritative total from the response
// headers ("total-count", falling back to "x-total-count"). An absent or
// unparseable/negative value yields (0,false) => UNKNOWN (never a spurious 0). The
// header is TRANSIENT and used only to reconcile; it never enters a RawRecord or
// the hash.
func parseTotalCount(h http.Header) (int64, bool) {
	v := h.Get("total-count")
	if v == "" {
		v = h.Get("x-total-count")
	}
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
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

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeStudy extracts the unique studyId and re-emits the study object with
// every object's keys recursively sorted (UseNumber so integer-vs-float survives),
// producing byte-identical output for any key-order permutation of the same logical
// study. A missing/blank studyId is a hard error (every study carries one; without
// it the record is unkeyable). A JSON null element returns ("", nil, nil) so the
// caller skips it.
func canonicalizeStudy(raw []byte) (string, []byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", nil, fmt.Errorf("decode: %w", err)
	}
	if v == nil {
		return "", nil, nil
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf("study is not a JSON object")
	}
	sid, _ := obj["studyId"].(string)
	if sid == "" {
		return "", nil, fmt.Errorf("study is missing the unique \"studyId\" field")
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return sid, buf.Bytes(), nil
}

// encodeCanonical writes v to buf as deterministic JSON: object keys are sorted
// ascending by their raw string bytes, arrays preserve their element order, and
// scalars are emitted via marshalNoEscape (total and deterministic for json.Number,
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

// --- Normalize --------------------------------------------------------------

// studyDoc is the typed view over the STABLE cBioPortal study paths. Decoding into
// a typed struct (NOT a blind map) means key churn outside these paths cannot move
// the logical-record hash. The verbatim canonical Raw (which is hashed) carries the
// full object; these are the projected, queryable fields.
type studyDoc struct {
	StudyID         string       `json:"studyId"`
	Name            string       `json:"name"`
	Description     string       `json:"description"`
	CancerTypeID    string       `json:"cancerTypeId"`
	PublicStudy     *bool        `json:"publicStudy"`
	PMID            string       `json:"pmid"`
	Citation        string       `json:"citation"`
	Groups          string       `json:"groups"`
	Status          *json.Number `json:"status"`
	ImportDate      string       `json:"importDate"`
	AllSampleCount  *json.Number `json:"allSampleCount"`
	ReferenceGenome string       `json:"referenceGenome"`
	CancerType      *cancerType  `json:"cancerType"`
}

// cancerType is the curated cancerType sub-block (the study's cancer-type ontology
// node). Projected verbatim so an agent can filter on the human-readable type.
type cancerType struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	ShortName      string `json:"shortName"`
	Parent         string `json:"parent"`
	DedicatedColor string `json:"dedicatedColor"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE study paths plus the curated
// cancerType block, carries the verbatim canonical Raw as SourceNative, sorts every
// emitted slice by a Raw-derived key, and reads no clock, no map order, and no
// pagination state. It is 1:1 record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending studyId sort so the emitted order is a pure function of the
	// Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		var d studyDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("cbioportal: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"study_id":         d.StudyID,
			"name":             emptyToNil(d.Name),
			"description":      emptyToNil(d.Description),
			"cancer_type_id":   emptyToNil(d.CancerTypeID),
			"pmid":             emptyToNil(d.PMID),
			"citation":         emptyToNil(d.Citation),
			"groups":           emptyToNil(d.Groups),
			"import_date":      emptyToNil(d.ImportDate),
			"reference_genome": emptyToNil(d.ReferenceGenome),
			"public_study":     boolOrNil(d.PublicStudy),
			"status":           numberOrNil(d.Status),
			"all_sample_count": numberOrNil(d.AllSampleCount),
		}
		if d.CancerType != nil {
			ct := map[string]any{
				"id":              emptyToNil(d.CancerType.ID),
				"name":            emptyToNil(d.CancerType.Name),
				"short_name":      emptyToNil(d.CancerType.ShortName),
				"parent":          emptyToNil(d.CancerType.Parent),
				"dedicated_color": emptyToNil(d.CancerType.DedicatedColor),
			}
			fields["cancer_type"] = ct
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// A study record carries sample COUNTS (all_sample_count) — a dimensionless
			// count, not a measured physical quantity — so there is no physical unit to
			// stamp; Units is intentionally empty.
		})
	}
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
// order-stable function of the canonicalized Raw bodies. cBioPortal's study objects
// carry an importDate, but it is per-record content (not a global release), so the
// watermark is a digest over the studyId-sorted "studyId\n<sha256(raw)>\n" lines.
// It reads no clock and no map order, so the snapshot SourceVersion Verify
// re-derives from the stored bytes is stable. An empty set yields "".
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

// dedupNonEmpty de-duplicates the get/resolve studyId list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty studyId")
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, nil
}

// emptyToNil maps an empty string to nil so a missing field becomes an explicit
// canon null rather than a present empty string.
func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// numberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing field becomes an explicit canon null rather than a spurious
// zero. An empty json.Number ("") is treated as absent.
func numberOrNil(n *json.Number) any {
	if n == nil || *n == "" {
		return nil
	}
	return *n
}

// boolOrNil returns the bool when present, else nil (an absent boolean is canon
// null, never a spurious false).
func boolOrNil(b *bool) any {
	if b == nil {
		return nil
	}
	return *b
}

// --- keyword construction ----------------------------------------------------

// buildKeyword translates the normalized filters into a single cBioPortal
// `keyword=` value using the same ordered rule table FilterSemantics publishes. The
// /studies endpoint exposes ONE server-side text filter (keyword, which matches
// study name and cancer type), so every supported filter field maps to it. Zero
// filters is a valid LIST-ALL search (empty keyword); MORE than one filter, an
// unknown field, a wrong operator, or a blank value are HARD errors so a caller's
// filter is never silently dropped.
func buildKeyword(filters []contract.Filter) (string, error) {
	if len(filters) == 0 {
		return "", nil // list-all: no keyword
	}
	if len(filters) != 1 {
		return "", fmt.Errorf("cbioportal: search supports at most one filter (the /studies keyword filter); got %d", len(filters))
	}
	f := filters[0]
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	r, ok := byField[f.Field]
	if !ok {
		return "", fmt.Errorf("cbioportal: unknown filter field %q", f.Field)
	}
	if f.Operator != r.Op {
		return "", fmt.Errorf("cbioportal: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
	}
	if f.Value == "" {
		return "", fmt.Errorf("cbioportal: filter field %q requires a non-empty value", f.Field)
	}
	return f.Value, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to the
// cBioPortal /studies keyword filter. The slice order is load-bearing: the
// semantics Hash is computed over json.Marshal of the ordered slice, NEVER a Go map
// (which would leak iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // cBioPortal query parameter the field maps to
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// All fields map to the single /studies `keyword=` text filter (which matches study
// name and cancer type), reflecting the one server-side filter the endpoint exposes.
func defaultRules() []rule {
	return []rule{
		{Field: "keyword", Op: "eq", Param: "keyword", Type: "string"},
		{Field: "name", Op: "eq", Param: "keyword", Type: "string"},
		{Field: "cancer_type", Op: "eq", Param: "keyword", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the cBioPortal web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("cbioportal: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField
// list. It is derived from the same ordered slice so it never leaks map order.
func rulesToFields(rules []rule) []contract.SemanticField {
	out := make([]contract.SemanticField, 0, len(rules))
	for _, r := range rules {
		out = append(out, contract.SemanticField{
			Name:      r.Field,
			Type:      r.Type,
			Operators: []string{r.Op},
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
