// Package clinicaltrials is the ClinicalTrials.gov API v2 connector for the
// "clinical_trials" domain over the public registry of human clinical studies. It
// is a CURSOR (opaque pageToken/nextPageToken) archetype — closest sibling in
// mechanics is uniprot's cursor walk, but the continuation token here is a BODY
// field (nextPageToken) and the authoritative total is a BODY field (totalCount),
// not a response header.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// ClinicalTrials.gov-specific deltas:
//   - Endpoint: GET /studies (search) and GET /studies/{nctId} (single study). The
//     per-record id is the nctId (e.g. NCT01234567) at the path
//     protocolSection.identificationModule.nctId. SourceAccession = nctId.
//   - Total: the body field totalCount, returned only when countTotal=true is set.
//     It is authoritative. An absent/unparseable totalCount is UNKNOWN (never 0),
//     so we never falsely Complete(0,0).
//   - IMPOSED SORT — TWO-PART. The API CANNOT sort by NCTId (it rejects it:
//     "Unsupported sort field type: nct"); only date/numeric fields are sortable.
//     So the server-side sort (sort=LastUpdatePostDate:desc) is forced ONLY to make
//     the cursor WALK well-defined and reproducible against a pinned snapshot — it
//     is NOT a total order over nctId (dates collide). The connector therefore ALSO
//     applies a deterministic CLIENT-SIDE ascending sort by nctId before emit, which
//     IS a total order (nctId is unique). Normalize emits in nctId order too. This
//     is exactly the contract's "else applied client-side over a Raw-derived key".
//   - Pagination: an OPAQUE pageToken cursor. The first page sends no pageToken;
//     each page returns nextPageToken; the walk continues until nextPageToken is
//     empty/absent. The token is TRANSIENT — it drives the walk only and is NEVER
//     stored in a RawRecord or hashed.
//   - Canonicalized Raw: each study object's verbatim bytes are re-serialized with
//     EVERY object's keys recursively sorted (UseNumber, array order preserved)
//     before storage, so any key-order permutation of the same study is byte-
//     identical. The connector-local canonicalizeJSON (copied, not shared) is what
//     is stored as RawRecord.Raw, content-addressed, hashed, and re-derived by Verify.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, totalCount was KNOWN and
//     STABLE across the whole walk, no nctId was re-listed across pages, and fetched
//     == totalCount. Any shortfall, unknown/mutated total, a re-listed nctId
//     (deduped + downgraded), or a walk that stopped short -> BestEffort with a
//     specific reason. NewComplete PANICS on count!=authoritative, so the guards in
//     Retrieve are load-bearing. get/resolve by id: fetch each nctId, authoritative
//     total = len(ids); a 404 single-study is missing -> skip + downgrade.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (honors Retry-After if
//     present); 404 on a single-study get -> missing (skip/downgrade); any other 5xx
//     -> OutcomeFailed + hard error. A 400 on a search is a caller-fixable bad query
//     -> contract.UnsatisfiableQuery (422), not a 500.
//   - Auth: none. License: US NIH/NLM public domain -> CC0-1.0.
package clinicaltrials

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
const sourceID = "clinicaltrials"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "clinical_trials/1.0.0"

// studiesPath is the ClinicalTrials.gov v2 studies search endpoint, relative to the rest base.
const studiesPath = "/studies"

// forcedSort is the imposed server-side WALK order. ClinicalTrials.gov v2 cannot
// sort by NCTId (it rejects type "nct"); only date/numeric fields are sortable, and
// none of those is a total order over nctId. So this sort exists ONLY to make the
// cursor walk well-defined and reproducible against a pinned snapshot — the TOTAL
// order is imposed client-side by an ascending nctId sort before emit.
const forcedSort = "LastUpdatePostDate:desc"

// maxPageSize is the ClinicalTrials.gov v2 hard cap on pageSize (1000). Over-large
// values are silently clamped upstream, so we clamp to it ourselves.
const maxPageSize int64 = 1000

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (total huge, nextPageToken never empty, or a cyclic token) cannot loop forever.
// The whole registry is < ~600k studies, so at page size 1000 a real walk is
// < ~600 pages; this is generous.
const hardPageCap = 1 << 20

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. A 429 may carry a Retry-After, which is honored; otherwise the schedule
// is capped exponential. The sleep is the only time-dependent call and never
// influences the hash.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake
// keys fixtures by method+URL and synthesizes 400/404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for ClinicalTrials.gov v2. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // base, e.g. https://clinicaltrials.gov/api/v2
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the [1,1000] cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("clinicaltrials: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("clinicaltrials: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
	// Query holds the resolved search query parameters (one of query.term /
	// query.cond / ...) for a `search`, in the API's parameter form. Empty for
	// get/resolve.
	Query map[string]string `json:"query,omitempty"`
	// IDs is the explicit nctId list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the nctId list is authoritative (total = len(ids) after dedup;
// each id is fetched via /studies/{nctId}). For search it translates the normalized
// filters into the ClinicalTrials.gov query.* parameters via the same ordered rule
// table FilterSemantics publishes. The forced sort + countTotal are connector
// POLICY applied identically on every request in Retrieve, so there is nothing
// query-specific to inject here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		params, err := buildQueryParams(q.Filters)
		if err != nil {
			// Caller-fixable: search requires exactly one supported filter. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("clinicaltrials: plan: %w", err))
		}
		st.Query = params
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("clinicaltrials: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateToken,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and walks the nextPageToken
// cursor to completion with count reconciliation, honoring complete-or-fail. It
// returns CompleteState only when reconcile is on, totalCount was KNOWN and STABLE
// across the walk, no nctId was re-listed, and fetched == totalCount; otherwise
// BestEffort with a reason. NewComplete PANICS on count!=authoritative, so the
// guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("clinicaltrials: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	if len(st.IDs) > 0 {
		return c.retrieveByID(gov, st)
	}
	return c.retrieveSearch(gov, st, pageSize)
}

// retrieveByID fetches one /studies/{nctId} per DISTINCT requested id. The deduped
// id list IS the authoritative set, so its count is always known. A caller-supplied
// duplicate id is benign (deduped, still Complete over the distinct set); a 404 for
// an id is a missing study (skipped -> fetched < authoritative -> BestEffort).
func (c *Connector) retrieveByID(gov *contract.Governor, st planSteps) (contract.RecordSet, contract.Completeness, error) {
	ids, derr := dedupNonEmpty(st.IDs)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("clinicaltrials: retrieve: %w", derr))
	}
	authoritative := int64(len(ids))

	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, gerr := c.getStudy(gov, id)
		if gerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, gerr
		}
		if status == http.StatusNotFound {
			// Missing study upstream; skip it. fetched < authoritative downgrades below.
			continue
		}
		if status == http.StatusBadRequest {
			// Caller-fixable: the API rejected this id as malformed (not a valid
			// nctId). A bad get/resolve id is the caller's to fix -> 422, never a
			// hard 500 (mirrors the search path's bad-filter handling and audit #2).
			return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("clinicaltrials: get %q: rejected as a malformed identifier (status 400)", id))
		}
		acc, canonical, cerr := canonicalizeStudy(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("clinicaltrials: get %q: %w", id, cerr)
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Impose the total order: ascending nctId (unique => no tiebreak needed).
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
	case st.Reconcile && fetched == authoritative:
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: fetched %d of %d requested nctIds (some missing/404) — count not reconciled", fetched, authoritative)), nil
	}
}

// retrieveSearch walks the nextPageToken cursor: the first page sends no pageToken
// and (with countTotal=true) carries the authoritative totalCount; each subsequent
// page is requested with the previous page's nextPageToken. The token is TRANSIENT
// — it is followed verbatim and never stored in a RawRecord or hashed. The walk is
// BOUNDED (hard page cap + a total-derived budget + a token-cycle guard) so a
// runaway/cyclic token can never hang Retrieve.
func (c *Connector) retrieveSearch(gov *contract.Governor, st planSteps, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		seenTokens           = make(map[string]bool) // cursor-cycle guard over pageTokens
		startTotal, endTotal int64
		startKnown           bool
		totalMutated         bool  // ANY page after page 0 diverged from page 0's total (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		unstable             bool  // an nctId re-appeared across pages -> unstable enumeration
		walkTruncated        bool
		truncReason          string
	)

	pageBudget := hardPageCap
	token := "" // first page sends no pageToken
	for pages := 0; ; pages++ {
		if pages >= pageBudget {
			walkTruncated = true
			truncReason = fmt.Sprintf("clinicaltrials: cursor walk exceeded its %d-page budget (authoritative total=%d, page size=%d) — runaway/non-terminating pageToken", pageBudget, startTotal, pageSize)
			break
		}
		if token != "" {
			if seenTokens[token] {
				walkTruncated = true
				truncReason = fmt.Sprintf("clinicaltrials: pageToken revisited after %d pages — non-terminating (cyclic) cursor", pages)
				break
			}
			seenTokens[token] = true
		}

		page, perr := c.searchPage(gov, st.Query, token, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		if pages == 0 {
			// The FIRST page's totalCount is the authoritative total; it anchors BOTH
			// start and end (so a known-zero first page is Complete(0,0), not an
			// unknown-end downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
			if page.totalKnown && page.total > 0 {
				// A total-derived page budget (+2 margin for a slightly-growing index),
				// used only when below the hard cap. Guarding on the QUOTIENT before
				// adding the margin means the addition cannot overflow.
				if q := page.total / pageSize; q < int64(hardPageCap) {
					pageBudget = int(q) + 2
				}
			}
		} else {
			// Latch a divergence as it is OBSERVED so an A->B->A mutation (an interior
			// page reports a different total, then a later page reverts to page 0's) is
			// still caught — comparing only page 0 against the final page would miss it.
			// startKnown is always true here in practice once we are past page 0 with a
			// known start, but an UNKNOWN total on any later page is also a divergence.
			if !page.totalKnown || !startKnown || page.total != startTotal {
				if !totalMutated {
					totalMutated = true
					if page.totalKnown {
						mutatedTo = page.total
					} else {
						mutatedTo = -1 // a later page dropped the total entirely
					}
				}
			}
		}
		// endTotal reports the LATEST observed total (RetrievalEndCount only); it is NOT
		// used for stability — totalMutated is, so the whole-walk divergence survives a
		// revert on a later (e.g. empty trailing) page.
		endTotal = page.total

		appendRecords(&raws, seen, page.records, &unstable)

		// Stop as soon as the distinct set covers the authoritative total.
		if page.totalKnown && int64(len(raws)) >= page.total {
			break
		}
		// The walk ends when there is no continuation token.
		if page.nextToken == "" {
			break
		}
		token = page.nextToken
	}

	// IMPOSED TOTAL ORDER: ascending nctId. The server walk order
	// (LastUpdatePostDate:desc) is NOT a total order over nctId, so this client-side
	// re-sort is load-bearing — nctId is the unique SourceAccession, so it is a total
	// order with no tiebreak, and the emitted order is reproducible regardless of
	// page boundaries.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	// Total stability is tracked across the WHOLE walk (totalMutated), not by comparing
	// page 0 to the final page — so an A->B->A revert on a later page is still unstable.
	stableTotal := startKnown && !totalMutated

	switch {
	case st.Reconcile && startKnown && !unstable && !walkTruncated && stableTotal && fetched == startTotal:
		// Reconciled: total known, stable across the (bounded, re-list-free) walk, and
		// every record fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: totalCount absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case walkTruncated:
		return rs, contract.NewBestEffort(fetched, truncReason), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: unstable enumeration (an nctId re-listed across pages); fetched %d distinct — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: totalCount mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("clinicaltrials: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// appendRecords appends de-duplicated records (by nctId) to raws, flagging
// unstable=true if an nctId re-appears (a re-listed study across pages signals an
// unstable enumeration; we never count or store it twice).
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

// pageResult is the decoded view of one search page: the authoritative totalCount,
// whether it was reported, the canonicalized per-record bytes (already projected to
// RawRecords), and the nextPageToken cursor (empty if none). The cursor is
// TRANSIENT and never hashed.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	nextToken  string
}

// searchPage performs ONE /studies search GET under a Governor permit, with the
// forced sort and countTotal=true. The first page carries no pageToken; subsequent
// pages carry the previous page's nextPageToken. A 400 is a caller-fixable bad query
// (-> UnsatisfiableQuery / 422); 429/5xx routing is the shared rule.
func (c *Connector) searchPage(gov *contract.Governor, queryParams map[string]string, token string, pageSize int64) (pageResult, error) {
	q := url.Values{}
	// Deterministic param assembly: the caller's query.* filters, then the forced
	// policy params. url.Values.Encode sorts keys, so the final URL is stable.
	for k, v := range queryParams {
		q.Set(k, v)
	}
	q.Set("countTotal", "true")
	q.Set("sort", forcedSort)
	q.Set("pageSize", strconv.FormatInt(pageSize, 10))
	if token != "" {
		q.Set("pageToken", token)
	}
	u := c.rest + studiesPath + "?" + q.Encode()

	body, status, _, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusBadRequest {
		// A 400 on a search is a caller-fixable bad query (unknown param, malformed
		// value). Surface it as UnsatisfiableQuery (422), never a 500.
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("clinicaltrials: search: upstream rejected the query (400): %s", strings.TrimSpace(string(body))))
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("clinicaltrials: search: unexpected status %d", status)
	}

	// Decode totalCount + the raw study objects. UseNumber so the total surfaces
	// loudly rather than truncating, and so record numbers survive into canon.
	var env struct {
		TotalCount    *json.Number      `json:"totalCount"`
		Studies       []json.RawMessage `json:"studies"`
		NextPageToken string            `json:"nextPageToken"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("clinicaltrials: search: decode response: %w", err)
	}

	pr := pageResult{nextToken: env.NextPageToken}
	if env.TotalCount != nil {
		if v, perr := strconv.ParseInt(env.TotalCount.String(), 10, 64); perr == nil && v >= 0 {
			pr.total, pr.totalKnown = v, true
		}
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Studies))
	for i, raw := range env.Studies {
		acc, canonical, cerr := canonicalizeStudy(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("clinicaltrials: search: study[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null study element (shouldn't happen) is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// getStudy fetches one /studies/{nctId} body under a Governor permit. It returns the
// verbatim body bytes (the RawRecord source), the HTTP status, and any error. A 404
// returns (nil, 404, nil) so the caller can skip the missing study and downgrade
// (throttle/failure routing is the shared rule).
func (c *Connector) getStudy(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + studiesPath + "/" + url.PathEscape(id)
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return nil, 0, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. ClinicalTrials.gov specifics: a 404
// is reported success (a missing-study/zero signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// a 400 is returned to the caller (success outcome — it is a query problem, not an
// outage); any other 5xx is OutcomeFailed. It returns the body, status, and any
// Retry-After (TRANSIENT — never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, time.Duration, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("clinicaltrials: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("clinicaltrials: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("clinicaltrials: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("clinicaltrials: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusNotFound:
			// Missing study: not an error, a known-zero/skip signal.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query. NOT an outage — report success so the breaker
			// does not trip on a user's malformed filter; the caller maps it to 422.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusTooManyRequests:
			// Over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, retryAfter, fmt.Errorf("clinicaltrials: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("clinicaltrials: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("clinicaltrials: GET %s: unexpected status %d", u, status)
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
		if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs >= 0 {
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

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeStudy extracts the nctId and produces the canonicalized Raw for one
// study object. It returns (nctId, canonicalBytes, nil). A JSON null element returns
// ("", nil, nil): the caller skips it. A study missing the nctId is a hard error
// (every study carries one at protocolSection.identificationModule.nctId; without
// it the record is unkeyable).
func canonicalizeStudy(raw []byte) (string, []byte, error) {
	acc, err := extractNCTID(raw)
	if err != nil {
		return "", nil, err
	}
	canonical, err := canonicalizeJSON(raw)
	if err != nil {
		return "", nil, fmt.Errorf("canonicalize %q: %w", acc, err)
	}
	if canonical == nil {
		return "", nil, nil
	}
	return acc, canonical, nil
}

// canonicalizeJSON decodes one study object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively sorted,
// producing byte-identical output for any key-order permutation of the same logical
// record. ClinicalTrials.gov serializes nested protocol/results modules whose object
// key order is not a contractual stability guarantee, so hashing the verbatim body
// could churn the snapshot; the canonical form is what is stored as RawRecord.Raw,
// content-addressed, hashed, and re-derived by Verify. (Connector-local copy, NOT
// shared across connectors and NOT added to engine/.)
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
// string, bool, nil). Connector-local, dependency-free canonicalizer.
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
// newline trimmed, so it is a drop-in for json.Marshal inside the canonicalizer that
// does not rewrite <, >, & in string values/keys.
func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// extractNCTID reads the unique nctId from a study object at
// protocolSection.identificationModule.nctId. It is the SourceAccession. A missing/
// blank nctId is a hard error (every study carries one; without it the record is
// unkeyable).
func extractNCTID(raw []byte) (string, error) {
	var probe struct {
		ProtocolSection struct {
			IdentificationModule struct {
				NCTID string `json:"nctId"`
			} `json:"identificationModule"`
		} `json:"protocolSection"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return "", fmt.Errorf("decode nctId: %w", err)
	}
	if probe.ProtocolSection.IdentificationModule.NCTID == "" {
		return "", fmt.Errorf("study is missing protocolSection.identificationModule.nctId")
	}
	return probe.ProtocolSection.IdentificationModule.NCTID, nil
}

// --- Normalize --------------------------------------------------------------

// studyDoc is the typed view over the STABLE ClinicalTrials.gov study paths.
// Decoding into a typed struct (NOT a blind map) means key churn outside these
// paths cannot move the logical-record hash. The rich module prose (eligibility,
// outcomes, ...) stays in the verbatim canonical Raw (which is hashed) but is not
// re-emitted as projected fields.
type studyDoc struct {
	ProtocolSection struct {
		IdentificationModule struct {
			NCTID         string `json:"nctId"`
			BriefTitle    string `json:"briefTitle"`
			OfficialTitle string `json:"officialTitle"`
			Acronym       string `json:"acronym"`
			Organization  struct {
				FullName string `json:"fullName"`
			} `json:"organization"`
		} `json:"identificationModule"`
		StatusModule struct {
			OverallStatus      string `json:"overallStatus"`
			StudyFirstPostDate struct {
				Date string `json:"date"`
			} `json:"studyFirstPostDateStruct"`
			LastUpdatePostDate struct {
				Date string `json:"date"`
			} `json:"lastUpdatePostDateStruct"`
		} `json:"statusModule"`
		DesignModule struct {
			StudyType      string   `json:"studyType"`
			Phases         []string `json:"phases"`
			EnrollmentInfo struct {
				Count json.Number `json:"count"`
				Type  string      `json:"type"`
			} `json:"enrollmentInfo"`
		} `json:"designModule"`
		ConditionsModule struct {
			Conditions []string `json:"conditions"`
		} `json:"conditionsModule"`
		ArmsInterventionsModule struct {
			Interventions []struct {
				Name string `json:"name"`
			} `json:"interventions"`
		} `json:"armsInterventionsModule"`
	} `json:"protocolSection"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE study paths, carries the verbatim
// canonical Raw as SourceNative, sorts every emitted slice by a Raw-derived key, and
// reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d studyDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("clinicaltrials: normalize %q: %w", rr.SourceAccession, err)
		}
		idm := d.ProtocolSection.IdentificationModule
		sm := d.ProtocolSection.StatusModule
		dm := d.ProtocolSection.DesignModule

		// Conditions and intervention names emitted as SORTED []string (order is
		// Raw-derived, never source- or map-order dependent).
		conditions := append([]string(nil), d.ProtocolSection.ConditionsModule.Conditions...)
		sort.Strings(conditions)
		interventions := make([]string, 0, len(d.ProtocolSection.ArmsInterventionsModule.Interventions))
		for _, iv := range d.ProtocolSection.ArmsInterventionsModule.Interventions {
			if iv.Name != "" {
				interventions = append(interventions, iv.Name)
			}
		}
		sort.Strings(interventions)
		phases := append([]string(nil), dm.Phases...)
		sort.Strings(phases)

		fields := map[string]any{
			"nct_id":                idm.NCTID,
			"brief_title":           emptyToNil(idm.BriefTitle),
			"official_title":        emptyToNil(idm.OfficialTitle),
			"acronym":               emptyToNil(idm.Acronym),
			"lead_sponsor":          emptyToNil(idm.Organization.FullName),
			"overall_status":        emptyToNil(sm.OverallStatus),
			"study_first_post_date": emptyToNil(sm.StudyFirstPostDate.Date),
			"last_update_post_date": emptyToNil(sm.LastUpdatePostDate.Date),
			"study_type":            emptyToNil(dm.StudyType),
			"enrollment_count":      jsonNumberOrNil(dm.EnrollmentInfo.Count),
			"enrollment_type":       emptyToNil(dm.EnrollmentInfo.Type),
		}
		addStrings(fields, "conditions", conditions)
		addStrings(fields, "interventions", interventions)
		addStrings(fields, "phases", phases)

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// enrollment_count is a participant COUNT (a dimensionless cardinality),
			// not a measured physical quantity — so it carries the unit "count" to make
			// explicit that a bare number is a count, never an unstamped measurement.
			Units: map[string]string{
				"enrollment_count": "count",
			},
		})
	}
	// Emit in nctId order so the normalized slice order is Raw-derived and stable.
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

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE, order-stable
// function of the canonicalized Raw bodies. ClinicalTrials.gov has no single
// per-query release watermark in the body, so (as with openFDA) the version is a
// digest over the nctId-sorted "nctId\n<sha256(raw)>\n" lines. It reads no clock and
// no map order. An empty set yields "" (no records, no version).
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

// dedupNonEmpty de-duplicates the get/resolve nctId list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty nctId")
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

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing field becomes an explicit canon null rather than a spurious
// zero. An empty json.Number ("") is treated as absent.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// addStrings adds a []string field only when non-empty (a missing array is absent,
// not an empty []). The caller pre-sorts so the order is Raw-derived.
func addStrings(fields map[string]any, key string, vals []string) {
	if len(vals) == 0 {
		return
	}
	fields[key] = append([]string(nil), vals...)
}

// --- query construction ------------------------------------------------------

// buildQueryParams translates the normalized filters into ClinicalTrials.gov v2
// query.* parameters using the same ordered rule table FilterSemantics publishes.
// Each filter maps one normalized field to one query.* param; an unknown field, a
// wrong operator, or a blank value is a HARD error so a caller's filter is never
// silently dropped. Multiple filters AND together (distinct query.* params are
// AND-combined upstream); two filters on the SAME param are rejected (a caller
// ambiguity). Zero filters is rejected (a bare match-all is not a meaningful query
// against a ~600k-row registry).
func buildQueryParams(filters []contract.Filter) (map[string]string, error) {
	if len(filters) == 0 {
		return nil, fmt.Errorf("clinicaltrials: search requires at least one filter")
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	params := make(map[string]string, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return nil, fmt.Errorf("clinicaltrials: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return nil, fmt.Errorf("clinicaltrials: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return nil, fmt.Errorf("clinicaltrials: filter field %q requires a non-empty value", f.Field)
		}
		if _, dup := params[r.Param]; dup {
			return nil, fmt.Errorf("clinicaltrials: two filters map to the same query parameter %q", r.Param)
		}
		params[r.Param] = f.Value
	}
	return params, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a
// ClinicalTrials.gov query.* parameter. The slice order is load-bearing: the
// semantics Hash is computed over json.Marshal of the ordered slice, NEVER a Go map
// (which would leak iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // ClinicalTrials.gov query parameter
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The
// fields map to ClinicalTrials.gov v2 query.* search parameters.
func defaultRules() []rule {
	return []rule{
		{Field: "term", Op: "contains", Param: "query.term", Type: "string"},
		{Field: "condition", Op: "contains", Param: "query.cond", Type: "string"},
		{Field: "intervention", Op: "contains", Param: "query.intr", Type: "string"},
		{Field: "sponsor", Op: "contains", Param: "query.spons", Type: "string"},
		{Field: "location", Op: "contains", Param: "query.locn", Type: "string"},
		{Field: "title", Op: "contains", Param: "query.titles", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the ClinicalTrials.gov web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("clinicaltrials: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list.
// It is derived from the same ordered slice so it never leaks map order.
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
