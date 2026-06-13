// Package openfda is the openFDA (api.fda.gov) connector for the "drug_labels"
// domain over the Elasticsearch-backed drug/label endpoint (Structured Product
// Labels). It is an offset-JSON archetype (closest sibling: pubchem): one search
// returns meta.results.total + a page of result objects, walked by skip/limit.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// openFDA-specific deltas:
//   - Endpoint: drug/label. The per-record "id" is the unique SPL document id
//     (one row per label version; "set_id" groups versions). SourceAccession = id.
//   - Total: meta.results.total — a BODY field, authoritative. A 404 (NOT_FOUND)
//     is an honest zero, never an error; total absent/unparseable is UNKNOWN
//     (never 0), so we never falsely Complete(0,0).
//   - IMPOSED SORT: forced server-side sort=id:asc. "id" is unique, so id:asc is a
//     TOTAL order — no client-side tiebreak is needed and the walk/emit order is
//     reproducible.
//   - Pagination: offset skip/limit (limit<=1000, skip<=25000), so the offset
//     window reaches skip(25000)+limit(1000) = 26000 records. Beyond that openFDA
//     offers search_after deep-pagination: the cursor arrives in the Link header
//     (rel="next") and is TRANSIENT — it is used only to drive the walk and is
//     NEVER hashed, never stored in a RawRecord. With the forced id:asc sort the
//     search_after walk is itself reproducible.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, total is known and was
//     STABLE across the walk, the set was fully enumerated (offset window or
//     search_after to exhaustion), and fetched == total. Any shortfall, an
//     unknown/mutated total, or a non-enumerable set (search_after disabled and
//     total > 26000) -> BestEffort with a reason. NewComplete PANICS on
//     count!=authoritative, so the guards in Retrieve are load-bearing.
//   - Canonicalized Raw: openFDA is Elasticsearch; nested-object key order in the
//     _source JSON is not contractually stable, so each record's verbatim object
//     bytes are re-serialized with recursively sorted keys (UseNumber, preserving
//     integer-vs-float) before storage. Byte-identical for any key-order
//     permutation of the same logical record.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (no Retry-After
//     assumed); 404 -> known-zero; any other 5xx -> OutcomeFailed + hard error.
//   - Auth: none (no API key; ~240 req/min per IP unauthenticated).
package openfda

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
const sourceID = "openfda"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "drug_labels/1.0.0"

// endpointPath is the openFDA drug/label search endpoint, relative to the rest base.
const endpointPath = "/drug/label.json"

// forcedSort is the imposed server-side total ordering. "id" is the unique SPL
// document id, so id:asc totally orders the result set — the single param that
// makes BOTH the offset walk and the search_after walk reproducible.
const forcedSort = "id:asc"

// maxLimit is openFDA's hard cap on the limit= page size.
const maxLimit int64 = 1000

// maxSkip is openFDA's hard cap on the skip= offset. The offset-paginable window
// is therefore maxSkip+maxLimit records; beyond it, deep pagination needs
// search_after (the Link-header cursor).
const maxSkip int64 = 25000

// offsetWindow is the largest result-set size fully enumerable by skip/limit
// alone: the last page starts at skip=maxSkip and returns up to maxLimit rows.
const offsetWindow = maxSkip + maxLimit // 26000

// hardPageCap is an absolute backstop on pages walked (offset or search_after) so
// a pathological upstream (total huge, pages never empty) cannot loop forever. A
// real drug/label set is < ~200k records, so this is generous.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (openFDA 429 carries no assumed Retry-After, so the schedule is capped
// exponential; if a Retry-After IS present we honor it.)
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for openFDA drug/label. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its
// hash is stable for the lifetime of the connector.
type Connector struct {
	rest      string // openFDA base, e.g. https://api.fda.gov
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to openFDA's [1,1000] limit
// cap, and precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("openfda: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("openfda: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxLimit {
		ps = maxLimit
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
	// SearchExpr is the openFDA `search=` expression for a `search`, e.g.
	// `openfda.brand_name:"aspirin"`. Empty for get/resolve.
	SearchExpr string `json:"search_expr,omitempty"`
	// IDs is the explicit SPL id list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the id list is authoritative (total = len(ids) after dedup; the
// query is by `id:(...)`). For search it translates the normalized filters into
// ONE openFDA `search=` expression via the same ordered rule table FilterSemantics
// publishes. The forced sort=id:asc is connector POLICY applied in Retrieve (it is
// the same on every request), so there is nothing query-specific to inject here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		expr, err := buildSearchExpr(q.Filters)
		if err != nil {
			// Caller-fixable: search requires exactly one non-empty filter. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("openfda: plan: %w", err))
		}
		st.SearchExpr = expr
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("openfda: plan: marshal steps: %w", err)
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
// when reconcile is on, meta.results.total was known and STABLE across the walk,
// the set was fully enumerated, and fetched == total; otherwise BestEffort with a
// reason. NewComplete PANICS on count!=authoritative, so the guards below are
// load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("openfda: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxLimit {
		pageSize = c.pageSize
	}

	// Resolve the `search=` expression. For get/resolve we synthesize an
	// id:(... OR ...) expression over the deduped id list; that id set is the
	// authoritative total (len), and the result is reconcilable Complete.
	searchExpr := st.SearchExpr
	var getTotal int64 = -1 // -1 = not a get/resolve; >=0 = authoritative len(ids)
	if len(st.IDs) > 0 {
		ids, derr := dedupNonEmpty(st.IDs)
		if derr != nil {
			// Caller-fixable: a blank get/resolve id. 422.
			return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("openfda: retrieve: %w", derr))
		}
		searchExpr = buildIDSearchExpr(ids)
		getTotal = int64(len(ids))
	}

	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown, endKnown bool
		usedSearchAfter      bool
		unstable             bool  // a record id re-appeared across pages -> unstable enumeration
		notEnumerable        bool  // total > offset window and search_after not available
		totalMutated         bool  // ANY page after page 0 diverged from page 0's total (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
	)
	// trackTotal latches a whole-walk divergence as it is OBSERVED on any page after
	// page 0, so an A->B->A mutation (an interior page reports a different total, then a
	// later page reverts to page 0's) is still caught — comparing only page 0 against
	// the final page (the old bookend check) would miss it. An UNKNOWN total on a later
	// page is also a divergence.
	trackTotal := func(p pageResult) {
		if !p.totalKnown || !startKnown || p.total != startTotal {
			if !totalMutated {
				totalMutated = true
				if p.totalKnown {
					mutatedTo = p.total
				} else {
					mutatedTo = -1 // a later page dropped the total entirely
				}
			}
		}
	}

	// Walk the offset window first (skip/limit). The first page also carries the
	// authoritative meta.results.total (start) and the search_after cursor.
	cursor := ""
	pages := 0
	for skip := int64(0); ; skip += pageSize {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		// The offset window is exhausted once skip would exceed maxSkip. If more
		// records remain (total > collected), continue with search_after.
		if skip > maxSkip {
			break
		}
		page, perr := c.searchPage(gov, searchExpr, skip, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if skip == 0 {
			// The FIRST page's meta.results.total is the authoritative total; it
			// anchors BOTH start and end (so a known-zero first page is Complete(0,0),
			// not an unknown-end downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal, endKnown = page.total, page.totalKnown
		}
		if len(page.records) == 0 {
			// An empty page terminates the offset walk. On a SUBSEQUENT (past-the-end)
			// page its echoed meta/total and any cursor are not a usable continuation,
			// so neither the end-total, the cursor, NOR the total-mutation tracker is
			// taken from it — all stay at the last record-bearing page's values.
			break
		}
		if skip != 0 {
			// Latch a whole-walk divergence as it is observed on a record-bearing page
			// (A->B->A caught). A trailing empty page is excluded above so its echoed
			// total cannot spuriously trip the mutation latch.
			trackTotal(page)
		}
		endTotal, endKnown = page.total, page.totalKnown
		cursor = page.nextCursor // only a record-bearing page yields a usable cursor
		appendRecords(&raws, seen, page.records, &unstable)
		// We deliberately do NOT stop early at len(raws) >= total: the offset window is
		// DRAINED to exhaustion (an empty page, or the skip>maxSkip cap). An under-
		// reported total that a later record-bearing page exceeds — or an A->B->A total
		// mutation on a page past the reported total — would be missed by a len>=total
		// early stop and falsely Complete; draining surfaces the extra record as
		// fetched != total -> BestEffort and runs trackTotal over every page.
	}

	// Deep pagination: if the offset window could not reach the whole set
	// (total > offset window and we collected < total), continue with the
	// search_after cursor. The cursor is TRANSIENT — it drives the walk only and
	// is never hashed or stored.
	if endKnown && int64(len(raws)) < endTotal {
		if cursor == "" {
			// No search_after cursor offered: the remainder is not enumerable.
			notEnumerable = true
		} else {
			usedSearchAfter = true
			for {
				if pages >= hardPageCap {
					unstable = true
					break
				}
				page, perr := c.searchAfterPage(gov, searchExpr, cursor, pageSize)
				if perr != nil {
					return contract.RecordSet{}, contract.Completeness{}, perr
				}
				pages++
				if len(page.records) == 0 {
					// Past-the-end search_after page: do NOT take its echoed total/cursor.
					// We collected fewer than total with no further records -> cannot
					// enumerate to completion.
					notEnumerable = true
					break
				}
				// Latch a whole-walk divergence on every deep page too (A->B->A caught).
				trackTotal(page)
				endTotal, endKnown = page.total, page.totalKnown
				cursor = page.nextCursor
				appendRecords(&raws, seen, page.records, &unstable)
				// Drain the cursor to exhaustion rather than stopping early at
				// len(raws) >= total: a lingering search_after cursor past the reported
				// total could reveal an under-reported total or a late total mutation;
				// stopping early on the count alone would let either go unobserved and
				// falsely Complete. We stop only when the cursor is exhausted (an empty
				// page above, or no further cursor below) or the hard page cap trips.
				if cursor == "" {
					// Cursor exhausted: the deep walk is done. If we are still short of the
					// total, the set could not be enumerated to completion.
					if endKnown && int64(len(raws)) < endTotal {
						notEnumerable = true
					}
					break
				}
			}
		}
	}

	// The records are already in id:asc order from the forced server sort, but
	// re-impose the ascending id sort defensively so the emitted order is
	// reproducible regardless of any page-boundary or search_after quirk. id is the
	// unique SourceAccession, so this is a total order with no tiebreak.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	// Authoritative total: for get/resolve it is len(ids); for search it is
	// meta.results.total (start), known only when the source reported it.
	var authoritative int64
	var totalKnown bool
	if getTotal >= 0 {
		authoritative, totalKnown = getTotal, true
		startTotal, endTotal = getTotal, getTotal
		startKnown, endKnown = true, true
		// For get/resolve the authoritative total is len(ids), NOT the server's
		// echoed total for the id:(...) query — so a server total that differs from
		// len(ids) (e.g. some ids missing) is NOT a mutation. Clear the latch.
		totalMutated = false
	} else {
		authoritative, totalKnown = startTotal, startKnown
	}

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
	case c.reconcile && totalKnown && !unstable && !notEnumerable && stableTotal && fetched == authoritative:
		// Reconciled: total known, stable, fully enumerated, fetched matches it.
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("openfda: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !totalKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("openfda: meta.results.total absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("openfda: unstable enumeration (a record id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("openfda: meta.results.total mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	case notEnumerable:
		var reason string
		switch {
		case authoritative > offsetWindow && usedSearchAfter:
			reason = fmt.Sprintf("openfda: result set of %d exceeds the offset window (%d) and search_after did not enumerate it to completion; fetched %d — count not reconciled", authoritative, offsetWindow, fetched)
		case authoritative > offsetWindow:
			reason = fmt.Sprintf("openfda: result set of %d exceeds the offset window (%d) and no search_after cursor was offered; fetched %d — count not reconciled", authoritative, offsetWindow, fetched)
		default:
			// total fits the window but the walk could not reach it (a page returned
			// fewer than total with no continuation) — an honest shortfall.
			reason = fmt.Sprintf("openfda: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, authoritative)
		}
		return rs, contract.NewBestEffort(fetched, reason), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("openfda: fetched %d of %d — count not reconciled", fetched, authoritative)), nil
	}
}

// appendRecords appends de-duplicated records (by canonicalized SourceAccession)
// to raws, flagging unstable=true if an id re-appears (a re-listed record across
// pages signals an unstable enumeration; we never count or store it twice).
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

// pageResult is the decoded view of one search page: the authoritative total,
// whether it was reported, the canonicalized per-record bytes (already projected
// to RawRecords), and the search_after cursor parsed from the Link header (empty
// if none). The cursor is TRANSIENT and never hashed.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	nextCursor string
}

// searchPage performs ONE offset (skip/limit) search GET under a Governor permit,
// with the forced sort=id:asc. A 404 (NOT_FOUND) is an honest empty result
// (total 0, known) — a missing search term is a zero, not an error.
func (c *Connector) searchPage(gov *contract.Governor, searchExpr string, skip, limit int64) (pageResult, error) {
	q := url.Values{}
	q.Set("search", searchExpr)
	q.Set("sort", forcedSort)
	q.Set("limit", strconv.FormatInt(limit, 10))
	q.Set("skip", strconv.FormatInt(skip, 10))
	u := c.rest + endpointPath + "?" + q.Encode()
	return c.fetchPage(gov, u)
}

// searchAfterPage performs ONE deep-pagination search GET using the search_after
// cursor (NO skip; skip conflicts with search_after upstream), with the same
// forced sort=id:asc. The cursor came from a prior page's Link header and is
// purely transient.
func (c *Connector) searchAfterPage(gov *contract.Governor, searchExpr, cursor string, limit int64) (pageResult, error) {
	q := url.Values{}
	q.Set("search", searchExpr)
	q.Set("sort", forcedSort)
	q.Set("limit", strconv.FormatInt(limit, 10))
	q.Set("search_after", cursor)
	u := c.rest + endpointPath + "?" + q.Encode()
	return c.fetchPage(gov, u)
}

// fetchPage issues the GET, decodes meta.results.total + the result objects (each
// canonicalized into a RawRecord keyed by its unique "id"), and parses the
// search_after cursor from the Link rel="next" header. A 404 is an honest zero.
func (c *Connector) fetchPage(gov *contract.Governor, u string) (pageResult, error) {
	body, status, link, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusNotFound {
		// openFDA NOT_FOUND: zero hits. Honest, known-zero total.
		return pageResult{total: 0, totalKnown: true}, nil
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("openfda: search: unexpected status %d", status)
	}

	// Decode meta.results.total and the raw result objects. UseNumber so the
	// total surfaces loudly rather than truncating, and so record numbers survive.
	var env struct {
		Meta struct {
			Results struct {
				Total *json.Number `json:"total"`
			} `json:"results"`
		} `json:"meta"`
		Results []json.RawMessage `json:"results"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("openfda: search: decode response: %w", err)
	}

	pr := pageResult{nextCursor: parseSearchAfter(link)}
	if env.Meta.Results.Total != nil {
		if v, perr := strconv.ParseInt(env.Meta.Results.Total.String(), 10, 64); perr == nil && v >= 0 {
			pr.total, pr.totalKnown = v, true
		}
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Results))
	for i, raw := range env.Results {
		acc, err := extractID(raw)
		if err != nil {
			return pageResult{}, fmt.Errorf("openfda: search: result[%d]: %w", i, err)
		}
		canonical, err := canonicalizeJSON(raw)
		if err != nil {
			return pageResult{}, fmt.Errorf("openfda: search: canonicalize %q: %w", acc, err)
		}
		if canonical == nil {
			continue // a null result element (shouldn't happen) is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// get performs one GET under a Governor permit. openFDA specifics: a 404 is
// reported success (a known-zero/zero signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped
// backoff); any other 5xx is OutcomeFailed. It returns the body, status, and the
// raw Link header (for the search_after cursor — TRANSIENT, never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, string, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, "", fmt.Errorf("openfda: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("openfda: GET %s: build request: %w", u, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("openfda: GET %s: transport: %w", u, err)
		}
		payload, status, link, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("openfda: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, link, nil
		case status == http.StatusNotFound:
			// Missing/zero result: not an error, a known-zero signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, link, nil
		case status == http.StatusTooManyRequests:
			// openFDA over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, "", fmt.Errorf("openfda: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("openfda: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("openfda: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the raw Link
// header (search_after cursor source), the parsed Retry-After (0 if absent), and
// any read error.
func readBody(resp *http.Response) ([]byte, int, string, time.Duration, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	link := resp.Header.Get("Link")
	var ra time.Duration
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
			ra = time.Duration(secs) * time.Second
		}
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, link, ra, err
	}
	return b, resp.StatusCode, link, ra, nil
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

// parseSearchAfter extracts the search_after cursor from a Link header of the form
//
//	<https://api.fda.gov/drug/label.json?...&search_after=ENC>; rel="next"
//
// returning the (URL-decoded) search_after value, or "" if there is no rel="next"
// link or no search_after param. The cursor is TRANSIENT and used only to drive
// the walk — never hashed, never stored in a RawRecord.
func parseSearchAfter(link string) string {
	if link == "" {
		return ""
	}
	// A Link header may carry several comma-separated entries; find the rel="next".
	for _, part := range strings.Split(link, ",") {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, `rel="next"`) && !strings.Contains(part, "rel=next") {
			continue
		}
		lt := strings.IndexByte(part, '<')
		gt := strings.IndexByte(part, '>')
		if lt < 0 || gt < 0 || gt < lt {
			continue
		}
		rawURL := part[lt+1 : gt]
		u, err := url.Parse(rawURL)
		if err != nil {
			continue
		}
		if sa := u.Query().Get("search_after"); sa != "" {
			return sa
		}
	}
	return ""
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeJSON decodes one result object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively
// sorted, producing byte-identical output for any key-order permutation of the
// same logical record. openFDA is Elasticsearch-backed, whose _source nested-object
// key order is not contractually stable, so hashing the verbatim body could churn
// the snapshot; the canonical form is what is stored as RawRecord.Raw,
// content-addressed, hashed, and re-derived by Verify.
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

// extractID reads the unique "id" field from a raw result object. It is the
// SourceAccession (the unique SPL document id). A missing/blank id is a hard error
// (every drug/label record carries an id; without it the record is unkeyable).
func extractID(raw []byte) (string, error) {
	var probe struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return "", fmt.Errorf("decode id: %w", err)
	}
	if probe.ID == "" {
		return "", fmt.Errorf("result is missing the unique \"id\" field")
	}
	return probe.ID, nil
}

// --- Normalize --------------------------------------------------------------

// labelDoc is the typed view over the STABLE openFDA drug/label paths. Decoding
// into a typed struct (NOT a blind map) means key churn outside these paths cannot
// move the logical-record hash. The rich SPL prose arrays (indications,
// warnings, ...) stay in the verbatim canonical Raw (which is hashed) but are not
// re-emitted as projected fields. openfda.* is the curated annotation block.
type labelDoc struct {
	ID            string   `json:"id"`
	SetID         string   `json:"set_id"`
	Version       string   `json:"version"`
	EffectiveTime string   `json:"effective_time"`
	OpenFDA       openFDAB `json:"openfda"`
}

// openFDAB is the curated openfda.* annotation sub-block. Its array fields are
// projected verbatim (order preserved) so an agent can filter on brand/generic
// name, manufacturer, and cross-source identifiers (rxcui/unii/spl_set_id).
type openFDAB struct {
	BrandName        []string `json:"brand_name"`
	GenericName      []string `json:"generic_name"`
	ManufacturerName []string `json:"manufacturer_name"`
	ProductType      []string `json:"product_type"`
	RouteValue       []string `json:"route"`
	SubstanceName    []string `json:"substance_name"`
	RxCUI            []string `json:"rxcui"`
	UNII             []string `json:"unii"`
	SPLSetID         []string `json:"spl_set_id"`
	ProductNDC       []string `json:"product_ndc"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE label paths plus the curated
// openfda.* annotation block, carries the verbatim canonical Raw as SourceNative,
// and reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d labelDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("openfda: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"id":             d.ID,
			"set_id":         emptyToNil(d.SetID),
			"version":        emptyToNil(d.Version),
			"effective_time": emptyToNil(d.EffectiveTime),
		}
		// openfda.* projected as sorted []string arrays (element order preserved;
		// only non-empty arrays are emitted so a missing block is absent, not []).
		addStrings(fields, "brand_name", d.OpenFDA.BrandName)
		addStrings(fields, "generic_name", d.OpenFDA.GenericName)
		addStrings(fields, "manufacturer_name", d.OpenFDA.ManufacturerName)
		addStrings(fields, "product_type", d.OpenFDA.ProductType)
		addStrings(fields, "route", d.OpenFDA.RouteValue)
		addStrings(fields, "substance_name", d.OpenFDA.SubstanceName)
		addStrings(fields, "rxcui", d.OpenFDA.RxCUI)
		addStrings(fields, "unii", d.OpenFDA.UNII)
		addStrings(fields, "spl_set_id", d.OpenFDA.SPLSetID)
		addStrings(fields, "product_ndc", d.OpenFDA.ProductNDC)

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// drug/label carries no measured numeric quantities to unit-stamp (the SPL
			// payload is structured prose + identifiers), so Units is intentionally empty.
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
// order-stable function of the canonicalized Raw bodies. openFDA's per-query
// meta carries a last_updated date, but it is response metadata, not a per-record
// hashable field; to keep the watermark a deterministic function of the stored
// bytes (so Verify re-derives it), it is a digest over the id-sorted
// "id\n<sha256(raw)>\n" lines. It reads no clock and no map order. An empty set
// yields "" (no records, no version).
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
// rejects a blank id loudly. A caller repeating an id is benign — collapsed
// silently so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty SPL document id")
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

// addStrings adds a []string field only when non-empty (a missing openfda.* array
// is absent, not an empty []). Element order is preserved (it is meaningful data).
func addStrings(fields map[string]any, key string, vals []string) {
	if len(vals) == 0 {
		return
	}
	fields[key] = append([]string(nil), vals...)
}

// --- search-expression construction -----------------------------------------

// quoteValue wraps a filter value in double quotes for an openFDA exact-phrase
// match, escaping any embedded double quote/backslash so the Lucene-style query
// stays well-formed.
func quoteValue(v string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '"', '\\':
			b.WriteByte('\\')
		}
		b.WriteByte(v[i])
	}
	b.WriteByte('"')
	return b.String()
}

// buildSearchExpr translates the normalized filters into a single openFDA
// `search=` expression using the same ordered rule table FilterSemantics
// publishes. Exactly ONE filter is supported per search (the connector maps one
// normalized field to one openFDA field path); zero or multiple filters, an
// unknown field, a wrong operator, or a blank value are HARD errors so a caller's
// filter is never silently dropped.
func buildSearchExpr(filters []contract.Filter) (string, error) {
	if len(filters) != 1 {
		return "", fmt.Errorf("openfda: search requires exactly one filter; got %d", len(filters))
	}
	f := filters[0]
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	r, ok := byField[f.Field]
	if !ok {
		return "", fmt.Errorf("openfda: unknown filter field %q", f.Field)
	}
	if f.Operator != r.Op {
		return "", fmt.Errorf("openfda: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
	}
	if f.Value == "" {
		return "", fmt.Errorf("openfda: filter field %q requires a non-empty value", f.Field)
	}
	return r.Path + ":" + quoteValue(f.Value), nil
}

// buildIDSearchExpr builds an `id:("a" OR "b" ...)` expression for a get/resolve
// over the deduped id list. The ids are NOT sorted here (the forced id:asc server
// sort orders the RESULTS); a single id is rendered without the OR wrapper.
func buildIDSearchExpr(ids []string) string {
	if len(ids) == 1 {
		return "id:" + quoteValue(ids[0])
	}
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, quoteValue(id))
	}
	return "id:(" + strings.Join(parts, " OR ") + ")"
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an
// openFDA field path. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would
// leak iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Path  string `json:"path"`  // openFDA search field path
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// The fields map to openFDA drug/label searchable paths.
func defaultRules() []rule {
	return []rule{
		{Field: "brand_name", Op: "eq", Path: "openfda.brand_name", Type: "string"},
		{Field: "generic_name", Op: "eq", Path: "openfda.generic_name", Type: "string"},
		{Field: "manufacturer_name", Op: "eq", Path: "openfda.manufacturer_name", Type: "string"},
		{Field: "substance_name", Op: "eq", Path: "openfda.substance_name", Type: "string"},
		{Field: "rxcui", Op: "eq", Path: "openfda.rxcui", Type: "string"},
		{Field: "unii", Op: "eq", Path: "openfda.unii", Type: "string"},
		{Field: "set_id", Op: "eq", Path: "set_id", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the openFDA web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("openfda: marshal semantics rules: %v", err))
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
