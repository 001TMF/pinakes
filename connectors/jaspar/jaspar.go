// Package jaspar is the JASPAR connector for the "tfbs" domain (transcription-
// factor binding-site matrix profiles) over the JASPAR REST API
// (https://jaspar.elixir.no/api/v1). It exposes the per-matrix profile keyed by
// matrix_id (e.g. MA0001.1). It is a two-step, page-numbered archetype: paginate
// /matrix/ to learn the authoritative total + the matrix_id list (like pdb's
// two-step list), then fetch one /matrix/{matrix_id}/ body per id as the
// RawRecord; the page-walk count-reconciliation machinery mirrors clinicaltrials.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// JASPAR-specific deltas:
//   - Endpoint: GET /matrix/?page=N&page_size=M (search/list) and
//     GET /matrix/{matrix_id}/ (single profile). The per-record id is the
//     matrix_id (base_id + "." + version, e.g. MA0001.1). SourceAccession = matrix_id.
//   - Total: the body field "count" (Django REST Framework PageNumberPagination).
//     It is authoritative. An absent/negative count is UNKNOWN (never 0), so we
//     never falsely Complete(0,0).
//   - IMPOSED SORT — CLIENT-SIDE. JASPAR's list order is NOT a stable total order
//     (its "order" param does not reliably sort by matrix_id; the default order is
//     relevance/insertion). So the connector imposes a deterministic ascending sort
//     by matrix_id over the collected id list BEFORE any per-record fetch, and
//     Normalize re-sorts every emitted slice by matrix_id. matrix_id is unique, so
//     it is a total order with no tiebreak — exactly the contract's "applied
//     client-side over a Raw-derived key".
//   - Pagination: page-NUMBERED. page 1 carries the authoritative count; the walk
//     advances page=2,3,... and DRAINS to cursor exhaustion ("next" empty or a page
//     with no results), NOT stopping early when the distinct set first covers count
//     — draining is what lets a later page reveal a re-listed id, a mutated count, or
//     an under-reported total (each -> BestEffort). A count-derived budget + a hard
//     page cap bound a runaway. The page number and "next" URL are TRANSIENT — they
//     drive the walk only and are NEVER stored in a RawRecord or hashed.
//   - Canonicalized Raw: each matrix-profile body is re-serialized with EVERY
//     object's keys recursively sorted (UseNumber, array order preserved) before
//     storage, so any key-order permutation of the same profile is byte-identical.
//     The connector-local canonicalizeJSON (copied, not shared) is what is stored as
//     RawRecord.Raw, content-addressed, hashed, and re-derived by Verify.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, count was KNOWN and
//     STABLE across the whole walk (A->B->A caught via totalMutated), no matrix_id
//     was re-listed across pages, the walk drained (not budget-truncated), and
//     fetched == count. Any shortfall, unknown/mutated count, a re-listed id
//     (deduped + downgraded), or a budget-truncated walk -> BestEffort with a
//     specific reason. NewComplete PANICS on count!=authoritative, so the guards in
//     Retrieve are load-bearing. get/resolve by id: fetch each matrix_id,
//     authoritative total = len(ids); a profile that is NOT a 200 (a 404 missing
//     id, or a 400 the upstream raised on a well-formed id) is skipped rather than
//     stored — its error/empty body never becomes a RawRecord or backfills the count.
//   - INHERENT LIMIT (page-number pagination over a non-snapshot upstream): if the
//     upstream set shifts between pages in a way that preserves "count" AND introduces
//     no overlapping/re-listed matrix_id (e.g. page 1 = {A} of count 2, the set then
//     becomes {C,D}, page 2 = {D}), the walk collects {A,D} with a stable count, no
//     dup, and a clean drain, so it reconciles as Complete though {A,D} was never a
//     coherent snapshot. Detecting this requires a server point-in-time/snapshot token
//     JASPAR's DRF API does not offer; the Complete claim here is therefore "count
//     reconciled + drained + whole-walk-stable count + no re-list", NOT snapshot
//     isolation against a concurrently-mutating upstream (the residual shared by every
//     offset/page connector in the fleet).
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (honors Retry-After if
//     present); 404 on a single profile -> missing (skip/downgrade); any other 5xx
//     -> OutcomeFailed + hard error. A 400 on the list is a caller-fixable bad query
//     -> contract.UnsatisfiableQuery (422), not a 500. A blank/malformed matrix_id on
//     get/resolve -> contract.UnsatisfiableQuery (422).
//   - Auth: none. License: JASPAR data is CC-BY-4.0 — attribution-required, NOT
//     copyleft. CC-BY needs an attribution string (Spec.Validate enforces it); since
//     redistribution of the curated DB as our own blob is not unambiguously granted,
//     the spec sets redistribute:false => IndexProxy posture (conservative).
package jaspar

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "jaspar"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "tfbs/1.0.0"

// maxPageSize clamps page_size. JASPAR's DRF pagination caps page_size; we clamp
// generously so a misconfigured spec cannot request an absurd page.
const maxPageSize int64 = 1000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// hardPageCap is an absolute backstop on the number of list pages walked, so a
// pathological upstream (count huge, pages never empty, "next" never clearing)
// cannot loop forever. The walk also stops on count reached or an empty page.
const hardPageCap = 100000

// matrixIDPattern constrains a get/resolve matrix_id to the JASPAR shape
// (e.g. MA0001.1, PB0001.1, UN0001.1): two-letter collection prefix, digits, a
// dot, then a version. A blank or off-pattern id is caller-fixable (422), not a
// 500 — it is path-escaped before use, so this is a fail-fast not an injection guard.
var matrixIDPattern = regexp.MustCompile(`^[A-Za-z]{2}[0-9]+\.[0-9]+$`)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 400/404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for JASPAR. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // REST base, e.g. https://jaspar.elixir.no/api/v1
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the cap, and precomputes
// the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("jaspar: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("jaspar: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	// Trim a trailing slash so the path joins below are unambiguous.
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
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// ListQuery is the encoded query string (filter params, WITHOUT page/page_size)
	// for a `search` list walk, e.g. "collection=CORE&tax_group=vertebrates". Empty
	// for get/resolve.
	ListQuery string `json:"list_query,omitempty"`
	// IDs is the explicit matrix_id list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// IsSearch distinguishes a (possibly filter-less, match-all) search from a
	// get/resolve, so an empty-ID search is not misread as an empty get.
	IsSearch bool `json:"is_search,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the matrix_id list is authoritative (total = len(IDs)). For
// search it translates the query's normalized filters into JASPAR list query
// params via the same ordered rule table FilterSemantics publishes. The forced
// ascending matrix_id sort is connector POLICY applied post-list in Retrieve, not
// a server param (JASPAR has no reliable total-order param), so there is nothing
// sort-related to inject into the query here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		st.IsSearch = true
		lq, err := buildListQuery(q.Filters)
		if err != nil {
			// Caller-fixable: unknown field / wrong operator / blank value. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("jaspar: plan: %w", err))
		}
		st.ListQuery = lq
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("jaspar: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and paginates to completion with
// count reconciliation, honoring complete-or-fail (see shared rule): Complete only
// when the fetched count reconciles against the authoritative "count" AND that
// total was known and stable across the whole (drained, re-list-free) walk;
// otherwise BestEffort with a reason. NewComplete PANICS on count!=authoritative,
// so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("jaspar: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	if len(st.IDs) > 0 || !st.IsSearch {
		return c.retrieveByID(gov, st)
	}
	return c.retrieveSearch(gov, st, pageSize)
}

// retrieveByID handles get/resolve: the supplied matrix_id list is the
// authoritative set. A caller-supplied duplicate is benign — deduped silently and
// stays reconcilable. A blank/malformed id is caller-fixable (422). A 404 on a
// single profile is a missing id -> skip + downgrade (never a false Complete).
func (c *Connector) retrieveByID(gov *contract.Governor, st planSteps) (contract.RecordSet, contract.Completeness, error) {
	ids, err := parseAndDedupGetIDs(st.IDs)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("jaspar: retrieve: %w", err))
	}
	// Defensive client-side total order so emit order is reproducible regardless of
	// caller input order (also imposed in the search path and in Normalize).
	sort.Strings(ids)
	authority := int64(len(ids))

	raws, ferr := c.fetchProfiles(gov, ids)
	if ferr != nil {
		return contract.RecordSet{}, contract.Completeness{}, ferr
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: authority,
		RetrievalEndCount:   authority,
	}
	fetched := int64(len(raws))
	switch {
	case st.Reconcile && fetched == authority:
		return rs, contract.NewComplete(fetched, authority), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: fetched %d of %d requested matrix_ids (some missing/404) — count not reconciled", fetched, authority)), nil
	}
}

// retrieveSearch walks page-numbered /matrix/?page=N: page 1 carries the
// authoritative "count"; the walk advances page=2,3,... and DRAINS to cursor
// exhaustion (an empty "next" or a page with no results) — it does NOT stop early
// when the distinct id set first covers count, because draining is what surfaces a
// later-page re-list, a mid-walk count mutation, or an under-reported total. The
// page number and "next" URL are TRANSIENT — never stored or hashed. The walk is
// BOUNDED (a hard page cap + a count-derived budget) so a non-terminating list can
// never hang Retrieve. After collecting the ids it imposes the ascending matrix_id
// total order and fetches one profile per id.
func (c *Connector) retrieveSearch(gov *contract.Governor, st planSteps, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	var (
		ids                  []string
		seen                 = make(map[string]bool)
		startCount, endCount int64
		startKnown           bool
		totalMutated         bool  // ANY page after page 1 diverged from page 1's count (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent count observed (for the reason; -1 == unknown)
		unstable             bool  // a matrix_id re-appeared across pages -> unstable enumeration
		walkTruncated        bool
		truncReason          string
	)

	pageBudget := hardPageCap
	for page := 1; ; page++ {
		if page > pageBudget {
			walkTruncated = true
			truncReason = fmt.Sprintf("jaspar: list walk exceeded its %d-page budget (authoritative count=%d, page size=%d) — runaway/non-terminating pagination", pageBudget, startCount, pageSize)
			break
		}

		res, perr := c.listPage(gov, st.ListQuery, int64(page), pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}

		if page == 1 {
			// The FIRST page's count is the authoritative total; it anchors BOTH start
			// and end (so a known-zero first page is Complete(0,0), not an unknown-end
			// downgrade).
			startCount, startKnown = res.count, res.countKnown
			endCount = res.count
			if res.countKnown && res.count > 0 {
				// A count-derived page budget that bounds a runaway WITHOUT clipping a
				// legitimate drain. The walk now drains to cursor exhaustion (no early
				// stop at len>=count), so a benign re-list can need MORE than count/pageSize
				// pages to reach next:null. Budgeting at count/pageSize+2 would then trip
				// walkTruncated and MASK the real downgrade reason (e.g. "unstable
				// enumeration"). So the budget is keyed off the count itself (every
				// genuinely-draining page yields >=1 result, so a non-pathological walk
				// never needs more than count+margin pages) — wide enough that a few
				// re-listed/slow-growing pages extend the walk freely, while the absolute
				// hardPageCap still backstops a truly non-terminating cursor. Guarding on
				// the value before the +margin keeps the addition from overflowing.
				if res.count < int64(hardPageCap) {
					pageBudget = int(res.count) + 2
				}
			}
		} else if !res.countKnown || !startKnown || res.count != startCount {
			// Latch a divergence as it is OBSERVED so an A->B->A mutation (an interior
			// page reports a different count, then a later page reverts) is still caught
			// — comparing only page 1 against the final page would miss it.
			if !totalMutated {
				totalMutated = true
				if res.countKnown {
					mutatedTo = res.count
				} else {
					mutatedTo = -1 // a later page dropped the count entirely
				}
			}
		}
		// endCount reports the LATEST observed count (RetrievalEndCount only); it is NOT
		// used for stability — totalMutated is, so the whole-walk divergence survives a
		// revert on a later (e.g. empty trailing) page.
		endCount = res.count

		for _, id := range res.ids {
			if seen[id] {
				// A re-listed matrix_id across pages is an unstable-enumeration signal:
				// dedupe (never fetch/count twice) and downgrade.
				unstable = true
				continue
			}
			seen[id] = true
			ids = append(ids, id)
		}

		// DRAIN to exhaustion: the walk ends ONLY when the cursor is exhausted (no
		// next page or an empty page) or a bound trips. len(ids)>=count is NEVER a
		// terminator — stopping there would skip later pages and miss (a) a matrix_id
		// re-listed on a page past the coverage point, (b) a count mutation reported
		// only on a later page (incl. A->B->A or a downward revert), or (c) extra ids
		// from an under-reported count — every one of which must downgrade to
		// BestEffort. The count-derived pageBudget + hardPageCap still bound a runaway.
		if !res.hasNext || len(res.ids) == 0 {
			break
		}
	}

	// IMPOSED TOTAL ORDER: ascending matrix_id. JASPAR's list order is not a stable
	// total order, so this client-side sort is load-bearing — matrix_id is the unique
	// SourceAccession, so it is a total order with no tiebreak, and the emitted order
	// is reproducible regardless of page boundaries.
	sort.Strings(ids)

	raws, ferr := c.fetchProfiles(gov, ids)
	if ferr != nil {
		return contract.RecordSet{}, contract.Completeness{}, ferr
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	// Total stability is tracked across the WHOLE walk (totalMutated), not by
	// comparing page 1 to the final page — so an A->B->A revert is still unstable.
	stableTotal := startKnown && !totalMutated

	switch {
	case st.Reconcile && startKnown && !unstable && !walkTruncated && stableTotal && fetched == startCount:
		// Reconciled: count known, stable across the (drained, re-list-free) walk, and
		// every profile fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, startCount), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: count absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case walkTruncated:
		return rs, contract.NewBestEffort(fetched, truncReason), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: unstable enumeration (a matrix_id re-listed across pages); fetched %d distinct — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: count mutated mid-walk (%d->%s); fetched %d — count not reconciled", startCount, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("jaspar: fetched %d of %d (enumeration stopped before the count) — count not reconciled", fetched, startCount)), nil
	}
}

// fetchProfiles fetches one /matrix/{matrix_id}/ body per id under a Governor
// permit, in the (already-sorted) id order, canonicalizing each body before
// storage. A 404 single profile is a missing id -> skip (the count mismatch
// downgrades the result honestly). ids must be pre-sorted by the caller.
func (c *Connector) fetchProfiles(gov *contract.Governor, ids []string) ([]contract.RawRecord, error) {
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.getProfile(gov, id)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			// Non-200: a 404 (missing matrix_id) or a 400 (the upstream rejected a
			// well-formed-but-unknown id) carries an error/empty body, NOT a profile
			// record. Skip it rather than canonicalize and store the error JSON as a
			// RawRecord — otherwise a 400 body would be counted toward the fetched total
			// and could construct a false Complete over a non-record. fetched <
			// authoritative then downgrades honestly to BestEffort.
			continue
		}
		canonical, cerr := canonicalizeJSON(body)
		if cerr != nil {
			return nil, fmt.Errorf("jaspar: canonicalize profile %q: %w", id, cerr)
		}
		if canonical == nil {
			// A null/empty profile body is anomalous; treat as missing rather than
			// store an unkeyable record.
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: canonical})
	}
	return raws, nil
}

// --- upstream calls ---------------------------------------------------------

// listResult is the decoded view of one /matrix/ list page: the authoritative
// count (and whether it was reported), the page's matrix_ids (in upstream order),
// and whether a next page exists. The page number and "next" URL are TRANSIENT and
// never hashed.
type listResult struct {
	count      int64
	countKnown bool
	ids        []string
	hasNext    bool
}

// listResponse is the typed view over a DRF page body. Only the stable fields are
// decoded: count, next (presence only), and results[].matrix_id. The "next"/"previous"
// URLs (cursor-like, transient) are NOT carried into a RawRecord. count is decoded
// as *json.Number so an absent count is UNKNOWN (nil) rather than a spurious 0.
type listResponse struct {
	Count   *json.Number `json:"count"`
	Next    *string      `json:"next"`
	Results []struct {
		MatrixID string `json:"matrix_id"`
	} `json:"results"`
}

// listPage performs one /matrix/?page=N&page_size=M GET under a Governor permit and
// decodes it. A 400 is a caller-fixable bad query (422). A 404 on a list page past
// the end (DRF returns 404 "Invalid page") is an empty page that ends the walk, not
// an error.
func (c *Connector) listPage(gov *contract.Governor, listQuery string, page, pageSize int64) (listResult, error) {
	u := fmt.Sprintf("%s/matrix/?format=json&page=%d&page_size=%d", c.rest, page, pageSize)
	if listQuery != "" {
		u += "&" + listQuery
	}
	body, status, err := c.get(gov, u)
	if err != nil {
		return listResult{}, err
	}
	switch status {
	case http.StatusOK:
		// fall through to decode
	case http.StatusBadRequest:
		// Caller-fixable bad list query (e.g. an invalid filter value). 422, not 500.
		return listResult{}, contract.UnsatisfiableQuery(fmt.Errorf("jaspar: list: upstream rejected the query (400)"))
	case http.StatusNotFound:
		// DRF "Invalid page" past the end: an empty page that terminates the walk.
		return listResult{count: 0, countKnown: false, ids: nil, hasNext: false}, nil
	default:
		return listResult{}, fmt.Errorf("jaspar: list: unexpected status %d", status)
	}

	var lr listResponse
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&lr); err != nil {
		return listResult{}, fmt.Errorf("jaspar: list: decode response: %w", err)
	}

	out := listResult{}
	if lr.Count != nil {
		if v, perr := strconv.ParseInt(lr.Count.String(), 10, 64); perr == nil && v >= 0 {
			out.count, out.countKnown = v, true
		}
	}
	out.hasNext = lr.Next != nil && *lr.Next != ""
	out.ids = make([]string, 0, len(lr.Results))
	for _, r := range lr.Results {
		// A blank matrix_id in a list row is a source anomaly; skip it (it cannot be
		// fetched or keyed). The count mismatch then downgrades honestly.
		if r.MatrixID == "" {
			continue
		}
		out.ids = append(out.ids, r.MatrixID)
	}
	return out, nil
}

// getProfile fetches one /matrix/{matrix_id}/ body under a Governor permit. It
// returns the verbatim body bytes (canonicalized by the caller), the HTTP status,
// and an error. A 404 returns (nil, 404, nil) so the caller skips the missing id
// and downgrades.
func (c *Connector) getProfile(gov *contract.Governor, id string) ([]byte, int, error) {
	u := fmt.Sprintf("%s/matrix/%s/?format=json", c.rest, url.PathEscape(id))
	return c.get(gov, u)
}

// get performs one GET under a Governor permit. JASPAR specifics: a 404 is reported
// success (a downgrade/zero signal, not an outage); a 429 is OutcomeThrottled +
// retried (honors Retry-After if present); any other 5xx is OutcomeFailed. The
// injected httpDoer is the only transport seam, so the backoff sleep stays off the
// hash path.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("jaspar: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("jaspar: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("jaspar: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("jaspar: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Missing resource: not an error, a downgrade/zero signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query: not an outage. Surfaced to the caller, which maps
			// it to UnsatisfiableQuery (422). Not a breaker failure.
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("jaspar: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("jaspar: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("jaspar: GET %s: unexpected status %d", u, status)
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
	}
	if d > maxBackoff || d <= 0 {
		d = maxBackoff
	}
	time.Sleep(d)
}

// parseAndDedupGetIDs validates caller-supplied get/resolve matrix_ids and
// deduplicates benignly (first-seen order; a caller repeating an id is not an error
// and stays reconcilable). A blank or off-pattern id is caller-fixable (the caller
// returns the error as UnsatisfiableQuery / 422).
func parseAndDedupGetIDs(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, fmt.Errorf("blank matrix_id (a get/resolve id must be a non-empty JASPAR matrix_id like MA0001.1)")
		}
		if !matrixIDPattern.MatchString(s) {
			return nil, fmt.Errorf("malformed matrix_id %q (expected a JASPAR matrix_id like MA0001.1)", raw)
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, nil
}

// Normalize maps the source-native RecordSet to NormalizedRecords as a PURE
// function of rs.Records[*].Raw (see shared rule). It decodes each canonicalized
// profile body with json.Decoder.UseNumber (so integer-vs-float survives into
// canon), projects only STABLE matrix-profile paths (matrix_id, name, base_id,
// version, collection, type, tax_group, the sorted class/family/uniprot/species/
// pubmed lists), sorts every emitted slice by a Raw-derived key, and sorts the
// emitted records by matrix_id. The large pfm block stays in the verbatim Raw
// (which is hashed) but is not re-emitted as a normalized field. It reads no clock
// and no Go map iteration order.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var prof profileDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&prof); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("jaspar: normalize %q: %w", rr.SourceAccession, err)
		}

		class := append([]string(nil), prof.Class...)
		sort.Strings(class)
		family := append([]string(nil), prof.Family...)
		sort.Strings(family)
		uniprot := append([]string(nil), prof.UniprotIDs...)
		sort.Strings(uniprot)
		pubmed := append([]string(nil), prof.PubmedIDs...)
		sort.Strings(pubmed)
		species := prof.sortedSpecies()

		fields := map[string]any{
			"matrix_id":   prof.MatrixID,
			"name":        prof.Name,
			"base_id":     prof.BaseID,
			"version":     jsonNumberOrNil(prof.Version),
			"collection":  prof.Collection,
			"matrix_type": prof.Type,
			"tax_group":   prof.TaxGroup,
			"class":       toAnySlice(class),
			"family":      toAnySlice(family),
			"uniprot_ids": toAnySlice(uniprot),
			"pubmed_ids":  toAnySlice(pubmed),
			"species":     species,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
		})
	}
	// Deterministic record-set order: ascending matrix_id (unique SourceAccession).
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

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE,
// order-stable function of the Raw bodies. JASPAR exposes a per-record version
// number but no per-query release watermark on these bodies, so (like pubchem/pdb's
// data-derived version) the watermark is a digest over the sorted matrix_ids each
// concatenated with that record's Raw digest: canon.HashBytes of
// "matrix_id:<id>\n<sha256(raw)>\n" lines, sorted by matrix_id. It reads no clock
// and no map order, so the snapshot SourceVersion Verify re-derives from the stored
// bytes is stable. An empty record set yields "" (no records, no version).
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
		buf = append(buf, []byte("matrix_id:"+e.id+"\n")...)
		buf = append(buf, []byte(e.digest+"\n")...)
	}
	return canon.HashBytes(buf)
}

// --- typed view over the STABLE JASPAR /matrix/{id} paths -------------------

// profileDoc is the typed view over a single matrix-profile body. Decoding into a
// typed struct (NOT a blind map) means server byte-churn outside these paths cannot
// move the normalized view. Numbers are json.Number so canon preserves the
// integer-vs-float distinction. The pfm matrix is intentionally NOT projected (it
// lives in the verbatim, hashed Raw).
type profileDoc struct {
	MatrixID   string       `json:"matrix_id"`
	Name       string       `json:"name"`
	BaseID     string       `json:"base_id"`
	Version    json.Number  `json:"version"`
	Collection string       `json:"collection"`
	Type       string       `json:"type"`
	TaxGroup   string       `json:"tax_group"`
	Class      []string     `json:"class"`
	Family     []string     `json:"family"`
	UniprotIDs []string     `json:"uniprot_ids"`
	PubmedIDs  []string     `json:"pubmed_ids"`
	Species    []speciesRef `json:"species"`
}

// speciesRef is one entry of the profile's species[] list (tax_id + name).
type speciesRef struct {
	TaxID string `json:"tax_id"`
	Name  string `json:"name"`
}

// sortedSpecies projects species[] into a deterministic []any of {tax_id,name}
// objects sorted by the Raw-derived composite key ("tax_id|name") so emit order is
// never source- or map-order dependent.
func (p *profileDoc) sortedSpecies() []any {
	type kv struct {
		key string
		val map[string]any
	}
	kvs := make([]kv, 0, len(p.Species))
	for _, s := range p.Species {
		kvs = append(kvs, kv{
			key: s.TaxID + "|" + s.Name,
			val: map[string]any{"tax_id": s.TaxID, "name": s.Name},
		})
	}
	sort.SliceStable(kvs, func(i, j int) bool { return kvs[i].key < kvs[j].key })
	out := make([]any, 0, len(kvs))
	for _, e := range kvs {
		out = append(out, e.val)
	}
	return out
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

// --- list query construction ------------------------------------------------

// buildListQuery translates normalized filters into a JASPAR /matrix/ query string
// using the same ordered rule table FilterSemantics publishes. Multiple filters are
// AND-combined (JASPAR DRF filters intersect). An empty filter set is a valid
// match-all list (all matrices). An unknown field, a wrong operator, or a blank
// value is a HARD error so a caller's filter is never silently dropped. The params
// are emitted in the rule-table order (NOT map order) so the encoded query string
// is deterministic.
func buildListQuery(filters []contract.Filter) (string, error) {
	if len(filters) == 0 {
		return "", nil
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	// Collect param (key,value) pairs in rule-table order for a deterministic string.
	type pv struct{ key, val string }
	pairs := make([]pv, 0, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return "", fmt.Errorf("filter field %q requires a non-empty value", f.Field)
		}
		pairs = append(pairs, pv{key: r.Param, val: f.Value})
	}
	// Emit in rule-table order: order the pairs by their rule index so the string is
	// stable regardless of the caller's filter order.
	ruleIdx := make(map[string]int, len(defaultRules()))
	for i, r := range defaultRules() {
		ruleIdx[r.Param] = i
	}
	sort.SliceStable(pairs, func(i, j int) bool { return ruleIdx[pairs[i].key] < ruleIdx[pairs[j].key] })

	vals := url.Values{}
	for _, p := range pairs {
		vals.Add(p.key, p.val)
	}
	return vals.Encode(), nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a JASPAR
// /matrix/ query param. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // JASPAR list query param
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
func defaultRules() []rule {
	return []rule{
		{Field: "name", Op: "eq", Param: "name", Type: "string"},
		{Field: "collection", Op: "eq", Param: "collection", Type: "string"},
		{Field: "tax_group", Op: "eq", Param: "tax_group", Type: "string"},
		{Field: "tax_id", Op: "eq", Param: "tax_id", Type: "string"},
		{Field: "tf_class", Op: "eq", Param: "tf_class", Type: "string"},
		{Field: "tf_family", Op: "eq", Param: "tf_family", Type: "string"},
		{Field: "version", Op: "eq", Param: "version", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the JASPAR web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("jaspar: marshal semantics rules: %v", err))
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

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeJSON decodes one profile body (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively
// sorted, producing byte-identical output for any key-order permutation of the same
// logical record. The matrix-profile body has nested objects (pfm, species) whose
// key order is not contractually stable across server versions, so hashing the
// verbatim body could churn the snapshot; the canonical form is what is stored as
// RawRecord.Raw, content-addressed, hashed, and re-derived by Verify. This is a
// connector-LOCAL, dependency-free canonicalizer (copied from openfda/ensembl,
// intentionally NOT shared across connectors and NOT added to engine/).
//
// A JSON null body decodes to nil and returns (nil, nil): the caller skips it.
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
// scalars are emitted via marshalNoEscape (total and deterministic for json.Number,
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

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
