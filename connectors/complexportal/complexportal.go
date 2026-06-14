// Package complexportal is the EBI Complex Portal web-service connector
// (https://www.ebi.ac.uk/intact/complex-ws) for the "complexes" domain. It covers
// curated macromolecular complexes, each keyed by a stable complex accession such
// as "CPX-6036". It is an offset/page archetype with a BODY-borne authoritative
// total (closest sibling: gtex; also pubchem/openfda/cbioportal): one GET to
// /search/{query} returns a page of complex summaries plus the authoritative
// totalNumberOfResults IN THE JSON BODY, walked by page/number; /complex/{complexAC}
// returns one full complex by id.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Complex Portal-specific deltas:
//   - Endpoints: SEARCH = /search/{query} (free-text query in the PATH; page/number
//     query params). GET = /complex/{complexAC}. The per-record unique id is the
//     complex accession: "complexAC" in a search element, "complexAc" in a full
//     complex body (the WS spells the key differently in the two shapes). It is the
//     SourceAccession (one row per complex).
//   - Total: the authoritative total is the BODY field "totalNumberOfResults" on the
//     search response. It is BODY-borne, but it is TRANSIENT pagination metadata —
//     read ONLY to drive reconciliation, NEVER hashed and NEVER stored in a RawRecord
//     (HASH PURITY). Each stored RawRecord is ONE complex element's canonicalized
//     bytes, NOT the page envelope, so the page totals/size/facets never enter a hash.
//     An absent/unparseable total is UNKNOWN (never 0), so we never falsely
//     Complete(0,0). A non-200 page body is NEVER canonicalized into a RawRecord.
//   - PAGE CLAMPING (the load-bearing delta vs gtex): the WS CLAMPS an out-of-range
//     page — requesting page=99 on a 2-page result re-echoes a valid page's records
//     rather than returning an empty page. So an empty/short page is NOT a reliable
//     terminator (it never arrives past the end; the walk would re-list ids forever).
//     The walk is therefore DRIVEN by an explicit page count = ceil(total/pageSize)
//     computed from PAGE 0's total, fetching pages 0 .. pageCount-1. A re-listed
//     complexAC across pages (the clamp signature, or a genuinely unstable
//     enumeration) is deduped (never double-stored/counted) and latches `unstable`
//     -> downgrade. When the total is UNKNOWN we cannot derive a page count, so we
//     fetch page 0 only and downgrade (no false Complete on an unknown total).
//   - DRAIN PROBE (page-0 total may UNDER-REPORT/mutate): the page count comes ONLY from
//     PAGE 0's total, so a walk that ends exactly on a FULL boundary page has NOT verified
//     there is no (pageCount+1)-th page — if page 0's total under-reported (a real next
//     record is never requested) we would falsely Complete. So when we would OTHERWISE
//     Complete AND the last record-bearing page filled to the page boundary, we probe ONE
//     more page. Because the WS CLAMPS past-the-end by RE-ECHOING records (it does NOT 404
//     at the true end), the probe can CONFIRM exhaustion ONLY when it carries a KNOWN total
//     consistent with the start total AND is a pure already-seen re-echo whose rows STILL
//     satisfy every planned filter (or an empty page with a KNOWN consistent total). Any of:
//     a not-already-seen record (under-reported), a re-listed id (clamp -> unstable), a
//     re-echoed row whose filtered field flipped to non-matching (extraneous), a divergent
//     KNOWN total (mutated), or an UNKNOWN probe total (a 404 / 200-empty-no-total — the
//     terminal/probe total is UNKNOWN, so exhaustion cannot be proven) -> downgrade. A SHORT
//     last page proves exhaustion, so the probe is skipped there (no extra request). If the
//     boundary walk would Complete but hardPageCap is already reached, the probe cannot be
//     issued -> the walk is TRUNCATED -> downgrade (never Complete a truncated walk).
//   - IMPOSED SORT: the WS exposes no stable server-side order, so a defensive
//     CLIENT-SIDE ascending sort by the unique complexAC is applied before emit AND
//     in Normalize. complexAC is unique, so this is a TOTAL order with no tiebreak —
//     the walk/emit order is reproducible regardless of page-boundary quirks.
//   - COMPLETE-OR-FAIL (all guards a-f): Complete only when reconcile is on (per the
//     PLAN snapshot), the total was known and STABLE across the whole walk (including
//     a trailing clamped/empty page), no complexAC was re-listed, no SEARCH row
//     violated a planned filter (extraneous), no GET body was substituted, and
//     distinct fetched == total. Any shortfall, unknown/mutated total, re-listed id,
//     extraneous row, or substituted body -> BestEffort with a specific reason.
//     NewComplete PANICS on count!=authoritative, so the guards in Retrieve are
//     load-bearing.
//   - SEARCH-FILTER VERIFICATION: the WS /search endpoint matches a FREE-TEXT query
//     and does NOT field-filter; we support structured filters (organism / predicted
//     / complex_type) that the server does NOT honor, so EVERY returned row is
//     verified client-side against EVERY planned filter. A row that violates any
//     filter is EXTRANEOUS — dropped (not stored/counted) and latches `extraneous`
//     -> downgrade (we never trust the server to have filtered). An ABSENT/unparseable
//     filtered field is UNVERIFIABLE, NOT a match: a row missing predictedComplex is
//     never coerced to false to satisfy a predicted=false filter — it is extraneous too.
//   - GET body-id VERIFICATION: each /complex/{id} body's OWN complexAc must equal the
//     requested id; a merged/substituted body (a different complexAc) is skipped (no
//     count backfill) and latches `substituted` -> downgrade. authoritative = len(distinct ids).
//   - 3-WAY dispatch + empty-ids 422 at BOTH layers: an empty get/resolve id list is
//     rejected in Plan (422) AND Retrieve dispatches 3-way (ids -> byID; else
//     search-query/filters -> search; else UnsatisfiableQuery) so a STORED/replayed
//     empty-ids plan (which never re-runs Plan) cannot fall through to a walk.
//   - MALFORMED-ID 422 (vs a 404-masked miss): a get/resolve id must have the canonical
//     CPX-<digits> accession shape. A non-blank but malformed id (e.g. "not-a-cpx") is
//     caller-fixable and rejected as UnsatisfiableQuery (422) at BOTH Plan and the Retrieve
//     dedup — never forwarded to the WS to be 404-masked into a known-missing BestEffort.
//   - PLAN-SNAPSHOT POLICY: Retrieve gates Complete on st.Reconcile (the plan
//     snapshot), NOT live c.reconcile — a stored plan replays under the policy it was
//     planned with.
//   - Canonicalized Raw: each complex element/body's verbatim bytes are re-serialized
//     with recursively sorted keys (UseNumber, preserving integer-vs-float) before
//     storage, so nested-object key order cannot churn the snapshot/hash.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (Retry-After honored if
//     present); 404 -> known-missing (get) / honest-empty (search); any 5xx ->
//     OutcomeFailed + hard error. A 400 (rejected query) is caller-fixable -> 422.
//   - Auth: none (the public Complex Portal WS requires no key).
package complexportal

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

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/engine/canon"
	"pinakes.sh/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "complex-portal"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "complexes/1.0.0"

// searchPath / complexPath are the Complex Portal WS endpoints relative to the rest base.
const (
	searchPath  = "/search/"  // /search/{query}?page=&number=
	complexPath = "/complex/" // /complex/{complexAC}
)

// maxPageSize clamps the per-request page size. The WS accepts large `number`
// values; we clamp generously so a misconfigured spec cannot request an absurd page.
const maxPageSize int64 = 1000

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (huge/under-reported total) cannot loop forever. The whole curated corpus is in
// the low tens of thousands; at pageSize 100 that is a few hundred pages, so this is
// generous. It is a var (not a const) ONLY so a test can lower it to exercise the
// TRUNCATION path without walking 100000 real pages; production never reassigns it.
var hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 404/429/500/400 responses.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for the Complex Portal WS. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // Complex Portal WS base, e.g. https://www.ebi.ac.uk/intact/complex-ws
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It reads
// the rest endpoint base, clamps the page size to [1,maxPageSize], and precomputes
// the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("complexportal: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("complexportal: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
	// Query is the free-text Complex Portal search query (the /search/{query} path
	// segment). Empty for get/resolve. The default "*" lists everything when a
	// structured filter is supplied without a free-text term.
	Query string `json:"query,omitempty"`
	// Organism / Predicted / ComplexType are the PLANNED structured filters the WS
	// does NOT honor server-side, so every returned row is verified against them
	// client-side. Empty string == not filtered; Predicted is a *bool pointer so
	// "filter predicted=false" is distinguishable from "no predicted filter".
	Organism    string `json:"organism,omitempty"`
	ComplexType string `json:"complex_type,omitempty"`
	Predicted   *bool  `json:"predicted,omitempty"`
	// IDs is the explicit complexAC list for a get/resolve. Empty for search.
	IDs []string `json:"ids,omitempty"`
	// ByID marks a get/resolve plan so a STORED plan with an empty IDs list still
	// dispatches by-id (and 422s) rather than falling through to a walk.
	ByID bool `json:"by_id,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the complexAC list is authoritative (total = len(ids) after dedup;
// each id is fetched via /complex/{id}). An empty/blank-only id list is caller-fixable
// (422) HERE (and again in Retrieve, so a replayed empty-ids plan also 422s). For
// search it translates the normalized filters into a free-text query plus the
// structured filters verified in Retrieve, using the same ordered rule table
// FilterSemantics publishes.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.ByID = true
		ids, err := dedupNonEmpty(q.IDs)
		if err != nil {
			// Caller-fixable: a blank/empty get id list. 422 at PLAN (guard e).
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("complexportal: plan: %w", err))
		}
		st.IDs = ids
	default: // "search" (any unknown verb is treated as a filter-driven search)
		query, org, ctype, pred, err := buildSearch(q.Filters)
		if err != nil {
			// Caller-fixable: an unknown field, wrong operator, or blank value. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("complexportal: plan: %w", err))
		}
		st.Query, st.Organism, st.ComplexType, st.Predicted = query, org, ctype, pred
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("complexportal: plan: marshal steps: %w", err)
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
// count reconciliation, honoring complete-or-fail. It returns CompleteState only when
// reconcile is on (per the PLAN), the body total was known and STABLE across the
// whole walk (including a trailing clamped/empty page), no complexAC was re-listed, no
// SEARCH row was extraneous, no GET body was substituted, and distinct fetched ==
// total; otherwise BestEffort with a reason. NewComplete PANICS on
// count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("complexportal: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	// 3-WAY dispatch (guard e): a get/resolve plan -> byID (which 422s on empty ids,
	// so a replayed empty-ids plan cannot fall through to a walk); else a search query
	// or any structured filter -> search; else UnsatisfiableQuery. The ByID flag is
	// authoritative so an empty-ids get plan never degrades into a list-everything walk.
	switch {
	case st.ByID:
		return c.retrieveByID(gov, st.IDs, st.Reconcile)
	case st.Query != "" || st.Organism != "" || st.ComplexType != "" || st.Predicted != nil:
		return c.retrieveSearch(gov, st, pageSize)
	default:
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(
			fmt.Errorf("complexportal: retrieve: a search needs a free-text query or at least one structured filter; a get/resolve needs at least one complexAC"))
	}
}

// retrieveSearch walks /search/{query} by page index, reconciling the DISTINCT fetched
// count against the body total (totalNumberOfResults). Because the WS CLAMPS an
// out-of-range page (it never returns empty past the end), the walk is DRIVEN by an
// explicit page count derived from page 0's total; a re-listed id (the clamp
// signature) latches `unstable`. Every returned row is verified against every planned
// structured filter (extraneous rows dropped + latched).
func (c *Connector) retrieveSearch(gov *contract.Governor, st planSteps, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	query := st.Query
	if query == "" {
		query = "*" // a structured-filter-only search lists everything, then verifies client-side
	}

	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown           bool
		unstable             bool  // a complexAC re-appeared across pages (clamp signature / unstable enum)
		totalMutated         bool  // a page after page 0 reported a total diverging from page 0's
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		extraneous           bool  // a returned row did not satisfy a planned structured filter
		underReported        bool  // a probe past the page0-derived end revealed a real, not-yet-seen record
		probeUnknownTotal    bool  // the drain probe could NOT prove exhaustion: its total was UNKNOWN (404 / 200-empty-no-total)
		truncated            bool  // the walk hit hardPageCap before an affirmative exhaustion proof (a TRUNCATED walk)
		lastPageFull         bool  // the last record-bearing page held exactly pageSize rows (a boundary page)
		lastPageNum          int64 // the index of the last record-bearing page (for the drain probe)
	)
	// trackTotal latches a whole-walk divergence as it is OBSERVED on any page after
	// page 0 (record-bearing OR the terminal clamped/empty page), so an A->B->A
	// mutation is caught and a total reported ONLY on a trailing page is not missed
	// (guard a). An UNKNOWN total on a later page is also a divergence.
	trackTotal := func(pr pageResult) {
		if !pr.totalKnown || !startKnown || pr.total != startTotal {
			if !totalMutated {
				totalMutated = true
				if pr.totalKnown {
					mutatedTo = pr.total
				} else {
					mutatedTo = -1
				}
			}
		}
	}

	// pageCount is derived from page 0's total once we have it; until then we fetch a
	// single page (page 0) to read the total. An UNKNOWN total yields pageCount 1 (we
	// cannot derive a page count, so we do NOT keep walking — and the unknown total
	// downgrades below).
	pageCount := int64(1)
	pages := 0
	for pageNum := int64(0); pageNum < pageCount; pageNum++ {
		if pages >= hardPageCap {
			// Hit the absolute page backstop before the page0-derived count was exhausted:
			// the walk is TRUNCATED (we never reached the last page the total implied), so we
			// cannot prove the set drained -> downgrade (never Complete a truncated walk).
			truncated = true
			break
		}
		page, perr := c.searchPage(gov, query, pageNum, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if pageNum == 0 {
			// Page 0's total is the authoritative total; it anchors BOTH start and end (so a
			// known-zero first page is Complete(0,0), not an unknown-end downgrade) and drives
			// the page count for the rest of the walk.
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
			if startKnown && pageSize > 0 {
				// ceil(total/pageSize). A zero total => pageCount stays 1 (we still ran page 0,
				// which returned no rows -> Complete(0,0) below). A positive total drives the walk
				// across exactly the pages that hold it.
				pageCount = (startTotal + pageSize - 1) / pageSize
				if pageCount < 1 {
					pageCount = 1
				}
			}
			// total UNKNOWN: pageCount stays 1; we walk page 0 only and downgrade below.
		} else {
			// A page past page 0: latch any total divergence (A->B->A and trailing-page-only
			// mutations caught; guard a). This runs whether the page is record-bearing OR a
			// clamped/empty terminal page.
			trackTotal(page)
		}
		if len(page.records) == 0 {
			// An empty page terminates the walk early (a short/under-reported total). Its total
			// was already observed by trackTotal above (for pageNum != 0).
			break
		}
		endTotal = page.total
		// Track whether this record-bearing page filled exactly to the page boundary. A FULL
		// last page (== pageSize) is the only case where the page0-derived page count cannot
		// PROVE there is no further page (the boundary may coincide with the end, OR page 0's
		// total UNDER-REPORTED); a short last page proves exhaustion. The drain probe below
		// fires only when the walk ends on a full page (guard: PAGE-CLAMP DRAIN).
		lastPageFull = int64(len(page.records)) == pageSize
		lastPageNum = pageNum
		// SEARCH-FILTER VERIFICATION (guard b): drop any row that does not satisfy EVERY
		// planned structured filter; a row that fails is extraneous (the WS free-text search
		// does NOT field-filter, so we never trust it to have filtered) and must NOT be
		// stored or counted, or it would backfill a missing matching row into a false Complete.
		recs := filterSearch(page.records, st.Organism, st.ComplexType, st.Predicted, &extraneous)
		// appendRecords dedupes by complexAC and latches `unstable` on a re-listed id — which
		// is ALSO the page-clamp signature (a clamped page re-emits an already-seen page's
		// rows), so a clamped over-walk is caught here and downgrades rather than silently
		// double-counting.
		appendRecords(&raws, seen, recs, &unstable)
	}

	// PAGE-CLAMP DRAIN PROBE (the load-bearing guard for an UNDER-REPORTED/mutated total):
	// the page count came ONLY from page 0's total, so if the walk ended exactly on a FULL
	// page we have NOT verified there is no (pageCount+1)-th page — page 0's total may have
	// under-reported (a real 3rd record on a "total=2" set is never requested) or mutated.
	// We may NOT claim Complete on an unverified clamp, so when we would OTHERWISE Complete
	// AND the walk ended on a full boundary page, probe ONE more page. Because Complex Portal
	// CLAMPS past-the-end by RE-ECHOING records (it does NOT 404 at the true end), the probe
	// can only CONFIRM exhaustion when it RE-ECHOES the clamp signature carrying a KNOWN total
	// consistent with the start total (or is an empty page whose KNOWN total is consistent):
	//   - a not-already-seen record           -> the total UNDER-REPORTED   -> downgrade
	//   - a divergent KNOWN total              -> the total mutated mid-walk -> downgrade
	//   - a re-echoed (already-seen) row that NO LONGER satisfies a planned filter (its
	//     filtered field / canonical content changed) -> extraneous          -> downgrade
	//   - an UNKNOWN probe total (a 404 OR a 200-empty body WITHOUT a parseable
	//     totalNumberOfResults) -> the terminal/probe total is UNKNOWN, so a 404/empty probe
	//     is NOT a clean exhaustion proof here (the WS re-echoes — it does not 404 — at the
	//     true end) -> CANNOT prove drained -> downgrade (probe total UNKNOWN)
	//   - a PURE CLAMP RE-ECHO (ONLY already-seen ids that STILL satisfy every filter, NO new
	//     distinct record) WITH a STABLE KNOWN total -> the WS clamped the out-of-range probe
	//     page by re-emitting a valid page's records, which CONFIRMS exhaustion -> Complete
	//   - an EMPTY probe page WITH a STABLE KNOWN total -> the tail genuinely drained -> Complete
	// The benign re-echo (already-seen ids that STILL pass every filter) is the EXPECTED clamp
	// signature ON THE PROBE PAGE (documented at ~25-28); we must NOT latch `unstable` for it,
	// or an exact-boundary fully-reconciled set (e.g. 200 distinct over 2 full pages, probe
	// page re-echoes page 1) would wrongly return BestEffort. The probe is skipped entirely on
	// a SHORT last page (exhaustion already proven) so a non-boundary walk makes no extra
	// request. If the boundary walk would Complete but we have already hit the hardPageCap, we
	// cannot issue the probe -> the walk is TRUNCATED (cannot prove drained) -> downgrade.
	wouldComplete := st.Reconcile && startKnown && !unstable && !extraneous && !totalMutated && int64(len(raws)) == startTotal
	if wouldComplete && lastPageFull && pages > 0 {
		if pages >= hardPageCap {
			// We need one more page to prove the boundary drained but are at the absolute page
			// backstop — we cannot issue the probe, so we cannot prove exhaustion. TRUNCATED.
			truncated = true
		} else {
			probe, perr := c.searchPage(gov, query, lastPageNum+1, pageSize)
			if perr != nil {
				return contract.RecordSet{}, contract.Completeness{}, perr
			}
			pages++
			switch {
			case !probe.totalKnown:
				// UNKNOWN probe total (404 / 200-empty-no-total). The WS re-echoes (it does NOT
				// 404) at the true end, so an UNKNOWN-total probe response cannot CONFIRM the walk
				// drained: the authoritative terminal total is UNKNOWN -> cannot prove exhaustion.
				probeUnknownTotal = true
			case probe.total != startTotal:
				// A KNOWN total on the probe page that diverges from page 0's is a mid-walk mutation
				// past the derived end.
				if !totalMutated {
					totalMutated = true
					mutatedTo = probe.total
				}
			}
			// The DECISIVE record signal: validate EVERY probe row against the planned filters
			// (an already-seen re-echo whose filtered field flipped to non-matching latches
			// `extraneous`), then append ONLY genuinely-new (not-already-seen) records and report
			// whether any appeared. A pure clamp re-echo whose rows STILL satisfy every filter adds
			// nothing -> Complete is preserved (we do NOT latch `unstable` for the expected
			// re-echo). A NEW distinct record means the page-0 total under-reported -> downgrade.
			recs := filterProbeNewRecords(probe.records, seen, st.Organism, st.ComplexType, st.Predicted, &extraneous)
			if len(recs) > 0 {
				appendRecords(&raws, seen, recs, &unstable)
				underReported = true
			}
		}
	}

	// The WS exposes no stable server-side order, so impose the ascending complexAC sort
	// CLIENT-SIDE so the emitted order is reproducible regardless of page-walk order.
	// complexAC is unique, so this is a total order with no tiebreak.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	stableTotal := startKnown && !totalMutated

	switch {
	case st.Reconcile && startKnown && !unstable && !extraneous && !underReported && !probeUnknownTotal && !truncated && stableTotal && fetched == startTotal:
		// Reconciled: total known, stable, fully enumerated AND DRAINED (the page past the
		// last full boundary page added no new record, did not diverge, and CONFIRMED exhaustion
		// with a KNOWN consistent total — not a 404/empty-no-total UNKNOWN probe), the walk did
		// not truncate at the page cap, no extraneous row, fetched matches it. Gate on the
		// plan-snapshotted st.Reconcile (NOT live c.reconcile) so a stored plan replays under the
		// policy it was planned with (guard f).
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: totalNumberOfResults absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case truncated:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: walk hit the hard page cap (%d pages) before an exhaustion proof (TRUNCATED walk — cannot prove drained); fetched %d — count not reconciled", hardPageCap, fetched)), nil
	case probeUnknownTotal:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: drain probe past the page-0-derived end returned an UNKNOWN total (404 / 200-empty without totalNumberOfResults) — the WS re-echoes (it does not 404) at the true end, so the terminal/probe total is UNKNOWN and exhaustion cannot be proven; fetched %d — count not reconciled", fetched)), nil
	case underReported:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: page-0 total (%d) UNDER-REPORTED — a page past the derived end returned a new record (drain probe); fetched %d — count not reconciled", startTotal, fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: unstable enumeration (a complexAC re-listed across pages — clamped/over-walked page); fetched %d — count not reconciled", fetched)), nil
	case extraneous:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: a returned row did not satisfy a planned filter (wrong organism/type/predicted; extraneous row dropped); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: totalNumberOfResults mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: fetched %d of %d — count not reconciled", fetched, startTotal)), nil
	}
}

// retrieveByID fetches /complex/{complexAC} per deduped id. The deduped id set is the
// authoritative total (len); a 404 on an id is a known-missing complex (skipped) and a
// body whose OWN complexAc does not equal the requested id is a substituted/merged body
// (skipped, no count backfill) — both downgrade to BestEffort. An empty id list 422s
// (guard e at the Retrieve layer, so a replayed empty-ids plan cannot Complete). Gated
// on the PLAN's reconcile snapshot (guard f).
func (c *Connector) retrieveByID(gov *contract.Governor, ids []string, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids)
	if derr != nil {
		// Caller-fixable: a blank/empty get id (incl. a replayed empty-ids plan). 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("complexportal: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	var (
		raws        = make([]contract.RawRecord, 0, len(deduped))
		seen        = make(map[string]bool, len(deduped))
		substituted bool // a returned body's complexAc != requested id (merged/substituted)
	)
	for _, id := range deduped {
		body, status, err := c.complexByID(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// Missing complex upstream: skip it. fetched < authoritative downgrades below.
			continue
		}
		acc, canonical, cerr := canonicalizeComplex(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("complexportal: get %q: %w", id, cerr)
		}
		// BODY-ID VERIFICATION (guard c): the returned body's OWN complexAc must equal the
		// requested id. A merged/substituted/redirected body (a different complexAc) is NOT
		// stored or counted — it would falsely backfill the missing requested id into a
		// Complete. Latch `substituted` -> downgrade.
		if acc != id {
			substituted = true
			continue
		}
		// Defensive dedupe (the deduped id set already collapses repeats, but never store the
		// same complexAc twice if the upstream somehow served it under two requests).
		if seen[acc] {
			continue
		}
		seen[acc] = true
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Defensive ascending complexAC sort so emit order never depends on the request order.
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
	case reconcile && !substituted && fetched == authoritative:
		// Gate on the PLAN's reconcile snapshot (guard f).
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	case substituted:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: a returned body's complexAc was not the requested id (substituted/merged body dropped); fetched %d of %d — count not reconciled", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("complexportal: fetched %d of %d requested complexes (some complexAC 404/missing) — count not reconciled", fetched, authoritative)), nil
	}
}

// filterSearch keeps only records satisfying EVERY planned structured filter and sets
// extraneous=true if any returned record fails one. The Complex Portal /search endpoint
// is free-text (it does NOT field-filter), so a row that does not match organism /
// complex_type / predicted must NOT be stored or counted: an extraneous row would
// otherwise backfill a missing matching row into a false Complete. Each filtered field
// is recovered from the row's OWN canonical bytes (a verbatim copy of what the WS
// returned), mirroring the get/resolve body verification but for the search filter set.
func filterSearch(recs []searchRow, organism, complexType string, predicted *bool, extraneous *bool) []contract.RawRecord {
	out := make([]contract.RawRecord, 0, len(recs))
	for _, r := range recs {
		if !rowMatchesFilters(r, organism, complexType, predicted) {
			*extraneous = true
			continue
		}
		out = append(out, r.rec)
	}
	return out
}

// rowMatchesFilters reports whether one search row satisfies EVERY planned structured
// filter. An ABSENT filtered field is UNVERIFIABLE and therefore NOT a match (a row whose
// predictedComplex is nil is never coerced to false to satisfy predicted=false; same for an
// organism/type the row does not carry). It is the single per-row verification predicate
// shared by the main-walk filterSearch and the drain-probe new-record check.
func rowMatchesFilters(r searchRow, organism, complexType string, predicted *bool) bool {
	if organism != "" && !organismMatches(r.organism, organism) {
		return false
	}
	if complexType != "" && !strings.EqualFold(strings.TrimSpace(r.complexType), complexType) {
		return false
	}
	// ABSENT FIELD != VERIFIED MATCH: a row whose predictedComplex is ABSENT (nil) is
	// UNVERIFIABLE — coercing absent->false would let it falsely satisfy predicted=false and
	// backfill a Complete. Treat absent (and any genuine mismatch) as a non-match.
	if predicted != nil && (r.predicted == nil || *r.predicted != *predicted) {
		return false
	}
	return true
}

// filterProbeNewRecords selects the records on the DRAIN-PROBE page that are genuinely NEW
// (a complexAC not already seen during the main walk), applying the SAME filter
// verification the START list applies (rule B: an END/terminal re-list applies the same
// validation as the START list) to EVERY probe row — including the already-seen re-echoes.
// The expected page-clamp signature on the probe page is a re-echo of ALREADY-SEEN records;
// a re-echo whose filtered field (or canonical content) STILL satisfies every planned filter
// is the benign clamp signature: NOT new, NOT an instability signal, ignored without latching.
// But a re-echoed row whose filtered field FLIPPED to non-matching must NOT be silently
// skipped — it latches `extraneous` exactly as the START list would have (a re-echo is only a
// valid clamp signature when it STILL satisfies every filter). Only a NOT-already-seen record
// survives, and any probe row (new OR re-echoed) that violates a planned filter latches
// `extraneous`. A non-empty return means the page-0 total UNDER-REPORTED -> downgrade.
func filterProbeNewRecords(recs []searchRow, seen map[string]bool, organism, complexType string, predicted *bool, extraneous *bool) []contract.RawRecord {
	out := make([]contract.RawRecord, 0, len(recs))
	for _, r := range recs {
		// Filter-validate FIRST (before the already-seen skip): a re-echoed row whose filtered
		// field changed to non-matching is extraneous, not a benign clamp. Only a re-echo that
		// STILL satisfies every planned filter counts as the expected clamp signature.
		if !rowMatchesFilters(r, organism, complexType, predicted) {
			*extraneous = true
			continue
		}
		if seen[r.rec.SourceAccession] {
			// Benign clamp re-echo of an already-seen record that STILL passes every filter: NOT a
			// new distinct record and NOT an instability signal. Ignore it (do not latch anything).
			continue
		}
		out = append(out, r.rec)
	}
	return out
}

// organismMatches reports whether a returned organismName matches the planned organism
// filter. The WS organismName is "Homo sapiens; 9606" (name; taxid), so a filter value
// may be the taxid ("9606"), the species name ("Homo sapiens"), or a substring; we
// accept an exact (case-insensitive) match on either the name half or the taxid half,
// or a full-string case-insensitive equality. This is intentionally strict: a row whose
// organism does not contain the requested token is extraneous.
func organismMatches(organismName, want string) bool {
	want = strings.TrimSpace(want)
	if want == "" {
		return true
	}
	full := strings.TrimSpace(organismName)
	if strings.EqualFold(full, want) {
		return true
	}
	// Split "Name; taxid" into the two halves and compare each exactly (case-insensitive).
	if i := strings.LastIndex(full, ";"); i >= 0 {
		name := strings.TrimSpace(full[:i])
		taxid := strings.TrimSpace(full[i+1:])
		if strings.EqualFold(name, want) || strings.EqualFold(taxid, want) {
			return true
		}
	}
	return false
}

// appendRecords appends de-duplicated records (by complexAC) to raws, flagging
// unstable=true if an id re-appears. On Complex Portal a re-listed id is ALSO the
// page-clamp signature (a clamped page re-emits an already-seen page's rows), so this
// guards both genuine unstable enumeration and a clamped over-walk; we never count or
// store an id twice.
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

// searchRow is one decoded+canonicalized search element: the canonical RawRecord plus
// the (TRANSIENT, never-hashed) projected fields the search-filter verification needs.
// The fields here are read ONLY to verify the planned filters; they are NOT what gets
// hashed (the canonical rr.Raw is). predicted is a *bool so an ABSENT predictedComplex
// field stays nil (UNVERIFIABLE) and is NEVER coerced to false — an absent filtered field
// cannot be a verified match (see filterSearch).
type searchRow struct {
	rec         contract.RawRecord
	organism    string
	complexType string
	predicted   *bool
}

// pageResult is the decoded view of one /search page: the authoritative total (from the
// BODY field totalNumberOfResults), whether it was present, and the per-record search
// rows (already canonicalized + keyed by complexAC). The total is TRANSIENT pagination
// metadata — never hashed and never stored in a RawRecord.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []searchRow
}

// searchResponse is the typed view of the /search envelope. Only totalNumberOfResults
// (the authoritative total) and elements (the rows) are needed; size/facets are ignored
// (size is a per-page echo, facets are unused), and NONE of the envelope fields ever
// enter a RawRecord or the hash.
type searchResponse struct {
	TotalNumberOfResults *json.Number      `json:"totalNumberOfResults"`
	Elements             []json.RawMessage `json:"elements"`
}

// searchElement is the typed view over the STABLE per-row fields the filter
// verification reads (complexAC, organismName, complexType, predictedComplex). It is
// NOT the hashed form — the verbatim canonical bytes are; this just recovers the keyed
// id and the filtered fields.
type searchElement struct {
	ComplexAC        string `json:"complexAC"`
	OrganismName     string `json:"organismName"`
	ComplexType      string `json:"complexType"`
	PredictedComplex *bool  `json:"predictedComplex"`
}

// searchPage performs ONE page/number /search/{query} GET under a Governor permit. A
// 404 is an honest empty page (no results); the total stays UNKNOWN there. A 400 is a
// caller-fixable rejected query (the caller's free-text term was rejected) -> 422.
func (c *Connector) searchPage(gov *contract.Governor, query string, pageNum, pageSize int64) (pageResult, error) {
	q := url.Values{}
	q.Set("page", strconv.FormatInt(pageNum, 10))
	q.Set("number", strconv.FormatInt(pageSize, 10))
	u := c.rest + searchPath + url.PathEscape(query) + "?" + q.Encode()

	body, status, retryAfter, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	switch status {
	case http.StatusOK:
		// fall through to decode
	case http.StatusNotFound:
		// Honest empty page (the WS may 404 a no-result query). Total stays UNKNOWN.
		return pageResult{}, nil
	case http.StatusBadRequest:
		// A rejected free-text query is caller-fixable, not a server fault. 422.
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("complexportal: search query %q rejected by upstream (400)", query))
	default:
		_ = retryAfter
		return pageResult{}, fmt.Errorf("complexportal: search: unexpected status %d", status)
	}

	var env searchResponse
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("complexportal: search: decode response: %w", err)
	}
	// FULL-BODY / EOF: json.Decoder.Decode reads only the FIRST JSON value and ignores
	// anything after it, so a 200 body like `{"totalNumberOfResults":0,"elements":[]}{...}`
	// would be accepted as the whole (here EMPTY) page — dropped upstream bytes that corrupt
	// the listing and can falsely Complete(0,0) off a truncated empty first value. REQUIRE EOF.
	if err := requireEOF(dec); err != nil {
		return pageResult{}, fmt.Errorf("complexportal: search: decode response: %w", err)
	}

	total, totalKnown := parseTotal(env.TotalNumberOfResults)
	pr := pageResult{total: total, totalKnown: totalKnown}
	pr.records = make([]searchRow, 0, len(env.Elements))
	for i, raw := range env.Elements {
		acc, canonical, cerr := canonicalizeElement(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("complexportal: search: element[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null element (shouldn't happen) is skipped
		}
		var el searchElement
		ed := json.NewDecoder(bytes.NewReader(raw))
		ed.UseNumber()
		if err := ed.Decode(&el); err != nil {
			return pageResult{}, fmt.Errorf("complexportal: search: element[%d] decode fields: %w", i, err)
		}
		// Carry the predictedComplex pointer VERBATIM (nil when the field is absent). It
		// must NOT be coerced to false: an absent filtered field is UNVERIFIABLE, so it can
		// never count as a verified match (filterSearch treats nil-vs-a-predicted-filter as
		// extraneous).
		pr.records = append(pr.records, searchRow{
			rec:         contract.RawRecord{SourceAccession: acc, Raw: canonical},
			organism:    el.OrganismName,
			complexType: el.ComplexType,
			predicted:   el.PredictedComplex,
		})
	}
	return pr, nil
}

// complexByID performs ONE /complex/{complexAC} GET under a Governor permit. The
// verbatim body bytes (canonicalized by the caller) are the RawRecord payload. A 404
// returns (nil, 404, nil) so the caller skips the missing complex and downgrades. A 400
// (malformed id) is caller-fixable -> 422.
func (c *Connector) complexByID(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + complexPath + url.PathEscape(id)
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return nil, status, err
	}
	if status == http.StatusBadRequest {
		// A malformed complexAC the WS rejects is caller-fixable, not a server fault. 422.
		return nil, status, contract.UnsatisfiableQuery(fmt.Errorf("complexportal: complex id %q rejected by upstream (400)", id))
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. Complex Portal specifics: a 404 is
// reported success (a known-missing/known-empty signal, not an outage) so the caller
// decides skip/empty; a 400 is reported success (caller-fixable, the caller maps it to
// 422); a 429 is OutcomeThrottled + retried (honoring Retry-After if present, else
// capped backoff); any other 5xx is OutcomeFailed. It returns the body, status, and the
// parsed Retry-After (TRANSIENT — drives backoff only, never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, time.Duration, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("complexportal: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("complexportal: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("complexportal: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("complexportal: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusNotFound:
			// Missing/empty: not an error, a known-missing/known-empty signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, retryAfter, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query/id: not a server fault; the caller maps it to 422.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, retryAfter, fmt.Errorf("complexportal: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, 0, fmt.Errorf("complexportal: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, 0, fmt.Errorf("complexportal: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// Retry-After (0 if absent; TRANSIENT and never hashed), and any read error.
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

// parseTotal reads the authoritative total from the body's totalNumberOfResults. An
// absent or unparseable/negative value yields (0,false) => UNKNOWN (never a spurious 0).
// The total is TRANSIENT pagination metadata used only to reconcile and to derive the
// page count; it never enters a RawRecord or the hash.
func parseTotal(n *json.Number) (int64, bool) {
	if n == nil {
		return 0, false
	}
	v, err := n.Int64()
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

// backoff: sleep before a throttle retry (honors Retry-After, else capped exponential);
// the only time-dependent call, and never influences the hash.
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

// canonicalizeElement extracts the unique complexAC from a SEARCH element and re-emits
// it with recursively sorted keys. Search elements spell the id "complexAC".
func canonicalizeElement(raw []byte) (string, []byte, error) {
	return canonicalize(raw, "complexAC")
}

// canonicalizeComplex extracts the unique complexAc from a full COMPLEX body and
// re-emits it with recursively sorted keys. Full bodies spell the id "complexAc".
func canonicalizeComplex(raw []byte) (string, []byte, error) {
	return canonicalize(raw, "complexAc")
}

// canonicalize decodes raw, reads the unique id from idKey, and re-emits the object with
// every object's keys recursively sorted (UseNumber so integer-vs-float survives),
// producing byte-identical output for any key-order permutation of the same logical
// record. A missing/blank id is a hard error (every complex carries one; without it the
// record is unkeyable). A JSON null returns ("", nil, nil) so the caller skips it.
func canonicalize(raw []byte, idKey string) (string, []byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", nil, fmt.Errorf("decode: %w", err)
	}
	// FULL-BODY / EOF: a full /complex/{id} body is untrusted bytes — Decode reads only the
	// FIRST value, so a multi-value body `{...}{...}` would be silently truncated to the first
	// object and counted Complete. REQUIRE EOF. (Search elements are bounded json.RawMessage
	// values, so this is a no-op for them: EOF immediately follows the one value.)
	if err := requireEOF(dec); err != nil {
		return "", nil, fmt.Errorf("decode: %w", err)
	}
	if v == nil {
		return "", nil, nil
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf("complex is not a JSON object")
	}
	id, _ := obj[idKey].(string)
	if id == "" {
		return "", nil, fmt.Errorf("complex is missing the unique %q field", idKey)
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return id, buf.Bytes(), nil
}

// requireEOF asserts a json.Decoder consumed the WHOLE input: after the single expected
// top-level value, the next token must be io.EOF. Trailing/extra JSON (a second value,
// garbage) means the body carried more than the one value decoded — dropped bytes that
// corrupt the canonical Raw (hash impurity) and can falsely prove completion. Trailing
// whitespace/newlines tokenize to io.EOF (fine); any non-EOF outcome is a hard error.
func requireEOF(dec *json.Decoder) error {
	if _, err := dec.Token(); err != io.EOF {
		if err != nil {
			return fmt.Errorf("trailing data after JSON value: %w", err)
		}
		return fmt.Errorf("trailing data after JSON value")
	}
	return nil
}

// encodeCanonical writes v to buf as deterministic JSON: object keys are sorted
// ascending by their raw string bytes, arrays preserve their element order, and scalars
// are emitted via marshalNoEscape (total and deterministic for json.Number, string,
// bool, nil). This is a connector-local, dependency-free canonicalizer (intentionally
// NOT imported across connectors and NOT added to engine/).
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
		// verbatim in the canonical Raw. The decoded field value is identical either way,
		// so the logical-record hash is unaffected.
		b, err := marshalNoEscape(t)
		if err != nil {
			return fmt.Errorf("encode scalar %T: %w", t, err)
		}
		buf.Write(b)
		return nil
	}
}

// marshalNoEscape JSON-encodes v with HTML-escaping disabled and the trailing newline
// json.Encoder appends trimmed, so it is a drop-in for json.Marshal inside the
// canonicalizer that does not rewrite <, >, & in string values/keys.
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

// complexDoc is the typed view over the STABLE Complex Portal paths, decoding BOTH the
// search-element shape (complexAC/complexName/organismName/description) AND the full-body
// shape (complexAc/name/species/functions) so a record stored from either endpoint
// normalizes uniformly. Decoding into a typed struct (NOT a blind map) means key churn
// outside these paths cannot move the logical-record hash. The verbatim canonical Raw
// (which is hashed) carries the full object; these are the projected, queryable fields.
type complexDoc struct {
	// id: search elements use "complexAC", full bodies use "complexAc". Both are decoded;
	// pickID prefers whichever is non-empty.
	ComplexACUpper string `json:"complexAC"`
	ComplexACLower string `json:"complexAc"`
	// name: search elements use "complexName", full bodies use "name".
	ComplexName string `json:"complexName"`
	Name        string `json:"name"`
	// organism: search elements use "organismName", full bodies use "species".
	OrganismName     string   `json:"organismName"`
	Species          string   `json:"species"`
	Description      string   `json:"description"`
	SystematicName   string   `json:"systematicName"`
	ComplexType      string   `json:"complexType"`
	PredictedComplex *bool    `json:"predictedComplex"`
	EvidenceType     string   `json:"evidenceType"`
	Functions        []string `json:"functions"`
	Synonyms         []string `json:"synonyms"`
}

// pickID returns the complex accession, preferring complexAc (full body) then complexAC
// (search element). One of them is always present (canonicalize enforced it).
func (d complexDoc) pickID() string {
	if d.ComplexACLower != "" {
		return d.ComplexACLower
	}
	return d.ComplexACUpper
}

func (d complexDoc) pickName() string {
	if d.Name != "" {
		return d.Name
	}
	return d.ComplexName
}

func (d complexDoc) pickOrganism() string {
	if d.Species != "" {
		return d.Species
	}
	return d.OrganismName
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE function
// of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE complex paths, carries the verbatim
// canonical Raw as SourceNative, sorts every emitted slice by a Raw-derived key, and
// reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending complexAC sort so the emitted order is a pure function of the
	// Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		var d complexDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("complexportal: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"complex_ac":      rr.SourceAccession,
			"name":            emptyToNil(d.pickName()),
			"organism":        emptyToNil(d.pickOrganism()),
			"description":     emptyToNil(d.Description),
			"systematic_name": emptyToNil(d.SystematicName),
			"complex_type":    emptyToNil(d.ComplexType),
			"evidence_type":   emptyToNil(d.EvidenceType),
			"predicted":       boolOrNil(d.PredictedComplex),
			// HASH PURITY (rule A): functions and synonyms are emitted by the WS in an
			// UNSTABLE upstream order (a server reorder of the same logical set would
			// churn the Fields hash, since the canon serializer preserves array order).
			// Neither slice's source order is its stable semantic key, so we sort each
			// by its Raw-derived value before emit — the emitted order is then a PURE
			// function of content, not of upstream/page-walk ordering.
			"functions": sortedStringsOrNil(d.Functions),
			"synonyms":  sortedStringsOrNil(d.Synonyms),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// A complex record carries no genomic coordinates and no measured physical
			// quantity, so Assembly and Units are intentionally empty.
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

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE, order-stable
// function of the canonicalized Raw bodies. Complex Portal exposes no single global
// release field on the WS, so the watermark is a digest over the complexAC-sorted
// "complexAC\n<sha256(raw)>\n" lines. It reads no clock and no map order, so the
// snapshot SourceVersion Verify re-derives from the stored bytes is stable. An empty
// set yields "".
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

// dedupNonEmpty de-duplicates the get/resolve complexAC list (first-seen order) and
// rejects a blank id loudly, a MALFORMED (non-CPX-<digits>) id loudly, AND an empty list
// loudly (all three are caller-fixable, never a silent list-everything or a 404-masked
// miss). A caller repeating an id is benign — collapsed silently so it is neither
// double-fetched nor double-counted.
//
// MALFORMED-ID 422 (vs a 404-masked miss): a non-blank but malformed accession (e.g.
// "not-a-cpx") that the upstream happens to 404 would otherwise be treated as a
// known-missing complex -> BestEffort, hiding a caller-fixable error behind a partial
// result. Validating the complex-AC shape here (called by BOTH Plan and retrieveByID)
// surfaces it as UnsatisfiableQuery (422) instead, at the layer that wraps this error.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty complexAC")
		}
		if !isComplexAC(s) {
			return nil, fmt.Errorf("get/resolve id %q is not a valid complex accession (expected CPX-<digits>)", s)
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("get/resolve requires at least one complexAC")
	}
	return out, nil
}

// isComplexAC reports whether id has the canonical Complex Portal accession shape:
// the literal prefix "CPX-" followed by one or more ASCII digits (e.g. "CPX-6036"). A
// non-blank id that fails this is MALFORMED and caller-fixable (422) — never forwarded to
// the WS to be 404-masked into a known-missing downgrade.
func isComplexAC(id string) bool {
	const prefix = "CPX-"
	if !strings.HasPrefix(id, prefix) {
		return false
	}
	digits := id[len(prefix):]
	if digits == "" {
		return false
	}
	for _, r := range digits {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// emptyToNil maps an empty string to nil so a missing field becomes an explicit canon
// null rather than a present empty string.
func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// boolOrNil returns the bool when present, else nil (an absent boolean is canon null,
// never a spurious false).
func boolOrNil(b *bool) any {
	if b == nil {
		return nil
	}
	return *b
}

// sortedStringsOrNil returns a CONTENT-SORTED copy of the slice when non-empty, else nil
// (an absent/empty array is canon null rather than an empty list). HASH PURITY (rule A):
// functions/synonyms arrive in an unstable upstream order, and the canon serializer
// preserves array order, so emitting them verbatim would let a server reorder of the
// same logical set churn the Fields hash. Sorting by the Raw-derived string value makes
// the emitted order a pure function of content. The input slice is NOT mutated (we sort a
// copy) so the verbatim SourceNative bytes are untouched.
func sortedStringsOrNil(s []string) any {
	if len(s) == 0 {
		return nil
	}
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// --- search construction -----------------------------------------------------

// buildSearch translates the normalized filters into a free-text query plus the
// structured filters verified in Retrieve, using the same ordered rule table
// FilterSemantics publishes. The WS /search endpoint matches a single free-text query
// (mapped from the `query` field), while organism / complex_type / predicted are
// STRUCTURED filters the WS does NOT honor server-side — they are carried in the plan and
// verified client-side in Retrieve (the SEARCH-FILTER VERIFICATION guard). Zero filters
// is rejected (a Complex Portal search needs at least one term); an unknown field, a
// wrong operator, or a blank value are HARD errors so a caller's filter is never silently
// dropped.
func buildSearch(filters []contract.Filter) (query, organism, complexType string, predicted *bool, err error) {
	if len(filters) == 0 {
		return "", "", "", nil, fmt.Errorf("a Complex Portal search requires at least one filter (a query term or an organism/complex_type/predicted filter)")
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", "", "", nil, fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", "", "", nil, fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return "", "", "", nil, fmt.Errorf("filter field %q requires a non-empty value", f.Field)
		}
		switch f.Field {
		case "query":
			query = f.Value
		case "organism":
			organism = f.Value
		case "complex_type":
			complexType = f.Value
		case "predicted":
			b, perr := strconv.ParseBool(strings.TrimSpace(f.Value))
			if perr != nil {
				return "", "", "", nil, fmt.Errorf("filter field %q requires a boolean value (true/false), got %q", f.Field, f.Value)
			}
			predicted = &b
		}
	}
	return query, organism, complexType, predicted, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to the Complex
// Portal search. The slice order is load-bearing: the semantics Hash is computed over
// json.Marshal of the ordered slice, NEVER a Go map (which would leak iteration order
// into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // how the field maps to the request ("query" path vs a client-side filter)
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. `query` maps
// to the WS free-text /search path; `organism`, `complex_type`, and `predicted` are
// CLIENT-SIDE-verified filters the WS does not honor server-side (carried in the plan and
// checked against every returned row in Retrieve).
func defaultRules() []rule {
	return []rule{
		{Field: "query", Op: "eq", Param: "search_query", Type: "string"},
		{Field: "organism", Op: "eq", Param: "client_filter", Type: "string"},
		{Field: "complex_type", Op: "eq", Param: "client_filter", Type: "string"},
		{Field: "predicted", Op: "eq", Param: "client_filter", Type: "boolean"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the Complex Portal web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("complexportal: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list. It
// is derived from the same ordered slice so it never leaks map order.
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
