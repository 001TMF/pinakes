// Package gtex is the GTEx Portal (gtexportal.org/api/v2) connector for the
// "expression" domain over the /expression/medianGeneExpression endpoint (the
// open-access summary table of median gene expression per gene per tissue). It is
// an offset/page archetype (closest siblings: openfda, pubchem, cbioportal): one
// GET returns a page of expression objects plus an authoritative total in a BODY
// envelope (paging_info.totalNumberOfItems), walked by page/itemsPerPage.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// GTEx-specific deltas:
//   - Endpoint: /api/v2/expression/medianGeneExpression. There is NO single unique
//     field per record; one row is the (datasetId, gencodeId, tissueSiteDetailId)
//     tuple. SourceAccession is the COMPOSITE stable id "datasetId|gencodeId|
//     tissueSiteDetailId" projected from the record's own fields — the unique key
//     the walk dedups on, the forced sort orders by, and Normalize re-derives.
//   - Total: paging_info.totalNumberOfItems — a BODY field, authoritative (like
//     openFDA's meta.results.total). Absent/unparseable/negative => UNKNOWN (never
//     0), so we never falsely Complete(0,0). An empty data array with total 0 is an
//     honest Complete(0,0).
//   - IMPOSED SORT: GTEx medianGeneExpression exposes no server-side sort= param, so
//     the order is imposed CLIENT-SIDE: a defensive ascending sort by the composite
//     SourceAccession before emit AND in Normalize. The composite id is unique, so
//     this is a total order with no tiebreak, and the emitted order is reproducible
//     regardless of the page-walk order the server returned.
//   - Pagination: page/itemsPerPage (0-based page index; itemsPerPage<=100000). The
//     walk DRAINS every page to exhaustion — the ONLY terminator is a genuinely short
//     or empty page (a full page always provokes one more GET). It never stops early at
//     len>=total, and it does NOT trust paging_info.numberOfPages as a terminator
//     (GTEx derives numberOfPages from the same total, so stopping on it would be the
//     same forbidden early stop and would mask an under-reported total/page-count). An
//     under-reported total or an A->B->A total mutation on a later page is therefore
//     surfaced rather than masked.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, totalNumberOfItems was
//     known and STABLE across the whole walk (a totalMutated latch catches A->B->A),
//     no composite id was re-listed, and fetched == total. Any shortfall, an
//     unknown/mutated total, or a re-listed id -> BestEffort with a specific reason.
//     NewComplete PANICS on count!=authoritative, so the guards in Retrieve are
//     load-bearing.
//   - get/resolve: keyed by gencodeId (a versioned GENCODE gene id, e.g.
//     ENSG00000227232.5). The endpoint is queried with the deduped gencodeId set as
//     repeated gencodeId= params; the authoritative total is the server's
//     paging_info.totalNumberOfItems for that union. Each returned record's OWN
//     gencodeId is VERIFIED to be in the requested set — a substituted/merged body
//     (a gencodeId never asked for) must NOT backfill the count, so it is dropped and
//     the result downgrades. A blank or malformed gencodeId is caller-fixable (422).
//   - Canonicalized Raw: each expression object's verbatim bytes are re-serialized
//     with recursively sorted keys (UseNumber, preserving integer-vs-float) before
//     storage, so nested-object key order cannot churn the snapshot/hash.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (Retry-After honored if
//     present); any other 5xx -> OutcomeFailed + hard error. A non-200 body is never
//     canonicalized into a RawRecord.
//   - Auth: none (the open-access summary API requires no key; the controlled
//     individual-level data is dbGaP and is NOT served here).
package gtex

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
const sourceID = "gtex"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "expression/1.0.0"

// endpointPath is the GTEx median-gene-expression endpoint, relative to the rest base.
const endpointPath = "/api/v2/expression/medianGeneExpression"

// defaultDatasetId is the GTEx release the endpoint defaults to when datasetId is
// omitted. We pin it explicitly so the request is reproducible and the composite
// SourceAccession is stable (the server default could shift across releases).
const defaultDatasetId = "gtex_v10"

// maxItemsPerPage is GTEx's documented cap on itemsPerPage.
const maxItemsPerPage int64 = 100000

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (total huge, pages never empty) cannot loop forever. The median-expression table
// is per-gene small (tens of tissues), so this is generous.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (A 429 may carry a Retry-After; if present it is honored, else the
// schedule is capped exponential.)
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for GTEx medianGeneExpression. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // GTEx base, e.g. https://gtexportal.org
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to [1,maxItemsPerPage], and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("gtex: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("gtex: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxItemsPerPage {
		ps = maxItemsPerPage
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
	// GencodeIDs is the gencodeId set the query selects on. For get/resolve it is
	// the requested id list (authoritative is the server total for the union, and
	// each returned body's own gencodeId is verified against this set). For search
	// it is the single gencodeId the filter mapped to (medianGeneExpression requires
	// at least one gencodeId).
	GencodeIDs []string `json:"gencode_ids,omitempty"`
	// Tissue is an optional tissueSiteDetailId filter (search only); empty = all tissues.
	Tissue string `json:"tissue,omitempty"`
	// DatasetID pins the GTEx release queried (defaults to defaultDatasetId).
	DatasetID string `json:"dataset_id"`
	// ByID marks a get/resolve plan (body-gencodeId verification + dedup semantics).
	ByID bool `json:"by_id"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the gencodeId list drives the query (ByID=true; each returned
// body's own gencodeId is verified against the requested set in Retrieve). For
// search it translates the normalized filters into a gencodeId (required) plus an
// optional tissue filter via the same ordered rule table FilterSemantics publishes.
// The client-side composite-id sort is connector POLICY applied in Retrieve, so
// there is nothing query-specific to inject here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile, DatasetID: defaultDatasetId}
	switch q.Operation {
	case "get", "resolve":
		st.ByID = true
		st.GencodeIDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		gencode, tissue, err := buildSearch(q.Filters)
		if err != nil {
			// Caller-fixable: a missing/blank gencodeId, unknown field, or wrong operator. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gtex: plan: %w", err))
		}
		st.GencodeIDs = []string{gencode}
		st.Tissue = tissue
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("gtex: plan: marshal steps: %w", err)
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
// count reconciliation, honoring complete-or-fail. It returns CompleteState only
// when reconcile is on, paging_info.totalNumberOfItems was known and STABLE across
// the WHOLE walk (including the terminal empty page), no composite id was re-listed,
// no returned record was substituted (get/resolve) or extraneous to the requested
// filters (search), and fetched == total; otherwise BestEffort with a reason.
// NewComplete PANICS on count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gtex: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxItemsPerPage {
		pageSize = c.pageSize
	}
	datasetID := st.DatasetID
	if datasetID == "" {
		datasetID = defaultDatasetId
	}

	// Resolve and validate the gencodeId set. Blank/malformed ids are caller-fixable
	// (422) on BOTH search and get/resolve. The deduped set is the query selector;
	// for get/resolve it is also the set each returned body's gencodeId is verified
	// against (a substituted body must not backfill the count).
	gencodeIDs, derr := dedupValidGencode(st.GencodeIDs)
	if derr != nil {
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("gtex: retrieve: %w", derr))
	}
	if len(gencodeIDs) == 0 {
		// medianGeneExpression requires at least one gencodeId; an empty selector is
		// caller-fixable rather than a silent list-everything.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("gtex: retrieve: at least one gencodeId is required"))
	}
	allowed := make(map[string]bool, len(gencodeIDs))
	for _, g := range gencodeIDs {
		allowed[g] = true
	}

	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown           bool
		unstable             bool  // a composite id re-appeared across pages -> unstable enumeration
		totalMutated         bool  // a record-bearing page after page 0 diverged from page 0's total (A->B->A caught)
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		substituted          bool  // a returned body's gencodeId was outside the requested set (get/resolve)
		extraneous           bool  // a search result did not satisfy a requested filter (wrong tissue/gencodeId)
	)
	// trackTotal latches a whole-walk divergence as it is OBSERVED on any record-bearing
	// page after page 0, so an A->B->A mutation (an interior page reports a different
	// total, then a later page reverts to page 0's) is still caught — comparing only
	// page 0 against the final page would miss it. An UNKNOWN total on a later page is
	// also a divergence.
	trackTotal := func(pr pageResult) {
		if !pr.totalKnown || !startKnown || pr.total != startTotal {
			if !totalMutated {
				totalMutated = true
				if pr.totalKnown {
					mutatedTo = pr.total
				} else {
					mutatedTo = -1 // a later page dropped the total entirely
				}
			}
		}
	}

	pages := 0
	for pageNum := int64(0); ; pageNum++ {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		page, perr := c.fetchPage(gov, gencodeIDs, st.Tissue, datasetID, pageNum, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if pageNum == 0 {
			// The FIRST page's totalNumberOfItems is the authoritative total; it anchors
			// BOTH start and end (so a known-zero first page is Complete(0,0), not an
			// unknown-end downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
		}
		if len(page.records) == 0 {
			// An empty page terminates the walk. Its echoed total is NOT taken as the
			// end-total (the end-count stays at the last record-bearing page's value), but
			// the whole-walk total-stability latch MUST still observe it: a count that
			// mutates and is reported ONLY on the trailing empty page (e.g. page0 total=2
			// with 2 rows, page1 total=3 with 0 rows) would otherwise be missed and the walk
			// would falsely Complete(2,2). So on a SUBSEQUENT empty page (pageNum != 0) run
			// the SAME total-divergence check used for record-bearing pages against this
			// terminal page's total — latch totalMutated if it is known and differs from
			// page 0's total, or if known-ness flips. (A pageNum==0 empty page IS the
			// authoritative anchor itself — an honest Complete(0,0) — so it is excluded.)
			if pageNum != 0 {
				trackTotal(page)
			}
			break
		}
		if pageNum != 0 {
			// Latch a whole-walk divergence as it is observed on a record-bearing page
			// (A->B->A caught). A trailing empty page is excluded above so its echoed total
			// cannot spuriously trip the mutation latch.
			trackTotal(page)
		}
		endTotal = page.total
		// On get/resolve, drop any record whose OWN gencodeId is outside the requested
		// set OR whose OWN datasetId is not the PINNED release (a substituted/merged body,
		// or a wrong-release row, must NOT backfill the count) and flag it. On search,
		// verify each returned record satisfies EVERY planned filter — the SAME pinned
		// datasetId, the SAME gencodeId, and (when present) tissueSiteDetailId the plan
		// encoded; a record that does NOT match every requested filter is extraneous (e.g.
		// a wrong-tissue or wrong-dataset row the upstream returned that would otherwise
		// backfill the missing matching row into a false Complete), so it is dropped and an
		// `extraneous` flag is latched to downgrade.
		recs := page.records
		switch {
		case st.ByID:
			recs = filterAllowed(recs, allowed, datasetID, &substituted)
		default: // search
			recs = filterSearch(recs, allowed, st.Tissue, datasetID, &extraneous)
		}
		appendRecords(&raws, seen, recs, &unstable)
		// We deliberately do NOT stop early at len(raws) >= total: the page walk is DRAINED
		// to exhaustion. The ONLY terminators are a genuinely short page (here) or an empty
		// page (above) — a full page always provokes one more GET. numberOfPages is NOT a
		// terminator: GTEx derives it as ceil(totalNumberOfItems/itemsPerPage) from the SAME
		// total, so trusting it to stop the walk is functionally identical to the forbidden
		// len>=total early stop (it would mask an UNDER-reported total/page-count, dropping a
		// real later page). An under-reported total that a later record-bearing page exceeds —
		// or an A->B->A total mutation on a page past the reported total — is surfaced because
		// draining reaches that page: trackTotal runs over it and the extra record makes
		// fetched != total -> BestEffort instead of a false Complete.
		if int64(len(page.records)) < pageSize {
			// A short page: fewer records than itemsPerPage means there is no further page to
			// fetch. This is the sole defensive terminator and always applies, regardless of
			// the (untrusted) numberOfPages hint.
			break
		}
	}

	// GTEx exposes no server-side sort, so impose the ascending composite-id sort
	// CLIENT-SIDE so the emitted order is reproducible regardless of the page-walk
	// order. The composite id is unique, so this is a total order with no tiebreak.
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
	case st.Reconcile && startKnown && !unstable && !substituted && !extraneous && stableTotal && fetched == startTotal:
		// Reconciled: total known, stable, fully enumerated, no substituted/extraneous body, fetched matches it.
		// Gate on the plan-snapshotted st.Reconcile (NOT live c.reconcile) so a stored plan
		// replays under the policy it was planned with (honor the plan, not current config).
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: paging_info.totalNumberOfItems absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: unstable enumeration (a record id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case substituted:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: a returned record's gencodeId was outside the requested set (substituted/merged body dropped); fetched %d — count not reconciled", fetched)), nil
	case extraneous:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: a returned record did not satisfy a requested filter (wrong tissue/gencodeId; extraneous row dropped); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: paging_info.totalNumberOfItems mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gtex: fetched %d of %d — count not reconciled", fetched, startTotal)), nil
	}
}

// filterAllowed keeps only records whose OWN gencodeId is in the requested set AND
// whose OWN datasetId matches the PINNED release, and sets substituted=true if any
// record fails either check. This is the get/resolve body-verification guard: a
// merged/redirected/substituted record (a gencodeId never asked for) — OR a row from
// the WRONG GTEx release (a gtex_v8 row when gtex_v10 was pinned) — must NOT backfill
// the count, so it is dropped and the result downgrades to BestEffort.
func filterAllowed(recs []contract.RawRecord, allowed map[string]bool, datasetID string, substituted *bool) []contract.RawRecord {
	out := make([]contract.RawRecord, 0, len(recs))
	for _, rr := range recs {
		if !allowed[gencodeOfAccession(rr.SourceAccession)] {
			*substituted = true
			continue
		}
		if datasetOfAccession(rr.SourceAccession) != datasetID {
			*substituted = true
			continue
		}
		out = append(out, rr)
	}
	return out
}

// filterSearch keeps only records that satisfy EVERY planned search filter, and sets
// extraneous=true if any returned record fails one. medianGeneExpression is keyed by
// gencodeId (always planned), with an OPTIONAL tissueSiteDetailId filter. The upstream
// is trusted to honor these server-side, but a returned row that does NOT match (a
// gencodeId never asked for, or — the load-bearing case — a wrong-tissue row when a
// tissue filter was planned) must NOT be stored or counted: an extraneous row would
// otherwise backfill a missing matching row into a false Complete. Each component is
// recovered from the record's OWN composite SourceAccession (the fields it was keyed
// on), mirroring the get/resolve gencodeId verification but for the search filter set.
// The PINNED datasetId is also verified: a row from the WRONG GTEx release (a gtex_v8
// row when gtex_v10 was pinned) is extraneous and must NOT backfill the count.
func filterSearch(recs []contract.RawRecord, allowed map[string]bool, tissue, datasetID string, extraneous *bool) []contract.RawRecord {
	out := make([]contract.RawRecord, 0, len(recs))
	for _, rr := range recs {
		if !allowed[gencodeOfAccession(rr.SourceAccession)] {
			*extraneous = true
			continue
		}
		if datasetOfAccession(rr.SourceAccession) != datasetID {
			*extraneous = true
			continue
		}
		if tissue != "" && tissueOfAccession(rr.SourceAccession) != tissue {
			*extraneous = true
			continue
		}
		out = append(out, rr)
	}
	return out
}

// appendRecords appends de-duplicated records (by composite SourceAccession) to
// raws, flagging unstable=true if an id re-appears (a re-listed record across pages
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

// pageResult is the decoded view of one medianGeneExpression page: the
// authoritative total (paging_info.totalNumberOfItems), the numberOfPages hint, and
// the canonicalized per-record bytes (already projected to RawRecords keyed by the
// composite id). The paging_info fields are TRANSIENT — they feed reconciliation only
// and are NEVER hashed or stored in a RawRecord. numberOfPages is decoded for
// completeness but is NOT used to terminate the walk (it is derived from the same
// total, so trusting it would re-introduce the forbidden len>=total early stop); the
// walk terminates only on a short/empty page.
type pageResult struct {
	total         int64
	totalKnown    bool
	numPages      int64
	numPagesKnown bool
	records       []contract.RawRecord
}

// fetchPage performs ONE page/itemsPerPage GET under a Governor permit, decoding the
// {data, paging_info} envelope. The gencodeId set is sent as repeated gencodeId=
// params; tissue (optional) and datasetId are sent verbatim. A non-200 body is never
// canonicalized into a RawRecord.
func (c *Connector) fetchPage(gov *contract.Governor, gencodeIDs []string, tissue, datasetID string, pageNum, pageSize int64) (pageResult, error) {
	q := url.Values{}
	for _, g := range gencodeIDs {
		q.Add("gencodeId", g)
	}
	if tissue != "" {
		q.Set("tissueSiteDetailId", tissue)
	}
	q.Set("datasetId", datasetID)
	q.Set("page", strconv.FormatInt(pageNum, 10))
	q.Set("itemsPerPage", strconv.FormatInt(pageSize, 10))
	u := c.rest + endpointPath + "?" + q.Encode()

	body, status, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status != http.StatusOK {
		// A non-200 is never canonicalized into a record. The walk surfaces it as a
		// hard error in get (above) rather than a silent zero.
		return pageResult{}, fmt.Errorf("gtex: page: unexpected status %d", status)
	}

	// Decode paging_info + the data objects. UseNumber so the total surfaces loudly
	// rather than truncating, and so record numbers survive integer-vs-float.
	// The paging_info numbers are decoded as RawMessage and parsed DEFENSIVELY: a
	// non-numeric/negative/malformed value maps to UNKNOWN (never 0 and never a hard
	// decode error), so a garbage total can never produce a false Complete(0,0).
	var env struct {
		Data       []json.RawMessage `json:"data"`
		PagingInfo struct {
			TotalNumberOfItems json.RawMessage `json:"totalNumberOfItems"`
			NumberOfPages      json.RawMessage `json:"numberOfPages"`
		} `json:"paging_info"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("gtex: page: decode response: %w", err)
	}

	pr := pageResult{}
	pr.total, pr.totalKnown = parseNonNegInt(env.PagingInfo.TotalNumberOfItems)
	pr.numPages, pr.numPagesKnown = parseNonNegInt(env.PagingInfo.NumberOfPages)

	pr.records = make([]contract.RawRecord, 0, len(env.Data))
	for i, raw := range env.Data {
		acc, canonical, cerr := canonicalizeRecord(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("gtex: page: data[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null array element (shouldn't happen) is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// get performs one GET under a Governor permit. GTEx specifics: a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// any other 5xx is OutcomeFailed; a 4xx (other than 429) is a hard error (the caller
// validates ids before the walk, so a 4xx here is unexpected). It returns the body
// and status.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("gtex: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtex: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtex: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtex: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusTooManyRequests:
			// Over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("gtex: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gtex: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gtex: GET %s: unexpected status %d", u, status)
		}
	}
}

// parseNonNegInt parses a paging_info number field (carried as raw JSON) into a
// non-negative int64. It is DEFENSIVE: an absent field, a JSON null, a quoted string,
// a float, a negative, or any non-integer literal all map to (0,false) => UNKNOWN, so
// a garbage total can never masquerade as a real 0 and produce a false Complete(0,0).
// A bare non-negative integer literal (e.g. 54) maps to (54,true).
func parseNonNegInt(raw json.RawMessage) (int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, false
	}
	// Reject anything that is not a bare integer literal (quoted strings, floats, etc.).
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// Retry-After (0 if absent), and any read error.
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

// --- canonicalization (per-record key-order immunization) -------------------

// accessionSep separates the composite-id components. "|" never appears in a
// gencodeId, tissueSiteDetailId, or datasetId, so the join is unambiguous and the
// gencodeId component can be recovered by splitting.
const accessionSep = "|"

// canonicalizeRecord extracts the composite stable id and re-emits the expression
// object with every object's keys recursively sorted (UseNumber so integer-vs-float
// survives), producing byte-identical output for any key-order permutation of the
// same logical record. The composite id is datasetId|gencodeId|tissueSiteDetailId.
// A missing/blank gencodeId or tissueSiteDetailId is a hard error (without them the
// record is unkeyable); datasetId falls back to defaultDatasetId when the record
// omits it (the request pinned it). A JSON null element returns ("", nil, nil) so the
// caller skips it.
func canonicalizeRecord(raw []byte) (string, []byte, error) {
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
		return "", nil, fmt.Errorf("record is not a JSON object")
	}
	gencode, _ := obj["gencodeId"].(string)
	if gencode == "" {
		return "", nil, fmt.Errorf("record is missing the \"gencodeId\" field")
	}
	tissue, _ := obj["tissueSiteDetailId"].(string)
	if tissue == "" {
		return "", nil, fmt.Errorf("record is missing the \"tissueSiteDetailId\" field")
	}
	dataset, _ := obj["datasetId"].(string)
	if dataset == "" {
		dataset = defaultDatasetId
	}
	acc := dataset + accessionSep + gencode + accessionSep + tissue

	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return acc, buf.Bytes(), nil
}

// datasetOfAccession recovers the datasetId component of a composite SourceAccession
// (datasetId|gencodeId|tissueSiteDetailId). It is used by BOTH the get/resolve and the
// search filter verification to confirm a returned record belongs to the PINNED GTEx
// release: the plan pins datasetId (default gtex_v10), so a row whose own datasetId
// differs (e.g. a gtex_v8 row for the same gene/tissue) must NOT backfill the count.
func datasetOfAccession(acc string) string {
	parts := strings.SplitN(acc, accessionSep, 3)
	if len(parts) < 1 {
		return ""
	}
	return parts[0]
}

// gencodeOfAccession recovers the gencodeId component of a composite SourceAccession
// (datasetId|gencodeId|tissueSiteDetailId). It is used by the get/resolve body
// verification to confirm a returned record's gencodeId was actually requested.
func gencodeOfAccession(acc string) string {
	parts := strings.SplitN(acc, accessionSep, 3)
	if len(parts) < 2 {
		return ""
	}
	return parts[1]
}

// tissueOfAccession recovers the tissueSiteDetailId component of a composite
// SourceAccession (datasetId|gencodeId|tissueSiteDetailId). It is used by the search
// filter verification to confirm a returned record's tissue actually matches the
// requested tissueSiteDetailId filter (a wrong-tissue row must not backfill the count).
func tissueOfAccession(acc string) string {
	parts := strings.SplitN(acc, accessionSep, 3)
	if len(parts) < 3 {
		return ""
	}
	return parts[2]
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

// exprDoc is the typed view over the STABLE GTEx medianGeneExpression paths.
// Decoding into a typed struct (NOT a blind map) means key churn outside these paths
// cannot move the logical-record hash. The verbatim canonical Raw (which is hashed)
// carries the full object; these are the projected, queryable fields.
type exprDoc struct {
	GencodeID          string       `json:"gencodeId"`
	GeneSymbol         string       `json:"geneSymbol"`
	TissueSiteDetailID string       `json:"tissueSiteDetailId"`
	OntologyID         string       `json:"ontologyId"`
	DatasetID          string       `json:"datasetId"`
	Median             *json.Number `json:"median"`
	Unit               string       `json:"unit"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE expression paths, carries the verbatim
// canonical Raw as SourceNative, sorts every emitted slice by the composite-id key,
// stamps the median's unit (TPM), and reads no clock, no map order, and no pagination
// state. It is 1:1 record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending composite-id sort so the emitted order is a pure function of
	// the Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		var d exprDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("gtex: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"gencode_id":            d.GencodeID,
			"gene_symbol":           emptyToNil(d.GeneSymbol),
			"tissue_site_detail_id": d.TissueSiteDetailID,
			"ontology_id":           emptyToNil(d.OntologyID),
			"dataset_id":            emptyToNil(d.DatasetID),
			"median":                numberOrNil(d.Median),
			"unit":                  emptyToNil(d.Unit),
		}

		nr := contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
		}
		// Stamp the median's unit (a measured expression quantity, MANDATORY per
		// section 7.4 so a bare number is never ambiguous). GTEx reports the unit per
		// record (TPM for v8/v10); carry it verbatim when present.
		if d.Median != nil && *d.Median != "" && d.Unit != "" {
			nr.Units = map[string]string{"median": d.Unit}
		}

		out = append(out, nr)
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
// function of the canonicalized Raw bodies. The endpoint's release lives in each
// record's datasetId (not a global header), so the watermark is a digest over the
// composite-id-sorted "id\n<sha256(raw)>\n" lines. It reads no clock and no map
// order, so the snapshot SourceVersion Verify re-derives from the stored bytes is
// stable. An empty set yields "".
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

// dedupValidGencode de-duplicates the gencodeId list (first-seen order) and rejects a
// blank or malformed id loudly. A caller repeating an id is benign — collapsed
// silently so it is neither double-fetched nor double-counted. A gencodeId must be a
// versioned GENCODE/Ensembl gene id (ENSG... with a .version suffix); a value that is
// blank, lacks the ENSG prefix, or lacks the version suffix is caller-fixable (422).
func dedupValidGencode(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		v := strings.TrimSpace(s)
		if v == "" {
			return nil, fmt.Errorf("gencodeId must be a non-empty versioned GENCODE id (e.g. ENSG00000227232.5)")
		}
		if !validGencode(v) {
			return nil, fmt.Errorf("gencodeId %q is malformed (want a versioned GENCODE id, e.g. ENSG00000227232.5)", v)
		}
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out, nil
}

// validGencode reports whether v looks like a versioned GENCODE/Ensembl gene id:
// ENSG followed by digits, a dot, and a numeric version (e.g. ENSG00000227232.5).
// GTEx medianGeneExpression keys on the VERSIONED id, so an unversioned ENSG... is
// rejected as malformed rather than silently mishandled.
func validGencode(v string) bool {
	if !strings.HasPrefix(v, "ENSG") {
		return false
	}
	dot := strings.IndexByte(v, '.')
	if dot < 0 {
		return false // unversioned
	}
	stem := v[len("ENSG"):dot]
	ver := v[dot+1:]
	if stem == "" || ver == "" {
		return false
	}
	return allDigits(stem) && allDigits(ver)
}

// allDigits reports whether s is non-empty and all ASCII digits.
func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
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

// numberOrNil returns the json.Number as-is when present, or nil for an absent number,
// so a missing field becomes an explicit canon null rather than a spurious zero. An
// empty json.Number ("") is treated as absent.
func numberOrNil(n *json.Number) any {
	if n == nil || *n == "" {
		return nil
	}
	return *n
}

// --- search construction ----------------------------------------------------

// buildSearch translates the normalized filters into a (gencodeId, tissue) pair using
// the same ordered rule table FilterSemantics publishes. medianGeneExpression
// REQUIRES a gencodeId, so exactly one gencode_id filter must be present; a tissue
// filter is OPTIONAL. An unknown field, a wrong operator, a blank value, a missing
// gencode_id, or more than one of either is a HARD error so a caller's filter is never
// silently dropped or a list-everything query never silently issued.
func buildSearch(filters []contract.Filter) (gencode, tissue string, err error) {
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", "", fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", "", fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if f.Value == "" {
			return "", "", fmt.Errorf("filter field %q requires a non-empty value", f.Field)
		}
		switch r.Field {
		case "gencode_id":
			if gencode != "" {
				return "", "", fmt.Errorf("at most one gencode_id filter is supported")
			}
			gencode = f.Value
		case "tissue_site_detail_id":
			if tissue != "" {
				return "", "", fmt.Errorf("at most one tissue_site_detail_id filter is supported")
			}
			// A PRESENT-but-whitespace-only tissue filter is caller-fixable, not a
			// list-everything: f.Value=="" is already rejected above, but a value like
			// "   " is non-empty yet blank once trimmed. Reject it (mirroring how the
			// gencode_id blank case is rejected) so it never reaches upstream and turns a
			// 200 {data:[],totalNumberOfItems:0} into a false Complete(0,0) for an invalid
			// filter. (A genuinely ABSENT/optional tissue filter is still fine.)
			tv := strings.TrimSpace(f.Value)
			if tv == "" {
				return "", "", fmt.Errorf("filter field %q requires a non-blank value", f.Field)
			}
			tissue = tv
		}
	}
	if gencode == "" {
		return "", "", fmt.Errorf("a gencode_id filter is required (medianGeneExpression is keyed by gencodeId)")
	}
	return gencode, tissue, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a GTEx
// query parameter. The slice order is load-bearing: the semantics Hash is computed
// over json.Marshal of the ordered slice, NEVER a Go map (which would leak iteration
// order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // GTEx query parameter the field maps to
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The fields
// map to GTEx medianGeneExpression query parameters.
func defaultRules() []rule {
	return []rule{
		{Field: "gencode_id", Op: "eq", Param: "gencodeId", Type: "string"},
		{Field: "tissue_site_detail_id", Op: "eq", Param: "tissueSiteDetailId", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the GTEx web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("gtex: marshal semantics rules: %v", err))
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
