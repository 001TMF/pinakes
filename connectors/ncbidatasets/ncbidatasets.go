// Package ncbidatasets is the NCBI Datasets v2 GENE connector for the "genes"
// domain over the public NCBI Datasets v2 REST API
// (https://api.ncbi.nlm.nih.gov/datasets/v2). It is scoped to non-pathogen GENE
// metadata (the /gene endpoints), NOT the virus/pathogen genome endpoints (those
// are the separate ncbi-virus connector). It is a CURSOR (page_token /
// next_page_token) archetype — closest sibling in mechanics is clinicaltrials:
// the continuation token (next_page_token) and the authoritative total
// (total_count) are BODY fields, and the imposed TOTAL order is applied
// client-side because the gene dataset_report exposes no sort knob.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// NCBI-Datasets-gene-specific deltas:
//   - Endpoints: GET /gene/taxon/{taxon}/dataset_report (paged search by taxon, with
//     optional filter params) and GET /gene/id/{gene_id}/dataset_report (single gene
//     by NCBI GeneID). Both return {"reports":[{"gene":{"gene_id":"2629",...}}],
//     "total_count": N [, "next_page_token": "..."]}. The per-record id is the
//     gene.gene_id — the NCBI GeneID, an integer serialized as a STRING (e.g.
//     "2629"). SourceAccession = that gene_id string.
//   - Total: the body field total_count is authoritative. An absent/unparseable
//     total_count is UNKNOWN (never 0), so we never falsely Complete(0,0).
//   - IMPOSED SORT — CLIENT-SIDE. The gene dataset_report exposes NO sort parameter,
//     so the cursor walk order is server-defined and not a stable contract. The
//     connector therefore imposes a deterministic ascending sort by GeneID NUMERIC
//     value (gene_id is the unique SourceAccession parsed as an integer => a total
//     order with no tiebreak) before emit and in Normalize. This is exactly the
//     contract's "else applied client-side over a Raw-derived key".
//   - Pagination: an OPAQUE page_token cursor carried in the BODY. The first page
//     sends no page_token; each page returns next_page_token; the walk continues
//     until next_page_token is empty/absent. The token is TRANSIENT — it drives the
//     walk only and is NEVER stored in a RawRecord or hashed.
//   - Canonicalized Raw: each gene report's gene object verbatim bytes are
//     re-serialized with EVERY object's keys recursively sorted (UseNumber, array
//     order preserved) before storage, so any key-order permutation of the same gene
//     is byte-identical. The connector-local canonicalizeJSON (copied, not shared)
//     is what is stored as RawRecord.Raw, content-addressed, hashed, and re-derived
//     by Verify.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, total_count was KNOWN and
//     STABLE across the whole walk (whole-walk mutation flag, A->B->A caught), no
//     gene_id was re-listed across pages, and fetched == total_count. Any shortfall,
//     unknown/mutated total, a re-listed gene_id (deduped + downgraded), or a walk
//     that stopped short -> BestEffort with a specific reason. NewComplete PANICS on
//     count!=authoritative, so the guards in Retrieve are load-bearing. get/resolve
//     by id: fetch each gene_id, authoritative total = len(distinct ids); a missing
//     gene (empty reports / 404) is skipped -> BestEffort.
//   - Throttle/error routing: HTTP 429 -> OutcomeThrottled + capped backoff (honors
//     Retry-After if present); a missing gene (404 or empty reports) -> skip +
//     downgrade; a 400 (a malformed/non-numeric GeneID, or a bad taxon) -> caller-
//     fixable contract.UnsatisfiableQuery (422), never a 500; any other 5xx ->
//     OutcomeFailed + hard error.
//   - Auth: none. The engine does not require/store an API key; an NCBI API key only
//     RAISES the rate limit, so auth stays "none" and the Governor enforces a
//     conservative keyless rps. License: NCBI/NLM data are US-government public
//     domain -> CC0-1.0.
package ncbidatasets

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
const sourceID = "ncbi-datasets"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "genes/1.0.0"

// genePathBase is the NCBI Datasets v2 gene endpoint prefix, relative to the rest base.
const genePathBase = "/gene"

// dataReportSuffix is the dataset_report path segment appended to a gene path.
const dataReportSuffix = "/dataset_report"

// maxPageSize is the NCBI Datasets v2 gene dataset_report page_size cap (1000).
// Over-large values are clamped upstream, so we clamp to it ourselves.
const maxPageSize int64 = 1000

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (total huge, next_page_token never empty, or a cyclic token) cannot loop forever.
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

// Connector implements contract.Connector for NCBI Datasets v2 gene. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // base, e.g. https://api.ncbi.nlm.nih.gov/datasets/v2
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
		return nil, fmt.Errorf("ncbidatasets: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("ncbidatasets: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
	// Taxon is the resolved taxon path segment for a `search` (the
	// /gene/taxon/{taxon}/dataset_report path). Empty for get/resolve.
	Taxon string `json:"taxon,omitempty"`
	// Query holds the resolved filter.* query parameters for a `search`, in the
	// API's parameter form. Empty for get/resolve.
	Query map[string]string `json:"query,omitempty"`
	// IDs is the explicit gene_id list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the gene_id list is authoritative (total = len(ids) after dedup;
// each id is fetched via /gene/id/{gene_id}/dataset_report). For search it resolves
// the organism_taxon_id filter into the taxon path segment and translates the other
// normalized filters into the gene endpoint's query params via the same ordered rule
// table FilterSemantics publishes. There is no sort to inject — the gene
// dataset_report exposes none — so reproducibility is imposed downstream (a numeric
// GeneID sort before emit + in Normalize), not requested here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		taxon, params, err := buildSearchParams(q.Filters)
		if err != nil {
			// Caller-fixable: a search requires a taxon and supported filters. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbidatasets: plan: %w", err))
		}
		st.Taxon = taxon
		st.Query = params
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("ncbidatasets: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateCursor,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and walks the next_page_token
// cursor to completion with count reconciliation, honoring complete-or-fail. It
// returns CompleteState only when reconcile is on, total_count was KNOWN and STABLE
// across the walk, no gene_id was re-listed, and fetched == total_count; otherwise
// BestEffort with a reason. NewComplete PANICS on count!=authoritative, so the
// guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ncbidatasets: retrieve: decode steps: %w", err)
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

// retrieveByID fetches one /gene/id/{gene_id}/dataset_report per DISTINCT requested
// id. The deduped id list IS the authoritative set, so its count is always known. A
// caller-supplied duplicate id is benign (deduped, still Complete over the distinct
// set); a missing gene (404 or an empty reports array) is skipped -> fetched <
// authoritative -> BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, st planSteps) (contract.RecordSet, contract.Completeness, error) {
	ids, derr := dedupNonEmpty(st.IDs)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbidatasets: retrieve: %w", derr))
	}
	authoritative := int64(len(ids))

	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, gerr := c.getGene(gov, id)
		if gerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, gerr
		}
		if status == http.StatusBadRequest {
			// Caller-fixable: the API rejected this id as malformed (not a valid numeric
			// GeneID). A bad get/resolve id is the caller's to fix -> 422, never a hard
			// 500 (mirrors the search path's bad-taxon handling).
			return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbidatasets: get %q: rejected as a malformed GeneID (status 400)", id))
		}
		if status == http.StatusNotFound {
			// Missing gene upstream; skip it. fetched < authoritative downgrades below.
			continue
		}
		acc, canonical, found, cerr := geneFromReportBody(body, id)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ncbidatasets: get %q: %w", id, cerr)
		}
		if !found {
			// A present-but-empty report (reports:[] or no gene for this id); skip it.
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Impose the total order: ascending GeneID numeric (unique => no tiebreak needed).
	sortByGeneID(raws)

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
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: fetched %d of %d requested GeneIDs (some missing/absent) — count not reconciled", fetched, authoritative)), nil
	}
}

// retrieveSearch walks the next_page_token cursor: the first page sends no
// page_token and carries the authoritative total_count; each subsequent page is
// requested with the previous page's next_page_token. The token is TRANSIENT — it
// is followed verbatim and never stored in a RawRecord or hashed. The walk is
// BOUNDED (hard page cap + a total-derived budget + a token-cycle guard) so a
// runaway/cyclic token can never hang Retrieve.
func (c *Connector) retrieveSearch(gov *contract.Governor, st planSteps, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		seenTokens           = make(map[string]bool) // cursor-cycle guard over page_tokens
		startTotal, endTotal int64
		startKnown           bool
		totalMutated         bool  // ANY page after page 0 diverged from page 0's total (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		unstable             bool  // a gene_id re-appeared across pages -> unstable enumeration
		walkTruncated        bool
		truncReason          string
	)

	pageBudget := hardPageCap
	token := "" // first page sends no page_token
	for pages := 0; ; pages++ {
		if pages >= pageBudget {
			walkTruncated = true
			truncReason = fmt.Sprintf("ncbidatasets: cursor walk exceeded its %d-page budget (authoritative total=%d, page size=%d) — runaway/non-terminating page_token", pageBudget, startTotal, pageSize)
			break
		}
		if token != "" {
			if seenTokens[token] {
				walkTruncated = true
				truncReason = fmt.Sprintf("ncbidatasets: page_token revisited after %d pages — non-terminating (cyclic) cursor", pages)
				break
			}
			seenTokens[token] = true
		}

		page, perr := c.searchPage(gov, st.Taxon, st.Query, token, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		if pages == 0 {
			// The FIRST page's total_count is the authoritative total; it anchors BOTH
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

		// The walk ends ONLY when the cursor is exhausted (no continuation token) or
		// a bounded-walk guard trips. We deliberately do NOT stop early at
		// len(raws) >= total: a lingering next_page_token past the reported total
		// could reveal an under-reported total, a mid-walk total mutation, or a
		// re-listed id — stopping early on the count alone would let any of those go
		// unobserved and falsely Complete. Draining the cursor (bounded by the
		// total-derived page budget + the cycle guard) means a server that yields
		// MORE than total_count is caught as fetched != total -> BestEffort, never a
		// false Complete. (Cross-model review finding.)
		if page.nextToken == "" {
			break
		}
		token = page.nextToken
	}

	// IMPOSED TOTAL ORDER: ascending GeneID numeric. The server walk order is NOT a
	// stable contract (the gene dataset_report exposes no sort knob), so this
	// client-side re-sort is load-bearing — gene_id is the unique SourceAccession, so
	// its numeric value is a total order with no tiebreak, and the emitted order is
	// reproducible regardless of page boundaries.
	sortByGeneID(raws)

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
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: total_count absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case walkTruncated:
		return rs, contract.NewBestEffort(fetched, truncReason), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: unstable enumeration (a gene_id re-listed across pages); fetched %d distinct — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: total_count mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("ncbidatasets: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// appendRecords appends de-duplicated records (by gene_id) to raws, flagging
// unstable=true if a gene_id re-appears (a re-listed gene across pages signals an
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

// pageResult is the decoded view of one search page: the authoritative total_count,
// whether it was reported, the canonicalized per-record bytes (already projected to
// RawRecords), and the next_page_token cursor (empty if none). The cursor is
// TRANSIENT and never hashed.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	nextToken  string
}

// searchPage performs ONE /gene/taxon/{taxon}/dataset_report GET under a Governor
// permit. The first page carries no page_token; subsequent pages carry the previous
// page's next_page_token. A 400 is a caller-fixable bad query (-> UnsatisfiableQuery
// / 422); 429/5xx routing is the shared rule.
func (c *Connector) searchPage(gov *contract.Governor, taxon string, queryParams map[string]string, token string, pageSize int64) (pageResult, error) {
	q := url.Values{}
	// Deterministic param assembly: the caller's filter.* params, then the forced
	// policy params. url.Values.Encode sorts keys, so the final URL is stable.
	for k, v := range queryParams {
		q.Set(k, v)
	}
	q.Set("page_size", strconv.FormatInt(pageSize, 10))
	if token != "" {
		q.Set("page_token", token)
	}
	u := c.rest + genePathBase + "/taxon/" + url.PathEscape(taxon) + dataReportSuffix + "?" + q.Encode()

	body, status, _, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusBadRequest {
		// A 400 on a search is a caller-fixable bad query (unknown filter, bad taxon).
		// Surface it as UnsatisfiableQuery (422), never a 500.
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbidatasets: search: upstream rejected the query (400): %s", strings.TrimSpace(string(body))))
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("ncbidatasets: search: unexpected status %d", status)
	}

	total, totalKnown, nextToken, reports, derr := decodeReportEnvelope(body)
	if derr != nil {
		return pageResult{}, fmt.Errorf("ncbidatasets: search: %w", derr)
	}

	pr := pageResult{total: total, totalKnown: totalKnown, nextToken: nextToken}
	pr.records = make([]contract.RawRecord, 0, len(reports))
	for i, rep := range reports {
		acc, canonical, found, cerr := canonicalizeGeneReport(rep)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("ncbidatasets: search: report[%d]: %w", i, cerr)
		}
		if !found {
			continue // a report element with no gene object is skipped
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// getGene fetches one /gene/id/{gene_id}/dataset_report body under a Governor
// permit. It returns the verbatim body bytes (for the caller to extract the single
// gene report), the HTTP status, and any error. A 404 returns (nil, 404, nil) and a
// 400 returns (body, 400, nil) so the caller can route a missing gene to a skip and
// a malformed id to a 422 (throttle/failure routing is the shared rule).
func (c *Connector) getGene(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + genePathBase + "/id/" + url.PathEscape(id) + dataReportSuffix
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return nil, 0, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. NCBI-gene specifics: a 404 is
// reported success (a missing-gene/zero signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// a 400 is returned to the caller (success outcome — it is a query problem, not an
// outage); any other 5xx is OutcomeFailed. It returns the body, status, and any
// Retry-After (TRANSIENT — never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, time.Duration, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("ncbidatasets: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("ncbidatasets: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("ncbidatasets: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("ncbidatasets: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusNotFound:
			// Missing gene: not an error, a known-zero/skip signal.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query. NOT an outage — report success so the breaker
			// does not trip on a user's malformed id; the caller maps it to 422.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusTooManyRequests:
			// Over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, retryAfter, fmt.Errorf("ncbidatasets: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("ncbidatasets: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("ncbidatasets: GET %s: unexpected status %d", u, status)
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

// --- envelope + canonicalization (per-record key-order immunization) --------

// decodeReportEnvelope decodes the gene dataset_report response envelope. UseNumber
// so the total surfaces loudly rather than truncating, and so record numbers survive
// into canon. It returns the total_count (and whether it was a parseable
// non-negative integer), the next_page_token, and the raw "reports" elements. An
// absent/unparseable total_count yields totalKnown=false (UNKNOWN, never 0).
func decodeReportEnvelope(body []byte) (total int64, totalKnown bool, nextToken string, reports []json.RawMessage, err error) {
	var env struct {
		TotalCount    *json.Number      `json:"total_count"`
		Reports       []json.RawMessage `json:"reports"`
		NextPageToken string            `json:"next_page_token"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if derr := dec.Decode(&env); derr != nil {
		return 0, false, "", nil, fmt.Errorf("decode response: %w", derr)
	}
	if env.TotalCount != nil {
		if v, perr := strconv.ParseInt(env.TotalCount.String(), 10, 64); perr == nil && v >= 0 {
			total, totalKnown = v, true
		}
	}
	return total, totalKnown, env.NextPageToken, env.Reports, nil
}

// geneFromReportBody decodes a /gene/id/{id}/dataset_report body and returns the
// canonicalized gene Raw for the single requested id. It returns
// (acc, canonical, found, err). found=false when the report carries no gene (an
// empty reports array or no matching gene_id) — the caller skips it and downgrades.
// The per-id endpoint returns exactly the requested gene's report, but the body is
// matched on gene_id (never position) so a multi-report body can never leak the
// wrong record.
func geneFromReportBody(body []byte, id string) (acc string, canonical []byte, found bool, err error) {
	_, _, _, reports, derr := decodeReportEnvelope(body)
	if derr != nil {
		return "", nil, false, derr
	}
	for _, rep := range reports {
		a, c, ok, cerr := canonicalizeGeneReport(rep)
		if cerr != nil {
			return "", nil, false, cerr
		}
		if ok && a == id {
			return a, c, true, nil
		}
	}
	return "", nil, false, nil
}

// canonicalizeGeneReport extracts the gene_id and produces the canonicalized Raw for
// one report element's "gene" object. It returns (gene_id, canonicalBytes, found,
// nil). A report with no gene object (or a null gene) returns found=false: the caller
// skips it. A gene object missing the gene_id is a hard error (every gene carries one
// at gene.gene_id; without it the record is unkeyable).
func canonicalizeGeneReport(report []byte) (acc string, canonical []byte, found bool, err error) {
	var probe struct {
		Gene json.RawMessage `json:"gene"`
	}
	if derr := json.Unmarshal(report, &probe); derr != nil {
		return "", nil, false, fmt.Errorf("decode report: %w", derr)
	}
	if len(probe.Gene) == 0 || string(bytes.TrimSpace(probe.Gene)) == "null" {
		return "", nil, false, nil
	}
	id, ierr := extractGeneID(probe.Gene)
	if ierr != nil {
		return "", nil, false, ierr
	}
	canon, cerr := canonicalizeJSON(probe.Gene)
	if cerr != nil {
		return "", nil, false, fmt.Errorf("canonicalize gene %q: %w", id, cerr)
	}
	if canon == nil {
		return "", nil, false, nil
	}
	return id, canon, true, nil
}

// extractGeneID reads the unique gene_id from a gene object. It is the NCBI GeneID,
// serialized as a string (e.g. "2629"); we accept it whether JSON-typed as a string
// or a bare number. It is the SourceAccession. A missing/blank gene_id is a hard
// error (every gene carries one; without it the record is unkeyable).
func extractGeneID(gene []byte) (string, error) {
	var probe struct {
		GeneID json.Number `json:"gene_id"`
	}
	dec := json.NewDecoder(bytes.NewReader(gene))
	dec.UseNumber()
	if err := dec.Decode(&probe); err != nil {
		return "", fmt.Errorf("decode gene_id: %w", err)
	}
	id := strings.TrimSpace(probe.GeneID.String())
	if id == "" {
		return "", fmt.Errorf("gene is missing gene.gene_id")
	}
	return id, nil
}

// canonicalizeJSON decodes one gene object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively sorted,
// producing byte-identical output for any key-order permutation of the same logical
// record. NCBI serializes nested annotation/ontology objects whose key order is not a
// contractual stability guarantee, so hashing the verbatim body could churn the
// snapshot; the canonical form is what is stored as RawRecord.Raw, content-addressed,
// hashed, and re-derived by Verify. (Connector-local copy, NOT shared across
// connectors and NOT added to engine/.)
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

// --- Normalize --------------------------------------------------------------

// geneDoc is the typed view over the STABLE NCBI gene paths. Decoding into a typed
// struct (NOT a blind map) means key churn outside these paths cannot move the
// logical-record hash. The rich nested prose (annotations, ontology, ...) stays in
// the verbatim canonical Raw (which is hashed) but is not re-emitted as projected
// fields. Numbers are kept as json.Number so canon preserves the integer-vs-float
// distinction.
type geneDoc struct {
	GeneID          json.Number `json:"gene_id"`
	Symbol          string      `json:"symbol"`
	Description     string      `json:"description"`
	TaxID           json.Number `json:"tax_id"`
	Taxname         string      `json:"taxname"`
	Type            string      `json:"type"`
	Chromosomes     []string    `json:"chromosomes"`
	Synonyms        []string    `json:"synonyms"`
	RefseqCount     json.Number `json:"reference_standards_count"`
	TranscriptCount json.Number `json:"transcript_count"`
	ProteinCount    json.Number `json:"protein_count"`
	Nomenclature    struct {
		Authority string `json:"nomenclature_authority"`
	} `json:"nomenclature_authority"`
	Ensembl   []string `json:"ensembl_gene_ids"`
	SwissProt []string `json:"swiss_prot_accessions"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED gene bytes): it decodes each Raw
// with json.Decoder.UseNumber, projects only STABLE gene paths, carries the verbatim
// canonical Raw as SourceNative, sorts every emitted slice by a Raw-derived key, and
// reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving and emits in ascending GeneID numeric order.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d geneDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("ncbidatasets: normalize %q: %w", rr.SourceAccession, err)
		}

		// Emit string slices as SORTED []string (order is Raw-derived, never source- or
		// map-order dependent).
		chromosomes := append([]string(nil), d.Chromosomes...)
		sort.Strings(chromosomes)
		synonyms := append([]string(nil), d.Synonyms...)
		sort.Strings(synonyms)
		ensembl := append([]string(nil), d.Ensembl...)
		sort.Strings(ensembl)
		swissprot := append([]string(nil), d.SwissProt...)
		sort.Strings(swissprot)

		fields := map[string]any{
			"gene_id":                d.geneIDString(),
			"symbol":                 emptyToNil(d.Symbol),
			"description":            emptyToNil(d.Description),
			"tax_id":                 jsonNumberOrNil(d.TaxID),
			"taxname":                emptyToNil(d.Taxname),
			"gene_type":              emptyToNil(d.Type),
			"nomenclature_authority": emptyToNil(d.Nomenclature.Authority),
			"transcript_count":       jsonNumberOrNil(d.TranscriptCount),
			"protein_count":          jsonNumberOrNil(d.ProteinCount),
		}
		addStrings(fields, "chromosomes", chromosomes)
		addStrings(fields, "synonyms", synonyms)
		addStrings(fields, "ensembl_gene_ids", ensembl)
		addStrings(fields, "swiss_prot_accessions", swissprot)

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// transcript_count and protein_count are CARDINALITIES (dimensionless
			// counts), not measured physical quantities — stamped "count" so a bare
			// number is never mistaken for an unstamped measurement. No other projected
			// field is a measured quantity, so nothing else is unit-stamped.
			Units: map[string]string{
				"transcript_count": "count",
				"protein_count":    "count",
			},
		})
	}
	// Emit in ascending GeneID numeric order so the normalized slice order is
	// Raw-derived and stable.
	sortNormalizedByGeneID(out)
	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: schemaVersion,
		Provenance:    contract.NormalizationProvenance{},
	}, nil
}

// geneIDString returns the gene_id as the trimmed string token it decoded as (canon
// stores SourceAccession-shaped ids as strings). An empty value is impossible here
// (extractGeneID rejected it before storage) but we still guard.
func (d *geneDoc) geneIDString() any {
	s := strings.TrimSpace(d.GeneID.String())
	if s == "" {
		return nil
	}
	return s
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// --- sorting (imposed deterministic total order over GeneID) ----------------

// sortByGeneID imposes the deterministic ascending total order over RawRecords by
// the NUMERIC value of their gene_id SourceAccession (gene_id is the unique
// SourceAccession, so its integer value is a total order with no tiebreak). A
// non-numeric id (should never reach here — extractGeneID accepts only what NCBI
// emits) falls back to a byte comparison so the sort stays total and panic-free.
func sortByGeneID(raws []contract.RawRecord) {
	sort.Slice(raws, func(i, j int) bool {
		return lessGeneID(raws[i].SourceAccession, raws[j].SourceAccession)
	})
}

// sortNormalizedByGeneID imposes the same ascending numeric GeneID order over the
// normalized slice.
func sortNormalizedByGeneID(recs []contract.NormalizedRecord) {
	sort.Slice(recs, func(i, j int) bool {
		return lessGeneID(recs[i].SourceAccession, recs[j].SourceAccession)
	})
}

// lessGeneID compares two GeneID strings by their integer value (the natural numeric
// order, so "9" sorts before "10"). If either fails to parse as an integer it falls
// back to a byte-string comparison, which keeps the order TOTAL and deterministic for
// any input — the numeric path is the contract, the string fallback is a safety net.
func lessGeneID(a, b string) bool {
	ai, aerr := strconv.ParseInt(a, 10, 64)
	bi, berr := strconv.ParseInt(b, 10, 64)
	if aerr == nil && berr == nil {
		if ai != bi {
			return ai < bi
		}
		// Equal integer value but different string (e.g. leading zeros): fall through
		// to the byte comparison so the order is still total.
		return a < b
	}
	return a < b
}

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE, order-stable
// function of the canonicalized Raw bodies. The NCBI gene dataset_report has no single
// per-query release watermark in the report body, so (as with clinicaltrials/openfda)
// the version is a digest over the GeneID-sorted "gene_id\n<sha256(raw)>\n" lines. It
// reads no clock and no map order. An empty set yields "" (no records, no version).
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
	sort.Slice(es, func(i, j int) bool { return lessGeneID(es[i].id, es[j].id) })
	var buf []byte
	for _, e := range es {
		buf = append(buf, []byte(e.id+"\n")...)
		buf = append(buf, []byte(e.digest+"\n")...)
	}
	return canon.HashBytes(buf)
}

// dedupNonEmpty de-duplicates the get/resolve gene_id list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty GeneID")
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

// buildSearchParams resolves the normalized filters into the taxon path segment plus
// a map of gene-endpoint query params, using the same ordered rule table
// FilterSemantics publishes. organism_taxon_id maps to the /taxon/{v} path segment
// (required — a gene search must be taxon-scoped); every other filter renders a query
// param. An unknown field, a wrong operator, a blank value, or a duplicate param is a
// HARD error so a caller's filter is never silently dropped.
func buildSearchParams(filters []contract.Filter) (taxon string, params map[string]string, err error) {
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	params = make(map[string]string, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", nil, fmt.Errorf("ncbidatasets: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", nil, fmt.Errorf("ncbidatasets: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		val := strings.TrimSpace(f.Value)
		if val == "" {
			return "", nil, fmt.Errorf("ncbidatasets: filter field %q requires a non-empty value", f.Field)
		}
		if r.PathTaxon {
			if strings.Contains(val, ",") {
				return "", nil, fmt.Errorf("ncbidatasets: filter field %q must carry exactly one taxon value (the path accepts one taxon)", f.Field)
			}
			if taxon != "" {
				return "", nil, fmt.Errorf("ncbidatasets: filter field %q specified more than once", f.Field)
			}
			taxon = val
			continue
		}
		if _, dup := params[r.QueryParam]; dup {
			return "", nil, fmt.Errorf("ncbidatasets: two filters map to the same query parameter %q", r.QueryParam)
		}
		params[r.QueryParam] = coerceValue(r.Type, f.Value)
	}
	if taxon == "" {
		return "", nil, fmt.Errorf("ncbidatasets: a gene search requires an organism_taxon_id filter (the taxon path segment)")
	}
	return taxon, params, nil
}

// coerceValue maps a normalized filter value to the token NCBI expects for the rule's
// declared type. Booleans are normalized to "true"/"false"; everything else is passed
// through (URL-encoding happens once in url.Values.Encode).
func coerceValue(typ, v string) string {
	if typ == "boolean" {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes":
			return "true"
		case "false", "0", "no":
			return "false"
		}
	}
	return v
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an NCBI
// gene-endpoint path/param. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field      string   `json:"field"`                 // normalized field the caller uses
	Op         string   `json:"op"`                    // normalized operator the caller uses
	PathTaxon  bool     `json:"path_taxon,omitempty"`  // true => maps to the /taxon/{v} path segment
	QueryParam string   `json:"query_param,omitempty"` // upstream gene query param (when not PathTaxon)
	Type       string   `json:"type"`                  // JSON-Schema type for the catalog
	Enum       []string `json:"enum,omitempty"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal.
// organism_taxon_id is the required taxon path segment; gene_type / symbols /
// tax_exact map to query params on the gene/taxon endpoint.
func defaultRules() []rule {
	return []rule{
		{
			Field:     "organism_taxon_id",
			Op:        "eq",
			PathTaxon: true,
			Type:      "integer",
		},
		{
			Field:      "gene_type",
			Op:         "eq",
			QueryParam: "gene_type",
			Type:       "string",
			Enum:       []string{"PROTEIN_CODING", "PSEUDO", "NCRNA", "TRNA", "RRNA", "SNRNA", "SNORNA", "BIOLOGICAL_REGION", "OTHER", "UNKNOWN"},
		},
		{
			Field:      "symbol",
			Op:         "eq",
			QueryParam: "symbols_for_taxon",
			Type:       "string",
		},
		{
			Field:      "tax_exact_match",
			Op:         "eq",
			QueryParam: "tax_exact_match",
			Type:       "boolean",
			Enum:       []string{"true", "false"},
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the NCBI Datasets gene web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("ncbidatasets: marshal semantics rules: %v", err))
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
			Enum:      r.Enum,
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
