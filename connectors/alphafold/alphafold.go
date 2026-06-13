// Package alphafold is the AlphaFold Protein Structure DB (EMBL-EBI) L2 connector:
// a two-host key-lookup archetype cloned from UniProt. The per-key fetch endpoint has
// no search/list/count, so the authoritative total AND accession list come from a
// SECOND host (the EBI Search index on www.ebi.ac.uk) while the byte-stable record
// comes from the prediction host (alphafold.ebi.ac.uk).
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// AlphaFold-specific deltas:
//   - Total = the X-EBI-Search-Total-Results RESPONSE HEADER, compared at first and
//     last page; a mid-walk mutation downgrades to BestEffort.
//   - Pagination is OFFSET (start += size), not a cursor.
//   - Sort is CLIENT-SIDE: EBI Search exposes no server-side order (every sort= is
//     rejected), so the collected accession list is sorted lexicographically before
//     the per-entry fetch.
//   - A hard 1,000,000 retrievable-hits ceiling (X-EBI-Search-RetrievableHits): a
//     total above it makes the index un-walkable to completion, forcing BestEffort.
//   - SourceVersion is composite/data-derived: max(modelCreatedDate) over fetched Raw
//     elements (re-derived by Verify) with the X-EBI-Search-Version index version
//     suffixed; an index-version drift across the walk downgrades.
//   - The per-key body is a JSON ARRAY of model fragments returned UNSORTED (e.g. F1,
//     4-F1, 3-F1, 2-F1); Normalize is 1:1 and sorts the slice by a Raw-derived key
//     (sequenceStart, then entryId) before projecting.
//   - 404 (no model, body `{}`) is a skip -> downgrade, never a false Complete; 400
//     (bad-format accession) is a hard caller error surfaced loudly. `?version=N` is
//     ignored by the server, so a pinned-version fetch is never claimed.
package alphafold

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
const sourceID = "alphafold"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "structures/1.0.0"

// maxPageSize is the EBI Search `size` cap (size=1000 returns 1000).
const maxPageSize int64 = 1000

// retrievableHitsCeiling is the HARD paging ceiling EBI Search advertises in
// X-EBI-Search-RetrievableHits: you cannot page past 1,000,000 hits even though
// hitCount can be larger. A total above it makes the DB un-walkable to completion
// via this index, so the result is forced to BestEffort. The connector reads the
// live header when present and falls back to this documented default.
const retrievableHitsCeiling int64 = 1_000_000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// EBI Search response-header names: the authoritative total, the index version, and
// the retrievable-hits ceiling all live in response headers (excluded from the hash).
const (
	headerTotal       = "X-EBI-Search-Total-Results"
	headerIndexVer    = "X-EBI-Search-Version"
	headerRetrievable = "X-EBI-Search-RetrievableHits"
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL, synthesizes 400/404/429/500, and sets the X-EBI-Search-* headers.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for AlphaFold over two hosts.
type Connector struct {
	rest      string // prediction host, e.g. https://alphafold.ebi.ac.uk
	search    string // EBI Search host, e.g. https://www.ebi.ac.uk
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads BOTH endpoint bases (rest + search), clamps the page size to the EBI cap,
// and precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("alphafold: New requires a non-nil httpDoer")
	}
	rest := strings.TrimRight(s.Endpoints["rest"], "/")
	if rest == "" {
		return nil, fmt.Errorf("alphafold: spec must declare endpoints[\"rest\"] (the prediction host)")
	}
	search := strings.TrimRight(s.Endpoints["search"], "/")
	if search == "" {
		return nil, fmt.Errorf("alphafold: spec must declare endpoints[\"search\"] (the EBI Search host)")
	}
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = maxPageSize
	}
	return &Connector{
		rest:      rest,
		search:    search,
		doer:      doer,
		pageSize:  ps,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// SearchURL is the fully-formed first-page EBI Search URL (with the forced
	// format=json, fields=acc, size, start=0 baked in). Empty for a `get`/`resolve`.
	SearchURL string `json:"search_url,omitempty"`
	// IDs is the explicit accession list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time (honor the plan, not
	// live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the accession list is authoritative (total = len(IDs)). For
// search it translates the query's normalized filters into an EBI Search query
// string (via the same ordered rule table FilterSemantics publishes) AND-combined,
// and ALWAYS injects format=json, fields=acc, size=pageSize, start=0. There is NO
// server-side sort to force (every sort= is rejected by EBI Search); the
// deterministic walk order is instead imposed CLIENT-SIDE in Retrieve by a
// lexicographic sort of the collected accession list.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		u, err := c.buildSearchURL(q.Filters, 0)
		if err != nil {
			// Caller-fixable filter problem (e.g. an `in` filter with only blank values). 422.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("alphafold: plan: %w", err))
		}
		st.SearchURL = u
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("alphafold: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and walks the EBI Search index by
// OFFSET with count reconciliation, then fetches one verbatim /api/prediction/{acc}
// array body per accession. It honors complete-or-fail: CompleteState only when the
// fetched count reconciles against the X-EBI-Search-Total-Results total AND that
// total did not mutate mid-walk AND the X-EBI-Search-Version was stable across the
// walk AND the total is within the retrievable-hits ceiling AND every record was
// fetched. NewComplete PANICS on count!=authoritative, so the guard is load-bearing.
//
// The offset walk is BOUNDED on every path: a total-derived page budget, an absolute
// hard cap, the distinct-count bound (distinct >= authority), and the retrievable
// ceiling. Accessions are DEDUPLICATED as collected (a search-path re-list is an
// unstable-enumeration signal → BestEffort), then SORTED LEXICOGRAPHICALLY
// client-side — the determinism keystone, since EBI Search exposes no stable order.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("alphafold: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool
		indexVersion                    string
		indexVersionDrift               bool
		totalMutated                    bool
		sawDuplicate                    bool
		walkTruncated                   bool
		truncReason                     string
		exceedsCeiling                  bool
	)

	if !searchPath {
		// get/resolve path: the (deduped) accession list IS the authoritative set, so
		// its count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete; only a SEARCH-path
		// re-list (an unstable upstream enumeration) is a downgrade signal.
		seen := make(map[string]bool, len(st.IDs))
		for _, id := range st.IDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			ids = append(ids, id)
		}
		// Lexicographic order even on the keyed path: the snapshot record order is a
		// pure function of the id set, never the caller's argument order.
		sort.Strings(ids)
		n := int64(len(ids))
		startCount, endCount, authority, totalKnown = n, n, n, true
	} else {
		// search path: walk the EBI Search index by offset to learn the
		// X-EBI-Search-Total-Results total + the (unsorted) accession list.
		seen := make(map[string]bool)
		pageSize := st.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		ceiling := retrievableHitsCeiling
		startIndexVersion := ""
		// hardPageCap is an absolute backstop for the degenerate case where the
		// authoritative total is absent/zero yet the upstream keeps returning rows.
		const hardPageCap = 1 << 20
		pageBudget := hardPageCap
		for page, start := 0, int64(0); ; page, start = page+1, start+pageSize {
			if page >= pageBudget {
				walkTruncated = true
				truncReason = fmt.Sprintf("alphafold: offset walk exceeded its %d-page budget (authoritative total=%d, page size=%d) — runaway pagination", pageBudget, authority, pageSize)
				break
			}
			pageURL := c.rePaginate(st.SearchURL, start, pageSize)
			pageIDs, total, known, ver, ceil, err := c.searchPage(gov, pageURL)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if page == 0 {
				startCount = total
				startIndexVersion = ver
				totalKnown = known
				if ceil > 0 {
					ceiling = ceil
				}
				if known && total > 0 {
					if q := total / pageSize; q < int64(hardPageCap) {
						pageBudget = int(q) + 2
					}
				}
			} else {
				// Compare EVERY page against page 0, so a mid-walk A->B->A mutation
				// (that returns to the original on the final page) is still caught.
				if !known || total != startCount {
					totalMutated = true
				}
				if ver != startIndexVersion {
					indexVersionDrift = true
				}
			}
			endCount = total
			indexVersion = ver
			authority = total
			// The retrievable-hits ceiling: a total above it makes the index
			// un-walkable to completion, so the walk stops and the result downgrades.
			if known && total > ceiling {
				exceedsCeiling = true
				walkTruncated = true
				truncReason = fmt.Sprintf("alphafold: authoritative total %d exceeds the EBI Search retrievable-hits ceiling %d — the index is un-walkable to completion", total, ceiling)
				break
			}
			for _, id := range pageIDs {
				if seen[id] {
					sawDuplicate = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
			}
			// Terminate once the distinct set covers the authoritative total, or a page
			// returns no rows (the offset ran past the end).
			if authority > 0 && int64(len(ids)) >= authority {
				break
			}
			if len(pageIDs) == 0 {
				break
			}
			// Stop before paging past the retrievable ceiling.
			if start+pageSize >= ceiling {
				break
			}
		}
		if indexVersion == "" {
			indexVersion = startIndexVersion
		}
		// The determinism keystone: EBI Search gives no stable order, so impose a
		// client-side lexicographic sort over the deduped accession list. This is what
		// makes the per-entry fetch order — and therefore the snapshot — reproducible.
		sort.Strings(ids)
	}

	// Fetch one verbatim /api/prediction/{accession} ARRAY body per DISTINCT
	// accession, in the (now lexicographically sorted) order.
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.getPrediction(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// No model for this accession (404, body `{}`): skip it. fetched <
			// authoritative downgrades to BestEffort below — never a false Complete.
			continue
		}
		// CANONICALIZE the prediction body (decode → sorted-key re-serialize, array
		// order preserved) before storing it as RawRecord.Raw, so a key-order
		// permutation of the same logical record can never move the content-addressed
		// SnapshotVersion. A canonical nil (a top-level JSON null) is treated as missing
		// → skip, mirroring the 404-no-model path so the not-found invariant holds.
		canonical, err := canonicalizeJSON(body)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("alphafold: canonicalize %q: %w", id, err)
		}
		if canonical == nil {
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: canonical})
	}

	// SourceVersion = COMPOSITE, data-derived: max(modelCreatedDate) over every
	// fetched Raw element (a PURE function of the bytes, re-derived by Verify) with
	// the EBI index version suffixed so an index rebuild that changes the walked set
	// is attested. The model-release anchor is the determinism-critical part; the
	// EBI suffix is set-level provenance only.
	sourceVersion := compositeSourceVersion(raws, indexVersion)

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       sourceVersion,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if st.Reconcile && totalKnown && !walkTruncated && !exceedsCeiling && !sawDuplicate &&
		!totalMutated && !indexVersionDrift && fetched == authority {
		// Reconciled: the authoritative total was KNOWN and stable across the whole
		// bounded, re-list-free, within-ceiling walk, the index version was coherent,
		// and every record was fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("alphafold: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("alphafold: upstream reported no authoritative %s; fetched %d — total unknown, cannot claim Complete", headerTotal, fetched)
	case exceedsCeiling:
		reason = truncReason
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("alphafold: EBI Search re-listed an accession (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("alphafold: %s mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", headerTotal, startCount, endCount, fetched)
	case indexVersionDrift:
		reason = fmt.Sprintf("alphafold: %s drifted mid-walk (index rebuilt under the walk); fetched %d — index not coherent", headerIndexVer, fetched)
	default:
		reason = fmt.Sprintf("alphafold: fetched %d of %d (some accessions had no model/404) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// searchResponse is the typed view over the EBI Search 200 body. We request
// fields=acc, so each entry carries the accession; everything else the server may
// return is intentionally ignored so it can never reach a RawRecord or the hash.
type searchResponse struct {
	Entries []struct {
		Acc string `json:"acc"`
	} `json:"entries"`
}

// searchPage performs one EBI Search GET under a Governor permit and returns the
// page's accessions (in upstream order — sorted client-side later), the
// X-EBI-Search-Total-Results total (with a known flag), the X-EBI-Search-Version
// index version, and the X-EBI-Search-RetrievableHits ceiling (0 if absent).
func (c *Connector) searchPage(gov *contract.Governor, pageURL string) (ids []string, total int64, totalKnown bool, indexVer string, ceiling int64, err error) {
	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: transport: %w", derr)
		}
		payload, status, hdr, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: read body: %w", berr)
		}

		switch {
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: upstream %d", status)
		case status != http.StatusOK:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: unexpected status %d", status)
		}

		report(contract.OutcomeSuccess, 0)
		var sr searchResponse
		dec := json.NewDecoder(bytes.NewReader(payload))
		if derr := dec.Decode(&sr); derr != nil {
			return nil, 0, false, "", 0, fmt.Errorf("alphafold: search: decode response: %w", derr)
		}
		out := make([]string, 0, len(sr.Entries))
		for _, e := range sr.Entries {
			if e.Acc != "" {
				out = append(out, e.Acc)
			}
		}
		t, known := parseTotal(hdr)
		return out, t, known, hdr.Get(headerIndexVer), parseCeiling(hdr), nil
	}
}

// getPrediction fetches one /api/prediction/{accession} array body under a Governor
// permit, returning the verbatim body bytes (the RawRecord payload) and the HTTP
// status. Downgrade specifics: a 404 (no model, body `{}`) returns (nil, 404, nil) so
// the caller can skip and downgrade; a 400 (bad-format accession) is a hard caller
// error surfaced loudly, never a silent skip.
func (c *Connector) getPrediction(gov *contract.Governor, id string) ([]byte, int, error) {
	entryURL := c.rest + "/api/prediction/" + url.PathEscape(id)

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("alphafold: get prediction %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, entryURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("alphafold: get prediction %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("alphafold: get prediction %q: transport: %w", id, derr)
		}
		payload, status, _, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("alphafold: get prediction %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// No model for this accession: not an error, a downgrade signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusBadRequest:
			// Bad-format accession: a caller error. Surface it LOUDLY (do not skip) and
			// classify it unsatisfiable so it renders 422 "fix your id", not 500.
			report(contract.OutcomeFailed, 0)
			return nil, status, contract.UnsatisfiableQuery(fmt.Errorf("alphafold: get prediction %q: bad identifier format (400) — caller error, not a downgrade", id))
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("alphafold: get prediction %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("alphafold: get prediction %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("alphafold: get prediction %q: unexpected status %d", id, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the response
// header (so the caller can read the X-EBI-Search-* headers), the parsed Retry-After
// duration (0 if absent/unparseable), and any read error.
func readBody(resp *http.Response) ([]byte, int, http.Header, time.Duration, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	hdr := resp.Header
	if hdr == nil {
		hdr = http.Header{}
	}
	var ra time.Duration
	if v := hdr.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
			ra = time.Duration(secs) * time.Second
		}
	}
	if resp.StatusCode == http.StatusNoContent {
		return nil, resp.StatusCode, hdr, ra, nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, hdr, ra, err
	}
	return b, resp.StatusCode, hdr, ra, nil
}

// parseTotal reads the authoritative total from the X-EBI-Search-Total-Results
// response header. It returns (n, true) only when the header is present and parses
// to a non-negative integer; an absent or unparseable header returns (0, false) —
// the total is UNKNOWN, not authoritatively zero. The caller must NOT claim Complete
// on an unknown total (else a malformed/absent header masquerades as "0 results").
func parseTotal(hdr http.Header) (int64, bool) {
	v := hdr.Get(headerTotal)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// parseCeiling reads the X-EBI-Search-RetrievableHits paging ceiling from the
// response header, returning 0 when the header is absent/unparseable (the caller
// then falls back to the documented default).
func parseCeiling(hdr http.Header) int64 {
	v := hdr.Get(headerRetrievable)
	if v == "" {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// backoff: sleep before a throttle retry (honors Retry-After, else capped exponential);
// the only time-dependent call, and never influences the hash.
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

// --- canonicalization -------------------------------------------------------

// canonicalizeJSON is the connector-local sorted-key canonicalizer (mirrored from
// ensembl): it decodes the /api/prediction array body (UseNumber, so the
// integer-vs-float distinction survives — globalMetricValue stays a float, taxId an
// integer) into a generic value and re-emits it with EVERY object's keys recursively
// sorted, while PRESERVING array element order. This produces byte-identical output
// for any key-order permutation of the same logical JSON, so an upstream object-key
// re-ordering between requests can never churn the content-addressed SnapshotVersion
// (a pin-stability bug, NOT a determinism-claim break — Verify re-derives from the
// stored bytes either way). The result is what is stored as RawRecord.Raw,
// content-addressed, hashed, and re-derived by Verify.
//
// Array order is preserved deliberately: the prediction array's fragment order is the
// byte order of Raw, and Normalize re-sorts the fragments by a Raw-derived key at
// projection time — so the logical-record hash never depends on the stored array
// order, and canonicalization only needs to neutralize object key order.
//
// A top-level JSON null decodes to a nil value and returns (nil, nil): the caller
// treats that as a missing record, exactly like the 404-no-model skip path.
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
// string, bool, and nil).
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
		// verbatim in the canonical Raw (json.Marshal would rewrite them). The decoded
		// field value is identical either way, so the logical-record hash is unaffected.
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

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of each record's Raw bytes and its (deterministic) SourceAccession: it
// decodes each Raw ARRAY with json.Decoder.UseNumber (so the integer-vs-float
// distinction survives into canon), SORTS the fragment slice by a Raw-derived key
// (sequenceStart, then entryId) — the API returns fragments UNSORTED — projects only
// STABLE element paths, and stamps the unit context. Normalize is 1:1: one
// NormalizedRecord per accession even though Raw is a multi-element array. It never
// reads the clock, a Go map order, the EBI response, the SourceVersion, or any
// header.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var frags []fragmentDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&frags); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("alphafold: normalize %q: %w", rr.SourceAccession, err)
		}
		if len(frags) == 0 {
			return contract.NormalizedRecords{}, fmt.Errorf("alphafold: normalize %q: prediction array is empty", rr.SourceAccession)
		}

		// Sort the fragment slice by a Raw-derived key so the API's unsorted order
		// (e.g. F1, 4-F1, 3-F1, 2-F1) can never leak into the hash.
		sort.SliceStable(frags, func(i, j int) bool {
			si, sj := numericKey(frags[i].SequenceStart), numericKey(frags[j].SequenceStart)
			if si != sj {
				return si < sj
			}
			return frags[i].EntryID < frags[j].EntryID
		})

		// The accession-level fields MUST come from the fragment whose uniprotAccession
		// is the QUERIED accession (the canonical AF-{acc}-F1 entry), NOT frags[0]: for a
		// multi-fragment / isoform protein, frags[0] (lowest sequence_start/entry_id) can
		// be an isoform (e.g. "P00520-2") whose accession/length/checksum differ from the
		// queried protein. Fall back to frags[0] only if none matches the accession.
		head := frags[0]
		for i := range frags {
			if frags[i].UniprotAccession == rr.SourceAccession {
				head = frags[i]
				break
			}
		}
		fragOut := make([]any, 0, len(frags))
		for _, f := range frags {
			fragOut = append(fragOut, map[string]any{
				"entry_id":        f.EntryID,
				"model_entity_id": f.ModelEntityID,
				"global_plddt":    jsonNumberOrNil(f.GlobalMetricValue),
				"sequence_start":  jsonNumberOrNil(f.SequenceStart),
				"sequence_end":    jsonNumberOrNil(f.SequenceEnd),
			})
		}

		fields := map[string]any{
			"uniprot_accession":        head.UniprotAccession,
			"uniprot_id":               head.UniprotID,
			"gene":                     head.Gene,
			"organism_scientific_name": head.OrganismScientificName,
			"taxon_id":                 jsonNumberOrNil(head.TaxID),
			"sequence_length":          sequenceLength(head.UniprotStart, head.UniprotEnd),
			"sequence_checksum":        head.SequenceChecksum,
			"latest_version":           jsonNumberOrNil(head.LatestVersion),
			"model_created_date":       head.ModelCreatedDate,
			"fragments":                fragOut,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// A measured quantity MUST carry a unit: the global confidence is a per-model
			// pLDDT score.
			Units: map[string]string{
				"global_plddt": "pLDDT",
			},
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

// --- typed view over the STABLE AlphaFold prediction-element paths ----------

// fragmentDoc is the typed struct over the load-bearing, stable keys of one
// /api/prediction array element. Decoding into a typed struct (NOT a blind map)
// means server byte-churn outside these paths cannot move the logical-record hash.
// Numbers are kept as json.Number so canon's appendJSONNumber preserves the
// integer-vs-float distinction (e.g. globalMetricValue 98.06 stays a float, taxId
// 9606 stays an integer).
type fragmentDoc struct {
	EntryID                string      `json:"entryId"`
	ModelEntityID          string      `json:"modelEntityId"`
	UniprotAccession       string      `json:"uniprotAccession"`
	UniprotID              string      `json:"uniprotId"`
	Gene                   string      `json:"gene"`
	OrganismScientificName string      `json:"organismScientificName"`
	TaxID                  json.Number `json:"taxId"`
	UniprotStart           json.Number `json:"uniprotStart"`
	UniprotEnd             json.Number `json:"uniprotEnd"`
	SequenceStart          json.Number `json:"sequenceStart"`
	SequenceEnd            json.Number `json:"sequenceEnd"`
	SequenceChecksum       string      `json:"sequenceChecksum"`
	GlobalMetricValue      json.Number `json:"globalMetricValue"`
	LatestVersion          json.Number `json:"latestVersion"`
	ModelCreatedDate       string      `json:"modelCreatedDate"`
}

// compositeSourceVersion derives RecordSet.SourceVersion as the composite of two
// anchors: the PRIMARY anchor is max(modelCreatedDate) over every fetched fragment
// — a PURE, order-stable function of the Raw bodies (lexicographic max of the
// ISO-8601 strings, which is chronological for this format), mirroring PDB's
// max(initial_release_date), so Verify re-derives it from the stored bytes. The EBI
// index version is suffixed as set-level provenance so an index rebuild that changes
// the walked set is attested. An empty record set yields just the index suffix (or
// "" when neither is present).
func compositeSourceVersion(raws []contract.RawRecord, indexVersion string) string {
	var maxCreated string
	for _, rr := range raws {
		var frags []fragmentDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&frags); err != nil {
			// A body that fails to decode here also fails Normalize and surfaces loudly
			// there; for the version watermark we simply skip it.
			continue
		}
		for _, f := range frags {
			if f.ModelCreatedDate > maxCreated {
				maxCreated = f.ModelCreatedDate
			}
		}
	}
	switch {
	case maxCreated != "" && indexVersion != "":
		return maxCreated + "+ebi:" + indexVersion
	case maxCreated != "":
		return maxCreated
	case indexVersion != "":
		return "ebi:" + indexVersion
	default:
		return ""
	}
}

// --- small canon-friendly helpers ------------------------------------------

// sequenceLength computes uniprotEnd - uniprotStart + 1 as a canon-friendly value.
// It returns the integer length when both bounds parse as integers, or nil (an
// explicit canon null) when either is absent/unparseable — never a wrong-but-stable
// zero. The result is rendered as a json.Number so canon emits a bare integer.
func sequenceLength(start, end json.Number) any {
	if start == "" || end == "" {
		return nil
	}
	s, err1 := start.Int64()
	e, err2 := end.Int64()
	if err1 != nil || err2 != nil {
		return nil
	}
	return json.Number(strconv.FormatInt(e-s+1, 10))
}

// numericKey parses a json.Number into an int64 sort key, returning 0 for an
// absent/unparseable value so the secondary entryId key then disambiguates.
func numericKey(n json.Number) int64 {
	if n == "" {
		return 0
	}
	v, err := n.Int64()
	if err != nil {
		return 0
	}
	return v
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

// --- search URL construction -----------------------------------------------

// buildSearchURL constructs an EBI Search URL from the normalized filters with the
// forced format=json, fields=acc, size, start baked in. Unlike UniProt there is NO
// server-side sort to force (EBI Search rejects every sort=); the deterministic walk
// order is imposed client-side in Retrieve. An empty filter set yields the match-all
// query ("*").
func (c *Connector) buildSearchURL(filters []contract.Filter, start int64) (string, error) {
	query, err := filtersToQuery(filters)
	if err != nil {
		return "", err
	}
	if query == "" {
		query = "*"
	}
	v := url.Values{}
	v.Set("query", query)
	v.Set("format", "json")
	v.Set("fields", "acc")
	v.Set("size", strconv.FormatInt(c.pageSize, 10))
	v.Set("start", strconv.FormatInt(start, 10))
	return c.search + "/ebisearch/ws/rest/alphafold?" + v.Encode(), nil
}

// rePaginate rewrites ONLY the start (and size) offset of an existing first-page
// search URL while preserving the forced query/format/fields, so each page is a
// pure offset step. The size is re-stamped from the plan-snapshotted page size so a
// stored plan pages exactly as planned.
func (c *Connector) rePaginate(baseURL string, start, size int64) string {
	u, err := url.Parse(baseURL)
	if err != nil {
		// A plan we built ourselves cannot fail to parse; degrade gracefully.
		return baseURL
	}
	q := u.Query()
	q.Set("start", strconv.FormatInt(start, 10))
	q.Set("size", strconv.FormatInt(size, 10))
	u.RawQuery = q.Encode()
	return u.String()
}

// filtersToQuery translates normalized filters into an EBI Search query string using
// the same ordered rule table FilterSemantics publishes. Terms are joined with
// " AND " in filter order. An unknown field or disallowed operator is a hard error
// so a caller's filter is never silently dropped.
func filtersToQuery(filters []contract.Filter) (string, error) {
	if len(filters) == 0 {
		return "", nil
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	terms := make([]string, 0, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", fmt.Errorf("alphafold: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("alphafold: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		term, err := renderTerm(r, f.Value)
		if err != nil {
			return "", err
		}
		terms = append(terms, term)
	}
	return strings.Join(terms, " AND "), nil
}

// renderTerm renders one filter into an EBI Search query term. The query fields take
// a SINGLE value per term, so an `in` operator (a comma-separated set) is expanded
// into a parenthesized OR group "(field:a OR field:b)" rather than the invalid single
// term "field:a,b". A single value renders as a bare "field:value".
func renderTerm(r rule, value string) (string, error) {
	if r.Op == "in" {
		parts := strings.Split(value, ",")
		ors := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			ors = append(ors, r.SearchField+":"+coerceValue(p))
		}
		switch len(ors) {
		case 0:
			return "", fmt.Errorf("alphafold: filter field %q (in) has no values", r.Field)
		case 1:
			return ors[0], nil
		default:
			return "(" + strings.Join(ors, " OR ") + ")", nil
		}
	}
	return r.SearchField + ":" + coerceValue(value), nil
}

// coerceValue quotes a value containing whitespace (EBI Search needs a quoted phrase
// for multi-word values, e.g. organism names); single tokens pass through. URL
// encoding happens once in url.Values.Encode.
func coerceValue(v string) string {
	if strings.ContainsAny(v, " \t") {
		return `"` + v + `"`
	}
	return v
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an EBI
// Search query field/operator. The slice order is load-bearing: the semantics Hash
// is computed over json.Marshal of the ordered slice, NEVER a Go map (which would
// leak iteration order into the hash).
type rule struct {
	Field       string `json:"field"`        // normalized field the caller uses
	Op          string `json:"op"`           // normalized operator the caller uses
	SearchField string `json:"search_field"` // upstream EBI Search query field
	Type        string `json:"type"`         // JSON-Schema type for catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The
// fields mirror the EBI Search alphafold-domain query syntax probed live
// (gene:HBA1 verified; taxid/organism mirror the documented domain fields).
func defaultRules() []rule {
	return []rule{
		{
			Field:       "gene",
			Op:          "eq",
			SearchField: "gene",
			Type:        "string",
		},
		{
			Field:       "organism_taxon_id",
			Op:          "in",
			SearchField: "taxid",
			Type:        "integer",
		},
		{
			Field:       "organism_scientific_name",
			Op:          "eq",
			SearchField: "organism_scientific_name",
			Type:        "string",
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the EBI Search web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("alphafold: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list
// (used to publish the per-source JSON Schema). It is derived from the same ordered
// slice so it never leaks map order.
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
