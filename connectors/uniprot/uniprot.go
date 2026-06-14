// Package uniprot is the UniProt (UniProtKB) connector over the UniProt REST API
// (https://rest.uniprot.org): a header-driven, opaque-cursor two-step REST clone
// of pdb (search to enumerate accessions, then fetch one entry body each).
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
// UniProt-specific deltas:
//   - Total/SourceVersion: the X-Total-Results and X-UniProt-Release RESPONSE
//     HEADERS (pdb reads its total from the JSON body).
//   - Pagination: an OPAQUE cursor in the Link rel="next" RESPONSE HEADER, absent
//     on the last page (pdb pages by a body offset).
//   - Sort: server-forced sort=accession asc (UniProt's default order is not a
//     stable contract), plus fields=accession, format=json.
//   - Gotcha: the search walk learns ONLY the total + sorted accession list; the
//     per-accession /uniprotkb/{accession}.json body is the RawRecord, never the
//     cursor-bearing search response.
package uniprot

import (
	"bytes"
	"compress/gzip"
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
const sourceID = "uniprot"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "proteins/1.0.0"

// maxPageSize is the UniProt search size cap.
const maxPageSize int64 = 500

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// Response-header names: total, release, and the next-page cursor ALL live in
// headers (the axis distinguishing UniProt from pdb), never in a body field.
const (
	headerTotal   = "X-Total-Results"
	headerRelease = "X-UniProt-Release"
	headerLink    = "Link"
)

// httpDoer is the only injected transport seam (see shared rule); the test fake
// keys fixtures by method+URL, synthesizes 204/404/429/500, and sets the
// X-Total-Results / X-UniProt-Release / Link response headers.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for UniProt. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // REST base, e.g. https://rest.uniprot.org
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the UniProt cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("uniprot: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("uniprot: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// SearchURL is the fully-formed first-page UniProt search URL (with the forced
	// sort/fields/format/size baked in). Empty for a `get`/`resolve`.
	SearchURL string `json:"search_url,omitempty"`
	// IDs is the explicit accession list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the accession list is authoritative (total = len(IDs)). For
// search it translates the query's normalized filters into a UniProt query string
// (via the same ordered rule table FilterSemantics publishes) AND-combined, and
// ALWAYS injects sort=accession asc, fields=accession, format=json, size=pageSize.
// Forcing the sort is what makes the cursor walk order reproducible; without it
// UniProt's default order is not a stable contract.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		u, err := c.buildSearchURL(q.Filters)
		if err != nil {
			// Caller-fixable filter problem (e.g. an `in` filter with only blank values). 422.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("uniprot: plan: %w", err))
		}
		st.SearchURL = u
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("uniprot: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and walks the cursor to
// completion with count reconciliation, honoring the complete-or-fail invariant:
// it returns CompleteState only when the fetched DISTINCT count reconciles against
// the X-Total-Results total AND that total did not mutate mid-walk AND the
// X-UniProt-Release was stable across the walk AND the cursor walk was bounded and
// re-list-free; otherwise BestEffort with a reason. NewComplete PANICS on
// count!=authoritative, so the guard below is load-bearing.
//
// The cursor walk is BOUNDED so a misbehaving or adversarial upstream — a
// perpetual or self-referential Link rel="next" — can never hang Retrieve: it
// terminates when the distinct accession set covers the authoritative total, when
// no rel="next" is emitted, when a page URL is revisited (cursor cycle), or when a
// total-derived page budget is exceeded. Accessions are also DEDUPLICATED as they
// are collected: an opaque cursor that re-lists an accession over a mutating index
// must not count the duplicate toward reconciliation (a false Complete) nor fetch
// it twice (which canon would reject as a duplicate record); a re-list is itself a
// signal of an unstable enumeration and downgrades to BestEffort.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("uniprot: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	// limit is the caller's hard ceiling (NormalizedQuery.Limit), honored as a WALK
	// CEILING per the contract: a huge upstream is never fully fetched for a small
	// limit. A limit below the authoritative total makes the result necessarily
	// incomplete (the Complete gate below still requires fetched == authority), so a
	// limit can never produce a false Complete — only a BestEffort partial. 0 = unlimited.
	limit := p.Query.Limit

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool   // the authoritative total was actually reported (vs absent/unparseable)
		searchRelease                   string // X-UniProt-Release observed on the search walk (search path)
		releaseDrift                    bool
		totalMutated                    bool
		sawDuplicate                    bool
		walkTruncated                   bool
		truncReason                     string
	)

	if !searchPath {
		// get/resolve path: the (deduped) accession list IS the authoritative set, so
		// its count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete over the distinct set;
		// only a SEARCH-path cursor re-list (an unstable upstream enumeration) is a
		// downgrade signal.
		seen := make(map[string]bool, len(st.IDs))
		for _, id := range st.IDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			ids = append(ids, id)
		}
		n := int64(len(ids))
		startCount, endCount, authority, totalKnown = n, n, n, true
	} else {
		// search path: walk the Link rel="next" cursor to learn the X-Total-Results
		// total + the sorted accession list. The cursor token is transient — it is
		// followed verbatim and never stored in a RawRecord or hashed.
		seen := make(map[string]bool)
		visited := make(map[string]bool) // cursor-cycle guard over next-page URLs
		startRelease := ""
		// pageSize is snapshotted at plan time (Plan baked it into the search URL), so
		// Retrieve honors the plan even if the connector config later changes; clamp it
		// defensively before it drives the page budget.
		pageSize := st.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		// hardPageCap is an absolute backstop for the degenerate case where the
		// authoritative total is absent/zero (no total-derived budget exists) yet the
		// upstream keeps emitting rel="next".
		const hardPageCap = 1 << 20
		pageBudget := hardPageCap
		next := st.SearchURL
		for page := 0; next != ""; page++ {
			if page >= pageBudget {
				walkTruncated = true
				truncReason = fmt.Sprintf("uniprot: cursor walk exceeded its %d-page budget (authoritative total=%d, page size=%d) — runaway/non-terminating cursor", pageBudget, authority, pageSize)
				break
			}
			if visited[next] {
				walkTruncated = true
				truncReason = fmt.Sprintf("uniprot: cursor revisited a page URL after %d pages — non-terminating (cyclic) cursor", page)
				break
			}
			visited[next] = true

			pageIDs, total, known, release, nextURL, err := c.searchPage(gov, next)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if page == 0 {
				startCount = total
				startRelease = release
				totalKnown = known
				if known && total > 0 {
					// A total-derived page budget (+2 margin for a slightly-growing index),
					// used only when it is below the hard cap. Guarding on the QUOTIENT
					// before adding the margin means the addition cannot overflow, even for
					// an extreme int64 total with page size 1.
					if q := total / pageSize; q < int64(hardPageCap) {
						pageBudget = int(q) + 2
					}
				}
			} else {
				// Compare EVERY page against page 0, so a mid-walk mutation is caught even
				// when a later page returns to the original value (an A->B->A walk).
				if !known || total != startCount {
					totalMutated = true
				}
				if release != startRelease {
					releaseDrift = true
				}
			}
			endCount = total
			searchRelease = release
			authority = total
			for _, id := range pageIDs {
				if seen[id] {
					sawDuplicate = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
			}
			// Walk ceiling: once the distinct set reaches the caller's limit, no further
			// pages are needed — but ONLY when the limit is STRICTLY below the authoritative
			// total. That guard is load-bearing: it guarantees a limited walk is always
			// incomplete (fetched <= limit < authority => BestEffort), so the limit can
			// never mask an over-observation into a false Complete. When limit >= authority
			// the limit is non-constraining and the normal cover/total logic applies. This
			// is what makes a count query (--limit 1) fast: page 0 carries the
			// authoritative X-Total-Results, so the walk stops after one page.
			if limit > 0 && authority > 0 && limit < authority && int64(len(ids)) >= limit {
				break
			}
			// Terminate as soon as the distinct set covers the authoritative total (the
			// PDB-style bound), or a page returns no rows and no next link.
			if authority > 0 && int64(len(ids)) >= authority {
				break
			}
			if len(pageIDs) == 0 && nextURL == "" {
				break
			}
			next = nextURL
		}
		if searchRelease == "" {
			searchRelease = startRelease
		}
	}

	// observedDistinct is the number of DISTINCT accessions the walk enumerated,
	// captured BEFORE any limit truncation. A Complete requires this to equal the
	// authoritative total: enumerating MORE distinct accessions than the total claims is
	// an inconsistency (an under-reported total) that must downgrade even when 404-skipped
	// fetches happen to bring the retrieved count back down to the total. (On the
	// get/resolve path observedDistinct == authority == len(ids) by construction.)
	observedDistinct := int64(len(ids))

	// Truncate to the first `limit` accessions in the (search-sorted) order, but ONLY
	// when limit is STRICTLY below the authoritative total (the same guard as the walk
	// ceiling). This bounds the per-accession fetch for a small limit while guaranteeing
	// the result stays incomplete (BestEffort). Truncating when limit == authority could
	// drop an OVER-observed id (a page returned more rows than the total claims) and
	// fake fetched == authority — a false Complete. When limit >= authority we keep every
	// observed id so an under-reported total still downgrades.
	if limit > 0 && authority > 0 && limit < authority && int64(len(ids)) > limit {
		ids = ids[:limit]
	}

	// Fetch one verbatim /uniprotkb/{accession}.json body per DISTINCT accession.
	var entryRelease string // first entry release seen (the get/resolve release authority + search-path fallback)
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, release, err := c.getEntry(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// This accession is missing upstream; skip it. fetched < authoritative
			// downgrades to BestEffort below (never a false Complete).
			continue
		}
		// The release NEVER enters Raw. On the search path the search-page release is
		// authoritative and a differing entry release is treated only as a drift
		// signal; on the get/resolve path (no search header) the entry release is the
		// authority.
		if release != "" {
			if entryRelease == "" {
				entryRelease = release
			}
			// The release authority is the search-page release when the search path
			// observed one; otherwise (and always on get/resolve) it is the first entry
			// release. An entry whose release differs from the authority is a drift
			// signal — INCLUDING the case where the search pages carried no release
			// header but the entries themselves disagree (which must not pass as Complete).
			authorityRelease := entryRelease
			if searchPath && searchRelease != "" {
				authorityRelease = searchRelease
			}
			if release != authorityRelease {
				releaseDrift = true
			}
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: body})
	}

	// SourceVersion = the X-UniProt-Release header (the documented `release`
	// authority). It is stamped on the RecordSet, baked into the content-addressed
	// snapshot payload by the resolver, and so re-derived (ATTESTED) by Verify. On
	// the search path it is the search-page release (NOT the noisier last-entry
	// header); on the get/resolve path, where no search header exists, it is the
	// entry release.
	sourceVersion := entryRelease
	if searchPath {
		sourceVersion = searchRelease
		if sourceVersion == "" {
			sourceVersion = entryRelease // fall back if the search pages carried no header
		}
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       sourceVersion,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	// limitApplied: the caller's limit constrained the walk below the authoritative
	// total. Reported as the BestEffort reason (the count is still authoritative).
	limitApplied := limit > 0 && totalKnown && authority > 0 && limit < authority
	if st.Reconcile && totalKnown && !walkTruncated && !sawDuplicate && !totalMutated && !releaseDrift && observedDistinct == authority && fetched == authority {
		// Reconciled: the authoritative total was KNOWN and stable across the whole
		// (bounded, re-list-free) walk, the release was coherent, and every record was
		// fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("uniprot: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("uniprot: upstream reported no authoritative X-Total-Results; fetched %d — total unknown, cannot claim Complete", fetched)
	case limitApplied:
		reason = fmt.Sprintf("uniprot: stopped at the requested limit of %d (authoritative total %d) — partial by request, count not reconciled", limit, authority)
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("uniprot: cursor re-listed an accession (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("uniprot: X-Total-Results mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case releaseDrift:
		reason = fmt.Sprintf("uniprot: X-UniProt-Release drifted mid-walk; fetched %d — release not coherent", fetched)
	case observedDistinct != authority:
		reason = fmt.Sprintf("uniprot: enumerated %d distinct accessions vs an authoritative total of %d — inconsistent enumeration, count not reconciled", observedDistinct, authority)
	default:
		reason = fmt.Sprintf("uniprot: fetched %d of %d (some accessions missing/404) — count not reconciled", fetched, authority)
	}
	comp := contract.NewBestEffort(fetched, reason)
	if limitApplied {
		// The authoritative total IS known (the page-0 X-Total-Results header); the walk
		// was stopped at the caller's limit by request, not because the total is
		// untrustworthy. Expose it so a caller asking only for a count gets the real total
		// from a cheap limited fetch. (Other BestEffort cases leave it zero because their
		// total is absent or proven unstable.)
		comp.AuthoritativeCount = authority
	}
	return rs, comp, nil
}

// searchResponse is the typed view over the UniProt search 200 body. We request
// fields=accession, so each result is just an accession. Only primaryAccession is
// decoded; everything else the server may return is intentionally ignored so it
// can never reach a RawRecord or the hash.
type searchResponse struct {
	Results []struct {
		PrimaryAccession string `json:"primaryAccession"`
	} `json:"results"`
}

// searchPage performs one search GET under a Governor permit and returns the
// page's accessions (in upstream-returned, already-sorted order), the
// X-Total-Results total, the X-UniProt-Release, and the next-page URL from the
// Link rel="next" header ("" on the last page). Source-specific: a 204 (no
// content) is zero hits, not an error (throttle/failure routing is the shared rule).
func (c *Connector) searchPage(gov *contract.Governor, pageURL string) (ids []string, total int64, totalKnown bool, release, nextURL string, err error) {
	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: transport: %w", derr)
		}
		payload, status, hdr, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: read body: %w", berr)
		}

		switch {
		case status == http.StatusNoContent:
			// 204: no hits, no body to decode. The total/release come from headers;
			// X-Total-Results "0" is an authoritative zero, an absent header is unknown.
			report(contract.OutcomeSuccess, 0)
			t, known := parseTotal(hdr)
			return nil, t, known, hdr.Get(headerRelease), "", nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, "", "", fmt.Errorf("uniprot: search: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: upstream %d", status)
		case status != http.StatusOK:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: unexpected status %d", status)
		}

		report(contract.OutcomeSuccess, 0)
		var sr searchResponse
		dec := json.NewDecoder(bytes.NewReader(payload))
		if derr := dec.Decode(&sr); derr != nil {
			return nil, 0, false, "", "", fmt.Errorf("uniprot: search: decode response: %w", derr)
		}
		out := make([]string, 0, len(sr.Results))
		for _, r := range sr.Results {
			out = append(out, r.PrimaryAccession)
		}
		t, known := parseTotal(hdr)
		return out, t, known, hdr.Get(headerRelease), nextFromLink(hdr.Get(headerLink)), nil
	}
}

// getEntry fetches one /uniprotkb/{accession}.json body under a Governor permit.
// It returns the verbatim body bytes (the RawRecord payload), the HTTP status,
// and the X-UniProt-Release header. Source-specific: a 404 returns (nil, 404, "",
// nil) so the caller can skip the missing accession and downgrade (throttle/failure
// routing is the shared rule).
func (c *Connector) getEntry(gov *contract.Governor, id string) ([]byte, int, string, error) {
	entryURL := c.rest + "/uniprotkb/" + url.PathEscape(id) + ".json"

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, "", fmt.Errorf("uniprot: get entry %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, entryURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("uniprot: get entry %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("uniprot: get entry %q: transport: %w", id, derr)
		}
		payload, status, hdr, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("uniprot: get entry %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, hdr.Get(headerRelease), nil
		case status == http.StatusNotFound:
			// Missing entry: not an error, a downgrade signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, "", nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, "", fmt.Errorf("uniprot: get entry %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("uniprot: get entry %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("uniprot: get entry %q: unexpected status %d", id, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the response
// header (so the caller can read X-Total-Results / X-UniProt-Release / Link), the
// parsed Retry-After duration (0 if absent/unparseable), and any read error.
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
	// UniProt gzips the JSON body and (for this shared HTTP client) it arrives
	// undecompressed: the raw gzip bytes (first two bytes 0x1f 0x8b) would fail the
	// json decode with "invalid character \x1f looking for beginning of value".
	// Decompress here — BEFORE returning to searchPage/getEntry, both of which decode
	// JSON — when the body is gzip, detected either by the Content-Encoding header
	// containing "gzip" OR by the gzip magic prefix (a missing/incorrect header on a
	// gzipped body is exactly the observed failure, so the magic-byte sniff is the
	// load-bearing path).
	if isGzip(hdr, b) {
		decoded, derr := gunzip(b)
		if derr != nil {
			return nil, resp.StatusCode, hdr, ra, fmt.Errorf("uniprot: decompress gzip body: %w", derr)
		}
		b = decoded
	}
	return b, resp.StatusCode, hdr, ra, nil
}

// isGzip reports whether the body should be gunzipped: either the Content-Encoding
// header advertises gzip, or the body opens with the gzip magic bytes 0x1f 0x8b
// (UniProt may gzip the body while the shared client leaves the header off, so the
// magic-byte sniff is required, not just the header check).
func isGzip(hdr http.Header, b []byte) bool {
	if strings.Contains(strings.ToLower(hdr.Get("Content-Encoding")), "gzip") {
		return true
	}
	return len(b) >= 2 && b[0] == 0x1f && b[1] == 0x8b
}

// gunzip decompresses a gzip-framed body and returns the decompressed bytes. Errors
// (a corrupt or truncated stream) surface to the caller as a read error rather than
// a silent partial — a malformed body must never masquerade as a valid empty/short
// JSON payload.
func gunzip(b []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer func() { _ = zr.Close() }()
	return io.ReadAll(zr)
}

// parseTotal reads the authoritative total from the X-Total-Results response
// header. It returns (n, true) only when the header is present and parses to a
// non-negative integer; an absent or unparseable header returns (0, false) — the
// total is UNKNOWN, not authoritatively zero. The caller must NOT claim Complete on
// an unknown total (else a malformed/absent header masquerades as "0 results",
// a false Complete(0,0)).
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

// nextFromLink extracts the next-page URL from a UniProt Link response header of
// the form `<url>; rel="next"`. The header is absent on the last page, in which
// case "" is returned and the walk terminates. The cursor embedded in the URL is
// transient — it is followed verbatim and never stored in a RawRecord or hashed.
func nextFromLink(link string) string {
	if link == "" {
		return ""
	}
	// A Link header may carry several comma-separated link-values; find the one
	// whose params contain rel="next".
	for _, part := range strings.Split(link, ",") {
		part = strings.TrimSpace(part)
		lt := strings.IndexByte(part, '<')
		gt := strings.IndexByte(part, '>')
		if lt != 0 || gt < 0 {
			continue
		}
		u := part[lt+1 : gt]
		params := part[gt+1:]
		if strings.Contains(strings.ToLower(params), `rel="next"`) || strings.Contains(strings.ToLower(params), "rel=next") {
			return u
		}
	}
	return ""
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

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of each record's Raw bytes and its (deterministic) SourceAccession: it
// decodes each Raw with json.Decoder.UseNumber (so the integer-vs-float distinction
// survives into canon), projects only STABLE entry paths, sorts every emitted slice
// by a Raw-derived key, derives the LogicalID from sourceID + SourceAccession, and
// stamps the mandatory unit context. SourceNative carries the verbatim Raw (excluded
// from the digest by canon). It never reads the clock, a Go map iteration order, the
// search response, the SourceVersion, or any header.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var e entryDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&e); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("uniprot: normalize %q: %w", rr.SourceAccession, err)
		}

		geneNames := e.geneNames()
		sort.Strings(geneNames)

		fields := map[string]any{
			"primary_accession":         e.PrimaryAccession,
			"uniprotkb_id":              e.UniProtkbID,
			"entry_type":                e.EntryType,
			"organism_scientific_name":  e.Organism.ScientificName,
			"organism_taxon_id":         jsonNumberOrNil(e.Organism.TaxonID),
			"recommended_protein_name":  e.ProteinDescription.RecommendedName.FullName.Value,
			"gene_names":                toAnySlice(geneNames),
			"sequence_length":           jsonNumberOrNil(e.Sequence.Length),
			"sequence_mol_weight":       molWeight(e.Sequence.MolWeight),
			"sequence_crc64":            e.Sequence.CRC64,
			"sequence_md5":              e.Sequence.MD5,
			"first_public_date":         e.EntryAudit.FirstPublicDate,
			"last_sequence_update_date": e.EntryAudit.LastSequenceUpdateDate,
			"sequence_version":          jsonNumberOrNil(e.EntryAudit.SequenceVersion),
			"entry_version":             jsonNumberOrNil(e.EntryAudit.EntryVersion),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Measured quantities MUST carry units so a bare number is never
			// ambiguous. molWeight is in daltons.
			Units: map[string]string{
				"sequence_mol_weight": "Da",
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

// --- typed view over the STABLE UniProt entry paths ------------------------

// entryDoc is the typed struct over the load-bearing, stable paths of a UniProt
// /uniprotkb/{accession}.json body. Decoding into a typed struct (NOT a blind
// map) means server byte-churn outside these paths cannot move the logical-record
// hash. Numbers are kept as json.Number so canon's appendJSONNumber preserves the
// integer-vs-float distinction.
type entryDoc struct {
	PrimaryAccession string `json:"primaryAccession"`
	UniProtkbID      string `json:"uniProtkbId"`
	EntryType        string `json:"entryType"`
	Organism         struct {
		ScientificName string      `json:"scientificName"`
		TaxonID        json.Number `json:"taxonId"`
	} `json:"organism"`
	ProteinDescription struct {
		RecommendedName struct {
			FullName struct {
				Value string `json:"value"`
			} `json:"fullName"`
		} `json:"recommendedName"`
	} `json:"proteinDescription"`
	Genes []struct {
		GeneName struct {
			Value string `json:"value"`
		} `json:"geneName"`
	} `json:"genes"`
	Sequence struct {
		Length    json.Number `json:"length"`
		MolWeight json.Number `json:"molWeight"`
		CRC64     string      `json:"crc64"`
		MD5       string      `json:"md5"`
	} `json:"sequence"`
	EntryAudit struct {
		FirstPublicDate        string      `json:"firstPublicDate"`
		LastSequenceUpdateDate string      `json:"lastSequenceUpdateDate"`
		EntryVersion           json.Number `json:"entryVersion"`
		SequenceVersion        json.Number `json:"sequenceVersion"`
	} `json:"entryAudit"`
}

// geneNames returns a fresh copy of the gene names (genes[].geneName.value),
// skipping any empty entry. The caller sorts the copy so the emitted slice order
// is Raw-derived, never source- or map-order dependent.
func (e *entryDoc) geneNames() []string {
	out := make([]string, 0, len(e.Genes))
	for _, g := range e.Genes {
		if g.GeneName.Value != "" {
			out = append(out, g.GeneName.Value)
		}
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

// molWeight passes the sequence molecular weight to canon as the json.Number it
// was decoded as. molWeight is a measured real-valued quantity (daltons), so
// keeping it as a json.Number lets canon preserve the source's exact int/float
// token; a malformed numeric reaches canon and is refused LOUDLY via
// ErrUnsupportedType rather than producing a wrong-but-stable digest. An absent
// value becomes an explicit canon null.
func molWeight(n json.Number) any { return jsonNumberOrNil(n) }

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an
// absent number, so a missing field becomes an explicit canon null rather than a
// spurious zero. An empty json.Number ("") is treated as absent.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// --- search URL construction -----------------------------------------------

// buildSearchURL constructs the first-page UniProt search URL from the normalized
// filters, with the FORCED deterministic sort/fields/format/size baked in. It is
// the determinism-critical function: UniProt's default order is not a stable
// contract; forcing sort=accession asc is what makes the cursor walk
// reproducible. An empty filter set yields the match-all query ("*").
func (c *Connector) buildSearchURL(filters []contract.Filter) (string, error) {
	query, err := filtersToQuery(filters)
	if err != nil {
		return "", err
	}
	if query == "" {
		query = "*"
	}
	v := url.Values{}
	v.Set("query", query)
	// FORCED deterministic walk order — the single most important line for a
	// reproducible cursor walk.
	v.Set("sort", "accession asc")
	// We only need the accession from each result; the per-entry body is fetched
	// separately as the RawRecord.
	v.Set("fields", "accession")
	v.Set("format", "json")
	v.Set("size", strconv.FormatInt(c.pageSize, 10))
	return c.rest + "/uniprotkb/search?" + v.Encode(), nil
}

// filtersToQuery translates normalized filters into a UniProt query string using
// the same ordered rule table FilterSemantics publishes. Terms are joined with
// " AND " in filter order. An unknown field or disallowed operator is a hard
// error so a caller's filter is never silently dropped.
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
			return "", fmt.Errorf("uniprot: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("uniprot: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		term, err := renderTerm(r, f.Value)
		if err != nil {
			return "", err
		}
		terms = append(terms, term)
	}
	return strings.Join(terms, " AND "), nil
}

// renderTerm renders one filter into a UniProt query term. UniProt's query fields
// take a SINGLE value per term, so an `in` operator (whose value is a
// comma-separated set) is expanded into a parenthesized OR group
// "(field:a OR field:b)" rather than the invalid single term "field:a,b". A single
// value renders as a bare "field:value" with no redundant parentheses, so the
// common one-id case is unchanged.
func renderTerm(r rule, value string) (string, error) {
	if r.Op == "in" {
		parts := strings.Split(value, ",")
		ors := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			ors = append(ors, r.UniProtField+":"+coerceValue(r.Type, p))
		}
		switch len(ors) {
		case 0:
			return "", fmt.Errorf("uniprot: filter field %q (in) has no values", r.Field)
		case 1:
			return ors[0], nil
		default:
			return "(" + strings.Join(ors, " OR ") + ")", nil
		}
	}
	return r.UniProtField + ":" + coerceValue(r.Type, value), nil
}

// coerceValue maps a normalized filter value to the token UniProt expects for the
// rule's declared type. Booleans are normalized to "true"/"false"; everything
// else is passed through (URL-encoding happens once in url.Values.Encode).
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

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a
// UniProt search field/operator. The slice order is load-bearing: the semantics
// Hash is computed over json.Marshal of the ordered slice, NEVER a Go map (which
// would leak iteration order into the hash).
type rule struct {
	Field        string   `json:"field"`         // normalized field the caller uses
	Op           string   `json:"op"`            // normalized operator the caller uses
	UniProtField string   `json:"uniprot_field"` // upstream UniProt query field
	Type         string   `json:"type"`          // JSON-Schema type for catalog
	Enum         []string `json:"enum,omitempty"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
func defaultRules() []rule {
	return []rule{
		{
			Field:        "organism_taxon_id",
			Op:           "in",
			UniProtField: "organism_id",
			Type:         "integer",
		},
		{
			Field:        "reviewed",
			Op:           "eq",
			UniProtField: "reviewed",
			Type:         "boolean",
			Enum:         []string{"true", "false"},
		},
		{
			Field:        "gene",
			Op:           "eq",
			UniProtField: "gene",
			Type:         "string",
		},
		{
			Field:        "protein_name",
			Op:           "contains",
			UniProtField: "protein_name",
			Type:         "string",
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the UniProt web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("uniprot: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField
// list (used to publish the per-source JSON Schema). It is derived from the same
// ordered slice so it never leaks map order.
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
