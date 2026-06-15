// Package ncbivirus is the NCBI Virus connector implementing contract.Connector
// over the NCBI Datasets v2 REST API (api.ncbi.nlm.nih.gov/datasets/v2/virus); a
// cursor-header clone of the UniProt archetype.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Source-specific deltas:
//   - Total, pagination, version all live in RESPONSE HEADERS: total in
//     x-ncbi-total-count (reconciled ONLY against this header, NEVER /genome's
//     record_count, a different counter); opaque token in x-ncbi-next-page-token
//     (&page_token=, absent on last page); SourceVersion from x-datasets-version.
//   - Sort is client-imposed: dataset_report exposes NO sort param, so walk order
//     (release-date desc) is unstable and the server REORDERS multi-accession
//     responses; Retrieve sorts accessions before fetching and keys each Raw by its
//     own accession, even on get/resolve.
//   - RawRecord is the per-accession ndjson report line, NEVER the list page (which
//     carries the transient token).
package ncbivirus

import (
	"bufio"
	"bytes"
	"context"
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
const sourceID = "ncbi-virus"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "sequences/1.0.0"

// maxPageSize is the NCBI Datasets v2 virus dataset_report page_size cap.
const maxPageSize int64 = 1000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// headerTotal, headerNextToken, headerVersion: the response-header names carrying
// the total, the continuation token, and the source version (the cursor-header axis).
const (
	headerTotal     = "X-Ncbi-Total-Count"
	headerNextToken = "X-Ncbi-Next-Page-Token"
	headerVersion   = "X-Datasets-Version"
)

// ndjsonAccept is the Accept value that strips the reports[] envelope and yields one
// bare report JSON object per line (the byte-stable Raw source).
const ndjsonAccept = "application/x-ndjson"

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL, synthesizes 204/404/429/500, and sets the x-ncbi-total-count
// / x-ncbi-next-page-token / x-datasets-version response headers.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for NCBI Virus. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for the
// lifetime of the connector.
type Connector struct {
	rest      string // REST base, e.g. https://api.ncbi.nlm.nih.gov
	efetch    string // E-utilities base for the sequence fetch, e.g. https://eutils.ncbi.nlm.nih.gov ("" if not configured)
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the NCBI cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("ncbivirus: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("ncbivirus: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	// efetch is OPTIONAL: it is only needed to evaluate the local max_ambiguous_chars
	// predicate. Absent, that one filter is rejected at plan time; every other filter
	// (including the other local ones) works without it.
	efetch := strings.TrimRight(s.Endpoints["efetch"], "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = maxPageSize
	}
	return &Connector{
		rest:      rest,
		efetch:    efetch,
		doer:      doer,
		pageSize:  ps,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// ListURL is the fully-formed first-page dataset_report list URL (taxon path +
	// frozen filter query string + page_size). Empty for a `get`/`resolve`.
	//
	// NOTE: there is no sort to bake in — the virus dataset_report exposes no sort
	// parameter, so walk order is server-defined (release-date desc) and is discarded;
	// determinism is imposed by sorting the accession list before the per-accession
	// fetch (see Retrieve) and by Normalize's slice sorting.
	ListURL string `json:"list_url,omitempty"`
	// IDs is the explicit accession list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// LocalFilters are the predicates the upstream API cannot evaluate server-side
	// (sequence_length, collection_date range, max_ambiguous_chars,
	// exclude_lab_passaged). Retrieve applies them to the COMPLETE reconciled
	// candidate set after the walk; the server-side filters live in ListURL. Empty
	// for the common case (no local predicates) — then Retrieve's behavior is
	// byte-for-byte the legacy path.
	LocalFilters []localFilter `json:"local_filters,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// localFilter is one normalized predicate evaluated locally by Retrieve (not sent
// upstream). Field/Op/Value mirror contract.Filter; the value is interpreted per
// the field's declared type (see applyLocalFilters).
type localFilter struct {
	Field string `json:"field"`
	Op    string `json:"op"`
	Value string `json:"value"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the accession list is authoritative (total = len(IDs)). For
// search it translates the query's normalized filters into a dataset_report URL
// (via the same ordered rule table FilterSemantics publishes): organism_taxon_id
// selects the /taxon/{id} path, every other filter renders a filter.* query param.
// There is no sort to inject — the API exposes none — so reproducibility is imposed
// downstream (sorted accession list + sorted emitted slices), not requested here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		u, local, err := c.planSearch(q.Filters)
		if err != nil {
			// Caller-fixable: a missing required organism_taxon_id, a blank/multi taxon
			// value, or a local predicate (max_ambiguous_chars) requiring an endpoint
			// this deployment did not configure. 422, not 500 — so an agent fixes the
			// query, not retries it.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbivirus: plan: %w", err))
		}
		st.ListURL = u
		st.LocalFilters = local
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("ncbivirus: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and walks the token cursor to
// completion with count reconciliation, honoring the complete-or-fail invariant: it
// returns CompleteState only when the fetched DISTINCT count reconciles against the
// x-ncbi-total-count total AND that total did not mutate mid-walk AND the
// x-datasets-version was stable across the walk AND the token walk was bounded and
// re-list-free; otherwise BestEffort with a reason. NewComplete PANICS on
// count!=authoritative, so the guard below is load-bearing.
//
// The token walk is BOUNDED so a misbehaving or adversarial upstream — a perpetual
// or self-referential next-page token — can never hang Retrieve: it terminates when
// the distinct accession set covers the authoritative total, when no next token is
// emitted, when a token is revisited (cursor cycle), or when a total-derived page
// budget is exceeded. Accessions are also DEDUPLICATED as they are collected: an
// opaque token that re-lists an accession over a mutating index must not count the
// duplicate toward reconciliation (a false Complete) nor fetch it twice (which canon
// would reject as a duplicate record); a re-list is itself a signal of an unstable
// enumeration and downgrades to BestEffort.
//
// Because the server provides no stable order and REORDERS multi-accession
// responses, the collected accession list is sort.Strings'd before the per-accession
// fetch and the per-accession Raw is keyed by its own accession (re-sorted), so the
// list/response order is discarded before anything is hashed — on get/resolve too.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ncbivirus: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	// hasLocal: the query carries predicates the upstream cannot evaluate (sequence
	// length / collection-date range / ambiguous-char ceiling / lab-passaged). When
	// set, the candidate set must be scanned IN FULL (the match count is unknowable
	// without examining every candidate), so the limit becomes an OUTPUT cap only — it
	// must not short-circuit the walk or truncate the candidate accession list, or the
	// local match count would be wrong.
	hasLocal := len(st.LocalFilters) > 0

	// limit is the caller's hard ceiling (NormalizedQuery.Limit), honored as a WALK
	// CEILING per the contract: a huge upstream is never fully fetched for a small
	// limit. A limit below the authoritative total makes the result necessarily
	// incomplete (the Complete gate below still requires fetched == authority), so a
	// limit can never produce a false Complete — only a BestEffort partial. 0 = unlimited.
	//
	// walkLimit is the ceiling applied to the WALK/candidate fetch. With local filters
	// it is forced to 0 (unlimited) so the whole candidate set is scanned; the caller's
	// `limit` is then applied only to the matched OUTPUT (see the hasLocal branch).
	limit := p.Query.Limit
	walkLimit := limit
	if hasLocal {
		walkLimit = 0
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool   // the authoritative total was actually reported (vs absent/unparseable)
		listVersion                     string // x-datasets-version observed on the list walk (search path)
		versionDrift                    bool
		totalMutated                    bool
		sawDuplicate                    bool
		walkTruncated                   bool
		truncReason                     string
	)

	if !searchPath {
		// get/resolve path: the (deduped) accession list IS the authoritative set, so
		// its count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete over the distinct set;
		// only a SEARCH-path token re-list (an unstable upstream enumeration) is a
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
		// search path: walk the x-ncbi-next-page-token cursor to learn the
		// x-ncbi-total-count total + the accession list. The token is transient — it is
		// appended to &page_token= verbatim and never stored in a RawRecord or hashed.
		seen := make(map[string]bool)
		visited := make(map[string]bool) // cursor-cycle guard over next-page tokens
		startVersion := ""
		// pageSize is snapshotted at plan time (Plan baked it into the list URL), so
		// Retrieve honors the plan even if the connector config later changes; clamp it
		// defensively before it drives the page budget.
		pageSize := st.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		// hardPageCap is an absolute backstop for the degenerate case where the
		// authoritative total is absent/zero (no total-derived budget exists) yet the
		// upstream keeps emitting a next token.
		const hardPageCap = 1 << 20
		pageBudget := hardPageCap
		listURL := st.ListURL
		token := "" // the continuation token for the NEXT page ("" = first page)
		for page := 0; ; page++ {
			if page >= pageBudget {
				walkTruncated = true
				truncReason = fmt.Sprintf("ncbivirus: token walk exceeded its %d-page budget (authoritative total=%d, page size=%d) — runaway/non-terminating cursor", pageBudget, authority, pageSize)
				break
			}
			if token != "" {
				if visited[token] {
					walkTruncated = true
					truncReason = fmt.Sprintf("ncbivirus: page token revisited after %d pages — non-terminating (cyclic) cursor", page)
					break
				}
				visited[token] = true
			}

			pageIDs, total, known, version, nextToken, err := c.listPage(gov, listURL, token)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if page == 0 {
				startCount = total
				startVersion = version
				totalKnown = known
				endCount = total
				authority = total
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
				// NCBI Datasets returns x-ncbi-total-count ONLY on the FIRST page; on a
				// continuation page its ABSENCE is expected and must NOT be read as a
				// mutation or reset the authoritative total to zero (doing so wrongly
				// downgraded every multi-page walk). Only a total that is PRESENT and
				// DIFFERS from the first-page total is a genuine mid-walk index mutation
				// (caught even on an A->B->A walk because every present page is compared to
				// page 0).
				if known {
					if total != startCount {
						totalMutated = true
					}
					endCount = total
					authority = total
				}
				if version != startVersion {
					versionDrift = true
				}
			}
			listVersion = version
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
			// the limit is non-constraining and the normal cover/total logic applies.
			// walkLimit (not limit) is used so a local-filter query — which forces
			// walkLimit=0 — always drains the full candidate set for an exact match count.
			if walkLimit > 0 && authority > 0 && walkLimit < authority && int64(len(ids)) >= walkLimit {
				break
			}
			// Drain the cursor to genuine exhaustion (no next-page token) rather than
			// stopping as soon as the distinct set covers the authoritative total: a total
			// that UNDER-reports while the cursor keeps emitting pages would otherwise yield
			// a false Complete (and a hash that depends on which records the server placed
			// before the token). The total-derived pageBudget bounds a runaway cursor, and
			// the observedDistinct == authority gate downgrades any over-/under-enumeration.
			if nextToken == "" {
				break
			}
			token = nextToken
		}
		if listVersion == "" {
			listVersion = startVersion
		}
	}

	// IMPOSE deterministic order: the server provides none, so sort the accession
	// list before fetching. This (with Normalize's slice sorting + the per-accession
	// re-keying below) discards the server's release-date-desc list order and its
	// multi-accession reordering before anything is hashed.
	// observedDistinct is the number of DISTINCT accessions the list walk enumerated,
	// captured BEFORE any limit truncation. A Complete requires this to equal the
	// authoritative total: enumerating MORE distinct accessions than the total claims is
	// an inconsistency (an under-reported total) that must downgrade even when 404-skipped
	// fetches happen to bring the retrieved count back down to the total.
	observedDistinct := int64(len(ids))

	sort.Strings(ids)

	// Truncate to the first `limit` accessions in the imposed (sorted) order, but ONLY
	// when limit is STRICTLY below the authoritative total (the same guard as the walk
	// ceiling). This bounds the per-accession fetch for a small limit while guaranteeing
	// the result stays incomplete (BestEffort). Truncating when limit == authority could
	// drop an OVER-observed id (the page returned more rows than the total claims) and
	// fake fetched == authority — a false Complete. When limit >= authority we keep every
	// observed id so an under-reported total still downgrades.
	// walkLimit (not limit) is used so a local-filter query keeps the FULL candidate
	// list (walkLimit=0) and applies the caller's limit only to the matched output.
	if walkLimit > 0 && authority > 0 && walkLimit < authority && int64(len(ids)) > walkLimit {
		ids = ids[:walkLimit]
	}

	// Fetch one verbatim per-accession ndjson report line per DISTINCT accession.
	var entryVersion string // first per-accession version seen (the get/resolve authority + search-path fallback)
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, version, err := c.getReport(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound || len(body) == 0 {
			// This accession is missing upstream (404, or a present-but-empty report
			// with no matching line); skip it. fetched < authoritative downgrades to
			// BestEffort below (never a false Complete).
			continue
		}
		// The version NEVER enters Raw. On the search path the list version is
		// authoritative and a differing per-accession version is treated only as a
		// drift signal; on the get/resolve path (no list header) the first per-accession
		// version is the authority.
		if version != "" {
			if entryVersion == "" {
				entryVersion = version
			}
			authorityVersion := entryVersion
			if searchPath && listVersion != "" {
				authorityVersion = listVersion
			}
			if version != authorityVersion {
				versionDrift = true
			}
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: body})
	}

	// SourceVersion = the x-datasets-version header (the documented `datasets_version`
	// authority). It is stamped on the RecordSet, baked into the content-addressed
	// snapshot payload by the resolver, and so re-derived (ATTESTED) by Verify. On the
	// search path it is the list-page version (NOT the noisier last-record header); on
	// the get/resolve path, where no list header exists, it is the first record version.
	sourceVersion := entryVersion
	if searchPath {
		sourceVersion = listVersion
		if sourceVersion == "" {
			sourceVersion = entryVersion // fall back if the list pages carried no header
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
	// candidateReconciled: the authoritative total was KNOWN and stable across the
	// whole (bounded, re-list-free) walk, the version was coherent, and every record
	// was fetched. It gates both a true Complete (no local filters) and a trustworthy
	// Filtered (local filters applied to a fully-scanned, reconciled candidate set).
	candidateReconciled := st.Reconcile && totalKnown && !walkTruncated && !sawDuplicate && !totalMutated && !versionDrift && observedDistinct == authority && fetched == authority

	// Local-filter path: apply the predicates the upstream cannot to the fully-scanned
	// candidate set and report a Filtered result (exact match count) when the scan
	// reconciled, else a BestEffort (the scan itself was incomplete, so exhaustiveness
	// cannot be claimed).
	if hasLocal {
		return c.finishLocal(gov, rs, raws, st.LocalFilters, candidateReconciled, authority, fetched, limit)
	}

	// limitApplied: the caller's limit constrained the walk below the authoritative
	// total. Reported as the BestEffort reason (the count is still authoritative).
	limitApplied := limit > 0 && totalKnown && authority > 0 && limit < authority
	if candidateReconciled {
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("ncbivirus: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("ncbivirus: upstream reported no authoritative x-ncbi-total-count; fetched %d — total unknown, cannot claim Complete", fetched)
	case limitApplied:
		reason = fmt.Sprintf("ncbivirus: stopped at the requested limit of %d (authoritative total %d) — partial by request, count not reconciled", limit, authority)
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("ncbivirus: page token re-listed an accession (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("ncbivirus: x-ncbi-total-count mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case versionDrift:
		reason = fmt.Sprintf("ncbivirus: x-datasets-version drifted mid-walk; fetched %d — version not coherent", fetched)
	case observedDistinct != authority:
		reason = fmt.Sprintf("ncbivirus: enumerated %d distinct accessions vs an authoritative total of %d — inconsistent enumeration, count not reconciled", observedDistinct, authority)
	default:
		reason = fmt.Sprintf("ncbivirus: fetched %d of %d (some accessions missing/404) — count not reconciled", fetched, authority)
	}
	comp := contract.NewBestEffort(fetched, reason)
	if limitApplied {
		// The authoritative total IS known (the page-0 x-ncbi-total-count header); the
		// walk was stopped at the caller's limit by request, not because the total is
		// untrustworthy. Expose it so a caller asking only for a count gets the real
		// total from a cheap limited fetch. (Other BestEffort cases leave it zero
		// because their total is absent or proven unstable.)
		comp.AuthoritativeCount = authority
	}
	return rs, comp, nil
}

// listPage performs one dataset_report list GET under a Governor permit and returns
// the page's accessions (in upstream-returned, SERVER-defined order — re-sorted by
// the caller), the x-ncbi-total-count total, the x-datasets-version, and the
// x-ncbi-next-page-token continuation token ("" on the last page). pageToken is ""
// for the first page, otherwise appended as &page_token=. A 204 (no content) is zero
// hits, not an error (the total/version still come from headers).
func (c *Connector) listPage(gov *contract.Governor, listURL, pageToken string) (ids []string, total int64, totalKnown bool, version, nextToken string, err error) {
	pageURL := listURL
	if pageToken != "" {
		pageURL = appendPageToken(listURL, pageToken)
	}
	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: build request: %w", rerr)
		}
		req.Header.Set("Accept", ndjsonAccept)
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: transport: %w", derr)
		}
		payload, status, hdr, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: read body: %w", berr)
		}

		switch {
		case status == http.StatusNoContent:
			// 204: no hits, no body to decode. The total/version come from headers;
			// x-ncbi-total-count "0" is an authoritative zero, an absent header is unknown.
			report(contract.OutcomeSuccess, 0)
			t, known := parseTotal(hdr)
			return nil, t, known, hdr.Get(headerVersion), hdr.Get(headerNextToken), nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: upstream %d", status)
		case status != http.StatusOK:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: unexpected status %d", status)
		}

		report(contract.OutcomeSuccess, 0)
		out, derr := accessionsFromNDJSON(payload)
		if derr != nil {
			return nil, 0, false, "", "", fmt.Errorf("ncbivirus: list: decode ndjson: %w", derr)
		}
		t, known := parseTotal(hdr)
		return out, t, known, hdr.Get(headerVersion), hdr.Get(headerNextToken), nil
	}
}

// getReport fetches one /virus/accession/{acc}/dataset_report ndjson report line
// under a Governor permit. It returns the verbatim single-line report bytes (the
// RawRecord payload), the HTTP status, the x-datasets-version header, and an error. A
// 404 returns (nil, 404, "", nil) so the caller can skip the missing accession and
// downgrade. Because the server reorders multi-accession responses, this connector
// fetches ONE accession per call and keys the Raw by that accession — response order
// can never leak into the hash.
func (c *Connector) getReport(gov *contract.Governor, id string) ([]byte, int, string, error) {
	reportURL := c.rest + "/datasets/v2/virus/accession/" + url.PathEscape(id) + "/dataset_report"

	for attempt := 0; ; attempt++ {
		rep, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, "", fmt.Errorf("ncbivirus: get report %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, reportURL, nil)
		if rerr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("ncbivirus: get report %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", ndjsonAccept)
		resp, derr := c.doer.Do(req)
		if derr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("ncbivirus: get report %q: transport: %w", id, derr)
		}
		payload, status, hdr, retryAfter, berr := readBody(resp)
		if berr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, 0, "", fmt.Errorf("ncbivirus: get report %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			rep(contract.OutcomeSuccess, 0)
			// Extract exactly the single report line for this accession. The body is one
			// bare ndjson object per line; we take the verbatim bytes of the line whose
			// accession matches (a present-but-empty body yields "" and downgrades).
			line := reportLineFor(payload, id)
			return line, status, hdr.Get(headerVersion), nil
		case status == http.StatusNotFound:
			// Missing accession: not an error, a downgrade signal.
			rep(contract.OutcomeSuccess, 0)
			return nil, status, "", nil
		case status == http.StatusTooManyRequests:
			rep(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, "", fmt.Errorf("ncbivirus: get report %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			rep(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("ncbivirus: get report %q: upstream %d", id, status)
		default:
			rep(contract.OutcomeFailed, 0)
			return nil, status, "", fmt.Errorf("ncbivirus: get report %q: unexpected status %d", id, status)
		}
	}
}

// ndjsonLine is the minimal typed view used to read the `accession` from one ndjson
// report line, for the list-page accession collection and the per-accession line
// match. Only accession is decoded; everything else stays in the verbatim Raw.
type ndjsonLine struct {
	Accession string `json:"accession"`
}

// accessionsFromNDJSON splits an ndjson list-page body into per-line accessions, in
// the server-returned order (the caller re-sorts — the order is NOT trusted). Blank
// lines are skipped. A line that fails to decode or carries no accession is a hard
// error so a malformed page is never silently truncated.
func accessionsFromNDJSON(payload []byte) ([]string, error) {
	out := make([]string, 0)
	sc := bufio.NewScanner(bytes.NewReader(payload))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		raw := bytes.TrimSpace(sc.Bytes())
		if len(raw) == 0 {
			continue
		}
		var l ndjsonLine
		dec := json.NewDecoder(bytes.NewReader(raw))
		if err := dec.Decode(&l); err != nil {
			return nil, fmt.Errorf("decode line: %w", err)
		}
		if l.Accession == "" {
			return nil, fmt.Errorf("ndjson line missing accession")
		}
		out = append(out, l.Accession)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// reportLineFor returns the verbatim bytes of the single ndjson report line whose
// accession matches id, or nil if no such line is present. The per-accession endpoint
// returns exactly the queried accession's line, but the server REORDERS multi-line
// responses, so we never trust position — we match on accession and return that
// line's exact bytes (the byte-stable Raw). The returned slice is a fresh copy so it
// does not alias the page payload.
func reportLineFor(payload []byte, id string) []byte {
	sc := bufio.NewScanner(bytes.NewReader(payload))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		raw := bytes.TrimSpace(sc.Bytes())
		if len(raw) == 0 {
			continue
		}
		var l ndjsonLine
		if err := json.Unmarshal(raw, &l); err != nil {
			continue
		}
		if l.Accession == id {
			return append([]byte(nil), raw...)
		}
	}
	return nil
}

// appendPageToken appends &page_token=<token> (URL-encoded) to the list URL. The
// list URL always already carries a query string (page_size), so a bare "&" join is
// safe; we still defend by checking for an existing "?".
func appendPageToken(listURL, token string) string {
	sep := "&"
	if !strings.Contains(listURL, "?") {
		sep = "?"
	}
	return listURL + sep + "page_token=" + url.QueryEscape(token)
}

// readBody reads and closes resp, returning the body bytes, status, the response
// header (so the caller can read x-ncbi-total-count / x-datasets-version /
// x-ncbi-next-page-token), the parsed Retry-After duration (0 if absent/unparseable),
// and any read error.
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

// parseTotal reads the authoritative total from the x-ncbi-total-count response
// header. It returns (n, true) only when the header is present and parses to a
// non-negative integer; an absent or unparseable header returns (0, false) — the
// total is UNKNOWN, not authoritatively zero. The caller must NOT claim Complete on
// an unknown total (else a malformed/absent header masquerades as "0 results", a
// false Complete(0,0)).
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

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of each record's Raw bytes (the verbatim per-accession ndjson report line)
// and its (deterministic) SourceAccession: it decodes each Raw with
// json.Decoder.UseNumber (so the integer-vs-float distinction survives into canon),
// projects only STABLE report paths, sorts every emitted slice by a Raw-derived key,
// derives the LogicalID from sourceID + SourceAccession, and stamps the mandatory
// unit context. SourceNative carries the verbatim Raw (excluded from the digest by
// canon). It never reads the clock, a Go map iteration order, the list response, the
// SourceVersion, or any header.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var e reportDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&e); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("ncbivirus: normalize %q: %w", rr.SourceAccession, err)
		}

		bioprojects := append([]string(nil), e.Bioprojects...)
		sort.Strings(bioprojects)
		submitterNames := append([]string(nil), e.Submitter.Names...)
		sort.Strings(submitterNames)

		fields := map[string]any{
			"accession":               e.Accession,
			"source_database":         e.SourceDatabase,
			"is_annotated":            e.IsAnnotated,
			"organism_taxon_id":       jsonNumberOrNil(e.Virus.TaxID),
			"organism_name":           e.Virus.OrganismName,
			"pangolin_classification": e.Virus.PangolinClassification,
			"host_taxon_id":           jsonNumberOrNil(e.Host.TaxID),
			"host_organism_name":      e.Host.OrganismName,
			"isolate_name":            e.Isolate.Name,
			"collection_date":         e.Isolate.CollectionDate,
			"geo_location":            e.Location.GeographicLocation,
			"release_date":            e.ReleaseDate,
			"update_date":             e.UpdateDate,
			"completeness":            e.Completeness,
			"length":                  jsonNumberOrNil(e.Length),
			"protein_count":           jsonNumberOrNil(e.ProteinCount),
			"sequence_hash":           e.Nucleotide.SequenceHash,
			"bioprojects":             toAnySlice(bioprojects),
			"submitter_names":         toAnySlice(submitterNames),
			"segment":                 e.Segment,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// length is a nucleotide count so a bare number is never ambiguous.
			Units: map[string]string{
				"length": "nt",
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

// --- typed view over the STABLE NCBI Virus report paths --------------------

// reportDoc is the typed struct over the load-bearing, stable paths of an NCBI Virus
// per-accession report line. Decoding into a typed struct (NOT a blind map) means
// server byte-churn outside these paths cannot move the logical-record hash. Numbers
// are kept as json.Number so canon's appendJSONNumber preserves the integer-vs-float
// distinction.
type reportDoc struct {
	Accession      string      `json:"accession"`
	SourceDatabase string      `json:"source_database"`
	IsAnnotated    bool        `json:"is_annotated"`
	ProteinCount   json.Number `json:"protein_count"`
	Length         json.Number `json:"length"`
	ReleaseDate    string      `json:"release_date"`
	UpdateDate     string      `json:"update_date"`
	Completeness   string      `json:"completeness"`
	Segment        string      `json:"segment"`
	Bioprojects    []string    `json:"bioprojects"`
	Isolate        struct {
		Name           string `json:"name"`
		CollectionDate string `json:"collection_date"`
	} `json:"isolate"`
	Host struct {
		TaxID        json.Number `json:"tax_id"`
		OrganismName string      `json:"organism_name"`
	} `json:"host"`
	Virus struct {
		TaxID                  json.Number `json:"tax_id"`
		OrganismName           string      `json:"organism_name"`
		PangolinClassification string      `json:"pangolin_classification"`
	} `json:"virus"`
	Location struct {
		GeographicLocation string `json:"geographic_location"`
	} `json:"location"`
	Nucleotide struct {
		SequenceHash string `json:"sequence_hash"`
	} `json:"nucleotide"`
	Submitter struct {
		Names []string `json:"names"`
	} `json:"submitter"`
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

// --- list URL construction -------------------------------------------------

// planSearch constructs the first-page dataset_report list URL from the SERVER-side
// filters and returns the LOCAL predicates separately (for Retrieve to apply after
// the walk). organism_taxon_id selects the /taxon/{id} path; every other server
// filter renders a filter.* query param via the same ordered rule table
// FilterSemantics publishes; local rules (no upstream param) are collected. An empty
// filter set with no taxon is rejected — a taxon is required to scope the list.
// page_size is always pinned. There is NO sort to inject: the virus dataset_report
// exposes none, so reproducibility is imposed downstream.
func (c *Connector) planSearch(filters []contract.Filter) (listURL string, local []localFilter, err error) {
	taxon, params, local, err := filtersToPlan(filters)
	if err != nil {
		return "", nil, err
	}
	if taxon == "" {
		return "", nil, fmt.Errorf("ncbivirus: a search requires an organism_taxon_id filter (the taxon path segment)")
	}
	// Validate local predicate VALUES at plan time (caller-fixable). The surface
	// catalog already checked field/operator/JSON-type, but not domain specifics:
	// max_ambiguous_chars needs the efetch endpoint, collection_date needs a parseable
	// date, and the integer bounds must be non-negative integers.
	for _, lf := range local {
		switch lf.Field {
		case fieldMaxAmbiguous:
			if c.efetch == "" {
				return "", nil, fmt.Errorf("ncbivirus: filter %q requires the efetch endpoint, which is not configured for this source", fieldMaxAmbiguous)
			}
			if _, ok := parseNonNegInt(lf.Value); !ok {
				return "", nil, fmt.Errorf("ncbivirus: filter %q value %q must be a non-negative integer", lf.Field, lf.Value)
			}
		case fieldSeqLength:
			if _, ok := parseNonNegInt(lf.Value); !ok {
				return "", nil, fmt.Errorf("ncbivirus: filter %q value %q must be a non-negative integer", lf.Field, lf.Value)
			}
		case fieldCollectionDate:
			if _, _, ok := normalizeDate(lf.Value); !ok {
				return "", nil, fmt.Errorf("ncbivirus: filter %q value %q is not a parseable date (want YYYY, YYYY-MM, or YYYY-MM-DD)", lf.Field, lf.Value)
			}
		}
	}
	v := url.Values{}
	for k, val := range params {
		v.Set(k, val)
	}
	v.Set("page_size", strconv.FormatInt(c.pageSize, 10))
	return c.rest + "/datasets/v2/virus/taxon/" + url.PathEscape(taxon) + "/dataset_report?" + v.Encode(), local, nil
}

// filtersToPlan translates normalized filters into the taxon path segment, a map of
// server-side filter.* query params, and the list of LOCAL predicates, using the
// ordered rule table FilterSemantics publishes. Rules are matched by (field,
// operator) so a field may legitimately appear with more than one operator (e.g. a
// two-sided range: sequence_length gte AND sequence_length lte). An unknown field or
// an unsupported operator for a known field is a hard error so a caller's filter is
// never silently dropped. The taxon rule maps to the path segment; server rules map
// to query params; local rules are returned for post-walk evaluation.
func filtersToPlan(filters []contract.Filter) (taxon string, params map[string]string, local []localFilter, err error) {
	params = make(map[string]string)
	rules := defaultRules()
	byFieldOp := make(map[string]rule, len(rules))
	known := make(map[string]bool, len(rules))
	for _, r := range rules {
		byFieldOp[r.Field+"\x00"+r.Op] = r
		known[r.Field] = true
	}
	seen := make(map[string]bool, len(filters))
	for _, f := range filters {
		key := f.Field + "\x00" + f.Operator
		r, ok := byFieldOp[key]
		if !ok {
			if known[f.Field] {
				return "", nil, nil, fmt.Errorf("ncbivirus: filter field %q does not support operator %q", f.Field, f.Operator)
			}
			return "", nil, nil, fmt.Errorf("ncbivirus: unknown filter field %q", f.Field)
		}
		// Reject a repeated (field, operator): a second bound under the SAME operator
		// would silently overwrite the first (last-write-wins) and could RELAX a
		// constraint, corrupting the "exact" local-match count. A two-sided range uses
		// two DIFFERENT operators (gte + lte) and is unaffected.
		if seen[key] {
			return "", nil, nil, fmt.Errorf("ncbivirus: filter field %q specified more than once with operator %q", f.Field, f.Operator)
		}
		seen[key] = true
		switch {
		case r.PathTaxon:
			val := strings.TrimSpace(f.Value)
			if val == "" || strings.Contains(val, ",") {
				return "", nil, nil, fmt.Errorf("ncbivirus: filter field %q must carry exactly one taxon value (the path accepts one taxon)", f.Field)
			}
			if taxon != "" {
				return "", nil, nil, fmt.Errorf("ncbivirus: filter field %q specified more than once", f.Field)
			}
			taxon = val
		case r.Local:
			local = append(local, localFilter{Field: r.Field, Op: r.Op, Value: f.Value})
		default:
			params[r.QueryParam] = coerceValue(r.Type, f.Value)
		}
	}
	return taxon, params, local, nil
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

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an NCBI
// dataset_report path/param. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field      string   `json:"field"`                 // normalized field the caller uses
	Op         string   `json:"op"`                    // normalized operator the caller uses
	PathTaxon  bool     `json:"path_taxon,omitempty"`  // true => maps to the /taxon/{v} path segment
	QueryParam string   `json:"query_param,omitempty"` // upstream filter.* query param (when server-side)
	Local      bool     `json:"local,omitempty"`       // true => evaluated locally by Retrieve, NOT sent upstream
	Type       string   `json:"type"`                  // JSON-Schema type for catalog
	Enum       []string `json:"enum,omitempty"`
}

// Local-filter field names: predicates the NCBI Datasets dataset_report cannot
// evaluate server-side, so Retrieve applies them to the complete reconciled
// candidate set. These are the filters VirBench's hard queries exercise.
const (
	fieldSeqLength      = "sequence_length"      // nucleotide length bound (gte/lte), from the report's length
	fieldCollectionDate = "collection_date"      // sample collection-date range (gte/lte), from isolate.collection_date
	fieldMaxAmbiguous   = "max_ambiguous_chars"  // ceiling on ambiguous (non-ACGTU) bases (lte), counted from the sequence
	fieldExcludeLab     = "exclude_lab_passaged" // drop lab-passaged isolates (eq true), by isolate-name heuristic
)

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The virus
// dataset_report has no sort knob, so no rule encodes one. organism_taxon_id is the
// taxon path segment; every other rule is a filter.* query param.
func defaultRules() []rule {
	return []rule{
		{
			Field:     "organism_taxon_id",
			Op:        "eq",
			PathTaxon: true,
			Type:      "integer",
		},
		{
			Field:      "refseq_only",
			Op:         "eq",
			QueryParam: "filter.refseq_only",
			Type:       "boolean",
			Enum:       []string{"true", "false"},
		},
		{
			Field:      "annotated_only",
			Op:         "eq",
			QueryParam: "filter.annotated_only",
			Type:       "boolean",
			Enum:       []string{"true", "false"},
		},
		{
			Field:      "host",
			Op:         "eq",
			QueryParam: "filter.host",
			Type:       "string",
		},
		{
			Field:      "pangolin_classification",
			Op:         "eq",
			QueryParam: "filter.pangolin_classification",
			Type:       "string",
		},
		{
			Field:      "released_since",
			Op:         "gte",
			QueryParam: "filter.released_since",
			Type:       "string",
		},
		{
			Field:      "complete_only",
			Op:         "eq",
			QueryParam: "filter.complete_only",
			Type:       "boolean",
			Enum:       []string{"true", "false"},
		},
		{
			Field:      "geo_location",
			Op:         "eq",
			QueryParam: "filter.geo_location",
			Type:       "string",
		},
		// --- LOCAL predicates (evaluated by Retrieve over the complete reconciled
		// candidate set; the Datasets dataset_report has no server-side equivalent). ---
		{
			Field: fieldSeqLength,
			Op:    "gte",
			Local: true,
			Type:  "integer",
		},
		{
			Field: fieldSeqLength,
			Op:    "lte",
			Local: true,
			Type:  "integer",
		},
		{
			Field: fieldCollectionDate,
			Op:    "gte",
			Local: true,
			Type:  "string",
		},
		{
			Field: fieldCollectionDate,
			Op:    "lte",
			Local: true,
			Type:  "string",
		},
		{
			Field: fieldMaxAmbiguous,
			Op:    "lte",
			Local: true,
			Type:  "integer",
		},
		{
			Field: fieldExcludeLab,
			Op:    "eq",
			Local: true,
			Type:  "boolean",
			Enum:  []string{"true", "false"},
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the NCBI Virus web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("ncbivirus: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list
// (used to publish the per-source JSON Schema). A field that appears under more than
// one operator (e.g. a two-sided range) is emitted ONCE with its operators merged,
// in first-seen order, so the published catalog lists each field exactly once with
// every operator it accepts. Order is taken from the ordered rule slice so it never
// leaks map order.
func rulesToFields(rules []rule) []contract.SemanticField {
	out := make([]contract.SemanticField, 0, len(rules))
	idx := make(map[string]int, len(rules))
	for _, r := range rules {
		if i, ok := idx[r.Field]; ok {
			f := &out[i]
			if !containsString(f.Operators, r.Op) {
				f.Operators = append(f.Operators, r.Op)
			}
			for _, e := range r.Enum {
				if !containsString(f.Enum, e) {
					f.Enum = append(f.Enum, e)
				}
			}
			continue
		}
		idx[r.Field] = len(out)
		out = append(out, contract.SemanticField{
			Name:      r.Field,
			Type:      r.Type,
			Operators: []string{r.Op},
			Enum:      append([]string(nil), r.Enum...),
		})
	}
	return out
}

// containsString reports whether ss contains s.
func containsString(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// --- local filtering (post-walk predicates the upstream cannot evaluate) ----

// finishLocal applies the local predicates to the fully-scanned candidate set and
// builds the final result. The whole candidate set was scanned (the walk ignored the
// limit), so the matched set is EXHAUSTIVE and the match count is EXACT. When the
// candidate scan reconciled against the authoritative total, the result is Filtered
// (an exact, reproducible match count); otherwise it is BestEffort, because
// exhaustiveness cannot be claimed over a scan that did not itself reconcile. The
// caller's limit caps only the RETURNED records — never the match count — so a
// `--limit 1` count query still reports the true total via AuthoritativeCount.
func (c *Connector) finishLocal(gov *contract.Governor, rs contract.RecordSet, candidates []contract.RawRecord, filters []localFilter, candidateReconciled bool, candidateTotal, candidateFetched, limit int64) (contract.RecordSet, contract.Completeness, error) {
	matched, err := c.applyLocalFilters(gov, candidates, filters)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	matchedCount := int64(len(matched))
	returned := matched
	if limit > 0 && matchedCount > limit {
		returned = matched[:limit]
	}
	rs.Records = returned
	desc := describeLocalFilters(filters)
	if candidateReconciled {
		reason := fmt.Sprintf("ncbivirus: scanned the complete reconciled candidate set of %d record(s); %d matched the local predicate(s) [%s]; returned %d (exhaustive and reproducible)", candidateTotal, matchedCount, desc, len(returned))
		return rs, contract.NewFiltered(matchedCount, int64(len(returned)), reason), nil
	}
	reason := fmt.Sprintf("ncbivirus: local predicate(s) [%s] applied to a candidate set that did NOT reconcile (scanned %d of an authoritative %d); %d of those scanned matched — not trustworthy as an exhaustive count", desc, candidateFetched, candidateTotal, matchedCount)
	return rs, contract.NewBestEffort(int64(len(returned)), reason), nil
}

// applyLocalFilters returns the subset of candidates passing EVERY local predicate.
// The cheap report-only predicates (length, collection-date, lab-passaged) are
// evaluated first; the sequence is fetched (for max_ambiguous_chars) ONLY for the
// records that survive them, so a narrow query fetches few sequences. The input order
// (already accession-sorted) is preserved.
func (c *Connector) applyLocalFilters(gov *contract.Governor, candidates []contract.RawRecord, filters []localFilter) ([]contract.RawRecord, error) {
	pred, err := parsePredicates(filters)
	if err != nil {
		return nil, err
	}
	out := make([]contract.RawRecord, 0, len(candidates))
	for _, rr := range candidates {
		var d reportDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return nil, fmt.Errorf("ncbivirus: local filter: decode report %q: %w", rr.SourceAccession, err)
		}
		if !lengthMatches(d.Length, pred.seqMin, pred.seqMax) {
			continue
		}
		if !dateMatches(d.Isolate.CollectionDate, pred.dateGteLo, pred.dateLteHi) {
			continue
		}
		if pred.excludeLab && isLabPassaged(d.Isolate.Name) {
			continue
		}
		if pred.maxAmbiguous != nil {
			seq, err := c.fetchSequence(gov, rr.SourceAccession)
			if err != nil {
				return nil, err
			}
			if countAmbiguous(seq) > *pred.maxAmbiguous {
				continue
			}
		}
		out = append(out, rr)
	}
	return out, nil
}

// localPredicates is the parsed, typed form of the local filters. nil pointers mean
// "no constraint of this kind".
type localPredicates struct {
	seqMin, seqMax *int64
	dateGteLo      *int // record's latest possible day (hi) must be >= this yyyymmdd
	dateLteHi      *int // record's earliest possible day (lo) must be <= this yyyymmdd
	maxAmbiguous   *int64
	excludeLab     bool
}

// parsePredicates parses the normalized local filters into typed bounds. Values were
// already validated at plan time, but it re-checks defensively and fails loudly on a
// shape it does not recognize (rather than silently ignoring a predicate).
func parsePredicates(filters []localFilter) (localPredicates, error) {
	var p localPredicates
	for _, f := range filters {
		switch {
		case f.Field == fieldSeqLength && f.Op == "gte":
			n, ok := parseNonNegInt(f.Value)
			if !ok {
				return p, fmt.Errorf("ncbivirus: %q gte value %q is not a non-negative integer", f.Field, f.Value)
			}
			v := n
			p.seqMin = &v
		case f.Field == fieldSeqLength && f.Op == "lte":
			n, ok := parseNonNegInt(f.Value)
			if !ok {
				return p, fmt.Errorf("ncbivirus: %q lte value %q is not a non-negative integer", f.Field, f.Value)
			}
			v := n
			p.seqMax = &v
		case f.Field == fieldCollectionDate && f.Op == "gte":
			lo, _, ok := normalizeDate(f.Value)
			if !ok {
				return p, fmt.Errorf("ncbivirus: %q gte value %q is not a parseable date", f.Field, f.Value)
			}
			v := lo
			p.dateGteLo = &v
		case f.Field == fieldCollectionDate && f.Op == "lte":
			_, hi, ok := normalizeDate(f.Value)
			if !ok {
				return p, fmt.Errorf("ncbivirus: %q lte value %q is not a parseable date", f.Field, f.Value)
			}
			v := hi
			p.dateLteHi = &v
		case f.Field == fieldMaxAmbiguous && f.Op == "lte":
			n, ok := parseNonNegInt(f.Value)
			if !ok {
				return p, fmt.Errorf("ncbivirus: %q lte value %q is not a non-negative integer", f.Field, f.Value)
			}
			v := n
			p.maxAmbiguous = &v
		case f.Field == fieldExcludeLab && f.Op == "eq":
			p.excludeLab = isTruthy(f.Value)
		default:
			return p, fmt.Errorf("ncbivirus: unsupported local predicate %q %q", f.Field, f.Op)
		}
	}
	return p, nil
}

// lengthMatches reports whether a record length satisfies the (optional) bounds. With
// no bound it is unconstrained; with a bound, a missing/unparseable length cannot
// satisfy it (the record is excluded).
func lengthMatches(n json.Number, min, max *int64) bool {
	if min == nil && max == nil {
		return true
	}
	if n == "" {
		return false
	}
	v, err := strconv.ParseInt(n.String(), 10, 64)
	if err != nil {
		return false
	}
	if min != nil && v < *min {
		return false
	}
	if max != nil && v > *max {
		return false
	}
	return true
}

// dateMatches reports whether a collection_date overlaps the requested range. A
// partial date is treated as the interval of days it could denote (e.g. "2014" =>
// [2014-01-01, 2014-12-31]); the record matches `gte X` if its latest possible day is
// on/after X, and `lte Y` if its earliest possible day is on/before Y. With no date
// bound it is unconstrained; with a bound, an undated/unparseable record is excluded.
func dateMatches(date string, gteLo, lteHi *int) bool {
	if gteLo == nil && lteHi == nil {
		return true
	}
	lo, hi, ok := normalizeDate(date)
	if !ok {
		return false
	}
	if gteLo != nil && hi < *gteLo {
		return false
	}
	if lteHi != nil && lo > *lteHi {
		return false
	}
	return true
}

// normalizeDate parses YYYY, YYYY-MM, or YYYY-MM-DD (ignoring any trailing time
// component) into the inclusive [lo, hi] interval of yyyymmdd integers it could
// denote. ok is false for an empty or unparseable value. A missing month widens to
// the whole year; a missing day widens to the whole month (using that month's real
// length, leap-year aware); an explicit day is validated against the real number of
// days in its month, so impossible dates like 2014-02-31 are rejected.
func normalizeDate(s string) (lo, hi int, ok bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, 0, false
	}
	if i := strings.IndexAny(s, "Tt "); i >= 0 {
		s = s[:i]
	}
	parts := strings.Split(s, "-")
	if len(parts) == 0 || len(parts) > 3 {
		return 0, 0, false
	}
	y, err := strconv.Atoi(parts[0])
	if err != nil || y < 1000 || y > 9999 {
		return 0, 0, false
	}
	loM, hiM, loD := 1, 12, 1
	hiD := daysInMonth(y, 12)
	if len(parts) >= 2 {
		m, err := strconv.Atoi(parts[1])
		if err != nil || m < 1 || m > 12 {
			return 0, 0, false
		}
		loM, hiM = m, m
		hiD = daysInMonth(y, m)
	}
	if len(parts) == 3 {
		d, err := strconv.Atoi(parts[2])
		if err != nil || d < 1 || d > daysInMonth(y, hiM) {
			return 0, 0, false
		}
		loD, hiD = d, d
	}
	return y*10000 + loM*100 + loD, y*10000 + hiM*100 + hiD, true
}

// daysInMonth returns the number of days in month m (1-12) of year y, accounting
// for leap years. m is assumed already range-checked to 1-12.
func daysInMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	default: // February
		if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
			return 29
		}
		return 28
	}
}

// countAmbiguous counts ambiguous nucleotide characters — anything other than an
// unambiguous A/C/G/T/U base (case-insensitive), i.e. N and the IUPAC degenerate
// codes. The input is expected pre-stripped of whitespace (see fastaResidues).
func countAmbiguous(seq string) int64 {
	var n int64
	for _, r := range seq {
		switch r {
		case 'A', 'C', 'G', 'T', 'U', 'a', 'c', 'g', 't', 'u':
		default:
			n++
		}
	}
	return n
}

// labPassageMarkers are case-insensitive substrings of an isolate name that signal a
// lab-passaged / cell-cultured sample. The dataset_report does not expose the GenBank
// passage qualifier, so exclude_lab_passaged is a documented metadata heuristic over
// the isolate name — deterministic and reproducible, but conservative (it will not
// catch a passaged sample whose name omits these markers).
var labPassageMarkers = []string{
	"passage", "passaged", "vero", "cell culture", "cell-culture",
	"tissue culture", "tissue-culture", "cultured",
}

// isLabPassaged reports whether an isolate name matches a lab-passage marker.
func isLabPassaged(isolateName string) bool {
	n := strings.ToLower(isolateName)
	for _, m := range labPassageMarkers {
		if strings.Contains(n, m) {
			return true
		}
	}
	return false
}

// parseNonNegInt parses a base-10 non-negative int64; ok is false otherwise.
func parseNonNegInt(s string) (int64, bool) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// isTruthy maps a normalized boolean filter value to a bool (default false).
func isTruthy(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1", "yes":
		return true
	}
	return false
}

// describeLocalFilters renders the predicates for the completeness Reason.
func describeLocalFilters(filters []localFilter) string {
	parts := make([]string, 0, len(filters))
	for _, f := range filters {
		parts = append(parts, fmt.Sprintf("%s %s %s", f.Field, f.Op, f.Value))
	}
	return strings.Join(parts, ", ")
}

// fetchSequence retrieves one accession's nucleotide sequence from the efetch
// (E-utilities) endpoint as FASTA, returning the concatenated, upper-cased,
// whitespace-free residue string. It is used ONLY to evaluate max_ambiguous_chars;
// the sequence NEVER enters a RawRecord, the logical hash, or a snapshot. Sequences
// are immutable per accession.version, so the result is a pure function of the
// accession (the determinism the local filter relies on). It runs under a Governor
// permit and honors 429 backoff like every other fetch.
func (c *Connector) fetchSequence(gov *contract.Governor, id string) (string, error) {
	if c.efetch == "" {
		return "", fmt.Errorf("ncbivirus: fetch sequence %q: efetch endpoint not configured", id)
	}
	v := url.Values{}
	v.Set("db", "nuccore")
	v.Set("id", id)
	v.Set("rettype", "fasta")
	v.Set("retmode", "text")
	// Retrieve (and thus the max_ambiguous N-count fetch) is ctx-free in the frozen
	// Connector interface, so this path uses a background context; the export path
	// (ExportFASTA) threads the request's real context for cancellation.
	payload, err := c.efetchFASTA(context.Background(), gov, v, fmt.Sprintf("fetch sequence %q", id))
	if err != nil {
		return "", err
	}
	seq, ferr := fastaResidues(payload)
	if ferr != nil {
		return "", fmt.Errorf("ncbivirus: fetch sequence %q: parse FASTA: %w", id, ferr)
	}
	if seq == "" {
		return "", fmt.Errorf("ncbivirus: fetch sequence %q: empty FASTA body", id)
	}
	return seq, nil
}

// efetchFASTA performs one efetch (E-utilities) GET for the given query values and
// returns the raw FASTA payload on success. It acquires a Governor permit per
// attempt, honors 429 backoff, and fails on 5xx / unexpected status — the same
// policy every other fetch uses. label appears only in error messages (e.g.
// `fetch sequence "X"` or `fasta export batch 0-199`).
func (c *Connector) efetchFASTA(ctx context.Context, gov *contract.Governor, v url.Values, label string) ([]byte, error) {
	reqURL := c.efetch + "/entrez/eutils/efetch.fcgi?" + v.Encode()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("ncbivirus: %s: %w", label, err)
		}
		rep, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, fmt.Errorf("ncbivirus: %s: governor acquire: %w", label, err)
		}
		req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if rerr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, fmt.Errorf("ncbivirus: %s: build request: %w", label, rerr)
		}
		resp, derr := c.doer.Do(req)
		if derr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, fmt.Errorf("ncbivirus: %s: transport: %w", label, derr)
		}
		payload, status, _, retryAfter, berr := readBody(resp)
		if berr != nil {
			rep(contract.OutcomeFailed, 0)
			return nil, fmt.Errorf("ncbivirus: %s: read body: %w", label, berr)
		}
		switch {
		case status == http.StatusOK:
			rep(contract.OutcomeSuccess, 0)
			return payload, nil
		case status == http.StatusTooManyRequests:
			rep(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, fmt.Errorf("ncbivirus: %s: throttled (429) after %d retries", label, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			rep(contract.OutcomeFailed, 0)
			return nil, fmt.Errorf("ncbivirus: %s: upstream %d", label, status)
		default:
			rep(contract.OutcomeFailed, 0)
			return nil, fmt.Errorf("ncbivirus: %s: unexpected status %d", label, status)
		}
	}
}

// efetchBatch is the number of accessions requested per efetch call during a FASTA
// export. NCBI's E-utilities accept a comma-separated id list; 200 keeps each
// request URL well within limits while minimizing round-trips.
const efetchBatch = 200

// fastaLineWidth is the residue wrap width of the canonical export.
const fastaLineWidth = 70

// ExportFASTA implements contract.SequenceExporter: it materializes the nucleotide
// FASTA for a verified, normalized record set by fetching sequences from the
// efetch endpoint in batches and emitting them in the records' canonical order.
//
// The output is CANONICAL and deterministic: one record per requested accession as
// `>ACCESSION` (the verified accession, not upstream free-text) followed by the
// upper-cased residues wrapped at a fixed width. The bytes are therefore a pure
// function of (verified accession set, immutable per-accession.version residues),
// not of NCBI's mutable header/wrapping. They are DERIVED — never a RawRecord, the
// logical hash, or a snapshot.
//
// It is strict complete-or-fail: every requested accession must come back exactly
// once, every returned accession must have been requested, and no residues may be
// empty — otherwise it errors rather than emitting a short or scrambled set. efetch
// is NOT assumed to preserve input order or de-duplicate.
func (c *Connector) ExportFASTA(ctx context.Context, records []contract.NormalizedRecord, gov *contract.Governor) ([]byte, error) {
	// Requested order + a version-insensitive lookup so a returned accession.version
	// matches its requested record even if one side omits the version suffix.
	ids := make([]string, 0, len(records))       // full accessions, requested order
	keyForIdx := make([]string, 0, len(records)) // stripped key per requested record
	wantKey := make(map[string]bool, len(records))
	for _, rec := range records {
		if rec.SourceAccession == "" {
			return nil, fmt.Errorf("ncbivirus: fasta export: record %q has no source accession", rec.LogicalID)
		}
		key := accessionKey(rec.SourceAccession)
		if wantKey[key] {
			return nil, fmt.Errorf("ncbivirus: fasta export: duplicate accession %q in record set", rec.SourceAccession)
		}
		wantKey[key] = true
		ids = append(ids, rec.SourceAccession)
		keyForIdx = append(keyForIdx, key)
	}
	// A valid empty verified set needs no upstream access.
	if len(ids) == 0 {
		return []byte{}, nil
	}
	if c.efetch == "" {
		return nil, fmt.Errorf("ncbivirus: fasta export: efetch endpoint not configured")
	}

	// Fetch in batches; index residues by stripped accession key.
	seqs := make(map[string]string, len(ids))
	for start := 0; start < len(ids); start += efetchBatch {
		end := start + efetchBatch
		if end > len(ids) {
			end = len(ids)
		}
		v := url.Values{}
		v.Set("db", "nuccore")
		v.Set("id", strings.Join(ids[start:end], ","))
		v.Set("rettype", "fasta")
		v.Set("retmode", "text")
		payload, err := c.efetchFASTA(ctx, gov, v, fmt.Sprintf("fasta export batch %d-%d", start, end-1))
		if err != nil {
			return nil, err
		}
		recs, perr := parseFASTARecords(payload)
		if perr != nil {
			return nil, fmt.Errorf("ncbivirus: fasta export: parse batch %d-%d: %w", start, end-1, perr)
		}
		for _, fr := range recs {
			key := accessionKey(fr.accession)
			if !wantKey[key] {
				return nil, fmt.Errorf("ncbivirus: fasta export: efetch returned unrequested accession %q", fr.accession)
			}
			if _, dup := seqs[key]; dup {
				return nil, fmt.Errorf("ncbivirus: fasta export: efetch returned accession %q twice", fr.accession)
			}
			if fr.residues == "" {
				return nil, fmt.Errorf("ncbivirus: fasta export: empty sequence for %q", fr.accession)
			}
			seqs[key] = fr.residues
		}
	}

	// Complete-or-fail: every requested accession must have a sequence.
	if len(seqs) != len(ids) {
		for i, key := range keyForIdx {
			if _, ok := seqs[key]; !ok {
				return nil, fmt.Errorf("ncbivirus: fasta export incomplete: requested %d sequences, got %d (missing %q)", len(ids), len(seqs), ids[i])
			}
		}
		return nil, fmt.Errorf("ncbivirus: fasta export incomplete: requested %d sequences, got %d", len(ids), len(seqs))
	}

	// Emit canonical FASTA in requested order.
	var out bytes.Buffer
	for i, key := range keyForIdx {
		out.WriteString(">")
		out.WriteString(ids[i])
		out.WriteByte('\n')
		writeWrapped(&out, seqs[key], fastaLineWidth)
	}
	return out.Bytes(), nil
}

// accessionKey strips the version suffix (".N") from an accession so the requested
// accession and efetch's returned accession.version compare equal regardless of
// which side carries the version.
func accessionKey(acc string) string {
	if i := strings.IndexByte(acc, '.'); i >= 0 {
		return acc[:i]
	}
	return acc
}

// fastaRecord is one parsed FASTA record: its accession (the first whitespace-
// delimited token of the header) and concatenated, upper-cased residues.
type fastaRecord struct {
	accession string
	residues  string
}

// parseFASTARecords splits a (possibly multi-record) FASTA payload into records,
// returning the scanner error on a truncated read so a partial sequence is treated
// as a failure rather than silently admitted.
func parseFASTARecords(payload []byte) ([]fastaRecord, error) {
	var (
		recs []fastaRecord
		cur  *fastaRecord
		seq  strings.Builder
	)
	flush := func() {
		if cur != nil {
			cur.residues = seq.String()
			recs = append(recs, *cur)
		}
		seq.Reset()
	}
	sc := bufio.NewScanner(bytes.NewReader(payload))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, ">") {
			flush()
			header := strings.TrimSpace(line[1:])
			acc := header
			if i := strings.IndexAny(header, " \t"); i >= 0 {
				acc = header[:i]
			}
			cur = &fastaRecord{accession: acc}
			continue
		}
		if cur == nil {
			return nil, fmt.Errorf("residues before any FASTA header")
		}
		seq.WriteString(strings.ToUpper(line))
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	flush()
	return recs, nil
}

// writeWrapped writes seq to out in fixed-width residue lines (the canonical FASTA
// body), each terminated by a newline.
func writeWrapped(out *bytes.Buffer, seq string, width int) {
	for i := 0; i < len(seq); i += width {
		end := i + width
		if end > len(seq) {
			end = len(seq)
		}
		out.WriteString(seq[i:end])
		out.WriteByte('\n')
	}
}

// fastaResidues concatenates all non-header lines of a FASTA payload into one
// upper-cased residue string with surrounding whitespace removed. It returns the
// scanner error if the read was truncated (e.g. a line exceeding the buffer): a
// partial sequence would undercount ambiguous bases and could wrongly admit a
// record, so the caller must treat it as a fetch failure rather than a short read.
func fastaResidues(payload []byte) (string, error) {
	var b strings.Builder
	sc := bufio.NewScanner(bytes.NewReader(payload))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, ">") {
			continue
		}
		b.WriteString(strings.ToUpper(line))
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return b.String(), nil
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)

// Ensure *Connector also satisfies the optional sequence-export capability, so
// `export --output-format fasta` materializes sequences through the engine.
var _ contract.SequenceExporter = (*Connector)(nil)
