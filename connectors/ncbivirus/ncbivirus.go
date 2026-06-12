// Package ncbivirus is the NCBI Virus connector — an L2 connector over the NCBI
// Datasets v2 REST API (https://api.ncbi.nlm.nih.gov/datasets/v2/virus). It clones
// the UniProt cursor-header archetype (the authoritative total, the pagination
// continuation token, and the source version ALL live in RESPONSE HEADERS) and
// adds the one twist UniProt never exercised: the virus dataset_report endpoint
// exposes NO sort parameter, so the server's walk order (release-date desc) is NOT
// a stable contract and the server additionally REORDERS multi-accession responses.
// Determinism is therefore IMPOSED by us, never requested from the API.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE (identical to UniProt/PDB): everything
// that moves the logical-record hash or the snapshot version lives in the content-
// addressed RecordSet — the verbatim per-accession ndjson report line (RawRecord.Raw),
// the deterministic per-record SourceAccession, and the set-level SourceVersion —
// and NEVER in a transient page token, the x-ncbi-total-count / x-ncbi-next-page-token
// / x-datasets-version headers, wall-clock time, or Go map iteration order. The
// logical-record hash is over the normalized records (Raw + SourceAccession); the
// x-datasets-version is recorded as the set-level SourceVersion, which is part of the
// content-addressed snapshot payload (hence ATTESTED by Verify) but not part of the
// per-record logical hash.
//
// Three axes mirror the UniProt cursor-header discipline:
//
//   - Authoritative total lives in the x-ncbi-total-count RESPONSE HEADER. It is the
//     value reconciled for complete-or-fail; captured on the first and every later
//     page so a mid-walk mutation downgrades to BestEffort. It is reconciled ONLY
//     against this header from the dataset_report query — NEVER against /genome's
//     record_count, which is a different counter.
//   - Pagination is an OPAQUE continuation token carried in the
//     x-ncbi-next-page-token RESPONSE HEADER, absent/empty on the last page, passed
//     back as &page_token=. The token is transient: NEVER stored in a RawRecord and
//     NEVER enters the hash.
//   - SourceVersion is the x-datasets-version RESPONSE HEADER (e.g. "18.30.1"). It is
//     stamped on RecordSet.SourceVersion and, because the resolver bakes that into
//     the content-addressed snapshot payload, it is re-derived (and so ATTESTED) by
//     Verify. A version that changes across the walk downgrades the result to
//     BestEffort.
//
// Determinism is engineered, not incidental:
//
//   - There is NO server sort to force (the virus dataset_report rejects
//     sort.field/sort.direction). Instead Retrieve drives the per-accession fetch
//     from a sort.Strings(accessions) list, and re-sorts even on get/resolve because
//     the server reorders multi-accession responses. The server's release-date-desc
//     list order is discarded before anything is hashed.
//   - Retrieve walks the dataset_report list ONLY to learn the x-ncbi-total-count
//     total and the (then-sorted) accession list, then fetches one per-accession
//     ndjson report line per accession as the RawRecord.Raw. The list page (with its
//     transient token) is NEVER the RawRecord — only per-accession report lines are.
//   - Normalize decodes Raw with json.Decoder.UseNumber into a typed struct over
//     STABLE report paths only (so server byte-churn outside those paths cannot move
//     the hash), sorts every emitted slice by a Raw-derived key, and reads no clock
//     and no map order.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is still exercised on every upstream call.
package ncbivirus

import (
	"bufio"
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

// sourceID is the connector id; it MUST match the Spec.ID, the resolver.Source
// key, and the SourceID stamped on every RecordSet/Plan.
const sourceID = "ncbi-virus"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "sequences/1.0.0"

// maxPageSize is the NCBI Datasets v2 virus dataset_report page_size cap.
const maxPageSize int64 = 1000

// Throttle backoff bounds: a misbehaving upstream cannot hang Retrieve
// indefinitely, and the retry budget bounds total attempts.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// headerTotal, headerNextToken, and headerVersion are the response-header names the
// connector reads. The total, the continuation token, and the source version ALL
// live in headers — the cursor-header axis. None of these values ever enters a
// RawRecord or the hash.
const (
	headerTotal     = "X-Ncbi-Total-Count"
	headerNextToken = "X-Ncbi-Next-Page-Token"
	headerVersion   = "X-Datasets-Version"
)

// ndjsonAccept is the Accept value that strips the reports[] envelope and yields one
// bare report JSON object per line (the byte-stable Raw source).
const ndjsonAccept = "application/x-ndjson"

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests pass
// a header-aware fake that serves recorded fixtures keyed by method+URL and can
// synthesize 204/404/429/500 responses AND set x-ncbi-total-count /
// x-ncbi-next-page-token / x-datasets-version response headers. Rate limiting
// deliberately stays in the Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for NCBI Virus. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for the
// lifetime of the connector.
type Connector struct {
	rest      string // REST base, e.g. https://api.ncbi.nlm.nih.gov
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
	// PageSize / Reconcile snapshot the policy at plan time.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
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
		u, err := c.buildListURL(q.Filters)
		if err != nil {
			// Caller-fixable: a missing required organism_taxon_id, or a blank/multi
			// taxon value. 422, not 500 — so an agent fixes the query, not retries it.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbivirus: plan: %w", err))
		}
		st.ListURL = u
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
				if version != startVersion {
					versionDrift = true
				}
			}
			endCount = total
			listVersion = version
			authority = total
			for _, id := range pageIDs {
				if seen[id] {
					sawDuplicate = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
			}
			// Terminate as soon as the distinct set covers the authoritative total (the
			// PDB-style bound), or a page returns no rows and no next token.
			if authority > 0 && int64(len(ids)) >= authority {
				break
			}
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
	sort.Strings(ids)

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
	if st.Reconcile && totalKnown && !walkTruncated && !sawDuplicate && !totalMutated && !versionDrift && fetched == authority {
		// Reconciled: the authoritative total was KNOWN and stable across the whole
		// (bounded, re-list-free) walk, the version was coherent, and every record was
		// fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("ncbivirus: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("ncbivirus: upstream reported no authoritative x-ncbi-total-count; fetched %d — total unknown, cannot claim Complete", fetched)
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("ncbivirus: page token re-listed an accession (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("ncbivirus: x-ncbi-total-count mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case versionDrift:
		reason = fmt.Sprintf("ncbivirus: x-datasets-version drifted mid-walk; fetched %d — version not coherent", fetched)
	default:
		reason = fmt.Sprintf("ncbivirus: fetched %d of %d (some accessions missing/404) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// listPage performs one dataset_report list GET under a Governor permit and returns
// the page's accessions (in upstream-returned, SERVER-defined order — re-sorted by
// the caller), the x-ncbi-total-count total, the x-datasets-version, and the
// x-ncbi-next-page-token continuation token ("" on the last page). pageToken is ""
// for the first page, otherwise appended as &page_token=. A 204 (no content) is zero
// hits, not an error. A 429 is parsed for Retry-After, reported as OutcomeThrottled,
// and retried with capped backoff. A 5xx or transport error is reported as
// OutcomeFailed and returned as an error.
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
// downgrade. A 429 is reported throttled and retried; a 5xx/transport error is
// reported failed and returned. The server reorders multi-accession responses, so
// this connector fetches ONE accession per call and keys the Raw by that accession —
// response order can never leak into the hash.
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

// backoff sleeps before a throttle retry. It honors a parsed Retry-After when
// present, otherwise uses capped exponential backoff. It is deliberately the only
// time-dependent call in the connector and never influences the hash.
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
			// length is a nucleotide count (records.go section 7.4) so a bare number is
			// never ambiguous.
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

// buildListURL constructs the first-page dataset_report list URL from the normalized
// filters. organism_taxon_id selects the /taxon/{id} path; every other filter renders
// a filter.* query param via the same ordered rule table FilterSemantics publishes.
// An empty filter set with no taxon is rejected — a taxon (path or filter) is required
// to scope the list. page_size is always pinned. There is NO sort to inject: the virus
// dataset_report exposes none, so reproducibility is imposed downstream.
func (c *Connector) buildListURL(filters []contract.Filter) (string, error) {
	taxon, params, err := filtersToListParams(filters)
	if err != nil {
		return "", err
	}
	if taxon == "" {
		return "", fmt.Errorf("ncbivirus: a search requires an organism_taxon_id filter (the taxon path segment)")
	}
	v := url.Values{}
	for k, val := range params {
		v.Set(k, val)
	}
	v.Set("page_size", strconv.FormatInt(c.pageSize, 10))
	return c.rest + "/datasets/v2/virus/taxon/" + url.PathEscape(taxon) + "/dataset_report?" + v.Encode(), nil
}

// filtersToListParams translates normalized filters into the taxon path segment plus
// a map of filter.* query params, using the same ordered rule table FilterSemantics
// publishes. An unknown field or disallowed operator is a hard error so a caller's
// filter is never silently dropped. The taxon rule maps to the path segment, not a
// query param. Multi-value `in` (taxon) is rejected — the path accepts one taxon.
func filtersToListParams(filters []contract.Filter) (taxon string, params map[string]string, err error) {
	params = make(map[string]string)
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", nil, fmt.Errorf("ncbivirus: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", nil, fmt.Errorf("ncbivirus: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if r.PathTaxon {
			val := strings.TrimSpace(f.Value)
			if val == "" || strings.Contains(val, ",") {
				return "", nil, fmt.Errorf("ncbivirus: filter field %q must carry exactly one taxon value (the path accepts one taxon)", f.Field)
			}
			if taxon != "" {
				return "", nil, fmt.Errorf("ncbivirus: filter field %q specified more than once", f.Field)
			}
			taxon = val
			continue
		}
		params[r.QueryParam] = coerceValue(r.Type, f.Value)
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

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an NCBI
// dataset_report path/param. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field      string   `json:"field"`                 // normalized field the caller uses
	Op         string   `json:"op"`                    // normalized operator the caller uses
	PathTaxon  bool     `json:"path_taxon,omitempty"`  // true => maps to the /taxon/{v} path segment
	QueryParam string   `json:"query_param,omitempty"` // upstream filter.* query param (when not PathTaxon)
	Type       string   `json:"type"`                  // JSON-Schema type for catalog
	Enum       []string `json:"enum,omitempty"`
}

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
// (used to publish the per-source JSON Schema). It is derived from the same ordered
// slice so it never leaks map order.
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
