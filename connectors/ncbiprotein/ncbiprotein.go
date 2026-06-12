// Package ncbiprotein is the NCBI protein (E-utilities, db=protein) connector —
// the FIRST `eutils-xml-twostep` archetype connector for Pinakes and the shared
// base the clinvar connector clones. It implements the frozen contract.Connector
// interface over the NCBI E-utilities CGIs on https://eutils.ncbi.nlm.nih.gov and
// is integrated by the wiring layer exactly like the PDB/UniProt connectors, with
// the same injected httpDoer seam so Retrieve is hermetically testable with zero
// network in CI.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE (identical to PDB/UniProt): the
// logical-record hash depends ONLY on the content-addressed RecordSet — the
// verbatim per-uid efetch GBSeq XML (proven byte-stable across repeated pulls) and
// the deterministic per-record SourceAccession (the GI uid, which feeds LogicalID
// and is attested). It NEVER depends on the esearch count/idlist body, NEVER on
// WebEnv/query_key (per-request transient tokens), NEVER on the
// date/ncbi-sid/ncbi-phid/x-ratelimit-* response headers, NEVER on wall-clock,
// NEVER on Go map iteration order, and NEVER on GBSeq XML attribute/element order
// outside the typed paths Normalize projects. The set-level SourceVersion (the
// einfo dbbuild) is baked into the content-addressed snapshot payload by the
// resolver, so Verify re-derives it from the stored bytes — it is ATTESTED, not
// merely recorded, but it is set-level provenance, not part of the per-record hash.
//
// Three NCBI-specific twists distinguish this connector from PDB:
//
//   - TWO CGI endpoints. The authoritative total + the (sorted) uid list come from
//     esearch.fcgi (JSON); the byte-stable per-record body comes from a SEPARATE
//     efetch.fcgi call (XML). The esearch body (with its volatile WebEnv/query_key
//     and request-echo translationstack/querytranslation) is NEVER the RawRecord —
//     only efetch bodies are.
//   - SourceVersion is a THIRD endpoint. einfo.fcgi (einforesult.dbinfo[].dbbuild)
//     is read at walk START and re-read at walk END; a dbbuild that changes
//     mid-walk (the db was rebuilt under us) downgrades the result to BestEffort.
//   - A missing/invalid id is HTTP 200 with an EMPTY <GBSet> (no <GBSeq>, body text
//     "Error: Failed to understand id"), NOT a clean 404. Missing-record detection
//     is by ABSENCE OF A <GBSeq> ELEMENT, never by HTTP status — the big deviation
//     from PDB's clean-404 skip. A skipped uid means fetched < authoritative ->
//     BestEffort (never a false Complete).
//
// Determinism is engineered, not incidental:
//
//   - Plan FORCES sort=accession and retmode=json on the esearch query. NCBI's
//     default esearch order is non-deterministic relevance/recency churn (two
//     identical no-sort requests returned two completely different idlists);
//     forcing sort=accession is the walk-order determinism keystone, exactly like
//     PDB's rcsb_id asc.
//   - Retrieve walks esearch ONLY to learn the authoritative count and the sorted
//     GI list, deduplicates the list defensively, then fetches one efetch GBSeq XML
//     body per GI as the RawRecord.Raw.
//   - Normalize decodes each Raw with a TYPED encoding/xml struct over STABLE GBSeq
//     paths only (so XML attribute/element churn outside those paths cannot move
//     the hash), sorts every emitted set-valued slice by a Raw-derived key, keeps
//     inherently-ordered lists (the taxonomy lineage) verbatim, reads no clock and
//     no map order, and is 1:1 record-count-preserving.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is still exercised on every upstream call (einfo, every esearch page, every
// efetch). A 429 carries Retry-After:2 -> Governor backoff, never the breaker.
package ncbiprotein

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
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
const sourceID = "ncbi-protein"

// db is the NCBI Entrez database this connector targets. The eutils machinery is
// db-parameterized; this first cut targets db=protein (GBSeq XML records).
const db = "protein"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "sequences/1.0.0"

// maxPageSize is the esearch idlist page size cap the connector clamps to. NCBI
// accepts very large retmax values, but a practical batch keeps each page bounded.
const maxPageSize int64 = 10000

// Throttle backoff bounds: a misbehaving upstream cannot hang Retrieve
// indefinitely, and the retry budget bounds total attempts. A 429 from NCBI
// carries Retry-After:2, which backoff honors when present.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can
// synthesize a 429 (with Retry-After) for the throttle path. Rate limiting
// deliberately stays in the Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for NCBI protein. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // E-utilities base, e.g. https://eutils.ncbi.nlm.nih.gov
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the eutils cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("ncbiprotein: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("ncbiprotein: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. NOTE:
// it deliberately carries NO WebEnv/query_key — those are per-request transient
// tokens minted at retrieval time and must never be persisted or hashed.
type planSteps struct {
	// Term is the fully-translated Entrez search term (with the ordered rule table
	// applied + AND-joined). Empty for a get/resolve. The forced sort=accession and
	// retmode=json are NOT stored here — they are invariant and re-applied per page
	// by buildEsearchURL, so a stored plan cannot drift its determinism keystone.
	Term string `json:"term,omitempty"`
	// IDs is the explicit GI/accession list for a get/resolve. Empty for a search.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so Retrieve honors the
	// plan, not the connector's current config.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the id list is authoritative (total = len(IDs)); no esearch is
// needed. For search it translates the query's normalized filters into an Entrez
// term string (via the same ordered rule table FilterSemantics publishes),
// AND-joined. The forced sort=accession + retmode=json are applied per page in
// Retrieve, not stored — forcing the sort is what makes the idlist/walk order
// reproducible (NCBI's default relevance order is non-deterministic).
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		term, err := filtersToTerm(q.Filters)
		if err != nil {
			// Caller-fixable filter problem (e.g. an `in` filter with only blank values). 422.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("ncbiprotein: plan: %w", err))
		}
		st.Term = term
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("ncbiprotein: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and walks esearch to completion
// with count reconciliation, honoring the complete-or-fail invariant: it returns
// CompleteState only when the fetched count reconciles against esearch's
// authoritative count AND that count did not mutate mid-walk AND the einfo dbbuild
// was stable from walk start to walk end AND the esearch idlist walk was bounded
// and re-list-free. Otherwise BestEffort with a reason. NewComplete PANICS on
// count!=authoritative, so the guard below is load-bearing.
//
// The esearch walk is BOUNDED so a misbehaving upstream cannot hang Retrieve: the
// idlist is bounded by the authoritative count, but the retstart loop additionally
// guards against a non-advancing/empty page and against an absent/garbled count.
// GIs are DEDUPLICATED as collected (first-seen order, preserving the forced-sort
// order): a re-listed GI must not count toward reconciliation (a false Complete)
// nor be fetched twice (canon rejects a duplicate record), and a search-path
// re-list is itself an unstable-enumeration signal that downgrades to BestEffort.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ncbiprotein: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	// SourceVersion authority #1: read the einfo dbbuild at walk START. It is
	// re-read at walk END below; a change between the two reads means the db was
	// rebuilt under us, which downgrades to BestEffort.
	startBuild, err := c.einfoDBBuild(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool // the authoritative esearch count was actually reported (vs absent/garbled)
		totalMutated                    bool
		sawDuplicate                    bool
		walkTruncated                   bool
		truncReason                     string
	)

	if !searchPath {
		// get/resolve path: the (deduped) id list IS the authoritative set, so its
		// count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete over the distinct
		// set; only a SEARCH-path re-list (an unstable upstream enumeration) is a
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
		// search path: page esearch (retstart/retmax over the sorted idlist) to learn
		// the authoritative count + the (sorted) GI list. The WebEnv/query_key tokens
		// some esearch responses carry are NEVER read here.
		seen := make(map[string]bool)
		// pageSize is snapshotted at plan time so Retrieve honors the plan even if the
		// connector config later changes; clamp it defensively before it drives the
		// page budget.
		pageSize := st.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		// hardPageCap is an absolute backstop for the degenerate case where the
		// authoritative count is absent/zero (no count-derived budget exists) yet the
		// upstream keeps returning non-empty pages.
		const hardPageCap = 1 << 20
		pageBudget := hardPageCap
		for page, retstart := 0, int64(0); ; page++ {
			if page >= pageBudget {
				walkTruncated = true
				truncReason = fmt.Sprintf("ncbiprotein: esearch walk exceeded its %d-page budget (authoritative count=%d, page size=%d) — runaway pagination", pageBudget, authority, pageSize)
				break
			}
			pageIDs, count, known, err := c.esearchPage(gov, st.Term, retstart, pageSize)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if page == 0 {
				startCount = count
				totalKnown = known
				if known && count > 0 {
					// A count-derived page budget (+2 margin), used only when below the
					// hard cap. Guarding on the QUOTIENT before adding the margin means the
					// addition cannot overflow even for an extreme int64 count.
					if q := count / pageSize; q < int64(hardPageCap) {
						pageBudget = int(q) + 2
					}
				}
			} else if !known || count != startCount {
				// Compare EVERY page against page 0, so an A->B->A mid-walk mutation
				// (back to the original on the final page) is still caught.
				totalMutated = true
			}
			endCount = count
			authority = count
			added := 0
			for _, id := range pageIDs {
				if seen[id] {
					sawDuplicate = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
				added++
			}
			// Terminate as soon as the distinct set covers the authoritative count (the
			// PDB-style bound).
			if totalKnown && authority > 0 && int64(len(ids)) >= authority {
				break
			}
			// LIVENESS GUARD: a page that returned NO NEW distinct ids (an empty page,
			// or an all-duplicate page, or a page beyond the real result set) cannot
			// advance the walk toward the authoritative count — stop rather than page
			// forever. The unmet count downgrades to BestEffort below (never a false
			// Complete). This is the bounded-walk backstop for an upstream whose count
			// overstates its idlist (count mutation / re-list / truncated enumeration).
			if added == 0 {
				break
			}
			// A short page (fewer rows than requested) is the LAST page of the idlist —
			// esearch returned everything it had. Terminate; if distinct < authority the
			// count overstated the idlist and the result downgrades to BestEffort.
			if int64(len(pageIDs)) < pageSize {
				break
			}
			retstart += int64(len(pageIDs))
		}
	}

	// Fetch one verbatim efetch GBSeq XML body per DISTINCT GI, in the sorted order
	// esearch returned (or the caller's get/resolve order). A 200 body with no
	// <GBSeq> element is a MISSING record (the empty-<GBSet> "Failed to understand
	// id" case) — skip it; fetched < authoritative downgrades to BestEffort below.
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, present, err := c.efetchRecord(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !present {
			// Missing upstream (empty <GBSet>, no <GBSeq>). Skip it; the count will not
			// reconcile, downgrading to BestEffort (never a false Complete).
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: body})
	}

	// SourceVersion authority #2: re-read the einfo dbbuild at walk END. A dbbuild
	// that changed across the walk means the db was rebuilt under us -> the snapshot
	// would straddle two source versions -> BestEffort. The START dbbuild is the
	// stamped SourceVersion (the version the records were enumerated against).
	endBuild, err := c.einfoDBBuild(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	buildDrift := startBuild != endBuild
	// An empty dbbuild means the source-version authority is UNKNOWN (einfo reported
	// none). Like an unknown esearch count, an unknown version cannot back a
	// reproducible Complete — it downgrades to BestEffort rather than stamping an
	// empty SourceVersion on a "Complete" result.
	buildKnown := startBuild != ""

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       startBuild,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if st.Reconcile && totalKnown && buildKnown && !walkTruncated && !sawDuplicate && !totalMutated && !buildDrift && fetched == authority {
		// Reconciled: the authoritative count was KNOWN and stable across the whole
		// (bounded, re-list-free) walk, the dbbuild was coherent start-to-end, and
		// every enumerated record was fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("ncbiprotein: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("ncbiprotein: esearch reported no authoritative count; fetched %d — total unknown, cannot claim Complete", fetched)
	case !buildKnown:
		reason = fmt.Sprintf("ncbiprotein: einfo reported no dbbuild version; fetched %d — source version unknown, cannot claim Complete", fetched)
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("ncbiprotein: esearch re-listed a uid (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("ncbiprotein: esearch count mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case buildDrift:
		reason = fmt.Sprintf("ncbiprotein: einfo dbbuild drifted mid-walk (%q->%q) — db rebuilt under the walk; fetched %d", startBuild, endBuild, fetched)
	default:
		reason = fmt.Sprintf("ncbiprotein: fetched %d of %d (some uids missing — empty <GBSet>/Failed-to-understand-id) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// esearchResponse is the typed view over the esearch 200 JSON body. Only the
// stable, load-bearing fields are decoded: the authoritative count and the idlist.
// translationstack/querytranslation/webenv/querykey are intentionally NOT decoded
// — they are request-echo or per-request transient tokens that must never reach a
// RawRecord or the hash.
type esearchResponse struct {
	ESearchResult struct {
		Count  string   `json:"count"`
		IDList []string `json:"idlist"`
	} `json:"esearchresult"`
}

// esearchPage performs one esearch GET under a Governor permit and returns the
// page's GI uids (in upstream-returned, sorted order), the authoritative count,
// and whether that count was actually reported (an absent/garbled count is
// UNKNOWN, not zero). A 429 is parsed for Retry-After, reported as
// OutcomeThrottled, and retried with capped backoff. A 5xx or transport error is
// reported as OutcomeFailed and returned as an error.
func (c *Connector) esearchPage(gov *contract.Governor, term string, retstart, retmax int64) (ids []string, count int64, countKnown bool, err error) {
	pageURL := c.buildEsearchURL(term, retstart, retmax)

	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: read body: %w", berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var sr esearchResponse
			dec := json.NewDecoder(bytes.NewReader(payload))
			if derr := dec.Decode(&sr); derr != nil {
				return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: decode response: %w", derr)
			}
			out := append([]string(nil), sr.ESearchResult.IDList...)
			n, known := parseCount(sr.ESearchResult.Count)
			return out, n, known, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("ncbiprotein: esearch: unexpected status %d", status)
		}
	}
}

// efetchRecord fetches one efetch GBSeq XML body for a single GI under a Governor
// permit. It returns the verbatim body bytes (the RawRecord payload) and a
// `present` flag: present=false means the record is MISSING — the 200 body is an
// empty <GBSet> with no <GBSeq> element (NCBI's "Failed to understand id" case),
// which is the eutils analog of a 404 but signalled in the body, not the status.
// A 429 is reported throttled and retried; a 5xx/transport error is reported
// failed and returned.
func (c *Connector) efetchRecord(gov *contract.Governor, id string) ([]byte, bool, error) {
	recURL := c.buildEfetchURL(id)

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, recURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", "application/xml")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: transport: %w", id, derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			// Missing-record detection by BODY INSPECTION, not status: a present record
			// carries a <GBSeq> element; an empty <GBSet> (the "Failed to understand id"
			// case) does not. We also accept a clean 404 below for robustness, but the
			// 200-empty-GBSet is the real eutils behavior.
			if !hasGBSeq(payload) {
				return nil, false, nil
			}
			return payload, true, nil
		case status == http.StatusNotFound:
			// Defensive: should not happen on eutils (missing is 200+empty), but if a
			// proxy ever returns a clean 404, treat it as a missing record, not an error.
			report(contract.OutcomeSuccess, 0)
			return nil, false, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, false, fmt.Errorf("ncbiprotein: efetch %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("ncbiprotein: efetch %q: unexpected status %d", id, status)
		}
	}
}

// einfoResponse is the typed view over the einfo 200 JSON body. dbinfo is an
// array (one element for a single db=protein query); dbbuild is the per-db build
// identity used as SourceVersion. lastupdate/count and the large fieldlist are
// intentionally NOT decoded — only dbbuild is load-bearing.
type einfoResponse struct {
	EInfoResult struct {
		DBInfo []struct {
			DBName  string `json:"dbname"`
			DBBuild string `json:"dbbuild"`
		} `json:"dbinfo"`
	} `json:"einforesult"`
}

// einfoDBBuild fetches einfo.fcgi?db=protein&retmode=json under a Governor permit
// and returns einforesult.dbinfo[].dbbuild (matched by dbname, falling back to the
// first entry). It is called at walk start AND walk end; a value that changes
// between the two reads downgrades the result to BestEffort. A 429 is retried.
func (c *Connector) einfoDBBuild(gov *contract.Governor) (string, error) {
	infoURL := c.buildEinfoURL()

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return "", fmt.Errorf("ncbiprotein: einfo: governor acquire: %w", err)
		}
		req, rerr := http.NewRequest(http.MethodGet, infoURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("ncbiprotein: einfo: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("ncbiprotein: einfo: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("ncbiprotein: einfo: read body: %w", berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var ir einfoResponse
			dec := json.NewDecoder(bytes.NewReader(payload))
			if derr := dec.Decode(&ir); derr != nil {
				return "", fmt.Errorf("ncbiprotein: einfo: decode response: %w", derr)
			}
			return pickDBBuild(ir), nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return "", fmt.Errorf("ncbiprotein: einfo: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("ncbiprotein: einfo: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("ncbiprotein: einfo: unexpected status %d", status)
		}
	}
}

// pickDBBuild selects the dbbuild for db=protein from the einfo response: the
// dbinfo entry whose dbname matches, falling back to the first entry. An empty
// result yields "".
func pickDBBuild(ir einfoResponse) string {
	for _, di := range ir.EInfoResult.DBInfo {
		if di.DBName == db {
			return di.DBBuild
		}
	}
	if len(ir.EInfoResult.DBInfo) > 0 {
		return ir.EInfoResult.DBInfo[0].DBBuild
	}
	return ""
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// Retry-After duration (0 if absent/unparseable), and any read error.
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
	if resp.StatusCode == http.StatusNoContent {
		return nil, resp.StatusCode, ra, nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, ra, err
	}
	return b, resp.StatusCode, ra, nil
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

// parseCount reads the authoritative total from the esearch `count` string. It
// returns (n, true) only when the value is present and parses to a non-negative
// integer; an absent or garbled value returns (0, false) — the total is UNKNOWN,
// not authoritatively zero. The caller must NOT claim Complete on an unknown total
// (else a malformed/absent count masquerades as "0 results", a false Complete(0,0)).
func parseCount(s string) (int64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// hasGBSeq reports whether the efetch body contains a <GBSeq> element — the
// presence test that distinguishes a real record from the empty-<GBSet>
// "Failed to understand id" missing-record body. It scans for the start tag (with
// or without attributes/whitespace) rather than full-parsing, so a record is
// detected regardless of the surrounding GBSet framing. An XML <GBSeq/> self-close
// would never carry record data, so requiring the open form is correct.
func hasGBSeq(body []byte) bool {
	return bytes.Contains(body, []byte("<GBSeq>")) ||
		bytes.Contains(body, []byte("<GBSeq ")) ||
		bytes.Contains(body, []byte("<GBSeq\n")) ||
		bytes.Contains(body, []byte("<GBSeq\t")) ||
		bytes.Contains(body, []byte("<GBSeq\r"))
}

// --- URL construction ------------------------------------------------------

// buildEsearchURL forms one esearch.fcgi page URL with the FORCED determinism
// keystone baked in: sort=accession (the reproducible walk order; NCBI's default
// relevance order is non-deterministic) and retmode=json. An empty term yields a
// match-all "all[filter]" Entrez query. retstart/retmax page over the sorted idlist.
func (c *Connector) buildEsearchURL(term string, retstart, retmax int64) string {
	if term == "" {
		// Entrez match-all: "all[filter]" selects every record in the db (the
		// documented "everything" term), analogous to PDB's match-all node.
		term = "all[filter]"
	}
	v := url.Values{}
	v.Set("db", db)
	v.Set("term", term)
	// FORCED deterministic walk order — the single most important line for a
	// reproducible esearch idlist.
	v.Set("sort", "accession")
	v.Set("retmode", "json")
	v.Set("retstart", strconv.FormatInt(retstart, 10))
	v.Set("retmax", strconv.FormatInt(retmax, 10))
	return c.rest + "/entrez/eutils/esearch.fcgi?" + v.Encode()
}

// buildEfetchURL forms the efetch.fcgi URL for one GI: the verbatim GBSeq XML body
// that becomes RawRecord.Raw. retmode=xml is the byte-stable per-record form.
func (c *Connector) buildEfetchURL(id string) string {
	v := url.Values{}
	v.Set("db", db)
	v.Set("id", id)
	v.Set("retmode", "xml")
	return c.rest + "/entrez/eutils/efetch.fcgi?" + v.Encode()
}

// buildEinfoURL forms the einfo.fcgi URL whose dbbuild is the SourceVersion.
func (c *Connector) buildEinfoURL() string {
	v := url.Values{}
	v.Set("db", db)
	v.Set("retmode", "json")
	return c.rest + "/entrez/eutils/einfo.fcgi?" + v.Encode()
}

// --- Normalize -------------------------------------------------------------

// gbSet is the typed view over the efetch <GBSet> envelope. A present record
// carries exactly one <GBSeq>; the missing-record empty <GBSet> carries none
// (caught earlier in Retrieve by hasGBSeq). Decoding into a TYPED struct over
// NAMED GBSeq paths (NOT a blind generic tree walk) means GBSeq XML
// attribute/element churn OUTSIDE these paths cannot move the logical-record hash.
type gbSet struct {
	XMLName xml.Name `xml:"GBSet"`
	Seq     gbSeq    `xml:"GBSeq"`
}

// gbSeq projects only the STABLE, load-bearing GBSeq paths. Inherently-ordered
// lineage (GBSeq_taxonomy) is kept verbatim; set-valued slices (other-seqids,
// keywords) are sorted in Normalize by a Raw-derived key. The feature-table,
// references, and comment churn are deliberately NOT decoded — they are not part
// of the projected logical record, so their layout cannot move the hash.
type gbSeq struct {
	Locus            string   `xml:"GBSeq_locus"`
	Length           string   `xml:"GBSeq_length"`
	MolType          string   `xml:"GBSeq_moltype"`
	Topology         string   `xml:"GBSeq_topology"`
	Division         string   `xml:"GBSeq_division"`
	UpdateDate       string   `xml:"GBSeq_update-date"`
	CreateDate       string   `xml:"GBSeq_create-date"`
	Definition       string   `xml:"GBSeq_definition"`
	PrimaryAccession string   `xml:"GBSeq_primary-accession"`
	AccessionVersion string   `xml:"GBSeq_accession-version"`
	OtherSeqIDs      []string `xml:"GBSeq_other-seqids>GBSeqid"`
	Keywords         []string `xml:"GBSeq_keywords>GBKeyword"`
	Source           string   `xml:"GBSeq_source"`
	Organism         string   `xml:"GBSeq_organism"`
	Taxonomy         string   `xml:"GBSeq_taxonomy"`
	Sequence         string   `xml:"GBSeq_sequence"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of each record's Raw bytes (the efetch GBSeq XML) and its deterministic
// SourceAccession (the GI): it decodes each Raw with encoding/xml into a typed
// struct over STABLE GBSeq paths, projects those fields, sorts every emitted
// set-valued slice by a Raw-derived key, keeps the taxonomy lineage verbatim,
// derives the LogicalID from sourceID + db + accession-version (falling back to
// the GI), and stamps the mandatory unit context (length in amino acids for
// protein). SourceNative carries the verbatim Raw (excluded from the digest by
// canon). It never reads the clock, a Go map order, the esearch body, the einfo
// dbbuild, or any header. It is 1:1 record-count-preserving (checkedNormalize
// enforces).
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var set gbSet
		dec := xml.NewDecoder(bytes.NewReader(rr.Raw))
		if err := dec.Decode(&set); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("ncbiprotein: normalize %q: %w", rr.SourceAccession, err)
		}
		s := set.Seq

		// Set-valued slices are sorted by a Raw-derived key so the emitted order is
		// never source- or map-order dependent. The taxonomy lineage is inherently
		// ordered and kept verbatim.
		otherSeqIDs := append([]string(nil), s.OtherSeqIDs...)
		sort.Strings(otherSeqIDs)
		keywords := append([]string(nil), s.Keywords...)
		sort.Strings(keywords)

		fields := map[string]any{
			"accession_version": emptyToNil(s.AccessionVersion),
			"primary_accession": emptyToNil(s.PrimaryAccession),
			"gi":                rr.SourceAccession,
			"locus":             emptyToNil(s.Locus),
			"definition":        emptyToNil(s.Definition),
			"moltype":           emptyToNil(s.MolType),
			"topology":          emptyToNil(s.Topology),
			"division":          emptyToNil(s.Division),
			"length":            parseLength(s.Length),
			"organism":          emptyToNil(s.Organism),
			"source":            emptyToNil(s.Source),
			"taxonomy":          emptyToNil(s.Taxonomy),
			"other_seqids":      toAnySlice(otherSeqIDs),
			"keywords":          toAnySlice(keywords),
			// GBSeq_create-date / GBSeq_update-date are record METADATA (not wall-clock),
			// so they are kept — they are deterministic data derived from the Raw bytes.
			"create_date": emptyToNil(s.CreateDate),
			"update_date": emptyToNil(s.UpdateDate),
			"sequence":    emptyToNil(s.Sequence),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       logicalID(s.AccessionVersion, rr.SourceAccession),
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Length is a measured quantity (residue count) and MUST carry a unit
			// (records.go section 7.4) so a bare number is never ambiguous. For a
			// protein record the unit is amino acids.
			Units: map[string]string{
				"length": "aa",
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

// logicalID derives the canonical, namespace-qualified logical identifier:
// "ncbi:protein:<accession-version>", falling back to "ncbi:protein:<gi>" when the
// record carries no accession-version. It is the primary key of the deterministic
// record-set ordering rule and (with the verbatim Raw) is attested by Verify.
func logicalID(accessionVersion, gi string) string {
	key := accessionVersion
	if key == "" {
		key = gi
	}
	return "ncbi:" + db + ":" + key
}

// --- small canon-friendly helpers ------------------------------------------

// parseLength parses GBSeq_length as an integer residue count, returned as a
// json.Number so canon preserves the integer token exactly. An empty or malformed
// value becomes an explicit canon null rather than a spurious zero.
func parseLength(s string) any {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return nil
	}
	return json.Number(s)
}

// emptyToNil maps an absent (empty) string field to an explicit canon null so a
// missing element is never confused with a present empty value.
func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// toAnySlice widens a []string into the []any canon's appendValue accepts as an
// ordered array (order is preserved verbatim, so the caller must pre-sort).
func toAnySlice(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// --- Entrez term construction ----------------------------------------------

// filtersToTerm translates normalized filters into an Entrez `term` string using
// the same ordered rule table FilterSemantics publishes. Terms are AND-joined in
// filter order. An unknown field or disallowed operator is a hard error so a
// caller's filter is never silently dropped. An empty filter set yields "" (the
// match-all term is applied later in buildEsearchURL).
func filtersToTerm(filters []contract.Filter) (string, error) {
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
			return "", fmt.Errorf("ncbiprotein: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("ncbiprotein: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		term, err := renderTerm(r, f.Value)
		if err != nil {
			return "", err
		}
		terms = append(terms, term)
	}
	return strings.Join(terms, " AND "), nil
}

// renderTerm renders one filter into an Entrez term. A multi-value `in` (a
// comma-separated set) is expanded into a parenthesized OR group
// "(v1[field] OR v2[field])" — valid Entrez syntax — rather than a single
// malformed term; a single value renders bare with no redundant parentheses, so
// the common one-value case is unchanged. The taxon rule renders the
// txid<v>[Organism:exp] form NCBI uses for taxonomy-id queries.
func renderTerm(r rule, value string) (string, error) {
	if r.Op == "in" {
		parts := strings.Split(value, ",")
		ors := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			ors = append(ors, renderOne(r, p))
		}
		switch len(ors) {
		case 0:
			return "", fmt.Errorf("ncbiprotein: filter field %q (in) has no values", r.Field)
		case 1:
			return ors[0], nil
		default:
			return "(" + strings.Join(ors, " OR ") + ")", nil
		}
	}
	return renderOne(r, value), nil
}

// renderOne renders a single value into the rule's Entrez term form. The
// organism_taxon_id rule uses the special txid<v>[Organism:exp] form; every other
// rule uses the generic <v>[<EntrezField>] form.
func renderOne(r rule, v string) string {
	if r.Field == "organism_taxon_id" {
		return "txid" + v + "[Organism:exp]"
	}
	return v + "[" + r.EntrezField + "]"
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an
// Entrez search field/operator. The slice order is load-bearing: the semantics
// Hash is computed over json.Marshal of the ordered slice, NEVER a Go map (which
// would leak iteration order into the hash).
type rule struct {
	Field       string `json:"field"`        // normalized field the caller uses
	Op          string `json:"op"`           // normalized operator the caller uses
	EntrezField string `json:"entrez_field"` // upstream Entrez field tag (e.g. "ACCN")
	Type        string `json:"type"`         // JSON-Schema type for catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// organism_taxon_id renders the txid<v>[Organism:exp] form (handled in renderOne);
// EntrezField is informational for that rule and unused in rendering.
func defaultRules() []rule {
	return []rule{
		{Field: "organism_taxon_id", Op: "in", EntrezField: "Organism:exp", Type: "integer"},
		{Field: "accession", Op: "eq", EntrezField: "ACCN", Type: "string"},
		{Field: "gene", Op: "eq", EntrezField: "GENE", Type: "string"},
		{Field: "protein_name", Op: "contains", EntrezField: "Protein Name", Type: "string"},
		{Field: "free_text", Op: "contains", EntrezField: "All Fields", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the NCBI/Entrez web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("ncbiprotein: marshal semantics rules: %v", err))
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
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
