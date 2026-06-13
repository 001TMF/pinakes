// Package interpro is the InterPro connector for the "protein_families" domain
// over the EBI InterPro REST API (https://www.ebi.ac.uk/interpro/api/). It
// exposes InterPro protein family/domain entries by InterPro accession (e.g.
// IPR000001). It is a CURSOR archetype — closest sibling in mechanics is
// clinicaltrials (the authoritative total and the continuation cursor both live
// in the response BODY, not in headers) — but the InterPro cursor is a FULL
// `next` URL (carrying an opaque ?cursor= token) followed verbatim, like
// uniprot's Link rel="next", rather than a bare token.
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// InterPro-specific deltas:
//   - Endpoint: GET /entry/interpro/ (list) and GET /entry/interpro/{accession}/
//     (single entry). The per-record id is the InterPro accession at
//     metadata.accession (e.g. IPR000001). SourceAccession = that accession.
//   - Total: the BODY field `count` on every list page. It is authoritative. An
//     absent/unparseable count is UNKNOWN (never 0), so we never falsely
//     Complete(0,0).
//   - Pagination: an opaque cursor carried as a FULL `next` URL in the list body
//     (absent/null on the last page). It is followed VERBATIM and is TRANSIENT —
//     it is NEVER stored in a RawRecord and NEVER enters the hash. The first page
//     forces page_size + (optionally) a server-side type= filter.
//   - IMPOSED SORT — InterPro's list endpoint returns entries in ascending
//     accession order, but that ordering is not a contractual stability guarantee,
//     so the connector imposes a DEFENSIVE client-side ascending sort by the unique
//     accession before emit AND in Normalize. The accession is a total order (it is
//     unique), so no tiebreak is needed.
//   - The MISSING gotcha: a non-existent accession returns HTTP 204 (No Content)
//     with a JSON "detail" body — NOT a 404. On a get/resolve path a 204 means the
//     accession is missing upstream: it is SKIPPED (never canonicalized — the 204
//     detail body must never become a RawRecord) and downgrades to BestEffort.
//   - SUBSTITUTED-BODY guard: on a get/resolve, each returned 200 body's own
//     metadata.accession MUST equal the requested accession; a merged/redirected/
//     substituted body (different accession) is dropped (it must not backfill the
//     count) and downgrades.
//   - Canonicalized Raw: each entry's `metadata` object is re-serialized with EVERY
//     object's keys recursively sorted (UseNumber, array order preserved) before
//     storage, so any key-order permutation of the same logical entry is byte-
//     identical. The connector-local canonicalizeJSON (copied, not shared) is what
//     is stored as RawRecord.Raw, content-addressed, hashed, and re-derived by
//     Verify. The LIST page metadata (a flat `name` string + accession/type) is
//     never stored; only the richer single-entry body is the RawRecord.
//   - SourceVersion: the InterPro release version at databases.interpro.version in
//     the API root (GET /). It is fetched ONCE per Retrieve and stamped on the
//     RecordSet; if the root is unavailable/unparseable the version falls back to a
//     deterministic digest over the canonicalized record bodies (as clinicaltrials
//     does), so SourceVersion is ALWAYS populated and Verify-attestable. The root
//     fetch never influences completeness.
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, `count` was KNOWN and
//     STABLE across the whole walk, no accession was re-listed across pages, the
//     walk drained the cursor to exhaustion, and fetched == count. Any shortfall,
//     unknown/mutated count (incl. A->B->A), a re-listed accession (deduped +
//     downgraded), or a walk that stopped short -> BestEffort with a specific
//     reason. NewComplete PANICS on count!=authoritative, so the guards in Retrieve
//     are load-bearing.
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (honors Retry-After
//     if present); any 5xx -> OutcomeFailed + hard error. A 400 on a list search is
//     a caller-fixable bad query -> contract.UnsatisfiableQuery (422), not a 500.
//   - Auth: none. License: InterPro is CC0 1.0 (public-domain dedication) ->
//     redistribute+snapshot, HostServe posture, no attribution obligation.
package interpro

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
const sourceID = "interpro"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "protein_families/1.0.0"

// listPath is the InterPro entry-list endpoint (the `interpro` member database),
// relative to the rest base. The single-entry path appends "{accession}/".
const listPath = "/entry/interpro/"

// rootPath is the API root, whose body carries databases.interpro.version — the
// InterPro release used for RecordSet.SourceVersion.
const rootPath = "/"

// maxPageSize is the InterPro list page-size cap. The API accepts page_size up to
// 200; larger values are clamped upstream, so we clamp ourselves to keep the URL
// (and thus the plan) honest.
const maxPageSize int64 = 200

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (count huge, `next` never null, or a cyclic cursor) cannot loop forever. The
// whole InterPro entry set is well under ~100k, so at page size 200 a real walk is
// a few hundred pages; this is generous.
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
// keys fixtures by method+URL and synthesizes 204/400/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for InterPro. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // base, e.g. https://www.ebi.ac.uk/interpro/api
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the [1,200] cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("interpro: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("interpro: spec must declare endpoints[\"rest\"] (got %q)", rest)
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
	// ListURL is the fully-formed first-page InterPro list URL (with page_size and
	// any forced type= filter baked in). Empty for a get/resolve.
	ListURL string `json:"list_url,omitempty"`
	// IDs is the explicit accession list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the accession list is authoritative (total = len(ids) after
// dedup; each id is fetched via /entry/interpro/{accession}/). For search it
// translates the normalized filters into the InterPro list query parameters via
// the same ordered rule table FilterSemantics publishes, and ALWAYS bakes in
// page_size. InterPro's list order is ascending accession; the connector ALSO
// imposes a defensive client-side accession sort in Retrieve, so there is no
// per-query sort to inject here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		u, err := c.buildListURL(q.Filters)
		if err != nil {
			// Caller-fixable filter problem (unknown field / wrong operator / blank
			// value). 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("interpro: plan: %w", err))
		}
		st.ListURL = u
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("interpro: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor. For search it walks the `next`
// cursor to exhaustion with count reconciliation; for get/resolve it fetches each
// requested accession. It honors complete-or-fail: CompleteState only when
// reconcile is on, `count` was KNOWN and STABLE across the whole walk, no accession
// was re-listed, the cursor was drained, and fetched == count; otherwise BestEffort
// with a reason. NewComplete PANICS on count!=authoritative, so the guards below
// are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("interpro: retrieve: decode steps: %w", err)
	}
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	if len(st.IDs) > 0 {
		return c.retrieveByID(gov, st)
	}
	return c.retrieveSearch(gov, st, pageSize)
}

// retrieveByID fetches one /entry/interpro/{accession}/ per DISTINCT requested
// accession. The deduped accession list IS the authoritative set, so its count is
// always known. A caller-supplied duplicate is benign (deduped, still Complete over
// the distinct set). A 204 (InterPro's missing-entry signal) is SKIPPED (its detail
// body is never canonicalized). A 200 body whose own accession differs from the
// requested one (a merged/redirected/substituted record) is also dropped — it must
// not backfill the count. Either skip -> fetched < authoritative -> BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, st planSteps) (contract.RecordSet, contract.Completeness, error) {
	ids, derr := dedupNonEmpty(st.IDs)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("interpro: retrieve: %w", derr))
	}
	authoritative := int64(len(ids))

	var (
		raws        = make([]contract.RawRecord, 0, len(ids))
		substituted bool // a returned body's accession did not match the requested id
	)
	for _, id := range ids {
		body, status, gerr := c.getEntry(gov, id)
		if gerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, gerr
		}
		switch status {
		case http.StatusNoContent:
			// InterPro's missing-entry signal. Skip it; never canonicalize the 204
			// detail body into a RawRecord. fetched < authoritative downgrades below.
			continue
		case http.StatusBadRequest:
			// Caller-fixable: the API rejected this accession as malformed (not a valid
			// IPR id). A bad get/resolve id is the caller's to fix -> 422, never a hard
			// 500 (parity with the search bad-query path).
			return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("interpro: get %q: rejected as a malformed identifier (status 400)", id))
		}
		acc, canonical, cerr := canonicalizeEntry(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("interpro: get %q: %w", id, cerr)
		}
		// SUBSTITUTED-BODY guard: a merged/redirected/substituted record whose own
		// accession differs from the requested one must NOT backfill the count.
		if acc != id {
			substituted = true
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Impose the total order: ascending accession (unique => no tiebreak needed).
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       c.sourceVersion(gov, raws),
		Records:             raws,
		RetrievalStartCount: authoritative,
		RetrievalEndCount:   authoritative,
	}

	fetched := int64(len(raws))
	switch {
	case st.Reconcile && fetched == authoritative:
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case substituted:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: a returned entry body's accession did not match the requested id (merged/redirected/substituted); fetched %d of %d — count not reconciled", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: fetched %d of %d requested accessions (some missing/204) — count not reconciled", fetched, authoritative)), nil
	}
}

// retrieveSearch walks the `next` cursor: the first page is the planned list URL
// (with page_size + any forced filter); each subsequent page is the previous
// page's `next` URL, followed VERBATIM. The cursor is TRANSIENT — it is never
// stored in a RawRecord or hashed. The walk is BOUNDED (hard page cap + a total-
// derived budget + a URL-cycle guard) so a runaway/cyclic cursor can never hang
// Retrieve, and it DRAINS to exhaustion (it does not stop early at len>=count,
// which would miss an under-reported count or a mid-walk mutation).
func (c *Connector) retrieveSearch(gov *contract.Governor, st planSteps, pageSize int64) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		visited              = make(map[string]bool) // cursor-cycle guard over page URLs
		startTotal, endTotal int64
		startKnown           bool
		totalMutated         bool  // ANY page after page 0 diverged from page 0's count (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent count observed (for the reason; -1 == an unknown count)
		unstable             bool  // an accession re-appeared across pages -> unstable enumeration
		walkTruncated        bool
		truncReason          string
	)

	pageBudget := hardPageCap
	next := st.ListURL
	for pages := 0; next != ""; pages++ {
		if pages >= pageBudget {
			walkTruncated = true
			truncReason = fmt.Sprintf("interpro: cursor walk exceeded its %d-page budget (authoritative count=%d, page size=%d) — runaway/non-terminating cursor", pageBudget, startTotal, pageSize)
			break
		}
		if visited[next] {
			walkTruncated = true
			truncReason = fmt.Sprintf("interpro: cursor revisited a page URL after %d pages — non-terminating (cyclic) cursor", pages)
			break
		}
		visited[next] = true

		page, perr := c.listPage(gov, next)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		if pages == 0 {
			// The FIRST page's `count` is the authoritative total; it anchors BOTH start
			// and end (so a known-zero first page is Complete(0,0), not an unknown-end
			// downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
			if page.totalKnown && page.total > 0 {
				// A total-derived page budget (+2 margin for a slightly-growing index),
				// used only when below the hard cap. Guarding on the QUOTIENT before adding
				// the margin means the addition cannot overflow.
				if q := page.total / pageSize; q < int64(hardPageCap) {
					pageBudget = int(q) + 2
				}
			}
		} else {
			// Latch a divergence as it is OBSERVED so an A->B->A mutation (an interior
			// page reports a different count, then a later page reverts to page 0's) is
			// still caught — comparing only page 0 against the final page would miss it.
			if !page.totalKnown || !startKnown || page.total != startTotal {
				if !totalMutated {
					totalMutated = true
					if page.totalKnown {
						mutatedTo = page.total
					} else {
						mutatedTo = -1 // a later page dropped the count entirely
					}
				}
			}
		}
		// endTotal reports the LATEST observed count (RetrievalEndCount only); it is NOT
		// used for stability — totalMutated is, so a revert on a later page is still
		// flagged.
		endTotal = page.total

		appendRecords(&raws, seen, page.records, &unstable)

		// DRAIN the cursor to exhaustion: continue until there is no `next` URL. We do
		// NOT stop early at len(raws) >= count — an under-reported count or a mid-walk
		// mutation would otherwise be missed.
		if page.next == "" {
			break
		}
		next = page.next
	}

	// IMPOSED TOTAL ORDER: ascending accession. InterPro returns ascending accession
	// already, but that order is not a contractual guarantee, so this client-side
	// re-sort is load-bearing — accession is the unique SourceAccession, a total order
	// with no tiebreak, so the emitted order is reproducible regardless of page
	// boundaries.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       c.sourceVersion(gov, raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	// Total stability is tracked across the WHOLE walk (totalMutated), not by
	// comparing page 0 to the final page — so an A->B->A revert on a later page is
	// still unstable.
	stableTotal := startKnown && !totalMutated

	switch {
	case st.Reconcile && startKnown && !unstable && !walkTruncated && stableTotal && fetched == startTotal:
		// Reconciled: count known, stable across the (bounded, drained, re-list-free)
		// walk, and every record fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !st.Reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: count absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case walkTruncated:
		return rs, contract.NewBestEffort(fetched, truncReason), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: unstable enumeration (an accession re-listed across pages); fetched %d distinct — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: count mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("interpro: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// appendRecords appends de-duplicated records (by accession) to raws, flagging
// unstable=true if an accession re-appears (a re-listed entry across pages signals
// an unstable enumeration; we never count or store it twice).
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

// pageResult is the decoded view of one list page: the authoritative `count`,
// whether it was reported, the canonicalized per-record bytes (already projected to
// RawRecords from each result's `metadata`), and the `next` cursor URL (empty if
// none). The cursor is TRANSIENT and never hashed.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	next       string
}

// listPage performs ONE list GET (the planned first-page URL or a verbatim `next`
// URL) under a Governor permit. A 400 is a caller-fixable bad query (->
// UnsatisfiableQuery / 422); 429/5xx routing is the shared rule. A 204 on the list
// path carries NO body `count` — the authoritative total for InterPro lives ONLY in
// the body `count` field — so the total is UNKNOWN (totalKnown=false), NEVER a
// fabricated count 0. A real empty list comes back as a 200 with {"count":0,...},
// which legitimately Completes(0,0); a 204 (no authoritative count) must downgrade to
// BestEffort and never Complete(0,0).
func (c *Connector) listPage(gov *contract.Governor, pageURL string) (pageResult, error) {
	body, status, _, err := c.get(gov, pageURL)
	if err != nil {
		return pageResult{}, err
	}
	switch status {
	case http.StatusNoContent:
		// No authoritative count (no body): the total is UNKNOWN, never 0. A first-page
		// 204 therefore downgrades to BestEffort (UNKNOWN total) rather than falsely
		// Completing(0,0). No records, no cursor.
		return pageResult{total: 0, totalKnown: false}, nil
	case http.StatusBadRequest:
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("interpro: list: upstream rejected the query (400): %s", strings.TrimSpace(string(body))))
	case http.StatusOK:
		// fallthrough to decode
	default:
		return pageResult{}, fmt.Errorf("interpro: list: unexpected status %d", status)
	}
	return decodeListPage(body)
}

// decodeListPage decodes one list-page body into a pageResult: the authoritative
// `count`, the `next` cursor URL, and the canonicalized per-record bytes (one per
// result's `metadata`). It is a PURE function of the body bytes — no transport, no
// clock — so Normalize/list determinism is unit-testable in isolation. UseNumber so
// the total surfaces loudly rather than truncating, and so record numbers survive
// into canon.
func decodeListPage(body []byte) (pageResult, error) {
	var env struct {
		Count   *json.Number `json:"count"`
		Next    *string      `json:"next"`
		Results []struct {
			Metadata json.RawMessage `json:"metadata"`
		} `json:"results"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("interpro: list: decode response: %w", err)
	}

	pr := pageResult{}
	if env.Next != nil {
		pr.next = *env.Next
	}
	if env.Count != nil {
		if v, perr := strconv.ParseInt(env.Count.String(), 10, 64); perr == nil && v >= 0 {
			pr.total, pr.totalKnown = v, true
		}
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Results))
	for i, r := range env.Results {
		if len(r.Metadata) == 0 {
			continue
		}
		acc, canonical, cerr := canonicalizeEntryMetadata(r.Metadata)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("interpro: list: result[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// getEntry fetches one /entry/interpro/{accession}/ body under a Governor permit.
// It returns the verbatim body bytes (the RawRecord source), the HTTP status, and
// any error. A 204 returns (body, 204, nil) so the caller can skip the missing
// accession and downgrade — InterPro returns 204 (NOT 404) for a non-existent
// accession (throttle/failure routing is the shared rule).
func (c *Connector) getEntry(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + listPath + url.PathEscape(id) + "/"
	body, status, _, err := c.get(gov, u)
	if err != nil {
		return nil, 0, err
	}
	return body, status, nil
}

// sourceVersion derives RecordSet.SourceVersion. It first tries the InterPro
// release at databases.interpro.version in the API root (the documented version
// authority, the manifest source_version_field). If the root is unavailable or
// carries no parseable version, it falls back to a deterministic digest over the
// canonicalized record bodies (as clinicaltrials does), so SourceVersion is ALWAYS
// populated and Verify-attestable. The root fetch reads no clock and never
// influences completeness; a transport/governor error there is swallowed in favor
// of the data-derived fallback (the version is provenance, not correctness).
func (c *Connector) sourceVersion(gov *contract.Governor, raws []contract.RawRecord) string {
	if v := c.fetchRelease(gov); v != "" {
		return v
	}
	return deterministicSourceVersion(raws)
}

// fetchRelease fetches the API root once and returns databases.interpro.version,
// or "" if the root is unavailable/unparseable. Errors are swallowed (the caller
// falls back to a data-derived version).
func (c *Connector) fetchRelease(gov *contract.Governor) string {
	body, status, _, err := c.get(gov, c.rest+rootPath)
	if err != nil || status != http.StatusOK {
		return ""
	}
	var env struct {
		Databases struct {
			InterPro struct {
				Version string `json:"version"`
			} `json:"interpro"`
		} `json:"databases"`
	}
	if derr := json.Unmarshal(body, &env); derr != nil {
		return ""
	}
	return strings.TrimSpace(env.Databases.InterPro.Version)
}

// get performs one GET under a Governor permit. InterPro specifics: a 204 is
// reported success (a missing-entry / empty-list signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped
// backoff); a 400 is returned to the caller (success outcome — it is a query
// problem, not an outage); any other 5xx is OutcomeFailed. It returns the body,
// status, and any Retry-After (TRANSIENT — never hashed).
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, time.Duration, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("interpro: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("interpro: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("interpro: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, 0, fmt.Errorf("interpro: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusNoContent:
			// Missing entry / empty list: not an error, a known-zero/skip signal.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query. NOT an outage — report success so the breaker
			// does not trip on a user's malformed filter; the caller maps it to 422.
			report(contract.OutcomeSuccess, 0)
			return payload, status, retryAfter, nil
		case status == http.StatusTooManyRequests:
			// Over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, retryAfter, fmt.Errorf("interpro: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("interpro: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, retryAfter, fmt.Errorf("interpro: GET %s: unexpected status %d", u, status)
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
	if resp.StatusCode == http.StatusNoContent {
		// Read any body so the missing-entry detail does not leak, but it is never
		// canonicalized into a RawRecord.
		b, _ := io.ReadAll(resp.Body)
		return b, resp.StatusCode, ra, nil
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

// canonicalizeEntry extracts the accession and produces the canonicalized Raw for
// one SINGLE-ENTRY body ({"metadata": {...}}). It is the get/resolve path's
// canonicalizer. A missing metadata object is a hard error.
func canonicalizeEntry(body []byte) (string, []byte, error) {
	var env struct {
		Metadata json.RawMessage `json:"metadata"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return "", nil, fmt.Errorf("decode entry: %w", err)
	}
	if len(env.Metadata) == 0 {
		return "", nil, fmt.Errorf("entry body has no metadata object")
	}
	return canonicalizeEntryMetadata(env.Metadata)
}

// canonicalizeEntryMetadata extracts the accession and produces the canonicalized
// Raw for one entry's `metadata` object. It returns (accession, canonicalBytes,
// nil). A JSON null element returns ("", nil, nil): the caller skips it. A metadata
// object missing its accession is a hard error (every entry carries one at
// metadata.accession; without it the record is unkeyable).
func canonicalizeEntryMetadata(metadata []byte) (string, []byte, error) {
	acc, err := extractAccession(metadata)
	if err != nil {
		return "", nil, err
	}
	canonical, err := canonicalizeJSON(metadata)
	if err != nil {
		return "", nil, fmt.Errorf("canonicalize %q: %w", acc, err)
	}
	if canonical == nil {
		return "", nil, nil
	}
	return acc, canonical, nil
}

// canonicalizeJSON decodes one metadata object (UseNumber so the integer-vs-float
// distinction survives) and re-emits it with EVERY object's keys recursively
// sorted, producing byte-identical output for any key-order permutation of the same
// logical entry. InterPro serializes nested member_databases / go_terms / counters
// objects whose key order is not a contractual stability guarantee, so hashing the
// verbatim body could churn the snapshot; the canonical form is what is stored as
// RawRecord.Raw, content-addressed, hashed, and re-derived by Verify. (Connector-
// local copy, NOT shared across connectors and NOT added to engine/.)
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
// newline trimmed, so it is a drop-in for json.Marshal inside the canonicalizer
// that does not rewrite <, >, & in string values/keys.
func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// extractAccession reads the unique accession from an entry's metadata object at
// metadata.accession. It is the SourceAccession. A missing/blank accession is a
// hard error (every entry carries one; without it the record is unkeyable).
func extractAccession(metadata []byte) (string, error) {
	var probe struct {
		Accession string `json:"accession"`
	}
	if err := json.Unmarshal(metadata, &probe); err != nil {
		return "", fmt.Errorf("decode accession: %w", err)
	}
	if strings.TrimSpace(probe.Accession) == "" {
		return "", fmt.Errorf("entry metadata is missing accession")
	}
	return probe.Accession, nil
}

// --- Normalize --------------------------------------------------------------

// entryDoc is the typed view over the STABLE InterPro entry `metadata` paths.
// Decoding into a typed struct (NOT a blind map) means key churn outside these
// paths cannot move the logical-record hash. The rich prose (description,
// literature, cross_references, ...) stays in the verbatim canonical Raw (which is
// hashed) but is not re-emitted as projected fields.
//
// NOTE: the single-entry body's `name` is an OBJECT ({name, short}); the list-page
// metadata's `name` is a flat STRING. The RawRecord is always the single-entry
// shape (the get/resolve path) OR the list `metadata` (the search path). To be
// robust to BOTH shapes, `name` is decoded as a json.RawMessage and resolved by
// nameValue below.
type entryDoc struct {
	Accession      string          `json:"accession"`
	Name           json.RawMessage `json:"name"`
	Type           string          `json:"type"`
	SourceDatabase string          `json:"source_database"`
	Integrated     *string         `json:"integrated"`
	Counters       struct {
		Proteins   json.Number `json:"proteins"`
		Structures json.Number `json:"structures"`
		Taxa       json.Number `json:"taxa"`
	} `json:"counters"`
	MemberDatabases map[string]map[string]string `json:"member_databases"`
	GoTerms         []struct {
		Identifier string `json:"identifier"`
	} `json:"go_terms"`
}

// nameValue resolves the entry name across BOTH the single-entry shape (an object
// {name, short}) and the list-page shape (a flat string). It returns the
// human-readable long name. An absent/blank name yields "".
func nameValue(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	// Try the object shape first.
	var obj struct {
		Name  string `json:"name"`
		Short string `json:"short"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil && (obj.Name != "" || obj.Short != "") {
		if obj.Name != "" {
			return obj.Name
		}
		return obj.Short
	}
	// Fall back to the flat-string shape.
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return ""
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED metadata bytes): it decodes each
// Raw with json.Decoder.UseNumber, projects only STABLE entry paths, carries the
// verbatim canonical Raw as SourceNative, sorts every emitted slice by a Raw-derived
// key, and reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d entryDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("interpro: normalize %q: %w", rr.SourceAccession, err)
		}

		// Member-database names emitted as a SORTED []string (order is Raw-derived,
		// never Go map-order dependent).
		memberDBs := make([]string, 0, len(d.MemberDatabases))
		for db := range d.MemberDatabases {
			if db != "" {
				memberDBs = append(memberDBs, db)
			}
		}
		sort.Strings(memberDBs)

		// GO term identifiers emitted as a SORTED []string.
		goTerms := make([]string, 0, len(d.GoTerms))
		for _, g := range d.GoTerms {
			if g.Identifier != "" {
				goTerms = append(goTerms, g.Identifier)
			}
		}
		sort.Strings(goTerms)

		fields := map[string]any{
			"accession":       d.Accession,
			"name":            emptyToNil(nameValue(d.Name)),
			"entry_type":      emptyToNil(d.Type),
			"source_database": emptyToNil(d.SourceDatabase),
			"integrated_into": stringPtrOrNil(d.Integrated),
			"protein_count":   jsonNumberOrNil(d.Counters.Proteins),
			"structure_count": jsonNumberOrNil(d.Counters.Structures),
			"taxa_count":      jsonNumberOrNil(d.Counters.Taxa),
		}
		addStrings(fields, "member_databases", memberDBs)
		addStrings(fields, "go_terms", goTerms)

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// protein_count / structure_count / taxa_count are cardinalities (counts of
			// matched proteins / structures / taxa), not measured physical quantities —
			// so they carry the unit "count" to make explicit that a bare number is a
			// count, never an unstamped measurement.
			Units: map[string]string{
				"protein_count":   "count",
				"structure_count": "count",
				"taxa_count":      "count",
			},
		})
	}
	// Emit in accession order so the normalized slice order is Raw-derived and stable.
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

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives a fallback RecordSet.SourceVersion as a PURE,
// order-stable function of the canonicalized Raw bodies, used only when the API root
// release version is unavailable. It is a digest over the accession-sorted
// "accession\n<sha256(raw)>\n" lines. It reads no clock and no map order. An empty
// set yields "" (no records, no version).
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

// dedupNonEmpty de-duplicates the get/resolve accession list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty InterPro accession")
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

// stringPtrOrNil returns the pointed-to string when present and non-empty, else nil,
// so a missing/null `integrated` becomes an explicit canon null.
func stringPtrOrNil(p *string) any {
	if p == nil || *p == "" {
		return nil
	}
	return *p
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

// buildListURL constructs the first-page InterPro list URL from the normalized
// filters, with page_size baked in. The filters map to InterPro list query
// parameters via the same ordered rule table FilterSemantics publishes. An empty
// filter set is a valid match-all list of every InterPro entry (the whole-database
// enumeration). An unknown field, a wrong operator, or a blank value is a HARD error
// so a caller's filter is never silently dropped.
func (c *Connector) buildListURL(filters []contract.Filter) (string, error) {
	params, err := buildQueryParams(filters)
	if err != nil {
		return "", err
	}
	v := url.Values{}
	for k, val := range params {
		v.Set(k, val)
	}
	v.Set("page_size", strconv.FormatInt(c.pageSize, 10))
	return c.rest + listPath + "?" + v.Encode(), nil
}

// buildQueryParams translates the normalized filters into InterPro list query
// parameters using the same ordered rule table FilterSemantics publishes. Each
// filter maps one normalized field to one query param; an unknown field, a wrong
// operator, or a blank value is a HARD error. Two filters on the SAME param are
// rejected (a caller ambiguity). Zero filters is allowed (a whole-database
// enumeration).
func buildQueryParams(filters []contract.Filter) (map[string]string, error) {
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	params := make(map[string]string, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return nil, fmt.Errorf("interpro: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return nil, fmt.Errorf("interpro: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		val := strings.TrimSpace(f.Value)
		if val == "" {
			return nil, fmt.Errorf("interpro: filter field %q requires a non-empty value", f.Field)
		}
		if _, dup := params[r.Param]; dup {
			return nil, fmt.Errorf("interpro: two filters map to the same query parameter %q", r.Param)
		}
		params[r.Param] = coerceValue(r, val)
	}
	return params, nil
}

// coerceValue lowercases enum-typed values (InterPro's type filter expects
// lowercase, e.g. "family"/"domain"); everything else passes through (URL-encoding
// happens once in url.Values.Encode).
func coerceValue(r rule, v string) string {
	if len(r.Enum) > 0 {
		return strings.ToLower(v)
	}
	return v
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an
// InterPro list query parameter. The slice order is load-bearing: the semantics
// Hash is computed over json.Marshal of the ordered slice, NEVER a Go map (which
// would leak iteration order into the hash).
type rule struct {
	Field string   `json:"field"` // normalized field the caller uses
	Op    string   `json:"op"`    // normalized operator
	Param string   `json:"param"` // InterPro list query parameter
	Type  string   `json:"type"`  // JSON-Schema type for the catalog
	Enum  []string `json:"enum,omitempty"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The
// fields map to InterPro list query parameters (a server-side filter applied to the
// /entry/interpro/ enumeration; the `count` reflects the filtered total).
func defaultRules() []rule {
	return []rule{
		{Field: "entry_type", Op: "eq", Param: "type", Type: "string", Enum: []string{"family", "domain", "repeat", "homologous_superfamily", "conserved_site", "binding_site", "active_site", "ptm"}},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the InterPro web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("interpro: marshal semantics rules: %v", err))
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
