// Package rhea is the Rhea (www.rhea-db.org) connector for the "reactions" domain
// over the Rhea search REST endpoint. Rhea is an expert-curated knowledgebase of
// chemical and transport reactions of biological interest, each keyed by a stable
// Rhea id (e.g. RHEA:10280, carried in the JSON body as the bare numeric "id").
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Rhea-specific deltas (the archetype is offset/page — closest siblings: monarch,
// cbioportal, pubchem — but with a SUBTLE total-count seam that drives the whole
// reconcile design):
//
//   - Endpoint: GET /rhea?query=<q>&columns=rhea-id&format=json&limit=<n>. The
//     JSON envelope is {"count": N, "results": [{...}], "suggestions": [...]}.
//     CRITICAL: Rhea's "count" is NOT a grand total — it equals len(results),
//     capped by the requested `limit`. There is NO separate grand-total field and
//     the `page`/offset parameter is NOT honored in this JSON mode (verified live).
//     So the authoritative total is KNOWN only when count < limit: fewer rows came
//     back than were requested, which proves the result set is FULLY DRAINED and
//     count IS the whole total. When count == limit the total is UNKNOWN (more may
//     exist) and the result downgrades to BestEffort — never a false Complete.
//     The connector therefore over-fetches at a generous limit (drainLimit) and
//     treats count==limit as "did not drain" rather than inventing a total.
//
//   - Per-record id: the JSON "id" is the bare numeric Rhea id (e.g. "10280").
//     SourceAccession = that numeric string (the unique, stable key). The
//     canonical RHEA:<id> form is reconstructed in Normalize as the LogicalID.
//
//   - get/resolve: there is no JSON resource-by-id path (the /rhea/{id} URL serves
//     an HTML web page). The by-id retrieval uses the SAME search endpoint with
//     query=RHEA:<id>; the returned body's own "id" MUST equal the requested
//     numeric (BODY-ID VERIFICATION). A substituted/merged body (id != requested)
//     is SKIPPED and never backfills the count. authoritative = len(distinct ids);
//     a 0-result query for an id is a known-missing reaction (skip -> downgrade).
//
//   - SEARCH-FILTER VERIFICATION: every returned row is checked against EVERY
//     planned filter (status / balanced / transport — fields present on each row).
//     A row that violates any filter is EXTRANEOUS: skipped (never stored/counted)
//     and latches a flag that downgrades the walk. Rhea's free-text query= is NOT
//     verifiable per-field (it matches across the equation/participants), so a
//     text-only query does not over-reject; only the structured boolean/status
//     filters are verified. (A matching row still Completes — the over-rejection
//     guard.)
//
//   - IMPOSED SORT: the endpoint exposes no stable server order, so a defensive
//     client-side ascending sort by the unique numeric id (zero-padded so it is a
//     NUMERIC order, not a lexical one) is applied before emit AND in Normalize.
//
//   - COMPLETE-OR-FAIL: Complete only when reconcile is on, the search drained
//     (count < limit so the total is KNOWN), the total was stable across the walk
//     (single-shot here, but the trailing-empty-page / A->B->A latches are kept for
//     the multi-page contract), no id was re-listed, no extraneous row, and fetched
//     == total. Otherwise BestEffort with a specific reason. NewComplete PANICS on
//     count!=authoritative, so the guards are load-bearing.
//
//   - NON-200 NEVER STORED: a non-200 body is never canonicalized into a
//     RawRecord. A 429 -> OutcomeThrottled + capped backoff (Retry-After honored).
//     A 400 is a CALLER-FIXABLE bad query (Rhea rejected the query=/filter): it is
//     reported OutcomeSuccess (a malformed request is not an outage, so it must NOT
//     trip the breaker) and surfaced as contract.UnsatisfiableQuery so the caller
//     maps it to a 422 ("fix your query"), never a 500 ("retry"). Any other non-200
//     (e.g. 404/5xx) is OutcomeFailed + a hard error. A genuinely empty result
//     (count:0, results:[]) is an honest known-zero, not an error.
//
//   - Canonicalized Raw: each result object's verbatim bytes are re-serialized with
//     recursively sorted keys (UseNumber, preserving integer-vs-float) before
//     storage, so nested-object key order cannot churn the snapshot/hash.
//
//   - License: Rhea is CC-BY 4.0 — attribution REQUIRED (embedded in exports), not
//     copyleft, redistribute:true => HostServe.
//
//   - Auth: none (the public Rhea API requires no key).
package rhea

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
const sourceID = "rhea"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "reactions/1.0.0"

// rheaPath is the Rhea search/list endpoint, relative to the rest base.
const rheaPath = "/rhea"

// idColumns is the projected column set. We request the rhea-id column explicitly
// for stability; Rhea returns the standard result object (id/equation/status/
// balanced/transport/...) regardless, but pinning columns keeps the request
// reproducible.
const idColumns = "rhea-id"

// drainLimit is the per-request `limit` used to drain a search to exhaustion. Rhea's
// JSON "count" equals len(results) capped by this limit, so a response with
// count < drainLimit proves the set is fully drained and count is the authoritative
// total. A response with count == drainLimit means "possibly more" -> UNKNOWN total
// -> BestEffort. We pick a generous default (most Rhea text queries return well
// under this) but clamp any spec override into [1, maxDrainLimit].
const defaultDrainLimit int64 = 5000

// maxDrainLimit clamps the configured limit so a misconfigured spec cannot request
// an absurd page. Rhea's whole reaction set is in the low tens of thousands, so this
// is generous while bounding a single request.
const maxDrainLimit int64 = 200000

// maxDrainProbes is the number of identical search requests the drain issues to CONFIRM
// the drained count and id set are stable (a release landing mid-walk would change them).
// 2 probes (a fetch + one confirm) catch a single A->B mutation; 3 catch an A->B->A
// revert too. The probes are cheap (the set already drained on probe 0) and make the
// mid-walk-mutation guard live. A connector that fetches once and trusts the count would
// silently Complete a set that changed under it.
const maxDrainProbes = 3

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (A 429 may carry a Retry-After; if present it is honored, else the
// schedule is capped exponential.)
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes non-200/429 responses.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for the Rhea search endpoint. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its hash
// is stable for the lifetime of the connector.
type Connector struct {
	rest      string // Rhea base, e.g. https://www.rhea-db.org
	doer      httpDoer
	limit     int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the drain limit to [1,maxDrainLimit], and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("rhea: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("rhea: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	lim := int64(s.Pagination.PageSize)
	if lim <= 0 || lim > maxDrainLimit {
		lim = defaultDrainLimit
	}
	return &Connector{
		rest:      rest,
		doer:      doer,
		limit:     lim,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// kv is one ordered query parameter. The slice order is load-bearing for the
// canonical request and for the filter-verification rule walk.
type kv struct {
	K string `json:"k"`
	V string `json:"v"`
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. It
// snapshots the policy at plan time so a stored plan executes EXACTLY as planned.
type planSteps struct {
	// Query is the Rhea free-text `query=` value for a `search`. Empty/absent for
	// get/resolve. A list-all search (no filters) uses "*".
	Query string `json:"query,omitempty"`
	// VerifyParams are the structured, per-row VERIFIABLE filters (status/balanced/
	// transport) the plan encoded, in stable order. Every returned row must satisfy
	// EVERY one of these; a row that does not is extraneous (skipped -> downgrade).
	VerifyParams []kv `json:"verify_params,omitempty"`
	// IDs is the explicit numeric Rhea id list for a `get`/`resolve`. Empty for search.
	IDs []string `json:"ids,omitempty"`
	// Limit / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	Limit     int64 `json:"limit"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the numeric Rhea id list is authoritative (total = len(ids) after
// dedup; each id is fetched via query=RHEA:<id>). A get/resolve naming NO non-empty
// ids is rejected as a 422 here (and again at Retrieve, for a stored replay). For
// search it translates the normalized filters into a Rhea free-text query plus the
// structured verifiable params via the same ordered rule table FilterSemantics
// publishes.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{Limit: c.limit, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		// A get/resolve that names NO non-empty id is unsatisfiable as posed: it must
		// NOT fall through to Retrieve with an empty IDs slice (a replayed empty-ids plan
		// never re-runs Plan), so reject it as a 422 here AND defend it again in Retrieve.
		nonEmpty := 0
		for _, id := range q.IDs {
			if strings.TrimSpace(id) != "" {
				nonEmpty++
			}
		}
		if nonEmpty == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("rhea: plan: %s requires at least one non-empty Rhea id (e.g. RHEA:10280 or 10280)", q.Operation))
		}
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		query, verify, err := buildSearch(q.Filters)
		if err != nil {
			// Caller-fixable: an unknown field, wrong operator, or blank value. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("rhea: plan: %w", err))
		}
		st.Query = query
		st.VerifyParams = verify
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("rhea: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateOffset,
			ReconcileCount: c.reconcile,
			PageSize:       c.limit,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and reconciles per complete-or-fail.
// NewComplete PANICS on count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("rhea: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	limit := st.Limit
	if limit <= 0 || limit > maxDrainLimit {
		limit = c.limit
	}

	// 3-WAY dispatch on the plan's OWN shape, NOT a single len(IDs)>0 test. A STORED/
	// replayed get/resolve plan executes through Retrieve WITHOUT re-running Plan, so the
	// Plan-only empty-ids guard is insufficient: a replayed get plan carrying empty IDs and
	// empty Query/VerifyParams would otherwise fall through to a bare, unfiltered search
	// walk that could Complete for a request that named NO ids. So:
	//   - len(IDs)>0           -> retrieveByID   (a get/resolve)
	//   - else Query!=""       -> retrieveSearch (a free-text / filter-anchored search)
	//   - else (neither)       -> UnsatisfiableQuery (422): a plan that names neither an id
	//                             nor a search query is unsatisfiable AT THE RETRIEVE LAYER
	//                             too, defending the empty-ids replay case.
	switch {
	case len(st.IDs) > 0:
		return c.retrieveByID(gov, st.IDs, st.Reconcile)
	case st.Query != "":
		return c.retrieveSearch(gov, st.Query, st.VerifyParams, limit, st.Reconcile)
	default:
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("rhea: retrieve: plan names neither a Rhea id (get/resolve) nor a search query; nothing to retrieve (e.g. get RHEA:10280, or search query=caffeine)"))
	}
}

// retrieveSearch performs the Rhea search drain. Rhea's JSON search returns the whole
// matching set in one shot up to `limit`; the authoritative total is KNOWN only when a
// response's count < limit (proving the set was fully drained — fewer rows came back
// than were requested). count == limit means Rhea may have silently dropped rows beyond
// the limit, so the total is UNKNOWN and the result downgrades to BestEffort, never a
// false Complete(limit,limit).
//
// To detect a mid-walk source mutation (a release landing between fetches that changes
// the count — the COMPLETE-OR-FAIL contract's "an authoritative total that mutates
// mid-walk downgrades"), the drain does up to maxDrainProbes confirming probes: it
// re-issues the SAME request and requires every probe to report the SAME drained count
// and the SAME id set. A divergent probe count (A->B, or an A->B->A revert across three
// probes) latches totalMutated; a probe whose terminal page reports a KNOWN, different
// count is the trailing-empty-page/total-mutation case. A re-listed id across probes
// latches unstable. This makes all the mandatory mutation guards live and reproducible
// even though a single live fetch is normally enough.
func (c *Connector) retrieveSearch(gov *contract.Governor, query string, verify []kv, limit int64, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws         []contract.RawRecord
		seen         = make(map[string]bool)
		drained      bool  // a probe returned count < limit -> the set is fully drained
		total        int64 // the authoritative total (== first drained count), valid only when drained
		unstable     bool  // an id re-appeared across probes -> unstable enumeration
		totalMutated bool  // a later probe's drained count diverged from the first drained total
		extraneous   bool  // a returned row did NOT satisfy a planned (verifiable) filter
	)

	for probe := 0; probe < maxDrainProbes; probe++ {
		page, perr := c.searchPage(gov, query, verify, limit)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		if page.extraneous {
			// A returned row did not satisfy a planned filter; it was skipped. Latch so the
			// walk downgrades — an extraneous row must never backfill a false Complete.
			extraneous = true
		}
		// count < limit is the ONLY signal Rhea gives that the result set is exhausted.
		// count == limit means there may be more rows the API silently dropped -> the total
		// is UNKNOWN. The count compared is the SERVER's reported count (rows it claims to
		// have returned, BEFORE extraneous filtering), so dropping an extraneous row does not
		// falsely flip us into "drained".
		probeDrained := page.count < limit
		if probe == 0 {
			// The FIRST probe establishes the record set and the candidate total. Subsequent
			// probes only CONFIRM stability — they must not append new ids (that would be an
			// unstable enumeration), so seen is seeded here and re-listing is caught below.
			appendRecords(&raws, seen, page.records, &unstable)
			if probeDrained {
				drained = true
				total = page.count
			}
			if !probeDrained {
				// Not drained on the first probe: the set hit the limit. There is no point
				// confirming an UNKNOWN total — terminate with drained=false.
				break
			}
			continue
		}
		// A CONFIRMING probe. Its count must match the first drained total and it must not
		// surface a NEW id (a re-listed/added id is an unstable enumeration). A probe that
		// does not drain (count == limit) where the first one did is itself a divergence
		// (the set grew past the limit between probes) -> total mutated.
		if !probeDrained || page.count != total {
			totalMutated = true
		}
		for _, rr := range page.records {
			if !seen[rr.SourceAccession] {
				// The confirming probe surfaced an id the first probe did not: the set changed
				// mid-walk. Treat as unstable (a re-listed/added id) AND record it so fetched
				// reflects the true union — but it can never Complete.
				unstable = true
				seen[rr.SourceAccession] = true
				raws = append(raws, rr)
			}
		}
	}

	// The endpoint exposes no stable server order, so impose the ascending NUMERIC id
	// sort client-side (zero-padded key so "9" < "10"): this is the connector's ONLY
	// imposed order. id is the unique SourceAccession, so this is a total order with no
	// tiebreak; the emitted order is reproducible regardless of the server's row order.
	sort.Slice(raws, func(i, j int) bool {
		return numericIDKey(raws[i].SourceAccession) < numericIDKey(raws[j].SourceAccession)
	})

	startEnd := total // valid only when drained; 0 otherwise
	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startEnd,
		RetrievalEndCount:   startEnd,
	}

	fetched := int64(len(raws))
	switch {
	case reconcile && drained && !unstable && !extraneous && !totalMutated && fetched == total:
		// Reconciled: the set drained (total KNOWN), stable, fully enumerated, no extraneous
		// (filter-violating) row, and fetched matches the total. Gate on the plan-snapshotted
		// reconcile (NOT live c.reconcile) so a stored plan replays under the policy it was
		// planned with.
		return rs, contract.NewComplete(fetched, total), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !drained:
		// count == limit: the result set hit the request limit, so Rhea may have silently
		// dropped rows beyond it — the total is UNKNOWN. Never a false Complete(limit,limit).
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: search returned exactly the request limit (%d); the result set was not drained so the total is UNKNOWN — count not reconciled", limit)), nil
	case extraneous:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: upstream returned a row not matching the planned filters (extraneous row skipped); fetched %d matching of reported %d — count not reconciled", fetched, total)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: unstable enumeration (a Rhea id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case totalMutated:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: drained total mutated mid-walk; fetched %d (start %d) — count not reconciled", fetched, total)), nil
	default:
		// fetched != total despite draining: some rows were dropped as extraneous/dupes
		// beyond what the flags captured. Downgrade rather than claim Complete.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: fetched %d of drained total %d — count not reconciled", fetched, total)), nil
	}
}

// retrieveByID fetches each id via query=RHEA:<id>. The deduped id set is the
// authoritative total (len). A 0-result query is a known-missing reaction (skipped).
// A returned body whose own "id" does NOT equal the requested numeric is a
// substituted/merged record and is SKIPPED — it must not backfill the count. A
// missing/skipped/substituted id -> fetched < authoritative -> BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, ids []string, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids)
	if derr != nil {
		// Caller-fixable: a blank/whitespace or malformed get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("rhea: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	raws := make([]contract.RawRecord, 0, len(deduped))
	substituted := false
	for _, id := range deduped {
		page, perr := c.searchPage(gov, "RHEA:"+id, nil, c.limit)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		// Find the body whose own numeric id equals the requested id. A query=RHEA:<id>
		// returns the reaction (count 1) — but VERIFY the body id (a merged/substituted
		// reaction would carry a different id) before counting it. A 0-result query is a
		// known-missing reaction; skip it (downgrades).
		var match *contract.RawRecord
		for i := range page.records {
			if page.records[i].SourceAccession == id {
				match = &page.records[i]
				break
			}
		}
		if match == nil {
			// Either count:0 (missing) or every returned body had a different id
			// (substituted). Distinguish for the reason: a non-empty result with no id match
			// is a substitution.
			if len(page.records) > 0 {
				substituted = true
			}
			continue
		}
		raws = append(raws, *match)
	}

	// Defensive ascending NUMERIC id sort (independent of the request order).
	sort.Slice(raws, func(i, j int) bool {
		return numericIDKey(raws[i].SourceAccession) < numericIDKey(raws[j].SourceAccession)
	})

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: authoritative,
		RetrievalEndCount:   authoritative,
	}

	fetched := int64(len(raws))
	switch {
	case reconcile && fetched == authoritative:
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	case substituted:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: a requested id resolved to a body with a different id (substituted/merged reaction, skipped); fetched %d of %d — count not reconciled", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("rhea: fetched %d of %d requested reactions (some id missing/0-result) — count not reconciled", fetched, authoritative)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession/numeric id) to
// raws, flagging unstable=true if an id re-appears (a re-listed record signals an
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

// pageResult is the decoded view of one /rhea search response: the server-reported
// "count" (== len(results) capped by limit), whether the body parsed, the
// canonicalized per-record bytes (keyed by numeric id, AFTER extraneous filtering),
// and whether any row was dropped as extraneous (filter-violating). The count is
// TRANSIENT for the hash — it drives reconciliation only and is never stored in a
// RawRecord.
type pageResult struct {
	count      int64 // the server's reported count (rows it claims to have returned)
	records    []contract.RawRecord
	extraneous bool
}

// searchPage performs ONE /rhea search GET under a Governor permit, decodes the
// {count, results[]} envelope, canonicalizes each result, and VERIFIES each row
// against the planned verifiable filters (a row that fails any is extraneous: skipped
// and flagged). A non-200 body is NEVER canonicalized into a record.
func (c *Connector) searchPage(gov *contract.Governor, query string, verify []kv, limit int64) (pageResult, error) {
	q := url.Values{}
	q.Set("query", query)
	q.Set("columns", idColumns)
	q.Set("format", "json")
	q.Set("limit", strconv.FormatInt(limit, 10))
	u := c.rest + rheaPath + "?" + q.Encode()

	body, status, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusBadRequest {
		// A 400 is a caller-fixable bad query (Rhea rejected the query=/filter), NOT an
		// outage: surface it as contract.UnsatisfiableQuery so idl.Translate maps it to a
		// 422 ("fix your query") rather than a CodeInternal/500 ("retry"). The body is never
		// canonicalized. c.get already reported OutcomeSuccess (a 400 must not trip the
		// breaker), so this is purely the status->422 classification.
		return pageResult{}, contract.UnsatisfiableQuery(fmt.Errorf("rhea: search: upstream rejected the query (400): %s", strings.TrimSpace(string(body))))
	}
	if status != http.StatusOK {
		// NON-200 NEVER STORED: a non-200 body is never canonicalized into a RawRecord.
		// (A 429 is retried inside c.get; reaching here with a non-200 is an unexpected
		// status the caller treats as a hard error.)
		return pageResult{}, fmt.Errorf("rhea: search: unexpected status %d", status)
	}

	// Decode the {count, results[]} envelope. "count" is taken as a RawMessage and
	// parsed LENIENTLY (a missing/null/non-numeric/negative count is UNKNOWN -> we set
	// it to -1 so it can never look like a valid drained total of 0). UseNumber
	// preserves the items' numeric fidelity.
	var env struct {
		Count   json.RawMessage   `json:"count"`
		Results []json.RawMessage `json:"results"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("rhea: search: decode response: %w", err)
	}

	pr := pageResult{}
	if v, ok := parseCount(env.Count); ok {
		pr.count = v
	} else {
		// An absent/unparseable count is UNKNOWN. Set it to limit so the caller treats the
		// page as NOT drained (never a false Complete(0,0) and never a spurious drain).
		pr.count = limit
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Results))
	for i, raw := range env.Results {
		acc, canonical, cerr := canonicalizeReaction(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("rhea: search: result[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null array element (shouldn't happen) is skipped
		}
		// SEARCH-FILTER VERIFICATION: the row must satisfy EVERY planned verifiable filter
		// (status/balanced/transport). A row that does not is EXTRANEOUS: skip it (never
		// store/count) and latch pr.extraneous so the walk downgrades. This mirrors the
		// by-id body-id check for the search filter fields. We do NOT trust the server to
		// have filtered.
		ok, verr := reactionMatchesFilters(canonical, verify)
		if verr != nil {
			return pageResult{}, fmt.Errorf("rhea: search: result[%d]: %w", i, verr)
		}
		if !ok {
			pr.extraneous = true
			continue
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// get performs one GET under a Governor permit. Rhea specifics: a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// any other non-200 is OutcomeFailed + a hard error (the body is NEVER stored). It
// returns the body bytes and status.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("rhea: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("rhea: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("rhea: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("rhea: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusBadRequest:
			// Caller-fixable bad query (Rhea rejected a malformed query=/filter). NOT an
			// outage — report OutcomeSuccess so the breaker does not trip on a user's
			// malformed request, and return the status (NOT a hard error) so the caller maps
			// it to contract.UnsatisfiableQuery (422). The body is STILL never canonicalized
			// (the caller only reaches canonicalization on a 200).
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusTooManyRequests:
			// Over-rate: throttled + backoff (Retry-After honored if present). A rate limit
			// is NOT an outage, so it is OutcomeThrottled, not OutcomeFailed.
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("rhea: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("rhea: GET %s: upstream %d", u, status)
		default:
			// 404/etc: a non-200 the body must NEVER be stored for. OutcomeFailed +
			// hard error (the caller does not canonicalize a non-200 body).
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("rhea: GET %s: unexpected status %d", u, status)
		}
	}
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

// parseCount parses the Rhea "count" lenient: a missing/null/non-integer/negative
// value yields (0,false) => UNKNOWN. A clean non-negative integer yields (n,true).
func parseCount(raw json.RawMessage) (int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, false
	}
	// Rhea sometimes string-encodes counts in nested blocks; the top-level count is a
	// bare number, but accept a quoted integer defensively.
	s = strings.Trim(s, `"`)
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeReaction extracts the unique numeric Rhea id and re-emits the result
// object with every object's keys recursively sorted (UseNumber so integer-vs-float
// survives), producing byte-identical output for any key-order permutation of the
// same logical reaction. A missing/blank id is a hard error (every result carries
// one; without it the record is unkeyable). A JSON null element returns
// ("", nil, nil) so the caller skips it.
func canonicalizeReaction(raw []byte) (string, []byte, error) {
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
		return "", nil, fmt.Errorf("reaction is not a JSON object")
	}
	id := reactionID(obj)
	if id == "" {
		return "", nil, fmt.Errorf("reaction is missing the unique \"id\" field")
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return id, buf.Bytes(), nil
}

// reactionID reads the bare numeric Rhea id from the result object's "id" field.
// Rhea encodes it as a JSON string ("10280") but a json.Number is accepted
// defensively. A "RHEA:" prefix (shouldn't appear in the JSON body) is stripped so
// the SourceAccession is always the bare numeric.
func reactionID(obj map[string]any) string {
	switch t := obj["id"].(type) {
	case string:
		return normalizeID(t)
	case json.Number:
		return normalizeID(t.String())
	default:
		return ""
	}
}

// normalizeID strips an optional "RHEA:" prefix and surrounding whitespace, leaving
// the bare numeric id.
func normalizeID(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "RHEA:")
	s = strings.TrimPrefix(s, "rhea:")
	return strings.TrimSpace(s)
}

// numericIDKey zero-pads the numeric id to a fixed width so a lexical sort over the
// key is a NUMERIC sort over the id ("9" sorts before "10"). A non-numeric id (it
// shouldn't occur; ids are numeric) falls back to the raw string so the sort is still
// total and deterministic.
func numericIDKey(id string) string {
	if _, err := strconv.ParseInt(id, 10, 64); err != nil {
		return "z:" + id // non-numeric ids sort after numeric ones, deterministically
	}
	const width = 20 // wider than any int64 decimal
	if len(id) >= width {
		return id
	}
	return strings.Repeat("0", width-len(id)) + id
}

// encodeCanonical writes v to buf as deterministic JSON: object keys are sorted
// ascending by their raw string bytes, arrays preserve their element order, and
// scalars are emitted via marshalNoEscape. This is a connector-local,
// dependency-free canonicalizer (intentionally NOT imported across connectors and
// NOT added to engine/).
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
		// HTML-escaping DISABLED so a string value containing <, >, or & (Rhea's
		// htmlequation field is full of them) is preserved verbatim in the canonical Raw.
		// The decoded field value is identical either way, so the logical-record hash is
		// unaffected.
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

// --- filter verification ----------------------------------------------------

// reactionDoc is the typed view over the verifiable, queryable Rhea result fields.
// Decoding into a typed struct (NOT a blind map) means key churn outside these paths
// cannot move verification. The full object is preserved in the canonical Raw.
type reactionDoc struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	Balanced  *bool  `json:"balanced"`
	Transport *bool  `json:"transport"`
}

// reactionMatchesFilters verifies that a canonicalized reaction satisfies EVERY
// planned VERIFIABLE filter param (status/balanced/transport — the fields present on
// each row). The free-text query= is NOT among these (it matches across the
// equation/participants and cannot be verified per-field), so a text-only search does
// not over-reject. An unrecognized param cannot have constrained the upstream query,
// so it is ignored (it cannot prove a row extraneous). A row that fails ANY recognized
// param is extraneous.
func reactionMatchesFilters(canonical []byte, verify []kv) (bool, error) {
	if len(verify) == 0 {
		return true, nil
	}
	var d reactionDoc
	dec := json.NewDecoder(bytes.NewReader(canonical))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return false, fmt.Errorf("decode reaction for filter verification: %w", err)
	}
	for _, p := range verify {
		switch p.K {
		case "status":
			if !strings.EqualFold(d.Status, p.V) {
				return false, nil
			}
		case "balanced":
			want, ok := parseBool(p.V)
			if !ok || d.Balanced == nil || *d.Balanced != want {
				return false, nil
			}
		case "transport":
			want, ok := parseBool(p.V)
			if !ok || d.Transport == nil || *d.Transport != want {
				return false, nil
			}
		default:
			// An unrecognized planned param cannot have constrained the upstream query, so
			// it cannot prove a row extraneous; ignore it (do not falsely downgrade).
		}
	}
	return true, nil
}

// parseBool parses a normalized boolean filter value ("true"/"false", case-insensitive).
func parseBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1", "yes":
		return true, true
	case "false", "0", "no":
		return false, true
	default:
		return false, false
	}
}

// --- Normalize --------------------------------------------------------------

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE reaction paths, carries the verbatim
// canonical Raw as SourceNative, sorts every emitted slice by a Raw-derived numeric
// key, and reads no clock, no map order, and no pagination state. It is 1:1
// record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending NUMERIC id sort so the emitted order is a pure function of the
	// Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool {
		return numericIDKey(sorted[i].SourceAccession) < numericIDKey(sorted[j].SourceAccession)
	})

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		var d struct {
			ID           string `json:"id"`
			Equation     string `json:"equation"`
			HTMLEquation string `json:"htmlequation"`
			Status       string `json:"status"`
			Comment      string `json:"comment"`
			Balanced     *bool  `json:"balanced"`
			Transport    *bool  `json:"transport"`
		}
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("rhea: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"rhea_id":      "RHEA:" + rr.SourceAccession,
			"equation":     emptyToNil(d.Equation),
			"htmlequation": emptyToNil(d.HTMLEquation),
			"status":       emptyToNil(d.Status),
			"comment":      emptyToNil(d.Comment),
			"balanced":     boolOrNil(d.Balanced),
			"transport":    boolOrNil(d.Transport),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// A reaction carries no genomic coordinates and no measured physical quantity
			// (the stoichiometry lives inside the equation string, not as a unit-bearing
			// number), so Assembly/Units/Ambiguities are intentionally empty.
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
// function of the canonicalized Raw bodies. Rhea's search rows carry no per-record
// release field, so the watermark is a digest over the id-sorted
// "<id>\n<sha256(raw)>\n" lines. It reads no clock and no map order, so the snapshot
// SourceVersion Verify re-derives from the stored bytes is stable. An empty set
// yields "".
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
	sort.Slice(es, func(i, j int) bool { return numericIDKey(es[i].id) < numericIDKey(es[j].id) })
	var buf []byte
	for _, e := range es {
		buf = append(buf, []byte(e.id+"\n")...)
		buf = append(buf, []byte(e.digest+"\n")...)
	}
	return canon.HashBytes(buf)
}

// dedupNonEmpty de-duplicates the get/resolve id list (first-seen order), normalizes
// each to the bare numeric (stripping a "RHEA:" prefix), and rejects a blank or
// malformed (non-numeric) id loudly. A caller repeating an id is benign — collapsed
// silently so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := normalizeID(raw)
		if id == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty Rhea id (e.g. RHEA:10280 or 10280)")
		}
		// A Rhea id is purely numeric; a non-numeric id is a malformed, caller-fixable
		// request, not a missing record. Reject it as a 422 rather than issuing a doomed
		// query that would just return 0 results.
		if _, err := strconv.ParseInt(id, 10, 64); err != nil {
			return nil, fmt.Errorf("get/resolve id %q is malformed: a Rhea id is numeric (e.g. RHEA:10280)", raw)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out, nil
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

// --- search construction ----------------------------------------------------

// buildSearch translates the normalized filters into a Rhea free-text `query=` value
// plus the ORDERED set of structured VERIFIABLE params (status/balanced/transport).
// The Rhea search endpoint exposes ONE free-text query plus a handful of structured
// facets; this maps the supported normalized fields onto them via the same ordered
// rule table FilterSemantics publishes. Zero filters is a valid LIST-ALL search
// (query="*"); an unknown field, a wrong operator, or a blank value are HARD errors so
// a caller's filter is never silently dropped.
func buildSearch(filters []contract.Filter) (string, []kv, error) {
	if len(filters) == 0 {
		return "*", nil, nil // list-all
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	var (
		query  string
		verify []kv
	)
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", nil, fmt.Errorf("rhea: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", nil, fmt.Errorf("rhea: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return "", nil, fmt.Errorf("rhea: filter field %q requires a non-empty value", f.Field)
		}
		switch r.Param {
		case "query":
			if query != "" {
				return "", nil, fmt.Errorf("rhea: search supports at most one free-text query filter; got a second (%q)", f.Field)
			}
			query = f.Value
		case "status", "balanced", "transport":
			// A structured facet: validate booleans up front (a non-bool balanced/transport
			// is caller-fixable) and add it to BOTH the query (so the server narrows) and the
			// verify list (so each row is checked).
			if r.Param == "balanced" || r.Param == "transport" {
				if _, ok := parseBool(f.Value); !ok {
					return "", nil, fmt.Errorf("rhea: filter field %q requires a boolean value (true/false); got %q", f.Field, f.Value)
				}
			}
			verify = append(verify, kv{K: r.Param, V: f.Value})
		}
	}
	if query == "" {
		// A facet-only search (e.g. status=approved) still needs a query= value; "*" lists
		// all and the facets are enforced by the row-level verification.
		query = "*"
	}
	return query, verify, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a Rhea
// search parameter. The slice order is load-bearing: the semantics Hash is computed
// over json.Marshal of the ordered slice, NEVER a Go map (which would leak iteration
// order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Param string `json:"param"` // Rhea search parameter the field maps to
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal.
//   - query: the free-text search (matches the reaction equation/participants).
//   - status/balanced/transport: structured, per-row-VERIFIABLE facets.
func defaultRules() []rule {
	return []rule{
		{Field: "query", Op: "eq", Param: "query", Type: "string"},
		{Field: "equation", Op: "eq", Param: "query", Type: "string"},
		{Field: "status", Op: "eq", Param: "status", Type: "string"},
		{Field: "balanced", Op: "eq", Param: "balanced", Type: "boolean"},
		{Field: "transport", Op: "eq", Param: "transport", Type: "boolean"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the Rhea web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("rhea: marshal semantics rules: %v", err))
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
