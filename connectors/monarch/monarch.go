// Package monarch is the Monarch Initiative (api-v3.monarchinitiative.org) connector
// for the "associations" domain over the knowledge-graph REST API v3. It exposes
// two record archetypes through one connector:
//
//   - ASSOCIATION records (the default `search`): gene-phenotype, disease-phenotype,
//     gene-disease, etc. edges from /v3/api/association, filtered by an entity id
//     (subject/object/entity) plus optional predicate/category. The endpoint returns
//     the offset/limit envelope {limit, offset, total, items[]} with an AUTHORITATIVE
//     BODY total, so this is an offset/page archetype (closest siblings: openfda,
//     pubchem, cbioportal). SourceAccession = the association's unique, stable
//     "id" (a "uuid:..." string).
//   - ENTITY records (`get`/`resolve`): /v3/api/entity/{id} per id (a MONDO/HP/
//     NCBIGene/... node: disease, phenotype, gene, ...). SourceAccession = the
//     entity's canonical "id".
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Monarch-specific deltas:
//
//   - Total: the association envelope's BODY "total" field is authoritative (like
//     openFDA's meta.results.total). It is read ONLY to drive reconciliation; it is a
//     scalar, never hashed, never stored in a RawRecord (HASH PURITY). An absent/
//     unparseable/negative total is UNKNOWN (never 0), so we never falsely
//     Complete(0,0). A known-zero total with an empty items page is an honest
//     Complete(0,0).
//
//   - IMPOSED SORT: the /association endpoint exposes NO server-side sort parameter,
//     so there is NO server total order to force. The connector imposes the order
//     ENTIRELY client-side: an ascending sort by the unique association "id" before
//     emit AND in Normalize (contract point 3 explicitly permits a client-side sort
//     over a Raw-derived key). "id" is unique, so this is a total order with no
//     tiebreak, and the page walk + emit order are reproducible regardless of the
//     server's (unspecified) row order. The pages are de-duplicated by id, so an
//     out-of-order or boundary-overlapping page never double-counts or reorders.
//
//   - Pagination: offset/limit over items[]. The walk DRAINS the offset to
//     exhaustion (an empty/short items page, or fetched-past-the-reported-total) and
//     never stops early at len>=total — so an under-reported total or an A->B->A
//     total mutation on a page past the reported total is surfaced, not hidden.
//
//   - COMPLETE-OR-FAIL: a search is Complete only when reconcile is on, the body
//     total was known and STABLE across every items-bearing page, no association id
//     was re-listed, and fetched == total. Any shortfall, an unknown/mutated total
//     (A->B->A caught), or a re-listed id -> BestEffort with a specific reason.
//     NewComplete PANICS on count!=authoritative, so the guards in Retrieve are
//     load-bearing.
//
//   - get/resolve: GET /v3/api/entity/{id} per deduped id; authoritative =
//     len(distinct ids). Monarch returns a 200 BODY whose own "id" may DIFFER from
//     the requested id when an xref/alias/merged id is supplied (e.g. requesting
//     OMIM:143100 yields a body whose canonical id is not OMIM:143100) — a
//     substituted/redirected body. We VERIFY each returned body's own id equals the
//     requested id and SKIP a mismatch (it must not backfill the count); a 404 is a
//     known-missing entity (skipped); a non-200 body is never canonicalized into a
//     RawRecord. A missing/skipped id -> fetched < authoritative -> BestEffort.
//
//     CONSERVATIVE LIMITATION (acc!=id, determinism-SAFE, network-gated TODO): this
//     acc!=id skip is the determinism-SAFE choice — it can only ever UNDER-claim (downgrade
//     to BestEffort), never false-Complete. But it has a known conservative cost: IF Monarch's
//     /entity/{id} legitimately canonicalizes an xref/alias input to a DIFFERENT canonical
//     node id (e.g. an alias that resolves to its primary node), a valid alias lookup
//     downgrades to BestEffort instead of Complete. Whether Monarch actually does this is
//     UNCONFIRMED (network-gated). We deliberately keep the safe behavior and add NO
//     speculative alias-mapping logic; this posture should be reconfirmed against live Monarch
//     /entity behavior (a BioRetrievalBench follow-up) before any relaxation.
//
//   - Canonicalized Raw: each record's verbatim bytes are re-serialized with
//     recursively sorted keys (UseNumber, preserving integer-vs-float) before
//     storage, so nested-object key order cannot churn the snapshot/hash.
//
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (Retry-After honored if
//     present); 404 -> known-zero/known-missing; any other 5xx -> OutcomeFailed +
//     hard error.
//
//   - Auth: none (the public Monarch API requires no key).
//
//   - License: Monarch AGGREGATES many upstream sources (MONDO is CC-BY-4.0, HPOA,
//     OMIM-derived annotations, etc.) with heterogeneous redistribution terms. We are
//     CONSERVATIVE: redistribute:false => Posture IndexProxy, with an attribution
//     string embedded. See specs/monarch.yaml for the full rationale.
package monarch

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
const sourceID = "monarch"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "associations/1.0.0"

// associationPath is the Monarch association list endpoint, relative to the rest base.
const associationPath = "/v3/api/association"

// entityPath is the Monarch entity-by-id endpoint prefix, relative to the rest base.
const entityPath = "/v3/api/entity"

// maxLimit clamps the association `limit=` page size. Monarch accepts a generous
// page size; clamp so a misconfigured spec cannot request an absurd page while still
// allowing a single-page walk of a typical association set (usually < a few thousand
// edges per entity).
const maxLimit int64 = 500

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (total huge, pages never empty) cannot loop forever.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (Monarch 429 may carry a Retry-After; if present it is honored, else the
// schedule is capped exponential.)
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys
// fixtures by method+URL and synthesizes 404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for Monarch. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for the
// lifetime of the connector.
type Connector struct {
	rest      string // Monarch base, e.g. https://api-v3.monarchinitiative.org
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It reads
// the rest endpoint base, clamps the page size to [1,maxLimit], and precomputes the
// filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("monarch: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("monarch: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxLimit {
		ps = maxLimit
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
	// AssocParams is the ORDERED list of association query params (subject/object/
	// entity/predicate/category/...) for a `search`. Empty for get/resolve. The slice
	// preserves the rule-table order so the encoded query is deterministic.
	AssocParams []kv `json:"assoc_params,omitempty"`
	// IDs is the explicit entity id list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// kv is one ordered association query parameter (param name -> value).
type kv struct {
	K string `json:"k"`
	V string `json:"v"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the entity id list is authoritative (total = len(ids) after dedup;
// each id is fetched via /entity/{id}). For search it translates the normalized
// filters into an ORDERED set of association query params via the same rule table
// FilterSemantics publishes. There is no server sort to inject (the endpoint exposes
// none); the imposed order is the client-side id sort applied in Retrieve.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		// A get/resolve that names NO ids is unsatisfiable as posed: it must NOT fall
		// through to Retrieve with an empty IDs slice (where len(st.IDs)==0 would route to
		// retrieveSearch with empty AssocParams and a bare, unfiltered /association walk
		// that could Complete(1,1) for a request that named no ids). Reject it as a 422 so
		// the caller fixes the query, mirroring dedupNonEmpty's blank-id guard. (Trim each
		// id so a list of only-whitespace ids is also rejected here.)
		nonEmpty := 0
		for _, id := range q.IDs {
			if strings.TrimSpace(id) != "" {
				nonEmpty++
			}
		}
		if nonEmpty == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("monarch: plan: %s requires at least one non-empty entity id (e.g. MONDO:0007739, HP:0000118, NCBIGene:1234)", q.Operation))
		}
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		params, err := buildAssocParams(q.Filters)
		if err != nil {
			// Caller-fixable: a missing entity anchor, unknown field, wrong operator, or
			// blank value. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("monarch: plan: %w", err))
		}
		st.AssocParams = params
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("monarch: plan: marshal steps: %w", err)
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
// count reconciliation, honoring complete-or-fail. NewComplete PANICS on
// count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("monarch: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxLimit {
		pageSize = c.pageSize
	}

	// 3-WAY dispatch on the plan's OWN shape, NOT a single len(IDs)>0 test. A STORED/
	// replayed get/resolve plan executes through Retrieve WITHOUT re-running Plan, so the
	// Plan-only empty-ids guard is insufficient: a replayed get plan carrying empty IDs and
	// empty AssocParams ({"ids":[],"assoc_params":[],...}) would otherwise fall through to
	// retrieveSearch with NO params and trigger a bare, unfiltered /association walk that can
	// Complete(1,1) for a request that named NO ids. So:
	//   - len(IDs)>0           -> retrieveByID   (a get/resolve)
	//   - else len(params)>0   -> retrieveSearch (a filter-anchored search)
	//   - else (neither)       -> UnsatisfiableQuery (422): a plan that names neither an id
	//                             nor a search filter is unsatisfiable AT THE RETRIEVE LAYER
	//                             too, defending the empty-ids/empty-params replay case that
	//                             never re-runs Plan.
	switch {
	case len(st.IDs) > 0:
		return c.retrieveByID(gov, st.IDs, st.Reconcile)
	case len(st.AssocParams) > 0:
		return c.retrieveSearch(gov, st.AssocParams, pageSize, st.Reconcile)
	default:
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("monarch: retrieve: plan names neither an entity id (get/resolve) nor an association filter (search); nothing to retrieve (e.g. get MONDO:0007739, or search subject=MONDO:0007739)"))
	}
}

// retrieveSearch walks /association by offset/limit, reconciling the fetched count
// against the body `total`. There is no server sort, so the records are sorted
// ascending by the unique association id before emit (the imposed order).
func (c *Connector) retrieveSearch(gov *contract.Governor, params []kv, pageSize int64, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown           bool
		unstable             bool  // an association id re-appeared across pages -> unstable enumeration
		totalMutated         bool  // ANY items-bearing page after page 0 diverged from page 0's total (A->B->A still caught)
		mutatedTo            int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		extraneous           bool  // a returned association did NOT satisfy a planned filter (skipped; must not Complete)
	)
	// trackTotal latches a whole-walk divergence as it is OBSERVED on any items-bearing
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
					mutatedTo = -1
				}
			}
		}
	}

	pages := 0
	for offset := int64(0); ; offset += pageSize {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		page, perr := c.associationPage(gov, params, offset, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if page.extraneous {
			// A returned row did not satisfy a planned filter; it was skipped upstream. Latch
			// so the walk downgrades — an extraneous row must never backfill a false Complete.
			extraneous = true
		}
		if offset == 0 {
			// The FIRST page's body total is the authoritative total; it anchors BOTH
			// start and end (so a known-zero first page is Complete(0,0), not an
			// unknown-end downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
		}
		if len(page.records) == 0 {
			// An empty items page terminates the offset walk. Its echoed total is NOT a
			// usable continuation for the end-total (that stays at the last items-bearing
			// page's value), BUT the whole-walk total-stability latch MUST still observe a
			// KNOWN, DIVERGENT total reported on this terminal page: a count that mutates
			// and is reported ONLY on the trailing empty page (e.g. page0 200 total=2 with
			// 2 rows, drain page 200 total=3 with 0 rows) would otherwise be missed and the
			// walk would falsely Complete(2,2). So latch totalMutated when the terminal
			// page's total is KNOWN and differs from startTotal.
			//
			// We deliberately do NOT latch on an UNKNOWN terminal total here (unlike the
			// record-bearing trackTotal): a 404 (or any past-the-end) page is the HONEST
			// way the walk terminates and carries no authoritative total by design — its
			// absence is not a mutation. Only a KNOWN total that disagrees is the bug.
			if offset != 0 && page.totalKnown && startKnown && page.total != startTotal {
				if !totalMutated {
					totalMutated = true
					mutatedTo = page.total
				}
			}
			break
		}
		if offset != 0 {
			// Latch a whole-walk divergence as it is observed on an items-bearing page
			// (A->B->A caught). The terminal empty page is ALSO checked (above, before the
			// break) so a total that mutates only on the trailing empty page is caught too.
			trackTotal(page)
		}
		endTotal = page.total
		appendRecords(&raws, seen, page.records, &unstable)
		// We deliberately do NOT stop early at len(raws) >= total: the offset is DRAINED
		// to exhaustion (an empty/short page). An under-reported total that a later
		// items-bearing page exceeds — or an A->B->A total mutation on a page past the
		// reported total — would be missed by a len>=total early stop and falsely
		// Complete; draining surfaces the extra record as fetched != total -> BestEffort
		// and runs trackTotal over every page.
		if int64(len(page.records)) < pageSize {
			// A short page (fewer than the requested limit) means the offset is exhausted:
			// there is no further page to fetch. This terminates the walk WITHOUT relying
			// on the (possibly wrong) total.
			break
		}
	}

	// The /association endpoint has no server sort, so impose the ascending id sort
	// client-side: this is the connector's ONLY imposed order. id is the unique
	// SourceAccession, so this is a total order with no tiebreak; the emitted order is
	// reproducible regardless of the server's row order.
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
	case reconcile && startKnown && !unstable && !extraneous && stableTotal && fetched == startTotal:
		// Reconciled: total known, stable, fully enumerated, no extraneous (filter-violating)
		// row, fetched matches it. Gate on the plan-snapshotted reconcile (NOT live c.reconcile)
		// so a stored plan replays under the policy it was planned with.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case extraneous:
		// An upstream row did not satisfy a planned filter (wrong subject/object/predicate/
		// category/...); it was skipped and must not backfill a false Complete.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: upstream returned an association not matching the planned filters (extraneous row skipped); fetched %d matching of reported %d — count not reconciled", fetched, startTotal)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: association total absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: unstable enumeration (an association id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: association total mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// retrieveByID fetches /entity/{id} per deduped id. The deduped id set is the
// authoritative total (len). A 404 is a known-missing entity (skipped). A 200 body
// whose own canonical id does NOT equal the requested id is a substituted/redirected
// record (an xref/alias/merge) and is SKIPPED — it must not backfill the count. A
// missing/skipped id -> fetched < authoritative -> BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, ids []string, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids)
	if derr != nil {
		// Caller-fixable: a blank/whitespace get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("monarch: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	raws := make([]contract.RawRecord, 0, len(deduped))
	for _, id := range deduped {
		body, status, err := c.entityByID(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status != http.StatusOK {
			// 404 (known-missing) or any other non-200: never canonicalize an error body
			// into a RawRecord. Skip; fetched < authoritative downgrades below.
			continue
		}
		acc, canonical, cerr := canonicalizeEntity(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("monarch: get %q: %w", id, cerr)
		}
		if acc != id {
			// The returned body's own canonical id differs from the requested id (a
			// substituted/redirected/merged record, e.g. an xref id resolving to a
			// different canonical node). It must NOT backfill the count for the requested
			// id, so skip it; fetched < authoritative downgrades to BestEffort.
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Defensive ascending id sort so emit order never depends on the request order.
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
	case reconcile && fetched == authoritative:
		return rs, contract.NewComplete(fetched, authoritative), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("monarch: fetched %d of %d requested entities (some 404/missing or id-substituted) — count not reconciled", fetched, authoritative)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession/association id) to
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

// pageResult is the decoded view of one /association page: the authoritative body
// total, whether it was present/parseable, and the canonicalized per-record bytes
// (already projected to RawRecords keyed by association id). The total is a scalar
// used only to reconcile; it is never hashed or stored in a RawRecord.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	// extraneous is set when a returned association did NOT satisfy EVERY planned filter
	// (e.g. the body echoed a row whose subject differs from the requested subject anchor).
	// Such a row is an extraneous record: it is SKIPPED (never stored/counted), and this
	// flag latches so retrieveSearch downgrades to BestEffort — an extraneous row must
	// never backfill a missing matching row into a false Complete.
	extraneous bool
}

// associationPage performs ONE offset/limit /association GET under a Governor permit.
// A 404 is an honest empty page (the API may use 404); the total stays UNKNOWN there.
func (c *Connector) associationPage(gov *contract.Governor, params []kv, offset, limit int64) (pageResult, error) {
	q := url.Values{}
	for _, p := range params {
		q.Set(p.K, p.V)
	}
	q.Set("offset", strconv.FormatInt(offset, 10))
	q.Set("limit", strconv.FormatInt(limit, 10))
	u := c.rest + associationPath + "?" + q.Encode()

	body, status, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusNotFound {
		// Honest empty page. Total stays UNKNOWN (the body, if any, is not parsed).
		return pageResult{}, nil
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("monarch: association: unexpected status %d", status)
	}

	// Decode the {limit, offset, total, items[]} envelope. The total is taken as a
	// RawMessage and parsed LENIENTLY: a missing, null, non-numeric, fractional, or
	// negative total maps to UNKNOWN (never 0 and never a hard error), so a malformed
	// total can never produce a false Complete(0,0) nor fail the whole retrieval — it
	// just downgrades to BestEffort. UseNumber preserves the items' numeric fidelity.
	var env struct {
		Total json.RawMessage   `json:"total"`
		Items []json.RawMessage `json:"items"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("monarch: association: decode response: %w", err)
	}

	pr := pageResult{}
	if v, ok := parseTotal(env.Total); ok {
		pr.total, pr.totalKnown = v, true
	}

	pr.records = make([]contract.RawRecord, 0, len(env.Items))
	for i, raw := range env.Items {
		acc, canonical, cerr := canonicalizeAssociation(raw)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("monarch: association: item[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null items element (shouldn't happen) is skipped
		}
		// VERIFY the returned association actually satisfies EVERY planned filter (the same
		// fields the plan encoded: subject/object/entity anchor + predicate/category/...).
		// The /association body may echo a row that does NOT match the requested filter
		// (e.g. query subject=MONDO:0007739 but a returned row's subject=MONDO:OTHER). Such
		// an extraneous row must NEVER be stored or counted: it would backfill a missing
		// matching row into a false Complete. Skip it and latch pr.extraneous so the walk
		// downgrades to BestEffort. (Mirrors the get-path acc!=id substituted-record guard.)
		ok, verr := associationMatchesFilters(canonical, params)
		if verr != nil {
			return pageResult{}, fmt.Errorf("monarch: association: item[%d]: %w", i, verr)
		}
		if !ok {
			pr.extraneous = true
			continue
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}
	return pr, nil
}

// associationMatchesFilters verifies that a canonicalized association satisfies EVERY
// planned filter param. It decodes only the projected, queryable fields the plan can
// encode (subject/object/entity anchor, predicate, category, subject_category,
// object_category, primary_knowledge_source) and compares each requested value against
// the corresponding field. The `entity` anchor is special: Monarch's entity= param
// means "this id appears as EITHER the subject OR the object", so a row matches when the
// value equals subject OR object. An unrecognized param (none today, but defensive) is
// ignored rather than treated as a mismatch (it cannot have constrained the upstream
// query, so it cannot prove a row extraneous). A row that fails ANY recognized param is
// extraneous.
func associationMatchesFilters(canonical []byte, params []kv) (bool, error) {
	if len(params) == 0 {
		return true, nil
	}
	var d assocDoc
	dec := json.NewDecoder(bytes.NewReader(canonical))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return false, fmt.Errorf("decode association for filter verification: %w", err)
	}
	for _, p := range params {
		switch p.K {
		case "subject":
			if d.Subject != p.V {
				return false, nil
			}
		case "object":
			if d.Object != p.V {
				return false, nil
			}
		case "entity":
			// entity= matches a row where the id is the subject OR the object.
			if d.Subject != p.V && d.Object != p.V {
				return false, nil
			}
		case "predicate":
			if d.Predicate != p.V {
				return false, nil
			}
		case "category":
			if d.Category != p.V {
				return false, nil
			}
		case "subject_category":
			if d.SubjectCategory != p.V {
				return false, nil
			}
		case "object_category":
			if d.ObjectCategory != p.V {
				return false, nil
			}
		case "primary_knowledge_source":
			if d.PrimaryKnowledgeSource != p.V {
				return false, nil
			}
		default:
			// An unrecognized planned param cannot have constrained the upstream query, so
			// it cannot prove a row extraneous; ignore it (do not falsely downgrade).
		}
	}
	return true, nil
}

// entityByID performs ONE /entity/{id} GET under a Governor permit. The verbatim body
// bytes (canonicalized by the caller) are the RawRecord payload. A non-200 returns
// (body, status, nil) so the caller skips it; the body is never canonicalized.
func (c *Connector) entityByID(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + entityPath + "/" + url.PathEscape(id)
	body, status, err := c.get(gov, u)
	if err != nil {
		return nil, status, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. Monarch specifics: a 404 is reported
// success (a known-zero/known-missing signal, not an outage); a 429 is
// OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// any other 5xx is OutcomeFailed. It returns the body and status.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("monarch: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("monarch: GET %s: build request: %w", u, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("monarch: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("monarch: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Missing/zero result: not an error, a known-zero/known-missing signal.
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusBadRequest:
			// A 400 is CALLER-fixable, not an upstream outage: Monarch rejected the request as
			// malformed — a malformed-but-nonblank entity id, or an association filter value
			// Plan accepted that the endpoint considers invalid. Surface it as an
			// UnsatisfiableQuery (=> 422) so the agent fixes the query, NOT as an OutcomeFailed
			// hard 500-class error that reads "transient — retry" and trips the breaker. Report
			// the Governor outcome as SUCCESS (a rejected request is not an outage / breaker
			// trip). Both callers (entity get + association walk) propagate this err, so it
			// reaches the engine as a 422 rather than a silent skip or a hard fault.
			report(contract.OutcomeSuccess, 0)
			return nil, status, contract.UnsatisfiableQuery(fmt.Errorf("monarch: GET %s: upstream rejected the request as malformed (400)", u))
		case status == http.StatusTooManyRequests:
			// Monarch over-rate: throttled + backoff (Retry-After honored if present).
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("monarch: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("monarch: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("monarch: GET %s: unexpected status %d", u, status)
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

// parseTotal parses the association envelope's "total" RawMessage into a non-negative
// int64. It is deliberately STRICT-then-lenient: a missing/null/empty token, a
// non-integer (string, float, object), or a negative value all yield (0,false) =>
// UNKNOWN — never a spurious 0, never a hard error. This is the central determinism
// guard: a garbage total can only ever DOWNGRADE to BestEffort, never falsely
// Complete(_,0) and never abort the retrieval.
func parseTotal(raw json.RawMessage) (int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeAssociation extracts the unique association id and re-emits the object
// with every object's keys recursively sorted. A missing/blank id is a hard error
// (every association carries one; without it the record is unkeyable). A JSON null
// element returns ("", nil, nil) so the caller skips it.
func canonicalizeAssociation(raw []byte) (string, []byte, error) {
	return canonicalizeKeyed(raw, "id", "association")
}

// canonicalizeEntity extracts the canonical entity id and re-emits the object with
// every object's keys recursively sorted. A missing/blank id is a hard error.
func canonicalizeEntity(raw []byte) (string, []byte, error) {
	return canonicalizeKeyed(raw, "id", "entity")
}

// canonicalizeKeyed decodes one object (UseNumber so integer-vs-float survives),
// extracts the string value at idKey as the SourceAccession, and re-emits the object
// with every object's keys recursively sorted — producing byte-identical output for
// any key-order permutation of the same logical record. A missing/blank id, or a
// non-object body, is a hard error. A JSON null returns ("", nil, nil) (skipped).
func canonicalizeKeyed(raw []byte, idKey, what string) (string, []byte, error) {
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
		return "", nil, fmt.Errorf("%s is not a JSON object", what)
	}
	id, _ := obj[idKey].(string)
	if strings.TrimSpace(id) == "" {
		return "", nil, fmt.Errorf("%s is missing the unique %q field", what, idKey)
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return id, buf.Bytes(), nil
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

// assocDoc is the typed view over the STABLE Monarch association paths. Decoding into
// a typed struct (NOT a blind map) means key churn outside these paths cannot move the
// logical-record hash. The verbatim canonical Raw (which is hashed) carries the full
// object; these are the projected, queryable fields.
type assocDoc struct {
	ID                     string   `json:"id"`
	Category               string   `json:"category"`
	Predicate              string   `json:"predicate"`
	Subject                string   `json:"subject"`
	SubjectLabel           string   `json:"subject_label"`
	SubjectCategory        string   `json:"subject_category"`
	SubjectNamespace       string   `json:"subject_namespace"`
	SubjectTaxon           string   `json:"subject_taxon"`
	SubjectTaxonLabel      string   `json:"subject_taxon_label"`
	Object                 string   `json:"object"`
	ObjectLabel            string   `json:"object_label"`
	ObjectCategory         string   `json:"object_category"`
	ObjectNamespace        string   `json:"object_namespace"`
	Negated                *bool    `json:"negated"`
	PrimaryKnowledgeSource string   `json:"primary_knowledge_source"`
	AggregatorKnowledge    []string `json:"aggregator_knowledge_source"`
	KnowledgeLevel         string   `json:"knowledge_level"`
	AgentType              string   `json:"agent_type"`
	Publications           []string `json:"publications"`
	HasEvidence            []string `json:"has_evidence"`
	FrequencyQualifier     string   `json:"frequency_qualifier"`
	OnsetQualifier         string   `json:"onset_qualifier"`
	SexQualifier           string   `json:"sex_qualifier"`
}

// entityDoc is the typed view over the STABLE Monarch entity paths.
type entityDoc struct {
	ID           string   `json:"id"`
	Category     string   `json:"category"`
	Name         string   `json:"name"`
	FullName     string   `json:"full_name"`
	Symbol       string   `json:"symbol"`
	Description  string   `json:"description"`
	Namespace    string   `json:"namespace"`
	InTaxon      string   `json:"in_taxon"`
	InTaxonLabel string   `json:"in_taxon_label"`
	Xref         []string `json:"xref"`
	Synonym      []string `json:"synonym"`
	Provided     string   `json:"provided_by"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE paths, carries the verbatim canonical
// Raw as SourceNative, sorts the emitted slice by the Raw-derived id, and reads no
// clock, no map order, and no pagination state. It is 1:1 record-count-preserving.
//
// A single record may be an ASSOCIATION (carries a "predicate"/"subject"/"object") or
// an ENTITY (a node). The two are disambiguated by the presence of a "predicate" key
// in the canonical Raw; both project a small, stable field set plus the verbatim Raw.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending id sort so the emitted order is a pure function of the
	// Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		fields, err := normalizeOne(rr.Raw, rr.SourceAccession)
		if err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("monarch: normalize %q: %w", rr.SourceAccession, err)
		}
		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Association/entity records carry no measured physical quantities to
			// unit-stamp (predicates, identifiers, labels), so Units is intentionally empty.
		})
	}
	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: schemaVersion,
		Provenance:    contract.NormalizationProvenance{},
	}, nil
}

// normalizeOne projects ONE canonical Raw into the normalized field map, choosing the
// association vs entity projection by the presence of a "predicate" key.
func normalizeOne(raw []byte, acc string) (map[string]any, error) {
	// Cheap discriminator: an association carries a "predicate"; an entity does not.
	var probe struct {
		Predicate *string `json:"predicate"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, fmt.Errorf("probe record kind: %w", err)
	}
	if probe.Predicate != nil {
		return normalizeAssociation(raw)
	}
	return normalizeEntity(raw)
}

func normalizeAssociation(raw []byte) (map[string]any, error) {
	var d assocDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_kind":              "association",
		"id":                       d.ID,
		"category":                 emptyToNil(d.Category),
		"predicate":                emptyToNil(d.Predicate),
		"subject":                  emptyToNil(d.Subject),
		"subject_label":            emptyToNil(d.SubjectLabel),
		"subject_category":         emptyToNil(d.SubjectCategory),
		"subject_namespace":        emptyToNil(d.SubjectNamespace),
		"subject_taxon":            emptyToNil(d.SubjectTaxon),
		"subject_taxon_label":      emptyToNil(d.SubjectTaxonLabel),
		"object":                   emptyToNil(d.Object),
		"object_label":             emptyToNil(d.ObjectLabel),
		"object_category":          emptyToNil(d.ObjectCategory),
		"object_namespace":         emptyToNil(d.ObjectNamespace),
		"negated":                  boolOrNil(d.Negated),
		"primary_knowledge_source": emptyToNil(d.PrimaryKnowledgeSource),
		"knowledge_level":          emptyToNil(d.KnowledgeLevel),
		"agent_type":               emptyToNil(d.AgentType),
		"frequency_qualifier":      emptyToNil(d.FrequencyQualifier),
		"onset_qualifier":          emptyToNil(d.OnsetQualifier),
		"sex_qualifier":            emptyToNil(d.SexQualifier),
	}
	addStrings(fields, "aggregator_knowledge_source", d.AggregatorKnowledge)
	addStrings(fields, "publications", d.Publications)
	addStrings(fields, "has_evidence", d.HasEvidence)
	return fields, nil
}

func normalizeEntity(raw []byte) (map[string]any, error) {
	var d entityDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_kind":    "entity",
		"id":             d.ID,
		"category":       emptyToNil(d.Category),
		"name":           emptyToNil(d.Name),
		"full_name":      emptyToNil(d.FullName),
		"symbol":         emptyToNil(d.Symbol),
		"description":    emptyToNil(d.Description),
		"namespace":      emptyToNil(d.Namespace),
		"in_taxon":       emptyToNil(d.InTaxon),
		"in_taxon_label": emptyToNil(d.InTaxonLabel),
		"provided_by":    emptyToNil(d.Provided),
	}
	addStrings(fields, "xref", d.Xref)
	addStrings(fields, "synonym", d.Synonym)
	return fields, nil
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE, order-stable
// function of the canonicalized Raw bodies. Monarch carries a global release version
// (via /v3/api/version), but to keep the watermark a deterministic function of the
// STORED bytes (so Verify re-derives it without a second network call), it is a digest
// over the id-sorted "id\n<sha256(raw)>\n" lines. It reads no clock and no map order.
// An empty set yields "".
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

// dedupNonEmpty de-duplicates the get/resolve id list (first-seen order) and rejects a
// blank/whitespace id loudly. A caller repeating an id is benign — collapsed silently
// so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty entity id (e.g. MONDO:0007739, HP:0000118, NCBIGene:1234)")
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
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

// addStrings adds a []string field only when non-empty (a missing array is absent, not
// an empty []). Element order is preserved (it is meaningful data).
func addStrings(fields map[string]any, key string, vals []string) {
	if len(vals) == 0 {
		return
	}
	fields[key] = append([]string(nil), vals...)
}

// --- association-param construction -----------------------------------------

// buildAssocParams translates the normalized filters into an ORDERED set of
// association query params using the same rule table FilterSemantics publishes. A
// search MUST anchor on at least one ENTITY id (subject, object, or entity) so the
// walk is bounded and the body total is meaningful; a bare predicate/category filter
// with no entity anchor is rejected (a whole-KG walk is not a supported query). An
// unknown field, a wrong operator, or a blank value are HARD errors so a caller's
// filter is never silently dropped. The output order follows the rule table (frozen),
// so the encoded query is deterministic.
func buildAssocParams(filters []contract.Filter) ([]kv, error) {
	if len(filters) == 0 {
		return nil, fmt.Errorf("monarch: association search requires at least one filter (anchor on subject/object/entity)")
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	// Collect at most one value per param (last value wins is NOT allowed — a repeated
	// field is a caller error so nothing is silently dropped). Build in rule-table order.
	chosen := make(map[string]string)
	anchored := false
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return nil, fmt.Errorf("monarch: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return nil, fmt.Errorf("monarch: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return nil, fmt.Errorf("monarch: filter field %q requires a non-empty value", f.Field)
		}
		if _, dup := chosen[r.Param]; dup {
			return nil, fmt.Errorf("monarch: filter field %q (param %q) was supplied more than once", f.Field, r.Param)
		}
		chosen[r.Param] = f.Value
		if r.Anchor {
			anchored = true
		}
	}
	if !anchored {
		return nil, fmt.Errorf("monarch: association search must anchor on an entity id (subject, object, or entity); got only non-anchor filters")
	}
	// Emit in the frozen rule-table order so the encoded query is deterministic.
	out := make([]kv, 0, len(chosen))
	for _, r := range defaultRules() {
		if v, ok := chosen[r.Param]; ok {
			out = append(out, kv{K: r.Param, V: v})
			delete(chosen, r.Param) // a param can back several fields; emit it once
		}
	}
	return out, nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a Monarch
// /association query parameter. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash). Anchor marks the entity-id params that bound a walk.
type rule struct {
	Field  string `json:"field"`  // normalized field the caller uses
	Op     string `json:"op"`     // normalized operator
	Param  string `json:"param"`  // Monarch /association query parameter
	Type   string `json:"type"`   // JSON-Schema type for the catalog
	Anchor bool   `json:"anchor"` // true if this field anchors a bounded walk (an entity id)
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal. The fields
// map to the Monarch /association query parameters.
func defaultRules() []rule {
	return []rule{
		{Field: "subject", Op: "eq", Param: "subject", Type: "string", Anchor: true},
		{Field: "object", Op: "eq", Param: "object", Type: "string", Anchor: true},
		{Field: "entity", Op: "eq", Param: "entity", Type: "string", Anchor: true},
		{Field: "predicate", Op: "eq", Param: "predicate", Type: "string", Anchor: false},
		{Field: "category", Op: "eq", Param: "category", Type: "string", Anchor: false},
		{Field: "subject_category", Op: "eq", Param: "subject_category", Type: "string", Anchor: false},
		{Field: "object_category", Op: "eq", Param: "object_category", Type: "string", Anchor: false},
		{Field: "primary_knowledge_source", Op: "eq", Param: "primary_knowledge_source", Type: "string", Anchor: false},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the Monarch web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("monarch: marshal semantics rules: %v", err))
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
