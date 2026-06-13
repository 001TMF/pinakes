// Package opentargets is the Open Targets Platform L2 connector implementing
// contract.Connector over Open Targets' single GraphQL POST endpoint
// (https://api.platform.opentargets.org/api/v4/graphql). It exposes
// target-disease associations: the search/list path walks a target's
// associatedDiseases (or a disease's associatedTargets) page-by-page reconciling
// against the response-body `count`; the get/resolve path fetches a target (by
// Ensembl gene id, e.g. ENSG00000157764) or a disease (by EFO/MONDO id, e.g.
// EFO_0000756 / MONDO_0015280) by its stable id.
//
// It is a HYBRID of two existing archetypes: the GraphQL transport (gnomad —
// single POST endpoint, frozen query strings, inner-object-only Raw, key-order
// canonicalization, 200+null not-found) layered over an offset/page WALK
// (cbioportal — page:{index,size} index walk, drain-to-exhaustion, count
// reconciliation with an A->B->A totalMutated guard and a re-listed-id guard).
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Open Targets-specific deltas:
//   - Endpoint: a SINGLE GraphQL POST URL — list-vs-detail-vs-which-id is
//     discriminated by the request body (query + variables), not the URL.
//   - Raw is the inner per-record object only; the {"data"…}/{"errors"…}
//     envelope NEVER enters Raw. For an association record the inner object is the
//     synthesized association pair {entity_type, entity_id, associated_id, score};
//     for a get/resolve it is the data.target / data.disease object.
//   - FROZEN query strings ARE the determinism hazard: GraphQL returns keys in
//     field-listing order, so every query is a const and the projection field
//     order is frozen. A test asserts the frozen query is the body actually sent.
//   - Total mechanism: the response-BODY `count` field on associatedDiseases /
//     associatedTargets (NOT a header). It is TRANSIENT — read only to reconcile,
//     never hashed and never stored in a RawRecord. An absent/negative count is
//     UNKNOWN (never a spurious 0), so we never falsely Complete(0,0).
//   - Pagination: page:{index,size}, 0-based index. The walk DRAINS to exhaustion
//     (it does NOT stop at len>=count, which would miss an under-reported count or
//     a mid-walk mutation); it terminates only on an empty/short rows page or when
//     a hard page cap trips. count stability is tracked across every record-bearing
//     page (an A->B->A round-trip flips totalMutated), and a re-listed association
//     id flips unstable — either downgrades to BestEffort.
//   - IMPOSED SORT: Open Targets returns association rows in descending score
//     order (a server total order), but the connector re-imposes a defensive
//     client-side ascending sort by the unique association id before emit AND in
//     Normalize, so emit order is reproducible by construction, never by trusting
//     the server's score order.
//   - get/resolve VERIFIES each returned body's own id == the requested id: a
//     merged/redirected/substituted entity (Open Targets can fold an obsolete id
//     into a current one) must NOT backfill the count — it is skipped and
//     downgrades. A 200+data:null is a known-missing entity (skip). A blank or
//     malformed id is caller-fixable (422).
//   - SourceVersion: Open Targets has no per-query server version field, so the
//     RecordSet SourceVersion is a deterministic digest over the id-sorted
//     canonical Raw bodies (mirrors cbioportal) — pure, order-stable, no clock.
//   - License: Open Targets Platform data is CC0 1.0 (public-domain dedication) =>
//     redistribute:true, copyleft:false => HostServe. No attribution obligation.
package opentargets

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "opentargets"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "target_disease/1.0.0"

// entityType discriminates the two scope entities a search/get can be anchored on.
// A target is identified by an Ensembl gene id; a disease by an EFO/MONDO id.
const (
	entityTarget  = "target"
	entityDisease = "disease"
)

// defaultPageSize / maxPageSize bound the page:{index,size} walk. Open Targets
// accepts a generous size; we clamp so a misconfigured spec cannot request an
// absurd page while still walking a large association list in few requests.
const (
	defaultPageSize int64 = 50
	maxPageSize     int64 = 500
)

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (count huge, rows never empty) cannot loop forever.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// --- FROZEN query strings — the #1 determinism hazard (see package header) --
//
// The field order in each projection IS the byte order of RawRecord.Raw (for the
// get/resolve paths) and the source of the projected association fields, so each
// is a compile-time const. $page is a query variable (Pagination input) so the
// query TEXT never changes across pages — only the variables map, which never
// affects key order.

// targetDetailQuery fetches one target by Ensembl gene id (the get/resolve body).
const targetDetailQuery = `query OTTargetDetail($id: String!) { target(ensemblId: $id) { id approvedSymbol approvedName biotype } }`

// diseaseDetailQuery fetches one disease by EFO/MONDO id (the get/resolve body).
const diseaseDetailQuery = `query OTDiseaseDetail($id: String!) { disease(efoId: $id) { id name description therapeuticAreas { id name } } }`

// targetAssocQuery walks a target's associatedDiseases one page at a time. The
// `count` is the authoritative total; each row carries the association score and
// the associated disease id.
const targetAssocQuery = `query OTTargetAssoc($id: String!, $page: Pagination!) { target(ensemblId: $id) { id associatedDiseases(page: $page) { count rows { score disease { id name } } } } }`

// diseaseAssocQuery walks a disease's associatedTargets one page at a time.
const diseaseAssocQuery = `query OTDiseaseAssoc($id: String!, $page: Pagination!) { disease(efoId: $id) { id associatedTargets(page: $page) { count rows { score target { id approvedSymbol } } } } }`

// httpDoer is the only injected transport seam (see shared rule); the endpoint URL
// is single, so the test fake keys fixtures by the GraphQL query body + variables
// and synthesizes 429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for Open Targets over its single
// GraphQL endpoint. The SemanticsSpec is precomputed once in New so
// FilterSemantics is cheap and its hash is stable for the lifetime of the connector.
type Connector struct {
	endpoint  string // single GraphQL POST endpoint
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the single graphql endpoint, clamps the page size to [1,maxPageSize], and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("opentargets: New requires a non-nil httpDoer")
	}
	endpoint := s.Endpoints["graphql"]
	if endpoint == "" {
		return nil, fmt.Errorf("opentargets: spec must declare endpoints[\"graphql\"] (got %q)", endpoint)
	}
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = defaultPageSize
	}
	return &Connector{
		endpoint:  endpoint,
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
	// EntityType is "target" or "disease": the scope entity a search anchors on, or
	// the kind a get/resolve id is interpreted as. Resolved from the filters (for a
	// search) or inferred from the id shape (for a get/resolve).
	EntityType string `json:"entity_type"`
	// AnchorID is the stable scope id for a search (the ENSG / EFO-MONDO id whose
	// associations are walked). Empty for get/resolve.
	AnchorID string `json:"anchor_id,omitempty"`
	// IDs is the explicit entity id list for a get/resolve (total = len(distinct)).
	// Empty for a search.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the entity id list is authoritative (total = len(distinct));
// the entity kind (target vs disease) is inferred from each id's shape, and a
// get/resolve mixing kinds or carrying a malformed id is caller-fixable (422).
// For search the anchor entity + id are resolved from the query's filters via the
// SAME ordered rule table FilterSemantics publishes; an unknown field, wrong
// operator, or a missing required anchor is a HARD 422 (never silently dropped).
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		kind, err := inferEntityKind(q.IDs)
		if err != nil {
			// Caller-fixable: a blank/malformed id, or a mix of kinds. 422.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("opentargets: plan: %w", err))
		}
		st.EntityType = kind
		// TRIM-BEFORE-STORE: classifyID validated each id AFTER trimming, so store the
		// TRIMMED id (not the raw spaced one). Otherwise a spaced id like " ENSG…" would
		// be sent verbatim upstream and 400 as a generic error instead of resolving.
		st.IDs = make([]string, 0, len(q.IDs))
		for _, id := range q.IDs {
			st.IDs = append(st.IDs, strings.TrimSpace(id))
		}
	default: // "search"/"list" (and any unknown verb) walks an entity's associations.
		kind, anchor, err := anchorFromFilters(q.Filters)
		if err != nil {
			// Caller-fixable: unknown field, wrong operator, missing/blank anchor. 422.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("opentargets: plan: %w", err))
		}
		st.EntityType = kind
		st.AnchorID = anchor
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("opentargets: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			// page:{index,size} is an offset/page walk over the association list.
			Style:          contract.PaginateOffset,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and honors complete-or-fail. A
// get/resolve fetches each entity by id (verifying the body's own id); a search
// walks the anchor entity's association pages reconciling against the body `count`.
// NewComplete PANICS on count != authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("opentargets: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}
	reconcile := st.Reconcile

	if len(st.IDs) > 0 {
		return c.retrieveByID(gov, st.EntityType, st.IDs, reconcile)
	}
	return c.retrieveSearch(gov, st.EntityType, st.AnchorID, pageSize, reconcile)
}

// retrieveSearch walks the anchor entity's association list by page index,
// reconciling the fetched count against the response-body `count`. It DRAINS the
// pages to exhaustion (it does NOT stop early at len>=count) so an under-reported
// count or a mid-walk mutation is caught.
func (c *Connector) retrieveSearch(gov *contract.Governor, entityType, anchor string, pageSize int64, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	if anchor == "" {
		// Defensive: Plan should have rejected this; a blank anchor is caller-fixable.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("opentargets: retrieve: search requires a non-empty anchor id"))
	}

	var (
		raws                 []contract.RawRecord
		seen                 = make(map[string]bool)
		startTotal, endTotal int64
		startKnown, endKnown bool
		anchorMissing        bool // data.<entity> == null: the anchor itself does not exist
		anchorSubstituted    bool // the body's own anchor id != the requested anchor (folded/redirected entity)
		unstable             bool // an association id re-appeared across pages -> unstable enumeration
		totalMutated         bool // a record-bearing page reported a count != startTotal (A->B->A guard)
		errored              bool // a page carried a GraphQL `errors` array (degraded resolver) -> count untrusted
		errReason            string
	)

	pages := 0
	for pageIdx := int64(0); ; pageIdx++ {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		page, perr := c.assocPage(gov, entityType, anchor, pageIdx, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if page.errored {
			// A degraded associations resolver (GraphQL `errors` array on this page):
			// the body `count` is partial/untrusted, so the walk cannot reconcile.
			errored = true
			if errReason == "" {
				errReason = page.errMsg
			}
		}
		if page.anchorNull {
			// data.target / data.disease == null: the anchor entity itself is missing.
			// There is no association list to walk and no authoritative count. Stop and
			// downgrade (UNKNOWN total, never a false Complete(0,0)).
			anchorMissing = true
			break
		}
		// VERIFY the returned anchor object's OWN id equals the REQUESTED anchor. Open
		// Targets can fold an obsolete/redirected id into a current one (request
		// ENSG…999999 -> body id ENSG…157764); the associations on such a page are for
		// the WRONG entity, so they must NOT Complete under the substituted anchor. Open
		// Targets entity ids are NOT versioned, so this is an exact match. On mismatch
		// latch anchorSubstituted (the walk downgrades to BestEffort below).
		if page.anchorID != "" && page.anchorID != anchor {
			anchorSubstituted = true
		}
		if pageIdx == 0 {
			// The FIRST page's count anchors BOTH start and end (so a known-zero first
			// page is Complete(0,0), not an unknown-end downgrade).
			startTotal, startKnown = page.count, page.countKnown
			endTotal, endKnown = page.count, page.countKnown
		}
		if len(page.records) == 0 {
			// An empty rows page terminates the walk. A past-the-end page's echoed
			// count is not a usable continuation, so the end-total stays at the last
			// record-bearing page's value. BUT the whole-walk total-stability latch must
			// still observe THIS terminal page's reported count (determinism contract
			// CLASS A): if the trailing empty page reports a count that differs from
			// page-0's startTotal (or flips known-ness), the count mutated and the walk
			// must NOT falsely Complete. Run the SAME divergence check used for
			// record-bearing pages against the terminal page before breaking. (pageIdx==0
			// is excluded: page 0 set startTotal from itself, so it is stable by
			// construction — a zero-row first page is a legitimate Complete(0,0).)
			if pageIdx != 0 && (startKnown != page.countKnown || (page.countKnown && page.count != startTotal)) {
				totalMutated = true
			}
			break
		}
		endTotal, endKnown = page.count, page.countKnown
		// Track count stability across EVERY record-bearing page, not just the
		// start/end bookends. An A->B->A round-trip (an intermediate page reporting a
		// DIFFERENT count that the last record-bearing page then restores) would slip
		// past a bookend-only equality check and falsely Complete; flag any deviation
		// from startTotal so it downgrades (determinism contract point 2).
		if startKnown != page.countKnown || (page.countKnown && page.count != startTotal) {
			totalMutated = true
		}
		appendRecords(&raws, seen, page.records, &unstable)
		// DRAIN to exhaustion: do NOT stop at len(raws) >= count. We keep walking
		// until an empty/short page so an under-reported count or a mid-walk mutation
		// cannot masquerade as a complete walk. A short page (fewer rows than the
		// requested size) is the last page, so terminate there.
		if int64(len(page.records)) < pageSize {
			break
		}
	}

	// Open Targets returns rows in descending score order (a server total order),
	// but re-impose an ascending sort by the unique association id so the emitted
	// order is reproducible regardless of any server-order quirk. The association id
	// is unique, so this is a total order with no tiebreak needed.
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	// stableTotal requires the count to be known and EQUAL on every record-bearing
	// page (not merely the start/end bookends), so an A->B->A round-trip cannot
	// masquerade as stable.
	stableTotal := startKnown && endKnown && startTotal == endTotal && !totalMutated
	switch {
	case anchorMissing:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: anchor %s %q does not exist (data:null); association total UNKNOWN; fetched %d — count not reconciled", entityType, anchor, fetched)), nil
	case anchorSubstituted:
		// The body's own anchor id differed from the requested anchor: a folded/redirected
		// entity. The associations are for the WRONG entity, so they must NOT Complete
		// under the substituted anchor — downgrade (UNKNOWN; count not reconciled).
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: requested %s anchor %q was folded/redirected to a different entity id (substituted anchor); associations are for the wrong entity; fetched %d — count not reconciled", entityType, anchor, fetched)), nil
	case reconcile && startKnown && !unstable && stableTotal && !anchorSubstituted && fetched == startTotal:
		// Reconciled: count known, stable, fully drained, fetched matches it.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case errored:
		// A degraded associations resolver returned a GraphQL `errors` array: the body
		// `count` is partial/untrusted, so the total is UNKNOWN and the walk cannot
		// Complete (it must not reconcile against a possibly-undercounted total).
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: association resolver returned graphql errors [%s] (count untrusted, total UNKNOWN); fetched %d — count not reconciled", errReason, fetched)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: association count absent (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: unstable enumeration (an association id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		// endTotal can equal startTotal in an A->B->A round-trip, so report the start
		// total and that a mutation was observed rather than a bare start->end delta.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: association count mutated mid-walk (start %d, last %d; an intermediate page differed); fetched %d — count not reconciled", startTotal, endTotal, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: fetched %d of %d (drain stopped before the count) — count not reconciled", fetched, startTotal)), nil
	}
}

// retrieveByID fetches each entity (target/disease) by id, VERIFYING the returned
// body's own id equals the requested id. The deduped id set is the authoritative
// total; a 200+data:null is a known-missing entity (skipped), and a body whose own
// id differs from the request (a merged/redirected/substituted entity) is ALSO
// skipped — it must not backfill the count — so either downgrades to BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, entityType string, ids []string, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids)
	if derr != nil {
		// Caller-fixable: a blank get/resolve id. 422.
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("opentargets: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	raws := make([]contract.RawRecord, 0, len(deduped))
	substituted := 0
	for _, id := range deduped {
		body, found, err := c.entityByID(gov, entityType, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !found {
			// data.<entity> == null: missing entity upstream. Skip it; fetched <
			// authoritative downgrades below.
			continue
		}
		// CANONICALIZE the inner object (decode → sorted-key re-serialize) before
		// storing, so a key-order permutation of the same logical record can never
		// move the content-addressed SnapshotVersion.
		acc, canonical, cerr := canonicalizeEntity(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("opentargets: get %q: %w", id, cerr)
		}
		if canonical == nil {
			continue
		}
		// VERIFY identity: the body's own id MUST equal the requested id. A
		// merged/redirected/substituted entity (different id) is NOT the record the
		// caller asked for, so it must not backfill the count — skip it and downgrade.
		if acc != id {
			substituted++
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: canonical})
	}

	// Defensive ascending id sort so emit order never depends on request order.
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
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	case substituted > 0:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: fetched %d of %d requested %ss (%d returned a substituted/merged id, some missing) — count not reconciled", fetched, authoritative, entityType, substituted)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("opentargets: fetched %d of %d requested %ss (some missing/null) — count not reconciled", fetched, authoritative, entityType)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession/association id)
// to raws, flagging unstable=true if an id re-appears (a re-listed record across
// pages signals an unstable enumeration; we never count or store it twice).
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

// assocPageResult is the decoded view of one association page: the authoritative
// `count` (response-body field), whether it was present, whether the anchor entity
// itself was null, and the synthesized per-association RawRecords. The count is
// TRANSIENT and never hashed or stored in a RawRecord. errored is set when the page
// carried a GraphQL `errors` array (a degraded resolver) so its `count` cannot be
// trusted as authoritative.
type assocPageResult struct {
	count      int64
	countKnown bool
	anchorNull bool
	anchorID   string // the anchor object's OWN id as reported in the body (verified == requested)
	errored    bool
	errMsg     string // joined GraphQL error messages (diagnostic only, never hashed)
	records    []contract.RawRecord
}

// assocPage performs ONE page:{index,size} association POST under a Governor
// permit and synthesizes the per-association RawRecords. The anchor's own id is
// read from the body and used to build each association's unique id
// (<target_id>::<disease_id>). data.<entity> == null sets anchorNull.
func (c *Connector) assocPage(gov *contract.Governor, entityType, anchor string, pageIdx, pageSize int64) (assocPageResult, error) {
	query, field := assocQueryFor(entityType)
	variables := map[string]any{
		"id":   anchor,
		"page": map[string]any{"index": pageIdx, "size": pageSize},
	}
	data, errs, err := c.gqlPost(gov, query, variables, field)
	if err != nil {
		return assocPageResult{}, err
	}
	// A GraphQL errors-bearing 200 means a degraded/partial associations resolver:
	// the `count` it reports may be partial or substituted, so it must NOT be trusted
	// as the authoritative total. errored is propagated so the walk downgrades to
	// BestEffort (countKnown is forced false below) rather than reconciling against a
	// possibly-undercounted total and falsely Complete-ing.
	errored := len(errs) > 0
	errMsg := ""
	if errored {
		errMsg = joinGQLErrors(errs)
	}
	if len(data) == 0 || string(data) == "null" {
		// data.target / data.disease == null: the anchor entity is missing.
		return assocPageResult{anchorNull: true, errored: errored, errMsg: errMsg}, nil
	}

	// Decode the anchor object: its id, plus the association sub-object.
	var anchorObj struct {
		ID       string         `json:"id"`
		AssocDis *assocListJSON `json:"associatedDiseases"`
		AssocTgt *assocListJSON `json:"associatedTargets"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&anchorObj); err != nil {
		return assocPageResult{}, fmt.Errorf("opentargets: assoc: decode anchor: %w", err)
	}
	if anchorObj.ID == "" {
		return assocPageResult{}, fmt.Errorf("opentargets: assoc: anchor object missing its own id")
	}
	anchorID := anchorObj.ID

	var assoc *assocListJSON
	if entityType == entityTarget {
		assoc = anchorObj.AssocDis
	} else {
		assoc = anchorObj.AssocTgt
	}
	if assoc == nil {
		// The association sub-object is absent: no count, no rows. Treat as UNKNOWN.
		return assocPageResult{anchorNull: false, countKnown: false, anchorID: anchorID, errored: errored, errMsg: errMsg}, nil
	}

	res := assocPageResult{anchorID: anchorID, errored: errored, errMsg: errMsg}
	// Only trust the body `count` as authoritative when the page is NOT error-tainted.
	// An errors-200 leaves countKnown=false so the walk downgrades to UNKNOWN/BestEffort.
	if !errored && assoc.Count != nil && *assoc.Count != "" {
		n, perr := strconv.ParseInt(strings.TrimSpace(string(*assoc.Count)), 10, 64)
		if perr == nil && n >= 0 {
			res.count, res.countKnown = n, true
		}
		// A non-numeric/negative count stays UNKNOWN (never a spurious 0).
	}

	res.records = make([]contract.RawRecord, 0, len(assoc.Rows))
	for i, row := range assoc.Rows {
		rr, built, rerr := buildAssociationRecord(entityType, anchorObj.ID, row)
		if rerr != nil {
			return assocPageResult{}, fmt.Errorf("opentargets: assoc: row[%d]: %w", i, rerr)
		}
		if !built {
			// A row whose associated id is blank is unkeyable; skip it (it would be
			// neither reconcilable nor addressable). This never silently truncates a
			// reconciled set — a dropped row leaves fetched < count, which downgrades.
			continue
		}
		res.records = append(res.records, rr)
	}
	return res, nil
}

// assocListJSON is the decoded associatedDiseases/associatedTargets sub-object.
// Count is a *json.Number so absent (nil) is distinguishable from 0.
type assocListJSON struct {
	Count *json.Number   `json:"count"`
	Rows  []assocRowJSON `json:"rows"`
}

// assocRowJSON is one association row. Exactly one of Disease/Target is populated
// depending on the anchor entity; score is the association score.
type assocRowJSON struct {
	Score   *json.Number `json:"score"`
	Disease *entityRef   `json:"disease"`
	Target  *entityRef   `json:"target"`
}

// entityRef is the {id, name/approvedSymbol} reference carried on an association row.
type entityRef struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	ApprovedSymbol string `json:"approvedSymbol"`
}

// buildAssociationRecord synthesizes one association RawRecord. The unique stable
// id is "<target_id>::<disease_id>" (the same pair whichever entity anchored the
// walk). The Raw payload is a CANONICALIZED (sorted-key) JSON object of the stable
// association fields — the envelope and the count NEVER enter Raw. A blank
// associated id returns (_, false, nil) so the caller skips the unkeyable row.
func buildAssociationRecord(entityType, anchorID string, row assocRowJSON) (contract.RawRecord, bool, error) {
	var associatedID, associatedName, targetID, diseaseID string
	switch entityType {
	case entityTarget:
		if row.Disease == nil {
			return contract.RawRecord{}, false, nil
		}
		associatedID = row.Disease.ID
		associatedName = row.Disease.Name
		targetID, diseaseID = anchorID, row.Disease.ID
	default: // entityDisease
		if row.Target == nil {
			return contract.RawRecord{}, false, nil
		}
		associatedID = row.Target.ID
		associatedName = row.Target.ApprovedSymbol
		targetID, diseaseID = row.Target.ID, anchorID
	}
	if strings.TrimSpace(associatedID) == "" {
		return contract.RawRecord{}, false, nil
	}
	// The unique association id is ALWAYS "<target_id>::<disease_id>" regardless of
	// which entity anchored the walk, so the SAME target-disease pair is byte-identical
	// whether reached via a target's associatedDiseases or a disease's associatedTargets.
	assocID := targetID + "::" + diseaseID

	// The Raw object carries ONLY stable, hashable association fields. Score is kept
	// as json.Number so the integer-vs-float distinction survives into canon.
	obj := map[string]any{
		"association_id":  assocID,
		"target_id":       targetID,
		"disease_id":      diseaseID,
		"associated_id":   associatedID,
		"associated_name": emptyToNil(associatedName),
		"score":           numberOrNil(row.Score),
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, obj); err != nil {
		return contract.RawRecord{}, false, err
	}
	return contract.RawRecord{SourceAccession: assocID, Raw: buf.Bytes()}, true, nil
}

// entityByID performs ONE get-by-id POST under a Governor permit and returns the
// verbatim inner data.target/data.disease object bytes (the RawRecord payload
// before canonicalization), a found flag, and an error. data.<entity> == null
// (200 + data:null) returns (nil, false, nil) so the caller skips the missing id.
// The envelope NEVER enters Raw — only the inner object.
//
// A GraphQL errors-bearing 200 (a top-level `errors` array with a partial or
// substituted `data` body) is the GraphQL analogue of an HTTP error body: it is a
// non-deterministic / failed body, NOT the clean record the caller asked for. The
// determinism contract forbids canonicalizing such a body into a RawRecord and
// using it to backfill a count, so it is treated as not-found (skip) — fetched <
// authoritative then downgrades to BestEffort rather than a false Complete.
func (c *Connector) entityByID(gov *contract.Governor, entityType, id string) ([]byte, bool, error) {
	query, field := detailQueryFor(entityType)
	data, errs, err := c.gqlPost(gov, query, map[string]any{"id": id}, field)
	if err != nil {
		return nil, false, err
	}
	if len(errs) > 0 {
		// Error-tainted 200: do NOT canonicalize this body or let it backfill the
		// count. Skip it (found=false) so the get path downgrades to BestEffort.
		return nil, false, nil
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, false, nil
	}
	return data, true, nil
}

// gqlEnvelope is the typed view over a GraphQL 200 body. data is kept as a raw
// map of json.RawMessage so the requested field's inner object can be extracted
// VERBATIM (re-marshaled) — that inner object, never the envelope, drives Raw.
type gqlEnvelope struct {
	Data   map[string]json.RawMessage `json:"data"`
	Errors []gqlError                 `json:"errors"`
}

type gqlError struct {
	Message string `json:"message"`
}

// joinGQLErrors renders the GraphQL `errors` array into a stable, comma-joined
// diagnostic string (mirrors gnomad). It is used ONLY in BestEffort reasons / hard-
// error text, NEVER on the hash path, so map/array order here cannot move a hash.
func joinGQLErrors(errs []gqlError) string {
	if len(errs) == 0 {
		return "(none)"
	}
	msgs := make([]string, 0, len(errs))
	for _, e := range errs {
		msgs = append(msgs, e.Message)
	}
	return strings.Join(msgs, "; ")
}

// gqlPost performs one GraphQL POST under a Governor permit and returns the inner
// data.<field> bytes (json.RawMessage of just that sub-object), the GraphQL errors
// (if any), and a transport/status error. A 429 is retried with capped backoff; a
// 5xx or transport error fails.
func (c *Connector) gqlPost(gov *contract.Governor, query string, variables map[string]any, field string) (json.RawMessage, []gqlError, error) {
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return nil, nil, fmt.Errorf("opentargets: gql: marshal request: %w", err)
	}

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, nil, fmt.Errorf("opentargets: gql: governor acquire: %w", err)
		}
		req, err := http.NewRequest(http.MethodPost, c.endpoint, bytes.NewReader(body))
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("opentargets: gql: build request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("opentargets: gql: transport: %w", err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("opentargets: gql: read body: %w", rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var env gqlEnvelope
			dec := json.NewDecoder(bytes.NewReader(payload))
			if err := dec.Decode(&env); err != nil {
				return nil, nil, fmt.Errorf("opentargets: gql: decode envelope: %w", err)
			}
			// Extract ONLY the requested field's inner object — never the envelope.
			inner := env.Data[field]
			return inner, env.Errors, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, nil, fmt.Errorf("opentargets: gql: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("opentargets: gql: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("opentargets: gql: unexpected status %d", status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, parsed
// Retry-After duration (0 if absent/unparseable), and any read error.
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

// --- query selection --------------------------------------------------------

// assocQueryFor returns the frozen association query and the data.<field> key for
// the anchor entity kind.
func assocQueryFor(entityType string) (string, string) {
	if entityType == entityDisease {
		return diseaseAssocQuery, "disease"
	}
	return targetAssocQuery, "target"
}

// detailQueryFor returns the frozen get-by-id query and the data.<field> key for
// the entity kind.
func detailQueryFor(entityType string) (string, string) {
	if entityType == entityDisease {
		return diseaseDetailQuery, "disease"
	}
	return targetDetailQuery, "target"
}

// --- canonicalization (per-record key-order immunization) -------------------

// canonicalizeEntity extracts the entity's unique id and re-emits the entity object
// with every object's keys recursively sorted (UseNumber so integer-vs-float
// survives), producing byte-identical output for any key-order permutation. A
// missing/blank id is a hard error (every entity carries one). A JSON null returns
// ("", nil, nil) so the caller skips it.
func canonicalizeEntity(raw []byte) (string, []byte, error) {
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
		return "", nil, fmt.Errorf("entity is not a JSON object")
	}
	eid, _ := obj["id"].(string)
	if eid == "" {
		return "", nil, fmt.Errorf("entity is missing the unique \"id\" field")
	}
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return eid, buf.Bytes(), nil
}

// encodeCanonical writes v to buf as deterministic JSON: object keys are sorted
// ascending by their raw string bytes, arrays preserve their element order, and
// scalars are emitted via marshalNoEscape (total and deterministic for json.Number,
// string, bool, nil). This is a connector-local, dependency-free canonicalizer
// (mirrored from gnomad/cbioportal; intentionally NOT shared across connectors).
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
// newline json.Encoder appends trimmed, so it is a drop-in for json.Marshal inside
// the canonicalizer that does not rewrite <, >, & in string values/keys.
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

// assocDoc is the typed view over the synthesized association Raw object. Decoding
// into a typed struct (NOT a blind map) means churn outside these paths cannot move
// the logical-record hash. Score is kept as json.Number so canon preserves the
// encoding.
type assocDoc struct {
	AssociationID  string       `json:"association_id"`
	TargetID       string       `json:"target_id"`
	DiseaseID      string       `json:"disease_id"`
	AssociatedID   string       `json:"associated_id"`
	AssociatedName string       `json:"associated_name"`
	Score          *json.Number `json:"score"`
}

// entityDoc is the typed view over a get/resolve entity Raw object. Both the target
// and disease projections are covered; absent fields stay zero/nil and normalize to
// canon null.
type entityDoc struct {
	ID               string      `json:"id"`
	ApprovedSymbol   string      `json:"approvedSymbol"`
	ApprovedName     string      `json:"approvedName"`
	Biotype          string      `json:"biotype"`
	Name             string      `json:"name"`
	Description      string      `json:"description"`
	TherapeuticAreas []entityRef `json:"therapeuticAreas"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber, projects only STABLE paths, sorts every emitted slice by
// a Raw-derived key, carries the verbatim canonical Raw as SourceNative, and reads
// no clock, no map order, and no pagination state. It is 1:1 record-preserving.
//
// A record is an association (carries "association_id") or an entity (carries a
// bare "id" with no association_id); the two are disambiguated by probing the Raw.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	// Defensive ascending SourceAccession sort so emit order is a pure function of
	// the Raw-derived key, never the input slice order.
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		fields, err := normalizeFields(rr)
		if err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("opentargets: normalize %q: %w", rr.SourceAccession, err)
		}
		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// A target-disease association score is a dimensionless [0,1] evidence
			// score, not a measured physical quantity, so there is no unit to stamp.
		})
	}
	return contract.NormalizedRecords{
		SourceID:      rs.SourceID,
		Records:       out,
		SchemaVersion: schemaVersion,
		Provenance:    contract.NormalizationProvenance{},
	}, nil
}

// normalizeFields projects one Raw record's stable fields. It probes the Raw for an
// "association_id" key to decide whether this is an association row or a get/resolve
// entity, then projects accordingly. Decoding uses UseNumber so the score's
// integer-vs-float encoding survives into canon.
func normalizeFields(rr contract.RawRecord) (map[string]any, error) {
	// Probe: is this an association record?
	var probe struct {
		AssociationID string `json:"association_id"`
	}
	if err := json.Unmarshal(rr.Raw, &probe); err != nil {
		return nil, fmt.Errorf("probe: %w", err)
	}
	if probe.AssociationID != "" {
		var d assocDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return nil, err
		}
		return map[string]any{
			"record_type":     "association",
			"association_id":  d.AssociationID,
			"target_id":       emptyToNil(d.TargetID),
			"disease_id":      emptyToNil(d.DiseaseID),
			"associated_id":   emptyToNil(d.AssociatedID),
			"associated_name": emptyToNil(d.AssociatedName),
			"score":           numberOrNil(d.Score),
		}, nil
	}

	// Otherwise a get/resolve entity (target or disease).
	var d entityDoc
	dec := json.NewDecoder(bytes.NewReader(rr.Raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_type":     "entity",
		"id":              d.ID,
		"approved_symbol": emptyToNil(d.ApprovedSymbol),
		"approved_name":   emptyToNil(d.ApprovedName),
		"biotype":         emptyToNil(d.Biotype),
		"name":            emptyToNil(d.Name),
		"description":     emptyToNil(d.Description),
	}
	if len(d.TherapeuticAreas) > 0 {
		fields["therapeutic_areas"] = sortedAreas(d.TherapeuticAreas)
	}
	return fields, nil
}

// sortedAreas projects therapeuticAreas to canon-friendly ordered maps sorted by id
// so source slice order never leaks into the hash.
func sortedAreas(areas []entityRef) []any {
	cp := append([]entityRef(nil), areas...)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].ID != cp[j].ID {
			return cp[i].ID < cp[j].ID
		}
		return cp[i].Name < cp[j].Name
	})
	out := make([]any, len(cp))
	for i, a := range cp {
		out[i] = map[string]any{"id": emptyToNil(a.ID), "name": emptyToNil(a.Name)}
	}
	return out
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE,
// order-stable function of the canonicalized Raw bodies: a digest over the
// id-sorted "id\n<sha256(raw)>\n" lines (mirrors cbioportal). Open Targets has no
// per-query server version field, so this content-watermark is what Verify
// re-derives from the stored bytes. Reads no clock and no map order. Empty => "".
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

// dedupNonEmpty de-duplicates the get/resolve id list (first-seen order) and
// rejects a blank id loudly. A caller repeating an id is benign — collapsed
// silently so it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty stable id")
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

// numberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing field becomes an explicit canon null rather than a spurious
// zero. An empty json.Number ("") is treated as absent.
func numberOrNil(n *json.Number) any {
	if n == nil || *n == "" {
		return nil
	}
	return *n
}

// --- id-shape inference + anchor resolution ---------------------------------

// inferEntityKind classifies a get/resolve id list into a single entity kind from
// each id's shape: an Ensembl gene id (ENSG…) is a target; an EFO/MONDO/Orphanet/…
// ontology id is a disease. A blank or unrecognized id is caller-fixable, and a
// list that MIXES kinds is rejected (the get path resolves one entity kind per
// request so the authoritative total is unambiguous).
func inferEntityKind(ids []string) (string, error) {
	if len(ids) == 0 {
		return "", fmt.Errorf("get/resolve requires at least one id")
	}
	kind := ""
	for _, id := range ids {
		k, err := classifyID(id)
		if err != nil {
			return "", err
		}
		if kind == "" {
			kind = k
		} else if kind != k {
			return "", fmt.Errorf("get/resolve must not mix target and disease ids in one request")
		}
	}
	return kind, nil
}

// classifyID maps one stable id to its entity kind by shape. A target is an
// Ensembl gene id "ENSG" + digits; a disease is an ontology id of the form
// "<PREFIX>_<code>" (EFO/MONDO/HP/Orphanet/etc). A blank or unrecognized id is a
// hard, caller-fixable error so a malformed id never silently routes to the wrong
// entity query.
func classifyID(id string) (string, error) {
	s := strings.TrimSpace(id)
	if s == "" {
		return "", fmt.Errorf("id must be a non-empty stable id (got blank)")
	}
	if isEnsemblGeneID(s) {
		return entityTarget, nil
	}
	if isOntologyID(s) {
		return entityDisease, nil
	}
	return "", fmt.Errorf("id %q is neither an Ensembl gene id (ENSG…) nor an EFO/MONDO ontology id (<PREFIX>_<code>)", id)
}

// isEnsemblGeneID reports whether s is an Ensembl gene id: "ENSG" followed by at
// least one ASCII digit (and only digits thereafter).
func isEnsemblGeneID(s string) bool {
	if !strings.HasPrefix(s, "ENSG") {
		return false
	}
	rest := s[len("ENSG"):]
	if rest == "" {
		return false
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// isOntologyID reports whether s looks like an EFO/MONDO/HP/Orphanet ontology id:
// an uppercase-letter prefix, an underscore, and a non-empty code (e.g.
// "EFO_0000756", "MONDO_0015280"). The code part must be all digits.
func isOntologyID(s string) bool {
	us := strings.IndexByte(s, '_')
	if us <= 0 || us == len(s)-1 {
		return false
	}
	prefix, code := s[:us], s[us+1:]
	for _, r := range prefix {
		if r < 'A' || r > 'Z' {
			return false
		}
	}
	for _, r := range code {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// anchorFromFilters resolves the search anchor (entity kind + stable id) from the
// query's filters via the ordered rule table. Exactly one of target_id /
// disease_id must be supplied (it names the entity whose associations are walked);
// an unknown field, wrong operator, blank value, both, or neither is a HARD error
// so a caller's filter is never silently dropped or ambiguous.
func anchorFromFilters(filters []contract.Filter) (kind string, anchor string, err error) {
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	var targetID, diseaseID string
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", "", fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", "", fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return "", "", fmt.Errorf("filter field %q requires a non-empty value", f.Field)
		}
		switch f.Field {
		case "target_id":
			if !isEnsemblGeneID(strings.TrimSpace(f.Value)) {
				return "", "", fmt.Errorf("filter target_id %q is not a valid Ensembl gene id (ENSG…)", f.Value)
			}
			targetID = strings.TrimSpace(f.Value)
		case "disease_id":
			if !isOntologyID(strings.TrimSpace(f.Value)) {
				return "", "", fmt.Errorf("filter disease_id %q is not a valid EFO/MONDO ontology id (<PREFIX>_<code>)", f.Value)
			}
			diseaseID = strings.TrimSpace(f.Value)
		}
	}
	switch {
	case targetID != "" && diseaseID != "":
		return "", "", fmt.Errorf("search must anchor on exactly one of target_id or disease_id, not both")
	case targetID != "":
		return entityTarget, targetID, nil
	case diseaseID != "":
		return entityDisease, diseaseID, nil
	default:
		return "", "", fmt.Errorf("search requires an anchor: a target_id (ENSG…) or a disease_id (EFO/MONDO)")
	}
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule. The slice order is load-bearing: the
// semantics Hash is computed over json.Marshal of the ordered slice, NEVER a Go map
// (which would leak iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, the intended drift-detection signal. The two
// fields name the search anchor entity: target_id (ENSG…) walks associatedDiseases;
// disease_id (EFO/MONDO) walks associatedTargets. Exactly one is required.
func defaultRules() []rule {
	return []rule{
		{Field: "target_id", Op: "eq", Type: "string"},
		{Field: "disease_id", Op: "eq", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms it.
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("opentargets: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField
// list. It is derived from the same ordered slice so it never leaks map order.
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
