// Package gwascatalog is the NHGRI-EBI GWAS Catalog (www.ebi.ac.uk/gwas/rest/api)
// connector for the "gwas" domain over the Spring-Data-REST / HAL REST API. It
// exposes three record archetypes through one connector, each over the same HAL
// page envelope:
//
//   - STUDY records: /studies (list/search) + /studies/{accessionId} (get), keyed
//     by the unique accessionId (e.g. GCST000854). SourceAccession = "study:GCST...".
//   - ASSOCIATION records: /associations (list/search) + /associations/{id} (get),
//     keyed by the unique numeric association id. SourceAccession = "association:<id>".
//   - SNP records: /singleNucleotidePolymorphisms (list/search) +
//     /singleNucleotidePolymorphisms/{rsId} (get), keyed by rsId (e.g. rs7329174).
//     SourceAccession = "snp:<rsId>".
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// gwascatalog-specific deltas:
//
//   - Archetype: page/number (Spring-Data-REST/HAL). A list/search response is
//     {_embedded:{<collection>:[...]}, _links, page:{size,totalElements,totalPages,
//     number}}. The AUTHORITATIVE total is page.totalElements; page.totalPages and
//     page.number drive draining. Closest siblings: cbioportal/gtex/pubchem
//     (offset/page). The total is a scalar read ONLY to reconcile — never hashed,
//     never stored in a RawRecord (HASH PURITY). An absent/unparseable/negative
//     totalElements is UNKNOWN (never 0), so we never falsely Complete(0,0). A
//     known-zero totalElements with an empty page is an honest Complete(0,0).
//
//   - IMPOSED SORT: the connector forces server-side sort=<idField>,asc (the unique
//     id of the chosen collection) so the page walk has a total order, AND re-imposes
//     a defensive client-side ascending sort by the unique SourceAccession before
//     emit AND in Normalize. id is unique, so this is a total order with no tiebreak;
//     the walk + emit order are reproducible regardless of the server's row order.
//
//   - Pagination: numbered pages (page=N&size=K). The walk DRAINS to exhaustion (an
//     empty/short _embedded page, or page.number+1 >= page.totalPages with the next
//     page empty) and never stops early at len>=total — so an under-reported total,
//     an A->B->A total mutation, or a total that mutates ONLY on a trailing empty
//     page is surfaced, not hidden.
//
//   - SEARCH = a (collection, filter) pair. The plan anchors on a `collection`
//     selector (studies/associations/snps) plus exactly one filter field that maps to
//     a HAL search endpoint (e.g. studies findByEfoTrait?efoTrait=..., associations
//     findByRsId?rsId=...). Guard b is enforced for EVERY filter, in one of two ways:
//     (1) for a filter whose matched value lives on the returned body — possibly at a
//     NESTED path (disease_trait -> diseaseTrait.trait, pubmed_id -> publicationInfo.
//     pubmedId, snp_rs_id -> rsId) — every row is re-verified via filterMatches (which
//     walks a dotted path), and a row that fails is EXTRANEOUS: skipped (never stored/
//     counted) and latches a downgrade; (2) for a TRAVERSAL filter whose matched value
//     is genuinely NOT on the body (efo_trait pivots through a related EFO term;
//     associations findByRsId / findByStudyAccessionId pivot through a related snp/study),
//     the rule is marked Unverifiable and the search DOWNGRADES to BestEffort rather than
//     trusting the server's filtering into a verbatim Complete. We never trust the server
//     to have filtered (the contract is explicit on this).
//
//   - get/resolve: GET the by-id resource per deduped id. The deduped id set is the
//     authoritative total (len). The returned body's OWN id field must equal the
//     requested id (guard c) — a merged/substituted body (e.g. a SNP whose `merged`
//     redirect changed rsId) is SKIPPED (no count backfill). A 404 is a known-missing
//     resource (skipped); a non-200 body is never canonicalized (guard d).
//
//   - EMPTY get ids => 422 at BOTH layers (guard e): Plan rejects an empty/blank id
//     list, AND Retrieve dispatches 3-way (ids -> byID; else collection+filter ->
//     search; else UnsatisfiableQuery) so a STORED/replayed empty-ids plan (which never
//     re-runs Plan) cannot fall through to an unfiltered walk that Completes.
//
//   - PLAN-SNAPSHOT POLICY (guard f): Retrieve gates Complete on the plan-snapshotted
//     st.Reconcile, NOT live c.reconcile — a stored plan replays under the policy it
//     was planned with.
//
//   - Canonicalized Raw: each record's verbatim bytes are re-serialized with
//     recursively sorted keys (UseNumber, preserving integer-vs-float) before storage,
//     so nested-object key order cannot churn the snapshot/hash. The HAL `_links`
//     block (transient navigation URLs) is STRIPPED before canonicalization so a
//     page-position-dependent self link never enters the hash.
//
//   - Throttle: HTTP 429 -> OutcomeThrottled + capped backoff (Retry-After honored if
//     present); 404 -> known-zero/known-missing; 400 -> caller-fixable
//     UnsatisfiableQuery (422), not a breaker trip; any other 5xx -> OutcomeFailed +
//     hard error.
//
//   - Auth: none (the public GWAS Catalog REST API requires no key).
//
//   - License: the GWAS Catalog is an EMBL-EBI resource. EMBL-EBI places no additional
//     restrictions beyond the original data owners', but the catalog AGGREGATES
//     published GWAS data that may carry third-party rights, and EMBL-EBI expects
//     attribution. We are CONSERVATIVE (mirroring monarch): redistribute:false =>
//     Posture IndexProxy, non-copyleft, with an attribution string embedded. See
//     specs/gwas-catalog.yaml for the full rationale.
package gwascatalog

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
const sourceID = "gwas-catalog"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "gwas/1.0.0"

// maxPageSize clamps the HAL `size=` page size. The GWAS Catalog accepts a generous
// page size; clamp so a misconfigured spec cannot request an absurd page.
const maxPageSize int64 = 500

// hardPageCap is an absolute backstop on pages walked so a pathological upstream
// (totalPages huge, pages never empty) cannot loop forever.
const hardPageCap = 100000

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang
// Retrieve. (A 429 may carry a Retry-After; if present it is honored, else the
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

// Connector implements contract.Connector for the GWAS Catalog. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for the
// lifetime of the connector.
type Connector struct {
	rest      string // GWAS base, e.g. https://www.ebi.ac.uk/gwas/rest/api
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It reads
// the rest endpoint base, clamps the page size to [1,maxPageSize], and precomputes the
// filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("gwascatalog: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("gwascatalog: spec must declare endpoints[\"rest\"] (got %q)", rest)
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

// --- collection registry -----------------------------------------------------

// collection describes one GWAS Catalog record archetype: its HAL collection path,
// the key under _embedded that carries the row array, the unique id field on each
// row, the SourceAccession prefix, and the by-id path. id-field + prefix make a row's
// SourceAccession; the id field is also the forced server sort key.
type collection struct {
	// name is the normalized `collection` filter value (studies/associations/snps).
	name string
	// path is the HAL collection path, relative to the rest base.
	path string
	// embeddedKey is the key under _embedded that holds the row array.
	embeddedKey string
	// idField is the unique id field on each row (also the forced server sort key).
	idField string
	// prefix namespaces the SourceAccession so the three archetypes never collide.
	prefix string
}

// collections is the ORDERED, frozen collection registry. Order is load-bearing only
// for deterministic iteration; lookups are by name.
func collections() []collection {
	return []collection{
		{name: "studies", path: "/studies", embeddedKey: "studies", idField: "accessionId", prefix: "study"},
		{name: "associations", path: "/associations", embeddedKey: "associations", idField: "associationId", prefix: "association"},
		{name: "snps", path: "/singleNucleotidePolymorphisms", embeddedKey: "singleNucleotidePolymorphisms", idField: "rsId", prefix: "snp"},
	}
}

func collectionByName(name string) (collection, bool) {
	for _, c := range collections() {
		if c.name == name {
			return c, true
		}
	}
	return collection{}, false
}

// --- filter rule registry ----------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a GWAS
// Catalog HAL search endpoint + query param, scoped to a collection. The slice order
// is load-bearing: the semantics Hash is over json.Marshal of the ordered slice,
// NEVER a Go map.
//
// Guard b (search-filter verification) is enforced per rule via two fields:
//
//   - BodyField names the row path we re-read to VERIFY the planned value matches the
//     returned row (guard b). It may be a DOTTED path (e.g. "diseaseTrait.trait",
//     "publicationInfo.pubmedId") so a value that lives on a NESTED object is still
//     re-checkable; filterMatches walks the dotted segments. A row whose value at that
//     path differs is EXTRANEOUS — skipped and latches a downgrade.
//   - Unverifiable marks a filter whose planned value is genuinely NOT present anywhere
//     on the returned body (a traversal filter — e.g. associations findByRsId / findBy
//     StudyAccessionId pivot through a RELATED snp/study, and the matched value is not on
//     the association row; studies findByEfoTrait pivots through a related EFO term not on
//     the study row). For these the contract is UNAMBIGUOUS — "Do NOT trust the server to
//     have filtered" — so we must NOT silently certify a verbatim Complete on a filter we
//     could not re-verify. Such a search latches a downgrade to BestEffort instead.
//
// Exactly one of {BodyField set, Unverifiable true} holds per filter rule.
type rule struct {
	Field        string `json:"field"`        // normalized field the caller uses
	Op           string `json:"op"`           // normalized operator
	Collection   string `json:"collection"`   // which collection this filter applies to
	SearchPath   string `json:"search_path"`  // HAL search sub-path, e.g. /search/findByEfoTrait
	Param        string `json:"param"`        // HAL query parameter name
	BodyField    string `json:"body_field"`   // row path to re-verify against (guard b); dotted ok; "" = not verified on the body
	Unverifiable bool   `json:"unverifiable"` // true => value not on the body; never trust the server into a Complete (downgrade)
	Type         string `json:"type"`         // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, the intended drift-detection signal. Each field anchors
// to ONE collection + HAL search endpoint.
//
// Per guard b every search filter is either VERIFIED on the returned row (BodyField set
// to the row path — possibly dotted/nested — carrying the matched value) or marked
// Unverifiable (the matched value is genuinely not on the body, so the search downgrades
// rather than trusting the server). NO filter silently trusts an un-re-checkable row into
// a Complete.
func defaultRules() []rule {
	return []rule{
		// studies. disease_trait and pubmed_id live on the study body at NESTED paths the
		// connector also projects in Normalize (diseaseTrait.trait, publicationInfo.pubmedId),
		// so they are re-verified there. efo_trait pivots through a related EFO ontology term
		// that is NOT on the study row, so it is genuinely unverifiable.
		{Field: "disease_trait", Op: "eq", Collection: "studies", SearchPath: "/search/findByDiseaseTrait", Param: "diseaseTrait", BodyField: "diseaseTrait.trait", Type: "string"},
		{Field: "efo_trait", Op: "eq", Collection: "studies", SearchPath: "/search/findByEfoTrait", Param: "efoTrait", Unverifiable: true, Type: "string"},
		{Field: "pubmed_id", Op: "eq", Collection: "studies", SearchPath: "/search/findByPublicationIdPubmedId", Param: "pubmedId", BodyField: "publicationInfo.pubmedId", Type: "string"},
		// associations. findByRsId / findByStudyAccessionId are TRAVERSAL filters: they pivot
		// through a related SNP / study and the matched rsId / accessionId is NOT a field on the
		// association body, so neither is re-verifiable — mark unverifiable (downgrade, never trust).
		{Field: "rs_id", Op: "eq", Collection: "associations", SearchPath: "/search/findByRsId", Param: "rsId", Unverifiable: true, Type: "string"},
		{Field: "study_accession", Op: "eq", Collection: "associations", SearchPath: "/search/findByStudyAccessionId", Param: "accessionId", Unverifiable: true, Type: "string"},
		// snps. findByRsId matches the snp's OWN rsId, which IS the body id field -> verifiable.
		{Field: "snp_rs_id", Op: "eq", Collection: "snps", SearchPath: "/search/findByRsId", Param: "rsId", BodyField: "rsId", Type: "string"},
	}
}

func rulesByField() map[string]rule {
	m := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		m[r.Field] = r
	}
	return m
}

// --- Plan --------------------------------------------------------------------

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. It snapshots
// the policy at plan time so a stored plan executes EXACTLY as planned.
type planSteps struct {
	// Collection selects the archetype (studies/associations/snps) for BOTH search and
	// get/resolve. Empty only on a degenerate replayed plan -> 422 at Retrieve.
	Collection string `json:"collection,omitempty"`
	// SearchField / SearchParam / SearchPath / SearchValue / SearchBodyField describe the
	// single planned filter for a `search` (the resolved HAL search endpoint + value +
	// the row path to re-verify). Empty for get/resolve. SearchUnverifiable snapshots
	// (guard b / guard f) that the planned filter's value is NOT re-checkable on the
	// returned body, so a stored plan replays under the same downgrade-not-trust policy.
	// NOTE (rule B): Retrieve does NOT trust SearchUnverifiable as the SOLE verifiability
	// signal — an applied filter (SearchParam/SearchValue set) with an EMPTY SearchBodyField
	// is treated as unverifiable regardless of the flag, so a stale/malformed replayed plan
	// (SearchUnverifiable=false zero-default but no body field) cannot blind-trust a Complete.
	SearchField        string `json:"search_field,omitempty"`
	SearchParam        string `json:"search_param,omitempty"`
	SearchPath         string `json:"search_path,omitempty"`
	SearchValue        string `json:"search_value,omitempty"`
	SearchBodyField    string `json:"search_body_field,omitempty"`
	SearchUnverifiable bool   `json:"search_unverifiable,omitempty"`
	// IDs is the explicit id list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan executes
	// exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the id list is authoritative (total = len(ids) after dedup; each id
// is fetched by-id under the planned collection). For search it resolves the ONE planned
// filter into a HAL search endpoint via the same rule table FilterSemantics publishes.
// The forced server sort=<idField>,asc is connector POLICY applied in Retrieve.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		// A get/resolve must name a collection AND at least one non-empty id. An empty/
		// blank id list must NOT fall through to Retrieve where it could trigger an
		// unfiltered walk that Completes; reject it as 422 (guard e), mirroring
		// dedupNonEmpty's blank-id guard.
		coll, err := collectionFromQuery(q)
		if err != nil {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: plan: %w", err))
		}
		nonEmpty := 0
		for _, id := range q.IDs {
			if strings.TrimSpace(id) != "" {
				nonEmpty++
			}
		}
		if nonEmpty == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: plan: %s requires at least one non-empty %s id", q.Operation, coll.name))
		}
		st.Collection = coll.name
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		coll, r, value, err := resolveSearch(q.Filters)
		if err != nil {
			// Caller-fixable: missing collection anchor, unknown field, wrong operator,
			// blank value, multiple filters. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: plan: %w", err))
		}
		st.Collection = coll.name
		st.SearchField = r.Field
		st.SearchParam = r.Param
		st.SearchPath = r.SearchPath
		st.SearchValue = value
		st.SearchBodyField = r.BodyField
		st.SearchUnverifiable = r.Unverifiable
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("gwascatalog: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginatePage,
			ReconcileCount: c.reconcile,
			PageSize:       c.pageSize,
		},
		Steps: steps,
	}, nil
}

// collectionFromQuery extracts the `collection` selector from a get/resolve query: it
// is carried as a Filter{Field:"collection"} (the surface-independent way to pick an
// archetype on a by-id request). A missing/blank/unknown collection is caller-fixable.
func collectionFromQuery(q contract.NormalizedQuery) (collection, error) {
	name := ""
	for _, f := range q.Filters {
		if f.Field == "collection" {
			name = strings.TrimSpace(f.Value)
		}
	}
	if name == "" {
		return collection{}, fmt.Errorf("get/resolve requires a collection filter (collection=studies|associations|snps)")
	}
	coll, ok := collectionByName(name)
	if !ok {
		return collection{}, fmt.Errorf("unknown collection %q (want studies|associations|snps)", name)
	}
	return coll, nil
}

// resolveSearch resolves the search filters into (collection, rule, value). A search
// must carry exactly ONE field filter (the HAL search endpoints constrain one field)
// plus an optional `collection` selector; the chosen field's rule names the collection,
// so an explicit `collection` filter, if present, must AGREE with the field's collection.
// Zero/multiple field filters, an unknown field, a wrong operator, or a blank value are
// HARD (caller-fixable) errors so a caller's filter is never silently dropped.
func resolveSearch(filters []contract.Filter) (collection, rule, string, error) {
	byField := rulesByField()
	var (
		chosen     *rule
		value      string
		collSel    string
		fieldCount int
	)
	for _, f := range filters {
		if f.Field == "collection" {
			collSel = strings.TrimSpace(f.Value)
			continue
		}
		r, ok := byField[f.Field]
		if !ok {
			return collection{}, rule{}, "", fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return collection{}, rule{}, "", fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if strings.TrimSpace(f.Value) == "" {
			return collection{}, rule{}, "", fmt.Errorf("filter field %q requires a non-empty value", f.Field)
		}
		fieldCount++
		rr := r
		chosen = &rr
		value = f.Value
	}
	if fieldCount == 0 {
		return collection{}, rule{}, "", fmt.Errorf("search requires exactly one filter field (e.g. disease_trait, efo_trait, rs_id); got none")
	}
	if fieldCount > 1 {
		return collection{}, rule{}, "", fmt.Errorf("search supports exactly one filter field; got %d (the GWAS Catalog HAL search endpoints constrain a single field)", fieldCount)
	}
	coll, _ := collectionByName(chosen.Collection)
	if collSel != "" && collSel != coll.name {
		return collection{}, rule{}, "", fmt.Errorf("collection filter %q disagrees with field %q's collection %q", collSel, chosen.Field, coll.name)
	}
	return coll, *chosen, value, nil
}

// --- Retrieve ----------------------------------------------------------------

// Retrieve executes the Plan through the Governor and paginates to completion with count
// reconciliation, honoring complete-or-fail. NewComplete PANICS on count!=authoritative,
// so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gwascatalog: retrieve: decode steps: %w", err)
	}
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}
	coll, ok := collectionByName(st.Collection)

	// 3-WAY dispatch on the plan's OWN shape (guard e), NOT a single len(IDs)>0 test. A
	// STORED/replayed get/resolve plan executes through Retrieve WITHOUT re-running Plan, so
	// the Plan-only guards are insufficient: a replayed plan carrying empty IDs and empty
	// search params must NOT fall through to an unfiltered walk that can Complete(1,1) for a
	// request that named NO target. So:
	//   - len(IDs)>0 && collection known  -> retrieveByID   (a get/resolve)
	//   - else search params present       -> retrieveSearch (a filter-anchored search)
	//   - else                             -> UnsatisfiableQuery (422)
	switch {
	case len(st.IDs) > 0 && ok:
		return c.retrieveByID(gov, coll, st.IDs, st.Reconcile)
	case st.SearchParam != "" && st.SearchValue != "" && ok:
		return c.retrieveSearch(gov, coll, st, pageSize, st.Reconcile)
	default:
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: retrieve: plan names neither a by-id target (get/resolve) nor a collection+filter (search); nothing to retrieve"))
	}
}

// retrieveSearch walks the chosen collection's HAL search endpoint by page/size,
// reconciling the fetched count against page.totalElements. The forced server
// sort=<idField>,asc gives the walk a total order; the records are re-sorted ascending
// by the unique SourceAccession before emit (defensive).
func (c *Connector) retrieveSearch(gov *contract.Governor, coll collection, st planSteps, pageSize int64, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	var (
		raws         []contract.RawRecord
		seen         = make(map[string]bool)
		startTotal   int64
		endTotal     int64
		startKnown   bool
		unstable     bool  // a row id re-appeared across pages -> unstable enumeration
		totalMutated bool  // ANY row-bearing page after page 0 diverged from page 0's total (A->B->A still caught)
		mutatedTo    int64 // the FIRST divergent total observed (for the reason; -1 == an unknown total)
		extraneous   bool  // a returned row did NOT satisfy the planned filter (skipped; must not Complete)
		// terminalUnknown latches when the walk terminates on a 200 HAL envelope (an AUTHORITATIVE
		// listing page) whose own totalElements is absent/unparseable. Such a page is NOT a clean
		// end-of-list: its authoritative count is UNKNOWN, so we cannot prove the walk drained and
		// MUST NOT Complete. This is distinct from a 404/past-the-end terminator (served200=false),
		// which carries no total by design and may still Complete against the last known total.
		terminalUnknown bool
	)
	// trackTotal latches a whole-walk divergence as it is OBSERVED on any row-bearing page
	// after page 0, so an A->B->A mutation (an interior page reports a different total, then
	// a later page reverts to page 0's) is still caught. An UNKNOWN total on a later page is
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
	for pageNum := int64(0); ; pageNum++ {
		if pages >= hardPageCap {
			unstable = true
			break
		}
		page, perr := c.searchPage(gov, coll, st, pageNum, pageSize)
		if perr != nil {
			return contract.RecordSet{}, contract.Completeness{}, perr
		}
		pages++
		if page.extraneous {
			extraneous = true
		}
		if pageNum == 0 {
			// The FIRST page's page.totalElements is the authoritative total; it anchors BOTH
			// start and end (so a known-zero first page is Complete(0,0), not an unknown-end
			// downgrade).
			startTotal, startKnown = page.total, page.totalKnown
			endTotal = page.total
		}
		if len(page.records) == 0 {
			// An empty page terminates the walk. Its echoed total is NOT a usable continuation
			// for end-total (that stays at the last row-bearing page's value), BUT the whole-walk
			// total-stability latch MUST still observe a KNOWN, DIVERGENT total reported on this
			// terminal page (guard a): a count that mutates and is reported ONLY on the trailing
			// empty page would otherwise be missed and the walk would falsely Complete. So latch
			// totalMutated when the terminal page's total is KNOWN and differs from startTotal.
			//
			// We deliberately do NOT latch a MUTATION on an UNKNOWN terminal total (unlike the
			// row-bearing trackTotal): a 404 (or any past-the-end) page is the HONEST way the walk
			// terminates and carries no authoritative total by design — its absence is not a mutation.
			if pageNum != 0 && page.totalKnown && startKnown && page.total != startTotal {
				if !totalMutated {
					totalMutated = true
					mutatedTo = page.total
				}
			}
			// TERMINAL-UNKNOWN-TOTAL: a 200 HAL envelope (served200) with empty _embedded is an
			// AUTHORITATIVE listing page, NOT a clean 404 terminator. If ITS OWN totalElements is
			// absent/unparseable, the authoritative terminal count is UNKNOWN and we cannot prove
			// the walk drained — so we MUST downgrade, never Complete. We scope this to a terminal
			// page PAST page 0 (an empty page-0 with an unknown total is already governed by
			// startKnown); a 404 terminator (served200=false) is exempt — it legitimately Completes.
			if pageNum != 0 && page.served200 && !page.totalKnown {
				terminalUnknown = true
			}
			break
		}
		if pageNum != 0 {
			trackTotal(page)
		}
		endTotal = page.total
		appendRecords(&raws, seen, page.records, &unstable)
		// We deliberately do NOT stop early at len(raws) >= total: the page walk is DRAINED to
		// exhaustion (an empty/short page). An under-reported total, an A->B->A mutation on a
		// page past the reported total, or a trailing-empty-page mutation would be missed by a
		// len>=total early stop and falsely Complete; draining surfaces the extra record as
		// fetched != total -> BestEffort and runs trackTotal over every page.
		if int64(len(page.records)) < pageSize {
			// A short page (fewer than the requested size) means the walk is exhausted: there is
			// no further page. This terminates WITHOUT relying on the (possibly wrong) total.
			break
		}
	}

	// Defensive ascending sort by the unique SourceAccession (the forced server sort already
	// orders the rows; this makes emit order independent of any page-boundary quirk).
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startTotal,
		RetrievalEndCount:   endTotal,
	}

	fetched := int64(len(raws))
	stableTotal := startKnown && !totalMutated
	// guard b (rule B / defense-in-depth at replay): the Complete gate must require that the
	// ACTIVE applied search filter was actually ROW-VERIFIED — i.e. it carried a body field and
	// every row was re-checked against the planned value (extraneous rows latched a downgrade).
	// We MUST NOT key the downgrade on the st.SearchUnverifiable FLAG alone: a stale/old/malformed
	// REPLAYED plan can carry SearchParam/SearchValue (an applied filter) with NO SearchBodyField
	// and SearchUnverifiable=false (the zero default). That routes here, fetchPage SKIPS row
	// verification (bodyField==""), and gating on the flag would blindly trust the server into a
	// false Complete. So an applied filter WITHOUT a body field is UNVERIFIABLE regardless of the
	// flag. (st.SearchParam/SearchValue are non-empty here: Retrieve only dispatches to
	// retrieveSearch when both are set, so this is exactly the "an active filter was applied" test.)
	unverifiable := st.SearchUnverifiable || st.SearchBodyField == ""
	switch {
	case reconcile && !unverifiable && startKnown && !unstable && !extraneous && stableTotal && !terminalUnknown && fetched == startTotal:
		// Reconciled: total known, stable, fully enumerated, no extraneous row, the planned filter
		// was re-verifiable on each row (had a body field and the rows were checked), the walk did
		// NOT terminate on a 200 page of unknown total, and fetched matches. Gate on the
		// plan-snapshotted reconcile (guard f), not live c.reconcile.
		return rs, contract.NewComplete(fetched, startTotal), nil
	case !reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case unverifiable:
		// guard b: the applied filter could not be re-verified on the returned body — either it is a
		// declared traversal filter (SearchUnverifiable) OR it carries no body field to re-check
		// (SearchBodyField==""), as a stale/malformed replayed plan may. fetchPage therefore did NOT
		// confirm any row satisfies the filter, so we CANNOT prove the server actually filtered. The
		// contract forbids trusting the server, so we never certify a verbatim Complete — downgrade to
		// BestEffort with the count surfaced but explicitly unreconciled-because-unverifiable.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: filter %q is not re-verifiable on the returned %s body (no row-level body field to confirm the server's filtering per guard b); the count is not reconciled; fetched %d of reported %d", st.SearchField, coll.name, fetched, startTotal)), nil
	case extraneous:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: upstream returned a row not matching the planned filter (extraneous row skipped); fetched %d matching of reported %d — count not reconciled", fetched, startTotal)), nil
	case !startKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: page.totalElements absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: unstable enumeration (a row id re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableTotal:
		to := strconv.FormatInt(mutatedTo, 10)
		if mutatedTo < 0 {
			to = "UNKNOWN"
		}
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: page.totalElements mutated mid-walk (%d->%s); fetched %d — count not reconciled", startTotal, to, fetched)), nil
	case terminalUnknown:
		// The walk terminated on a 200 HAL envelope whose own totalElements was absent/unparseable:
		// an authoritative listing page with a terminal count UNKNOWN. We cannot prove the walk was
		// drained, so we downgrade rather than trust the prior row-bearing total as final.
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: walk terminated on a 200 listing page whose page.totalElements was absent/unparseable (terminal authoritative count UNKNOWN); cannot prove the walk drained; fetched %d — count not reconciled", fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: fetched %d of %d (enumeration stopped before the total) — count not reconciled", fetched, startTotal)), nil
	}
}

// retrieveByID fetches the chosen collection's by-id resource per deduped id. The deduped
// id set is the authoritative total (len). A 404 is a known-missing resource (skipped). A
// 200 body whose own id field does NOT equal the requested id is a substituted/merged/
// redirected record (guard c) and is SKIPPED — it must not backfill the count. A missing/
// skipped id -> fetched < authoritative -> BestEffort.
func (c *Connector) retrieveByID(gov *contract.Governor, coll collection, ids []string, reconcile bool) (contract.RecordSet, contract.Completeness, error) {
	deduped, derr := dedupNonEmpty(ids, coll)
	if derr != nil {
		return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: retrieve: %w", derr))
	}
	authoritative := int64(len(deduped))

	raws := make([]contract.RawRecord, 0, len(deduped))
	for _, id := range deduped {
		body, status, err := c.resourceByID(gov, coll, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status != http.StatusOK {
			// 404 (known-missing) or any other non-200: never canonicalize an error body into a
			// RawRecord (guard d). Skip; fetched < authoritative downgrades below.
			continue
		}
		bodyID, canonical, cerr := canonicalizeRow(body, coll.idField)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gwascatalog: get %q: %w", id, cerr)
		}
		// guard c: the returned body's OWN id must equal the requested id. A merged/substituted
		// body (e.g. a SNP whose `merged` redirect changed rsId, or a study whose canonical
		// accessionId differs) must NOT backfill the count for the requested id; skip it.
		if bodyID != id {
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: coll.prefix + ":" + bodyID, Raw: canonical})
	}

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
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: reconcile_count disabled; fetched %d of %d", fetched, authoritative)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("gwascatalog: fetched %d of %d requested %s (some 404/missing or id-substituted) — count not reconciled", fetched, authoritative, coll.name)), nil
	}
}

// appendRecords appends de-duplicated records (by SourceAccession) to raws, flagging
// unstable=true if an id re-appears (a re-listed record across pages signals an unstable
// enumeration; we never count or store it twice).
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

// --- upstream calls ----------------------------------------------------------

// pageResult is the decoded view of one HAL page: the authoritative page.totalElements,
// whether it was present/parseable, and the canonicalized per-record bytes (already
// projected to RawRecords keyed by collection-prefixed id). The total is a scalar used
// only to reconcile; it is never hashed or stored in a RawRecord.
type pageResult struct {
	total      int64
	totalKnown bool
	records    []contract.RawRecord
	// extraneous is set when a returned row did NOT satisfy the planned filter (guard b):
	// the row is SKIPPED (never stored/counted) and this flag latches so retrieveSearch
	// downgrades to BestEffort — an extraneous row must never backfill a false Complete.
	extraneous bool
	// served200 marks a page that the server actually returned as a 200 HAL envelope (the
	// row array was parsed off _embedded), as opposed to a 404/past-the-end terminator that
	// carries no authoritative envelope. It distinguishes the two empty-page shapes:
	//   - a 200 page with an empty _embedded is an AUTHORITATIVE listing page; if its
	//     totalElements is absent/unparseable the terminal authoritative count is UNKNOWN,
	//     so the walk MUST NOT Complete (downgrade — we cannot prove the walk drained).
	//   - a 404 page is the HONEST clean end-of-list: it carries no total by design and may
	//     still Complete against the last KNOWN total.
	served200 bool
}

// searchPage performs ONE page/size HAL search GET under a Governor permit, with the
// forced sort=<idField>,asc. A 404 is an honest empty page (the total stays UNKNOWN there).
func (c *Connector) searchPage(gov *contract.Governor, coll collection, st planSteps, pageNum, size int64) (pageResult, error) {
	q := url.Values{}
	q.Set(st.SearchParam, st.SearchValue)
	q.Set("page", strconv.FormatInt(pageNum, 10))
	q.Set("size", strconv.FormatInt(size, 10))
	q.Set("sort", coll.idField+",asc")
	u := c.rest + coll.path + st.SearchPath + "?" + q.Encode()
	return c.fetchPage(gov, u, coll, st.SearchBodyField, st.SearchValue)
}

// fetchPage issues the GET, decodes page.totalElements + the _embedded row array (each
// canonicalized into a RawRecord keyed by its collection-prefixed id), and verifies each
// row against the planned filter (guard b). A 404 is an honest empty page.
func (c *Connector) fetchPage(gov *contract.Governor, u string, coll collection, bodyField, wantValue string) (pageResult, error) {
	body, status, err := c.get(gov, u)
	if err != nil {
		return pageResult{}, err
	}
	if status == http.StatusNotFound {
		// Honest empty page. Total stays UNKNOWN (the body, if any, is not parsed).
		return pageResult{}, nil
	}
	if status != http.StatusOK {
		return pageResult{}, fmt.Errorf("gwascatalog: search: unexpected status %d", status)
	}

	// Decode the HAL envelope. page.totalElements is taken as a RawMessage and parsed
	// LENIENTLY: a missing, null, non-numeric, fractional, or negative value maps to
	// UNKNOWN (never 0 and never a hard error), so a malformed total can never produce a
	// false Complete(0,0) nor abort the retrieval. UseNumber preserves row numeric fidelity.
	var env struct {
		Embedded map[string]json.RawMessage `json:"_embedded"`
		Page     struct {
			TotalElements json.RawMessage `json:"totalElements"`
		} `json:"page"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return pageResult{}, fmt.Errorf("gwascatalog: search: decode response: %w", err)
	}

	pr := pageResult{served200: true}
	if v, ok := parseTotal(env.Page.TotalElements); ok {
		pr.total, pr.totalKnown = v, true
	}

	var rows []json.RawMessage
	if raw, ok := env.Embedded[coll.embeddedKey]; ok && len(raw) > 0 {
		if err := json.Unmarshal(raw, &rows); err != nil {
			return pageResult{}, fmt.Errorf("gwascatalog: search: decode _embedded.%s: %w", coll.embeddedKey, err)
		}
	}

	pr.records = make([]contract.RawRecord, 0, len(rows))
	for i, raw := range rows {
		bodyID, canonical, cerr := canonicalizeRow(raw, coll.idField)
		if cerr != nil {
			return pageResult{}, fmt.Errorf("gwascatalog: search: row[%d]: %w", i, cerr)
		}
		if canonical == nil {
			continue // a null row element (shouldn't happen) is skipped
		}
		// guard b: verify the returned row satisfies the planned filter. For a verifiable
		// filter (BodyField set) we re-read that field off the row and compare to the planned
		// value; a mismatch is extraneous. For an unverifiable server-side-only filter
		// (BodyField "") we cannot re-check the value off the row, so we do NOT flag it
		// extraneous (we cannot prove it wrong) — but the row is still stored under its own id.
		if bodyField != "" {
			ok, verr := filterMatches(canonical, bodyField, wantValue)
			if verr != nil {
				return pageResult{}, fmt.Errorf("gwascatalog: search: row[%d]: %w", i, verr)
			}
			if !ok {
				pr.extraneous = true
				continue
			}
		}
		pr.records = append(pr.records, contract.RawRecord{SourceAccession: coll.prefix + ":" + bodyID, Raw: canonical})
	}
	return pr, nil
}

// filterMatches re-reads the value at bodyField off a canonical row and reports whether it
// equals wantValue (guard b). bodyField may be a DOTTED path (e.g. "diseaseTrait.trait",
// "publicationInfo.pubmedId"): each segment but the last must resolve to a nested object,
// the last to a scalar. The terminal value may be a string or a number (compared by its
// canonical string form). A row missing any segment, a non-object intermediate, or a value
// that differs does NOT match (so an extraneous/mis-filtered row is skipped + downgrades).
func filterMatches(canonical []byte, bodyField, wantValue string) (bool, error) {
	var obj map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(canonical))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return false, fmt.Errorf("decode row for filter verification: %w", err)
	}
	segs := strings.Split(bodyField, ".")
	cur := obj
	for i, seg := range segs {
		raw, ok := cur[seg]
		if !ok {
			return false, nil // a missing segment cannot match -> extraneous
		}
		if i == len(segs)-1 {
			// Terminal segment: compare the scalar. Try a string value first; fall back to the
			// raw token (covers a numeric field, e.g. a numeric pubmedId).
			var s string
			if err := json.Unmarshal(raw, &s); err == nil {
				return s == wantValue, nil
			}
			return strings.TrimSpace(string(raw)) == wantValue, nil
		}
		// Intermediate segment: descend into the nested object. A non-object (or null)
		// intermediate means the path is absent on this row -> cannot match.
		var next map[string]json.RawMessage
		if err := json.Unmarshal(raw, &next); err != nil || next == nil {
			return false, nil
		}
		cur = next
	}
	return false, nil
}

// resourceByID performs ONE by-id GET under a Governor permit. The verbatim body bytes
// (canonicalized by the caller) are the RawRecord payload. A non-200 returns (body,
// status, nil) so the caller skips it; the body is never canonicalized.
func (c *Connector) resourceByID(gov *contract.Governor, coll collection, id string) ([]byte, int, error) {
	u := c.rest + coll.path + "/" + url.PathEscape(id)
	body, status, err := c.get(gov, u)
	if err != nil {
		return nil, status, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit. GWAS specifics: a 404 is reported success
// (a known-zero/known-missing signal, not an outage); a 400 is caller-fixable -> 422; a
// 429 is OutcomeThrottled + retried (honoring Retry-After if present, else capped backoff);
// any other 5xx is OutcomeFailed. It returns the body and status.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("gwascatalog: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gwascatalog: GET %s: build request: %w", u, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gwascatalog: GET %s: transport: %w", u, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gwascatalog: GET %s: read body: %w", u, rerr)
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
			// A 400 is CALLER-fixable, not an upstream outage: surface it as UnsatisfiableQuery
			// (=> 422) so the agent fixes the query, NOT an OutcomeFailed hard error that reads
			// "transient — retry" and trips the breaker. Report the Governor outcome as SUCCESS
			// (a rejected request is not an outage / breaker trip).
			report(contract.OutcomeSuccess, 0)
			return nil, status, contract.UnsatisfiableQuery(fmt.Errorf("gwascatalog: GET %s: upstream rejected the request as malformed (400)", u))
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("gwascatalog: GET %s: throttled (429) after %d retries", u, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gwascatalog: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gwascatalog: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, the parsed Retry-After
// (0 if absent), and any read error.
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

// backoff: sleep before a throttle retry (honors Retry-After, else capped exponential);
// the only time-dependent call, and never influences the hash.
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

// parseTotal parses page.totalElements into a non-negative int64. It is deliberately
// lenient: a missing/null/empty token, a non-integer (string, float, object), or a
// negative value all yield (0,false) => UNKNOWN — never a spurious 0, never a hard error.
// A garbage total can only ever DOWNGRADE to BestEffort, never falsely Complete(_,0).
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

// canonicalizeRow decodes one HAL row/resource object (UseNumber so integer-vs-float
// survives), extracts the string value at idField as the record id, STRIPS the transient
// HAL "_links" block (navigation URLs that are page-position-dependent and must never
// enter the hash), and re-emits the object with every object's keys recursively sorted —
// producing byte-identical output for any key-order permutation of the same logical
// record. A missing/blank id, or a non-object body, is a hard error. A JSON null returns
// ("", nil, nil) (skipped).
func canonicalizeRow(raw []byte, idField string) (string, []byte, error) {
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
		return "", nil, fmt.Errorf("row is not a JSON object")
	}
	id := idAsString(obj[idField])
	if strings.TrimSpace(id) == "" {
		return "", nil, fmt.Errorf("row is missing the unique %q field", idField)
	}
	// Strip the transient HAL navigation block before hashing. _links carries self/next/
	// prev URLs that depend on page position and are not part of the logical record.
	delete(obj, "_links")
	var buf bytes.Buffer
	if err := encodeCanonical(&buf, v); err != nil {
		return "", nil, err
	}
	return id, buf.Bytes(), nil
}

// idAsString coerces an id field value to its canonical string form. A string id is used
// verbatim; a numeric id (json.Number, e.g. a numeric associationId) is its decimal form.
// Anything else yields "" (treated as a missing id).
func idAsString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	default:
		return ""
	}
}

// encodeCanonical writes v to buf as deterministic JSON: object keys sorted ascending by
// raw string bytes, arrays preserve element order, scalars emitted via marshalNoEscape
// (total and deterministic for json.Number, string, bool, nil). Connector-local,
// dependency-free (intentionally NOT shared across connectors, NOT added to engine/).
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
		// Scalars: string, json.Number, bool, nil. Emitted deterministically with HTML-escaping
		// DISABLED so a string value containing <, >, or & is preserved verbatim.
		b, err := marshalNoEscape(t)
		if err != nil {
			return fmt.Errorf("encode scalar %T: %w", t, err)
		}
		buf.Write(b)
		return nil
	}
}

// marshalNoEscape JSON-encodes v with HTML-escaping disabled and the trailing newline
// json.Encoder appends trimmed — a drop-in for json.Marshal inside the canonicalizer that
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

// --- Normalize ---------------------------------------------------------------

// studyDoc / assocDoc / snpDoc are the typed views over the STABLE GWAS Catalog paths.
// Decoding into a typed struct (NOT a blind map) means key churn outside these paths
// cannot move the logical-record hash. The verbatim canonical Raw (which is hashed)
// carries the full object; these are the projected, queryable fields.
type studyDoc struct {
	AccessionID           string   `json:"accessionId"`
	InitialSampleSize     string   `json:"initialSampleSize"`
	ReplicationSampleSize string   `json:"replicationSampleSize"`
	SnpCount              *int64   `json:"snpCount"`
	FullPvalueSet         *bool    `json:"fullPvalueSet"`
	Gxe                   *bool    `json:"gxe"`
	Gxg                   *bool    `json:"gxg"`
	Imputed               *bool    `json:"imputed"`
	Pooled                *bool    `json:"pooled"`
	Platforms             []string `json:"-"`
	DiseaseTrait          struct {
		Trait string `json:"trait"`
	} `json:"diseaseTrait"`
	PublicationInfo struct {
		PubmedID    string `json:"pubmedId"`
		Publication string `json:"publication"`
		Title       string `json:"title"`
		Author      struct {
			FullName string `json:"fullname"`
		} `json:"author"`
		PublicationDate string `json:"publicationDate"`
	} `json:"publicationInfo"`
}

type assocDoc struct {
	AssociationID  string   `json:"associationId"`
	RiskFrequency  string   `json:"riskFrequency"`
	PvalueMantissa *int64   `json:"pvalueMantissa"`
	PvalueExponent *int64   `json:"pvalueExponent"`
	OrPerCopyNum   *float64 `json:"orPerCopyNum"`
	BetaNum        *float64 `json:"betaNum"`
	BetaUnit       string   `json:"betaUnit"`
	BetaDirection  string   `json:"betaDirection"`
	Range          string   `json:"range"`
}

type snpDoc struct {
	RsID            string `json:"rsId"`
	FunctionalClass string `json:"functionalClass"`
	Merged          *int64 `json:"merged"`
	LastUpdateDate  string `json:"lastUpdateDate"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE function
// of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with UseNumber,
// projects only STABLE paths (keyed off the SourceAccession prefix), carries the verbatim
// canonical Raw as SourceNative, sorts the emitted slice by the Raw-derived accession, and
// reads no clock, no map order, and no pagination state. It is 1:1 record-count-preserving.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	sorted := append([]contract.RawRecord(nil), rs.Records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].SourceAccession < sorted[j].SourceAccession })

	out := make([]contract.NormalizedRecord, 0, len(sorted))
	for _, rr := range sorted {
		fields, err := normalizeOne(rr.SourceAccession, rr.Raw)
		if err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("gwascatalog: normalize %q: %w", rr.SourceAccession, err)
		}
		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// GWAS records carry p-values / odds ratios as dimensionless statistics, not
			// physical measured quantities to unit-stamp, so Units is intentionally empty.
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
// study/association/snp projection by the SourceAccession prefix.
func normalizeOne(acc string, raw []byte) (map[string]any, error) {
	prefix, _, _ := strings.Cut(acc, ":")
	switch prefix {
	case "study":
		return normalizeStudy(raw)
	case "association":
		return normalizeAssoc(raw)
	case "snp":
		return normalizeSnp(raw)
	default:
		return nil, fmt.Errorf("unknown SourceAccession prefix %q", prefix)
	}
}

func normalizeStudy(raw []byte) (map[string]any, error) {
	var d studyDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_kind":             "study",
		"accession_id":            d.AccessionID,
		"disease_trait":           emptyToNil(d.DiseaseTrait.Trait),
		"initial_sample_size":     emptyToNil(d.InitialSampleSize),
		"replication_sample_size": emptyToNil(d.ReplicationSampleSize),
		"snp_count":               int64OrNil(d.SnpCount),
		"full_pvalue_set":         boolOrNil(d.FullPvalueSet),
		"gxe":                     boolOrNil(d.Gxe),
		"gxg":                     boolOrNil(d.Gxg),
		"imputed":                 boolOrNil(d.Imputed),
		"pooled":                  boolOrNil(d.Pooled),
		"pubmed_id":               emptyToNil(d.PublicationInfo.PubmedID),
		"publication":             emptyToNil(d.PublicationInfo.Publication),
		"title":                   emptyToNil(d.PublicationInfo.Title),
		"author":                  emptyToNil(d.PublicationInfo.Author.FullName),
		"publication_date":        emptyToNil(d.PublicationInfo.PublicationDate),
	}
	return fields, nil
}

func normalizeAssoc(raw []byte) (map[string]any, error) {
	var d assocDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_kind":     "association",
		"association_id":  d.AssociationID,
		"risk_frequency":  emptyToNil(d.RiskFrequency),
		"pvalue_mantissa": int64OrNil(d.PvalueMantissa),
		"pvalue_exponent": int64OrNil(d.PvalueExponent),
		"or_per_copy_num": float64OrNil(d.OrPerCopyNum),
		"beta_num":        float64OrNil(d.BetaNum),
		"beta_unit":       emptyToNil(d.BetaUnit),
		"beta_direction":  emptyToNil(d.BetaDirection),
		"range":           emptyToNil(d.Range),
	}
	return fields, nil
}

func normalizeSnp(raw []byte) (map[string]any, error) {
	var d snpDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	fields := map[string]any{
		"record_kind":      "snp",
		"rs_id":            d.RsID,
		"functional_class": emptyToNil(d.FunctionalClass),
		"merged":           int64OrNil(d.Merged),
		"last_update_date": emptyToNil(d.LastUpdateDate),
	}
	return fields, nil
}

// FilterSemantics returns the precomputed, versioned, hashed semantics spec.
func (c *Connector) FilterSemantics() contract.SemanticsSpec { return c.sem }

// --- helpers ----------------------------------------------------------------

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE, order-stable
// function of the canonicalized Raw bodies. The GWAS Catalog carries a global release on
// /metadata, but to keep the watermark a deterministic function of the STORED bytes (so
// Verify re-derives it without a second network call), it is a digest over the id-sorted
// "id\n<sha256(raw)>\n" lines. It reads no clock and no map order. An empty set yields "".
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
// blank/whitespace id loudly. A caller repeating an id is benign — collapsed silently so
// it is neither double-fetched nor double-counted.
func dedupNonEmpty(ids []string, coll collection) ([]string, error) {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, s := range ids {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("get/resolve id must be a non-empty %s id", coll.name)
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, nil
}

// emptyToNil maps an empty string to nil so a missing field becomes an explicit canon null
// rather than a present empty string.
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

// int64OrNil returns the int64 when present, else nil.
func int64OrNil(n *int64) any {
	if n == nil {
		return nil
	}
	return *n
}

// float64OrNil returns the float64 when present, else nil.
func float64OrNil(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

// --- filter semantics --------------------------------------------------------

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the GWAS Catalog web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		panic(fmt.Sprintf("gwascatalog: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list. It is
// derived from the same ordered slice so it never leaks map order. A `collection` selector
// field is appended (it is not a HAL filter, but it IS a queryable selector the caller sets).
func rulesToFields(rules []rule) []contract.SemanticField {
	out := make([]contract.SemanticField, 0, len(rules)+1)
	out = append(out, contract.SemanticField{
		Name:      "collection",
		Type:      "string",
		Operators: []string{"eq"},
		Enum:      []string{"studies", "associations", "snps"},
	})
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
