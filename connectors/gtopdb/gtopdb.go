// Package gtopdb is the IUPHAR/BPS Guide to PHARMACOLOGY (GtoPdb) connector: a
// single-shot, re-list-stability-checked connector implementing contract.Connector
// over the GtoPdb REST web services (https://www.guidetopharmacology.org/services).
// It exposes targets / ligands / interactions by their stable numeric id (targetId,
// ligandId, interactionId).
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// GtoPdb-specific deltas:
//   - Resource kind: every query is scoped to ONE resource kind — "ligand",
//     "target", or "interaction" — selected by the planned `kind` filter (default
//     "ligand"). The kind fixes the REST collection (/ligands, /targets,
//     /interactions) and the per-record id field (ligandId/targetId/interactionId).
//   - SINGLE-SHOT, not paginated. GtoPdb's collection endpoints return the WHOLE
//     JSON array in one shot — there is no offset/limit/cursor and NO total-count
//     field. So the connector does NOT invent pagination it does not have. Instead
//     it treats the collection like a by-id-list with a re-list stability check
//     (the reactome archetype): the START listing anchors the authoritative id set,
//     the records ARE the rows of that listing (each row is its own object with its
//     own id — unlike reactome there is no second per-id fetch on the search path),
//     and an END re-list AFTER processing the rows reconciles the set. Set-equality
//     (count AND membership over the unique id) catches a count-stable A->B->A
//     mutation, a grown/shrunk total, and a TRAILING terminal listing that mutates
//     to fewer/empty rows. A differing set => BestEffort, never a false Complete.
//   - SEARCH-FILTER VERIFICATION (guard b): GtoPdb does not always filter exactly
//     as asked, so every returned row is re-checked against EVERY planned filter
//     client-side; a row that violates any filter is EXTRANEOUS — skipped (not
//     stored/counted) and a flag is latched => downgrade. An over-rejection of a
//     matching row would shrink the set; a genuinely matching row still Completes.
//   - get/resolve: by-id fetch /ligands/{id} (etc.); the id list is authoritative
//     (total = len(distinct ids)). BODY-ID VERIFICATION (guard c): each fetched
//     body's OWN id (ligandId/targetId/interactionId) must equal the requested id;
//     a merged/substituted body is skipped (no count backfill) => downgrade. A 404
//     missing id is skipped => shortfall => downgrade (guard d). A non-200 body is
//     NEVER canonicalized into a RawRecord (guard d).
//   - EMPTY-IDS => 422 at BOTH layers (guard e): Plan rejects an empty get/resolve
//     id list, AND Retrieve dispatches 3-way (ids -> byID; else kind-listing ->
//     search; else UnsatisfiableQuery) so a STORED/replayed empty-ids plan (which
//     never re-runs Plan) cannot fall through to a walk that Completes.
//   - PLAN-SNAPSHOT POLICY (guard f): Retrieve gates Complete on the plan-snapshotted
//     reconcile (st.Reconcile), NOT the connector's live c.reconcile, so a stored
//     plan replays under the policy it was planned with.
//   - Sort: the listing has no guaranteed order, so a defensive client-side sort by
//     the unique id is imposed before emit AND in Normalize.
//   - SourceVersion: not exposed per-record by the REST API; left "" (the manifest
//     records the snapshot, not a per-record version). NOT part of the per-record hash.
//   - SourceAccession = "<kind>:<id>" (a COMPOSITE: the id alone is not unique across
//     kinds, e.g. ligand 1 and target 1 both exist). Body-id verification checks the
//     numeric id component; the kind component is pinned by the plan.
//   - License: GtoPdb is CC-BY-SA 4.0 — COPYLEFT / share-alike. The spec sets
//     copyleft:true => CopyleftIsolated posture, served-live, snapshot:false / NOT
//     materializable, with the required attribution string.
package gtopdb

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
const sourceID = "guide-to-pharmacology"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "pharmacology/1.0.0"

// defaultKind is the resource kind a search lists when the caller supplies no
// `kind` filter. Ligands are GtoPdb's most-queried collection.
const defaultKind = "ligand"

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys fixtures by method+URL and synthesizes 204/404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for GtoPdb. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	base      string // services base, e.g. https://www.guidetopharmacology.org/services
	doer      httpDoer
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base and precomputes the filter-semantics spec. doer
// must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("gtopdb: New requires a non-nil httpDoer")
	}
	base := s.Endpoints["rest"]
	if base == "" {
		return nil, fmt.Errorf("gtopdb: spec must declare endpoints[\"rest\"]")
	}
	base = strings.TrimRight(base, "/")
	return &Connector{
		base:      base,
		doer:      doer,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// kindInfo describes one GtoPdb resource kind: the REST collection path segment
// and the JSON id field that carries each object's own unique id.
type kindInfo struct {
	kind    string // "ligand" / "target" / "interaction"
	segment string // "ligands" / "targets" / "interactions"
	idField string // "ligandId" / "targetId" / "interactionId"
}

// kinds is the ORDERED, closed set of resource kinds. The order is load-bearing
// only for deterministic enumeration in catalog publishing; lookups are by key.
func kinds() []kindInfo {
	return []kindInfo{
		{kind: "ligand", segment: "ligands", idField: "ligandId"},
		{kind: "target", segment: "targets", idField: "targetId"},
		{kind: "interaction", segment: "interactions", idField: "interactionId"},
	}
}

// kindByName resolves a kind name to its kindInfo, or false for an unknown kind.
func kindByName(name string) (kindInfo, bool) {
	for _, k := range kinds() {
		if k.kind == name {
			return k, true
		}
	}
	return kindInfo{}, false
}

// queryFilter is one planned, already-validated SEARCH filter, serialized into the
// plan so Retrieve can BOTH build the upstream query string AND re-verify each
// returned row against it client-side (guard b). Param is the GtoPdb query-string
// key; Field is the normalized field the caller used.
type queryFilter struct {
	Field string `json:"field"`
	Param string `json:"param"`
	Value string `json:"value"`
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// Kind is the resource kind ("ligand"/"target"/"interaction") this plan targets.
	Kind string `json:"kind"`
	// IDs is the explicit, already-validated numeric id list for a get/resolve.
	IDs []string `json:"ids,omitempty"`
	// Filters are the planned SEARCH filters (empty for get/resolve). They drive the
	// upstream query string and the per-row client-side verification.
	Filters []queryFilter `json:"filters,omitempty"`
	// Reconcile snapshots the policy at plan time (guard f: replay under the plan's policy).
	Reconcile bool `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative; an EMPTY id list is a
// caller-fixable 422 (guard e), and every id is validated as a positive integer
// here so a blank/malformed id is a 422 at plan time rather than a wasted GET. For
// search the `kind` filter selects the resource kind (default ligand) and the
// remaining filters are translated against the ordered rule table; an unknown
// field/operator/value is likewise a 422.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		if len(q.IDs) == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: %s requires at least one id", q.Operation))
		}
		kind, err := kindFromFilters(q.Filters)
		if err != nil {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: plan: %w", err))
		}
		for _, id := range q.IDs {
			if err := validateID(id); err != nil {
				return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: plan: %w", err))
			}
		}
		st.Kind = kind.kind
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (and any unknown verb is treated as a filter-driven search)
		kind, filters, err := planSearch(q.Filters)
		if err != nil {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: plan: %w", err))
		}
		st.Kind = kind.kind
		st.Filters = filters
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("gtopdb: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			// Single-shot collection (no server pagination); modeled as "none".
			Style:          contract.PaginateNone,
			ReconcileCount: c.reconcile,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor, honoring complete-or-fail (see
// shared rule). It dispatches 3-WAY (guard e) on the STORED plan so a replayed
// empty-ids plan cannot fall through to a walk:
//
//	IDs present        -> by-id retrieval (authoritative = len(distinct ids))
//	Kind present       -> search (single-shot list + re-list stability bracket)
//	neither            -> UnsatisfiableQuery (422)
//
// Complete is gated on the plan-snapshotted reconcile (st.Reconcile), NOT the live
// c.reconcile (guard f). NewComplete PANICS on count!=authoritative, so the guards
// below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gtopdb: retrieve: decode steps: %w", err)
	}

	switch {
	case len(st.IDs) > 0:
		return c.retrieveByID(st, gov)
	case st.Kind != "":
		return c.retrieveSearch(st, gov)
	default:
		// A replayed/stored plan with no ids AND no kind: never silently walk. 422.
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: plan has neither ids nor a resource kind"))
	}
}

// retrieveByID fetches one /{segment}/{id} body per requested id (guard c body-id
// verification, guard d non-200-never-stored). The id list is authoritative. Before
// fetching it RE-VALIDATES each replayed id with the SAME strict check Plan applies
// (rule B): a stored plan never re-runs Plan, so a malformed/non-canonical id must be
// rejected here rather than silently normalized/dropped into a false Complete.
func (c *Connector) retrieveByID(st planSteps, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	ki, ok := kindByName(st.Kind)
	if !ok {
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: unknown kind %q", st.Kind))
	}
	// REPLAYED-ID RE-VALIDATION (guard e, replay path; rule B defense-in-depth): a
	// stored/replayed by-id plan executes through Retrieve WITHOUT re-running Plan, so
	// the strict id validation Plan does MUST ALSO hold here — otherwise a malformed id
	// would be silently normalized/dropped by dedupSortedInts and still Complete:
	//   - {"ids":["1.0"]} -> dedupSortedInts canonicalizes "1.0"->"1", fetches /ligands/1,
	//     Completes — yet Plan's validateID REJECTS "1.0" (ParseInt fails). False Complete.
	//   - {"ids":["abc","1"]} -> "abc" is dropped, Completes on the valid subset {1} — yet
	//     Plan would 422 the WHOLE list. A silent partial-satisfaction of an invalid input.
	// Mirror Plan's per-id validation at the replay layer: if the input id list is
	// non-empty and ANY id is malformed/non-canonical, 422 (never normalize away). Only
	// the legitimate redundancy (duplicates, "01"==1) is collapsed by dedupSortedInts.
	for _, id := range st.IDs {
		if err := validateID(id); err != nil {
			return contract.RecordSet{}, contract.Completeness{},
				contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: replayed by-id plan carries a malformed/non-canonical id: %w", err))
		}
	}
	ids := dedupSortedInts(st.IDs)
	// Defense-in-depth: after strict per-id validation a non-empty input cannot dedup to
	// zero, but keep the empty-result guard so an all-dropped list can never authority=0
	// -> Complete(0,0).
	if len(st.IDs) > 0 && len(ids) == 0 {
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: by-id plan has %d id(s) but none is a valid GtoPdb id", len(st.IDs)))
	}
	authority := int64(len(ids))

	var substituted bool
	var rejected bool // a 400: the upstream rejected a planned id as malformed (caller-fixable)
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		u := c.base + "/" + ki.segment + "/" + url.PathEscape(id)
		body, status, err := c.get(gov, u, "get "+ki.kind+" "+id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusBadRequest {
			// 400: the upstream REJECTED this id as malformed/unacceptable — a planned id
			// that Plan let through but the source refuses. That is CALLER-fixable, not an
			// outage and not an honest "missing" 404: latch it and 422 below (guard d still
			// holds — a 400 body is NEVER canonicalized into a RawRecord).
			rejected = true
			continue
		}
		if status != http.StatusOK {
			// 404 missing / 204 absent / other non-200: a non-200 body is NEVER
			// canonicalized into a RawRecord (guard d). Skip => shortfall => downgrade.
			continue
		}
		canonRaw, cerr := canonicalizeJSON(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gtopdb: retrieve: canonicalize %s %q: %w", ki.kind, id, cerr)
		}
		// BODY-ID VERIFICATION (guard c): the body's own id must equal the requested
		// id. A merged/substituted body is skipped (no count backfill) => downgrade.
		if !bodyMatchesID(canonRaw, ki.idField, id) {
			substituted = true
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: accession(ki.kind, id), Raw: canonRaw})
	}

	// A 400 means a planned id is caller-fixable-malformed (the source rejected it):
	// surface it as UnsatisfiableQuery (422) rather than silently downgrading to a
	// BestEffort shortfall — a 422 drives the caller to fix the id; a downgrade would
	// read as a partial-but-honest result. The Governor outcome was already reported
	// as success (a 400 is not an outage).
	if rejected {
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: upstream rejected a requested %s id (400); the id is malformed/unacceptable", ki.kind))
	}

	sortRaws(raws)
	rs := contract.RecordSet{
		SourceID:            sourceID,
		Records:             raws,
		RetrievalStartCount: authority,
		RetrievalEndCount:   authority,
	}

	fetched := int64(len(raws))
	if st.Reconcile && !substituted && fetched == authority {
		return rs, contract.NewComplete(fetched, authority), nil
	}
	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("gtopdb: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case substituted:
		reason = fmt.Sprintf("gtopdb: a fetched %s body's id did not match its requested id (merged/substituted); fetched %d of %d — count not reconciled", ki.kind, fetched, authority)
	default:
		reason = fmt.Sprintf("gtopdb: fetched %d of %d %ss (some missing/non-200) — count not reconciled", fetched, authority, ki.kind)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// retrieveSearch lists the kind collection (single shot), keeps each row that
// satisfies EVERY planned filter (guard b), then RE-lists AFTER processing to
// reconcile the set. The records ARE the listing rows; there is no second per-id
// fetch. Set-equality over the unique id (count AND membership) catches a grown/
// shrunk total, a count-stable A->B->A, and a terminal listing that mutates to
// fewer/empty rows (guard a).
func (c *Connector) retrieveSearch(st planSteps, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	ki, ok := kindByName(st.Kind)
	if !ok {
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: unknown kind %q", st.Kind))
	}
	u := c.listURL(ki, st.Filters)

	// START listing: anchors the authoritative id set.
	firstRows, firstListed, firstRejected, err := c.listCollection(gov, u, ki.idField, "list "+ki.kind+"s (start)")
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	if firstRejected {
		// 400: the source rejected the planned search query (a bad filter Plan accepted).
		// Caller-fixable -> 422, not a BestEffort listed=false downgrade.
		return contract.RecordSet{}, contract.Completeness{},
			contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: upstream rejected the %s search query (400); a planned filter is malformed/unacceptable", ki.kind))
	}
	var extraneous bool // a returned row violated a planned filter (guard b)

	// Build records from rows that satisfy EVERY planned filter. The row IS the
	// record; canonicalize each row's verbatim JSON object.
	raws := make([]contract.RawRecord, 0, len(firstRows))
	seenIDs := make(map[string]struct{}, len(firstRows))
	startIDs := make([]string, 0, len(firstRows))
	for _, row := range firstRows {
		id := row.id
		if id == "" {
			// A row with no decodable id cannot be verified or keyed; treat the listing
			// as untrustworthy rather than store an unkeyable row.
			extraneous = true
			continue
		}
		if _, dup := seenIDs[id]; dup {
			// A RE-LISTED id within ONE listing breaks set-equality keying; downgrade.
			extraneous = true
			continue
		}
		seenIDs[id] = struct{}{}
		startIDs = append(startIDs, id)
		// SEARCH-FILTER VERIFICATION (guard b): every planned filter must hold on this row.
		if !rowSatisfies(row.raw, st.Filters) {
			extraneous = true
			continue
		}
		canonRaw, cerr := canonicalizeJSON(row.raw)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gtopdb: retrieve: canonicalize %s row %q: %w", ki.kind, id, cerr)
		}
		raws = append(raws, contract.RawRecord{SourceAccession: accession(ki.kind, id), Raw: canonRaw})
	}
	startSet := dedupSortedInts(startIDs)
	startCount := int64(len(startSet))

	// END re-list AFTER processing: a mutation that lands while the rows were being
	// processed is caught. This is the single-shot analogue of bracketing the WHOLE
	// walk. A terminal listing that has mutated to fewer/empty rows downgrades via
	// set inequality below (guard a). A 404 on EITHER listing means there is no
	// trustworthy authoritative total -> downgrade (guard a/d: no false Complete(0,0)).
	var (
		mutated        bool
		listingMissing = !firstListed
		endCount       = startCount
	)
	if firstListed {
		secondRows, secondListed, secondRejected, err := c.listCollection(gov, u, ki.idField, "list "+ki.kind+"s (end)")
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if secondRejected {
			// 400 on the END re-list: the query the START accepted is now rejected. Same
			// caller-fixable classification as the START 400 -> 422.
			return contract.RecordSet{}, contract.Completeness{},
				contract.UnsatisfiableQuery(fmt.Errorf("gtopdb: retrieve: upstream rejected the %s search query on re-list (400); a planned filter is malformed/unacceptable", ki.kind))
		}
		if !secondListed {
			listingMissing = true
		} else {
			// TERMINAL RE-LIST RE-VALIDATION (rule B): the END list must clear the SAME
			// bar as the START. Pre-fix the END loop ignored unkeyable rows, deduped
			// duplicates away, and NEVER re-checked the planned filters, so a terminal
			// listing could prove "stable" while actually diverging:
			//   - an end row whose filtered field flipped to non-matching (e.g. approved
			//     true->null) still counted into endSet -> set-equal -> false Complete;
			//   - an unkeyable/empty-id or re-listed end row was silently dropped instead
			//     of flagged. Apply START's exact validation: an unkeyable, duplicate, or
			//     filter-violating end row is extraneous/instability -> downgrade.
			endIDs := make([]string, 0, len(secondRows))
			endSeen := make(map[string]struct{}, len(secondRows))
			for _, row := range secondRows {
				if row.id == "" {
					// An unkeyable end row cannot be verified or reconciled: instability.
					extraneous = true
					continue
				}
				if _, dup := endSeen[row.id]; dup {
					// A re-listed id within the END listing breaks set-equality keying.
					extraneous = true
					continue
				}
				endSeen[row.id] = struct{}{}
				if !rowSatisfies(row.raw, st.Filters) {
					// An end row that no longer satisfies a planned filter means the terminal
					// listing diverged from the START's verified set: extraneous, not stable.
					extraneous = true
					continue
				}
				endIDs = append(endIDs, row.id)
			}
			endSet := dedupSortedInts(endIDs)
			endCount = int64(len(endSet))
			mutated = !equalStrings(startSet, endSet)
		}
	}

	sortRaws(raws)
	rs := contract.RecordSet{
		SourceID:            sourceID,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	// Complete requires: reconcile on (plan policy), the set was stable across the
	// re-list bracket, the listing was present at both ends, NO extraneous/unkeyable/
	// re-listed row was dropped, and every authoritative row was stored.
	if st.Reconcile && !mutated && !listingMissing && !extraneous && startCount == endCount && fetched == startCount {
		return rs, contract.NewComplete(fetched, startCount), nil
	}
	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("gtopdb: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case listingMissing:
		reason = fmt.Sprintf("gtopdb: %s listing returned a non-200/absent body (no trustworthy authoritative total); fetched %d — count not reconciled", ki.kind, fetched)
	case mutated || startCount != endCount:
		reason = fmt.Sprintf("gtopdb: %s listing mutated across the re-list bracket (start=%d end=%d, set-stable=%t); fetched %d — count not reconciled", ki.kind, startCount, endCount, !mutated, fetched)
	case extraneous:
		reason = fmt.Sprintf("gtopdb: a returned %s row violated a planned filter / was unkeyable / re-listed (extraneous); fetched %d of %d — count not reconciled", ki.kind, fetched, startCount)
	default:
		reason = fmt.Sprintf("gtopdb: fetched %d of %d %ss — count not reconciled", fetched, startCount, ki.kind)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// listURL builds the collection URL with the planned filters as query parameters
// (in their ORDERED, plan-fixed order so the URL is stable across the start/end
// re-list bracket — the same fixture route is hit twice).
func (c *Connector) listURL(ki kindInfo, filters []queryFilter) string {
	u := c.base + "/" + ki.segment
	if len(filters) == 0 {
		return u
	}
	parts := make([]string, 0, len(filters))
	for _, f := range filters {
		parts = append(parts, url.QueryEscape(f.Param)+"="+url.QueryEscape(f.Value))
	}
	return u + "?" + strings.Join(parts, "&")
}

// listRow is one decoded collection row: its unique id (as a string, the JSON
// number rendered) plus the verbatim row JSON bytes (the candidate RawRecord).
type listRow struct {
	id  string
	raw []byte
}

// listCollection performs one GET of a collection under a Governor permit and
// returns its rows.
//
//   - listed=true ONLY for a 200 carrying a DECODABLE JSON ARRAY (possibly an
//     explicit empty `[]`) whose bytes are FULLY consumed (no trailing JSON): that IS
//     an authoritative listing/count.
//   - listed=false (UNKNOWN, no trustworthy authoritative total -> downgrade) for a
//     404/other non-200, for a 204 / empty-BODY 200, AND for a 200 `null` (or any
//     non-array) body: a 204 No Content, a zero-byte 200, or a `null`/scalar body
//     carries NO parseable array, so its count is UNKNOWN — it is NOT an authoritative
//     empty set and must never anchor a Complete(0,0). (An explicit `[]` body, by
//     contrast, is the source affirmatively saying "empty".) A body with trailing/extra
//     JSON after the array is a hard decode error (dropped bytes), not a listing.
//   - rejected=true for a 400: the upstream refused the (planned) query as
//     malformed — a CALLER-fixable 422, distinct from an UNKNOWN outage/absence.
//
// Outcome routing follows the shared rule.
func (c *Connector) listCollection(gov *contract.Governor, u, idField, what string) (rows []listRow, listed, rejected bool, err error) {
	body, status, gerr := c.get(gov, u, what)
	if gerr != nil {
		return nil, false, false, gerr
	}
	switch status {
	case http.StatusOK:
		// proceed
	case http.StatusBadRequest:
		// 400: the source rejected the query (caller-fixable). NOT an honest empty set
		// and NOT an outage: signal a rejection so the caller can 422.
		return nil, false, true, nil
	case http.StatusNoContent:
		// 204 No Content: carries no parseable listing => UNKNOWN count, NOT an
		// authoritative empty set. listed=false -> downgrade (never Complete(0,0)).
		return nil, false, false, nil
	default:
		// 404 (collection route gone) / any other non-200: NOT an honest empty set.
		return nil, false, false, nil
	}
	if len(bytes.TrimSpace(body)) == 0 {
		// 200 with an EMPTY body: no JSON array to decode => UNKNOWN count, NOT an
		// authoritative empty set (only an explicit `[]` is). listed=false -> downgrade.
		return nil, false, false, nil
	}
	// Decode the top-level JSON value as a slice of RawMessage so each row's verbatim
	// bytes are preserved for canonicalization, then pull the id field from each.
	//
	// AUTHORITATIVE-ARRAY-ONLY (finding 1): a JSON `null` (or any non-array body)
	// decodes into a []json.RawMessage as a NIL slice with NO error, so a `200 null`
	// would otherwise be treated as listed=true / an authoritative empty set and could
	// Complete(0,0). A `null`/scalar/object body is UNKNOWN, NOT exhaustion. Decode
	// into a POINTER-to-slice so the source's explicit `null` (ptr stays nil) is
	// distinguishable from an explicit `[]` (ptr set to a non-nil empty slice): only an
	// actual JSON array (incl. empty `[]`) is an authoritative listing. A non-array
	// scalar/object is a hard decode error (it cannot unmarshal into []json.RawMessage).
	//
	// FULL-BODY / EOF (finding 2): json.Decoder.Decode reads only the FIRST JSON value
	// and ignores anything after it, so a body like `[row1][row2]` would silently treat
	// only the first array as the whole listing — dropped upstream bytes that both
	// corrupt the listing and can falsely prove completion. After decoding the single
	// expected array, REQUIRE EOF: a second Token() must return io.EOF; trailing/extra
	// JSON is a hard decode error, never a silent first-value-only success.
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var arr *[]json.RawMessage
	if derr := dec.Decode(&arr); derr != nil {
		return nil, false, false, fmt.Errorf("gtopdb: %s: decode array: %w", what, derr)
	}
	if arr == nil {
		// An explicit JSON `null` (or any non-array body decoded as nil): NOT an
		// authoritative array. listed=false -> UNKNOWN -> downgrade (never Complete(0,0)).
		return nil, false, false, nil
	}
	if derr := requireEOF(dec); derr != nil {
		return nil, false, false, fmt.Errorf("gtopdb: %s: decode array: %w", what, derr)
	}
	rows = make([]listRow, 0, len(*arr))
	for _, rm := range *arr {
		rows = append(rows, listRow{id: extractID(rm, idField), raw: rm})
	}
	return rows, true, false, nil
}

// requireEOF asserts that a json.Decoder has consumed the WHOLE input: after the
// single expected top-level value has been decoded, the next token must be io.EOF.
// Trailing/extra JSON (a second value, garbage bytes) means the body carried more
// than the one value we decoded — dropped bytes that would corrupt the canonical
// Raw (hash impurity) and can falsely prove completion. Trailing whitespace/newlines
// are fine (they tokenize to io.EOF). Any non-EOF outcome is a hard decode error.
func requireEOF(dec *json.Decoder) error {
	if _, err := dec.Token(); err != io.EOF {
		if err != nil {
			return fmt.Errorf("trailing data after JSON value: %w", err)
		}
		return fmt.Errorf("trailing data after JSON value")
	}
	return nil
}

// get performs one GET under a Governor permit with the shared throttle/backoff
// loop. It returns the body bytes, the HTTP status, and any transport/upstream
// error. 404/204 are returned to the caller (not an error) so callers can route them.
func (c *Connector) get(gov *contract.Governor, u, what string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("gtopdb: %s: governor acquire: %w", what, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtopdb: %s: build request: %w", what, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtopdb: %s: transport: %w", what, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("gtopdb: %s: read body: %w", what, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNoContent:
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusNotFound:
			// Missing resource: not an error, a routing signal for the caller.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusBadRequest:
			// 400: a rejected request (e.g. a bad id GtoPdb refuses). Routed to the
			// caller as a non-200 (skipped, never stored), not a transport failure.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("gtopdb: %s: throttled (429) after %d retries", what, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gtopdb: %s: upstream %d", what, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("gtopdb: %s: unexpected status %d", what, status)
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
	if resp.StatusCode == http.StatusNoContent {
		return nil, resp.StatusCode, ra, nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, ra, err
	}
	return b, resp.StatusCode, ra, nil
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

// Normalize maps the source-native RecordSet to NormalizedRecords as a pure
// function of rs.Records[*].Raw (see shared rule). It decodes each (already-
// canonicalized) Raw with json.Decoder.UseNumber so the integer-vs-float
// distinction survives, projects only STABLE fields, sorts every emitted slice by
// a Raw-derived key, and reads no clock and no map order.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d entityDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("gtopdb: normalize %q: %w", rr.SourceAccession, err)
		}

		kind, _ := splitAccession(rr.SourceAccession)
		// The numeric id is whichever id field is populated for this kind.
		id := firstNonEmptyNumber(d.LigandID, d.TargetID, d.InteractionID)

		fields := map[string]any{
			"kind":           kind,
			"id":             jsonNumberOrNil(id),
			"ligand_id":      jsonNumberOrNil(d.LigandID),
			"target_id":      jsonNumberOrNil(d.TargetID),
			"interaction_id": jsonNumberOrNil(d.InteractionID),
			"name":           d.Name,
			"type":           d.Type,
			"abbreviation":   d.Abbreviation,
			"approved":       d.Approved,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
		})
	}
	// Impose the deterministic record-set order by SourceAccession (the unique
	// composite id), independent of source/map order (see shared rule).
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

// --- typed view over the STABLE collection/object paths --------------------

// entityDoc is the typed struct over the load-bearing, stable paths of a GtoPdb
// ligand/target/interaction object. Decoding into a typed struct (NOT a blind map)
// means server byte-churn outside these paths cannot move the logical-record hash.
// All three id fields are decoded so one struct covers every kind; only the one
// belonging to the kind is populated.
type entityDoc struct {
	LigandID      json.Number `json:"ligandId"`
	TargetID      json.Number `json:"targetId"`
	InteractionID json.Number `json:"interactionId"`
	Name          string      `json:"name"`
	Type          string      `json:"type"`
	Abbreviation  string      `json:"abbreviation"`
	Approved      bool        `json:"approved"`
}

// --- body / row id verification --------------------------------------------

// bodyMatchesID reports whether a fetched body's OWN id (the kind's id field)
// equals the requested numeric id (guard c). A body without a decodable id is a
// non-match (conservative: downgrade rather than trust an unverifiable body).
func bodyMatchesID(canonRaw []byte, idField, requested string) bool {
	got := extractID(canonRaw, idField)
	if got == "" {
		return false
	}
	return normalizeIntString(got) == normalizeIntString(requested)
}

// extractID pulls the named id field from a JSON object and renders it as a
// canonical integer string (so 1, 1.0 and "1" all compare equal), or "" if absent
// or not an integer.
func extractID(raw []byte, idField string) string {
	var probe map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&probe); err != nil {
		return ""
	}
	rm, ok := probe[idField]
	if !ok {
		return ""
	}
	// The value may be a bare number (most common) or a JSON string.
	var n json.Number
	d2 := json.NewDecoder(bytes.NewReader(rm))
	d2.UseNumber()
	if err := d2.Decode(&n); err == nil && n != "" {
		return normalizeIntString(string(n))
	}
	var s string
	if err := json.Unmarshal(rm, &s); err == nil {
		return normalizeIntString(s)
	}
	return ""
}

// normalizeIntString renders a numeric/string id as a canonical base-10 integer
// string, or "" if it is not a (finite) integer. This makes "1", "1.0" and 1
// compare equal while rejecting non-integers.
func normalizeIntString(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(iv, 10)
	}
	// Tolerate a trailing ".0" form (1.0 -> 1) but reject genuine fractions.
	if fv, err := strconv.ParseFloat(s, 64); err == nil && fv == float64(int64(fv)) {
		return strconv.FormatInt(int64(fv), 10)
	}
	return ""
}

// rowSatisfies reports whether a listing row satisfies EVERY planned filter
// (guard b). A row missing a filtered field, or whose value differs, is a
// violation. Booleans and numbers are compared by canonical value; strings by
// case-insensitive equality (GtoPdb's text filters are case-insensitive).
func rowSatisfies(raw []byte, filters []queryFilter) bool {
	if len(filters) == 0 {
		return true
	}
	var obj map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return false
	}
	for _, f := range filters {
		rm, ok := obj[f.Field]
		if !ok {
			return false
		}
		if !valueMatches(rm, f.Value) {
			return false
		}
	}
	return true
}

// valueMatches reports whether a row field's JSON value equals the (string) filter
// value. It handles bool, number, and string row values; the filter value is the
// caller's normalized string. Comparison is by canonical form so 1/1.0, true/TRUE,
// and case-insensitive strings all match as intended.
func valueMatches(rm json.RawMessage, want string) bool {
	want = strings.TrimSpace(want)
	tok := bytes.TrimSpace(rm)
	// JSON null is NEVER a match for any filter value. encoding/json treats a `null`
	// destination as a no-op (Unmarshal-into-bool leaves false / into-string leaves
	// "" with a NIL error), so without this short-circuit a `"approved": null` row
	// would spuriously satisfy a `approved=false` filter (false==false) and a
	// null-valued string field would satisfy an empty want. A null-valued filtered
	// field does NOT satisfy the filter -> not a match -> extraneous -> downgrade.
	if bytes.Equal(tok, []byte("null")) {
		return false
	}
	// Boolean row value. Gate on the raw token ACTUALLY being a JSON bool literal
	// (`true`/`false`) rather than trusting Unmarshal-into-bool to fail for non-bools
	// (it silently succeeds for null, handled above). This keeps the boolean compare
	// type-exact: only a bool row value can match a bool-parseable filter.
	if bytes.Equal(tok, []byte("true")) || bytes.Equal(tok, []byte("false")) {
		b := bytes.Equal(tok, []byte("true"))
		wb, perr := strconv.ParseBool(strings.ToLower(want))
		return perr == nil && wb == b
	}
	// Numeric row value.
	var n json.Number
	d := json.NewDecoder(bytes.NewReader(rm))
	d.UseNumber()
	if err := d.Decode(&n); err == nil {
		if ni := normalizeIntString(string(n)); ni != "" {
			if wi := normalizeIntString(want); wi != "" {
				return ni == wi
			}
		}
		// Fall through to float compare for non-integer numerics.
		if nf, e1 := strconv.ParseFloat(string(n), 64); e1 == nil {
			if wf, e2 := strconv.ParseFloat(want, 64); e2 == nil {
				return nf == wf
			}
		}
		return string(n) == want
	}
	// String row value.
	var s string
	if err := json.Unmarshal(rm, &s); err == nil {
		return strings.EqualFold(strings.TrimSpace(s), want)
	}
	return false
}

// --- plan-time filter translation ------------------------------------------

// planSearch extracts the resource kind (default ligand) and translates the
// remaining SEARCH filters into queryFilters using the ordered rule table. The
// `kind` selector filter is consumed here and is NOT itself a row predicate.
func planSearch(filters []contract.Filter) (kindInfo, []queryFilter, error) {
	ki, rest, err := splitKind(filters)
	if err != nil {
		return kindInfo{}, nil, err
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	out := make([]queryFilter, 0, len(rest))
	for _, f := range rest {
		r, ok := byField[f.Field]
		if !ok {
			return kindInfo{}, nil, fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return kindInfo{}, nil, fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if !r.appliesTo(ki.kind) {
			return kindInfo{}, nil, fmt.Errorf("filter field %q is not applicable to kind %q", f.Field, ki.kind)
		}
		v := strings.TrimSpace(f.Value)
		if v == "" {
			return kindInfo{}, nil, fmt.Errorf("filter field %q has an empty value", f.Field)
		}
		if len(r.Enum) > 0 && !containsFold(r.Enum, v) {
			return kindInfo{}, nil, fmt.Errorf("filter field %q value %q is not in the allowed set %v", f.Field, v, r.Enum)
		}
		out = append(out, queryFilter{Field: f.Field, Param: r.Param, Value: v})
	}
	// Stable, plan-fixed filter order: sort by the GtoPdb param so the listing URL is
	// identical across the start/end re-list bracket regardless of caller order.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Param != out[j].Param {
			return out[i].Param < out[j].Param
		}
		return out[i].Value < out[j].Value
	})
	return ki, out, nil
}

// kindFromFilters extracts ONLY the `kind` selector for a get/resolve (which takes
// no row filters); any non-kind filter on a get/resolve is a caller error.
func kindFromFilters(filters []contract.Filter) (kindInfo, error) {
	ki, rest, err := splitKind(filters)
	if err != nil {
		return kindInfo{}, err
	}
	if len(rest) > 0 {
		return kindInfo{}, fmt.Errorf("get/resolve takes no row filters; unexpected filter %q", rest[0].Field)
	}
	return ki, nil
}

// splitKind pulls the single optional `kind` selector filter out of the filter
// list (default ligand) and returns the remaining filters. A repeated or unknown
// kind value is a caller error.
func splitKind(filters []contract.Filter) (kindInfo, []contract.Filter, error) {
	kindName := defaultKind
	seen := false
	rest := make([]contract.Filter, 0, len(filters))
	for _, f := range filters {
		if f.Field == "kind" {
			if seen {
				return kindInfo{}, nil, fmt.Errorf("filter %q specified more than once", "kind")
			}
			seen = true
			if f.Operator != "eq" {
				return kindInfo{}, nil, fmt.Errorf("filter %q uses operator %q; only \"eq\" is supported", "kind", f.Operator)
			}
			kindName = strings.TrimSpace(f.Value)
			continue
		}
		rest = append(rest, f)
	}
	ki, ok := kindByName(kindName)
	if !ok {
		return kindInfo{}, nil, fmt.Errorf("unknown kind %q (want ligand/target/interaction)", kindName)
	}
	return ki, rest, nil
}

// validateID rejects a blank or non-positive-integer id so it becomes a caller-
// fixable 422 at plan time instead of a wasted upstream GET (guard e).
func validateID(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("blank id is not a valid GtoPdb id")
	}
	if id != strings.TrimSpace(id) {
		return fmt.Errorf("id %q has surrounding whitespace", id)
	}
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return fmt.Errorf("id %q is not a valid GtoPdb id (want a positive integer)", id)
	}
	return nil
}

// --- small canon-friendly helpers ------------------------------------------

// accession builds the COMPOSITE SourceAccession "<kind>:<id>" (the id alone is not
// unique across kinds). The id is normalized to its canonical integer string.
func accession(kind, id string) string {
	return kind + ":" + normalizeIntString(id)
}

// splitAccession splits a "<kind>:<id>" accession back into its parts.
func splitAccession(acc string) (kind, id string) {
	if i := strings.IndexByte(acc, ':'); i >= 0 {
		return acc[:i], acc[i+1:]
	}
	return acc, ""
}

// sortRaws imposes the deterministic record order by SourceAccession before emit
// (see shared rule). Normalize sorts again.
func sortRaws(raws []contract.RawRecord) {
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })
}

// dedupSortedInts returns the distinct ids in sorted-by-NUMERIC-value order (so
// "2" sorts before "10"), each normalized to its canonical integer string. It is
// the imposed deterministic order over the id set (see shared rule).
func dedupSortedInts(ss []string) []string {
	seen := make(map[string]struct{}, len(ss))
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		n := normalizeIntString(s)
		if n == "" {
			continue
		}
		if _, ok := seen[n]; ok {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool {
		ai, _ := strconv.ParseInt(out[i], 10, 64)
		aj, _ := strconv.ParseInt(out[j], 10, 64)
		return ai < aj
	})
	return out
}

// equalStrings reports whether two (already sorted) slices have identical
// membership and length.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// firstNonEmptyNumber returns the first non-empty json.Number from the arguments,
// or "" if all are empty.
func firstNonEmptyNumber(ns ...json.Number) json.Number {
	for _, n := range ns {
		if n != "" {
			return n
		}
	}
	return ""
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

// containsFold reports whether ss contains v under case-insensitive comparison.
func containsFold(ss []string, v string) bool {
	for _, s := range ss {
		if strings.EqualFold(s, v) {
			return true
		}
	}
	return false
}

// --- per-record Raw canonicalization (connector-local copy; see shared rule) ---

// canonicalizeJSON rewrites a JSON document into a stable, sorted-key byte form so
// the per-record Raw is byte-identical regardless of upstream key order or HTML
// escaping. Numbers are preserved as json.Number tokens (no float widening) and
// HTML escaping is disabled so <, >, & survive verbatim (GtoPdb names carry HTML
// sub/sup markup). This is the openfda/ensembl connector-local copy (per the
// determinism contract: each connector owns its canonicalizer).
func canonicalizeJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	// FULL-BODY / EOF (finding 2): json.Decoder.Decode reads only the FIRST JSON value
	// and ignores any bytes after it. A by-id body such as
	// `{"ligandId":1,...}{"error":"truncated"}` would otherwise canonicalize/store ONLY
	// the first object — dropped upstream bytes that corrupt the canonical Raw (hash
	// impurity) and can falsely prove completion. After decoding the single expected
	// value, REQUIRE EOF: trailing/extra JSON is a hard decode error. (Per-row
	// canonicalization is fed a single json.RawMessage, which is already exactly one
	// value, so this never spuriously rejects a legitimate row.)
	if err := requireEOF(dec); err != nil {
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
		b, err := marshalNoEscape(t)
		if err != nil {
			return fmt.Errorf("encode scalar %T: %w", t, err)
		}
		buf.Write(b)
		return nil
	}
}

func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a GtoPdb
// query-string parameter. The slice order is load-bearing for the semantics Hash
// (taken over the ordered slice, never a Go map; see shared rule).
type rule struct {
	Field string   `json:"field"`
	Op    string   `json:"op"`             // normalized operator the caller uses
	Param string   `json:"param"`          // GtoPdb query-string key
	Type  string   `json:"type"`           // JSON-Schema type for catalog
	Kinds []string `json:"kinds"`          // resource kinds this filter applies to
	Enum  []string `json:"enum,omitempty"` // closed value set, if any
}

// appliesTo reports whether this rule is valid for the given resource kind.
func (r rule) appliesTo(kind string) bool {
	for _, k := range r.Kinds {
		if k == kind {
			return true
		}
	}
	return false
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// Each rule names the GtoPdb query-string param it maps to AND the row field it is
// verified against (the row field uses the SAME key as Param for the filters here).
func defaultRules() []rule {
	return []rule{
		{Field: "type", Op: "eq", Param: "type", Type: "string", Kinds: []string{"ligand", "target", "interaction"}},
		{Field: "name", Op: "eq", Param: "name", Type: "string", Kinds: []string{"ligand", "target"}},
		{Field: "approved", Op: "eq", Param: "approved", Type: "boolean", Kinds: []string{"ligand", "interaction"}, Enum: []string{"true", "false"}},
		{Field: "immuno", Op: "eq", Param: "immuno", Type: "boolean", Kinds: []string{"ligand", "target"}, Enum: []string{"true", "false"}},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics; its Hash is
// taken over the ordered rule slice (see shared rule). BenchmarkVerified is false
// until a live BioRetrievalBench run confirms the encoded semantics match the
// GtoPdb web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		panic(fmt.Sprintf("gtopdb: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField
// list. Derived from the same ordered slice so it never leaks map order. The
// `kind` selector is prepended as a closed-enum field.
func rulesToFields(rules []rule) []contract.SemanticField {
	out := make([]contract.SemanticField, 0, len(rules)+1)
	out = append(out, contract.SemanticField{
		Name:      "kind",
		Type:      "string",
		Operators: []string{"eq"},
		Enum:      []string{"ligand", "target", "interaction"},
	})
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
