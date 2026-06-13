// Package reactome is the Reactome ContentService connector: a by-id-list,
// two-step connector implementing contract.Connector over the Reactome
// ContentService REST API (https://reactome.org/ContentService). It exposes
// pathways/entities by their stable identifier (stId, e.g. R-HSA-68886).
//
// Determinism/hash-purity contract: see engine/contract/doc.go (the shared rule).
//
// Reactome-specific deltas:
//   - Two-step (the pdb archetype): LIST the authoritative id set, then fetch one
//     /data/query/{id} body per stId as the RawRecord.Raw. The list response is
//     NEVER a RawRecord — only the per-entity query bodies are.
//   - List source: GET /data/pathways/top/{species} returns the WHOLE JSON array
//     of top-level pathways for a species in one shot (no server pagination). The
//     authoritative total is the count of DISTINCT stIds in that listing. The walk
//     brackets the WHOLE retrieval: it lists once at the START, fetches every
//     entity, then RE-lists at the END (after the fetch loop) and reconciles — a
//     differing count or a differing stId SET (not just cardinality, so a count-
//     stable A->B->A is caught) between the start and end listings means the set
//     mutated while the bodies were being fetched -> BestEffort. (A mutation that
//     reverts entirely between the two samples is irreducibly unobservable with two
//     samples.) get/resolve take the id list as authoritative (total = len(distinct ids)).
//   - stId verification: each /data/query body's own stId (version-stripped) must
//     match the requested id; a merged/redirected entity returns a different stId
//     and is skipped (never backfills the count) -> fetched<authoritative -> BestEffort.
//   - Listing 404: a 404 on the top-pathway listing is NOT an honest empty set (no
//     trustworthy total) -> BestEffort, never a confident Complete(0,0).
//   - Total: distinct-stId count of the listing (reconcile_count:true). A missing
//     entity (/data/query 404) is skipped -> fetched<authoritative -> BestEffort.
//   - Sort: the listing has no guaranteed order, so a defensive client-side sort by
//     stId is imposed before fetch AND in Normalize.
//   - SourceVersion: the ContentService database version (GET /data/database/version,
//     a bare integer), recorded for the manifest; NOT part of the per-record hash.
//   - SourceAccession = the stId (the unique stable id).
//   - License: Reactome is CC0 / fully open (reactome.org/license) -> HostServe.
package reactome

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID: connector id; MUST match Spec.ID, the resolver.Source key, and the SourceID on every RecordSet/Plan.
const sourceID = "reactome"

// schemaVersion: normalized domain schema; bump on projected-field-set change; participates in the manifest.
const schemaVersion = "pathways/1.0.0"

// defaultSpecies is the species the search verb lists top-level pathways for when
// the caller supplies no species filter. Reactome's canonical model is human.
const defaultSpecies = "9606"

// stIdPattern is the shape of a Reactome stable id, e.g. R-HSA-68886 or
// R-HSA-68886.5. A blank or non-conforming id is a caller-fixable 422, never a
// wasted upstream GET.
//
//	R - <db code, letters> - <numeric dbId> [ .version ]
var stIdRe = regexp.MustCompile(`^R-[A-Z]{3}-[0-9]+(\.[0-9]+)?$`)

// Throttle backoff bounds: cap retries/sleep so a misbehaving upstream cannot hang Retrieve.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the only injected transport seam (see shared rule); the test fake keys fixtures by method+URL and synthesizes 404/429/500.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for Reactome ContentService. The
// SemanticsSpec is precomputed once in New so FilterSemantics is cheap and its
// hash is stable for the lifetime of the connector.
type Connector struct {
	base      string // ContentService base, e.g. https://reactome.org/ContentService
	doer      httpDoer
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base and precomputes the filter-semantics spec. doer
// must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("reactome: New requires a non-nil httpDoer")
	}
	base := s.Endpoints["rest"]
	if base == "" {
		return nil, fmt.Errorf("reactome: spec must declare endpoints[\"rest\"]")
	}
	base = strings.TrimRight(base, "/")
	return &Connector{
		base:      base,
		doer:      doer,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// IDs is the explicit, already-validated stId list for a get/resolve.
	IDs []string `json:"ids,omitempty"`
	// Species is the NCBI taxon id whose top-level pathways a search lists.
	Species string `json:"species,omitempty"`
	// Reconcile snapshots the policy at plan time.
	Reconcile bool `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative; every id is validated
// against the stId shape here so a blank/malformed id is a caller-fixable 422 at
// plan time rather than a wasted upstream GET. For search the only supported
// filter is `species` (an NCBI taxon id, default human); an unknown filter field
// or a malformed species is likewise a 422.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		if len(q.IDs) == 0 {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("reactome: %s requires at least one id", q.Operation))
		}
		for _, id := range q.IDs {
			if err := validateStId(id); err != nil {
				return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("reactome: plan: %w", err))
			}
		}
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (and any unknown verb is treated as a filter-driven search)
		species, err := speciesFromFilters(q.Filters)
		if err != nil {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("reactome: plan: %w", err))
		}
		st.Species = species
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("reactome: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			Style:          contract.PaginateOffset,
			ReconcileCount: c.reconcile,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor, honoring complete-or-fail (see
// shared rule): Complete only when the fetched count reconciles against the
// authoritative total AND the listing's id set did not mutate between the start
// and end of the walk; otherwise BestEffort with a reason. NewComplete PANICS on
// count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("reactome: retrieve: decode steps: %w", err)
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
		mutated                         bool
		isSearch                        bool
		listingMissing                  bool // a search listing 404'd -> no trustworthy authoritative total
		substituted                     bool // a fetched body's stId did not match the requested id
	)

	if len(st.IDs) > 0 {
		// get/resolve path: the (de-duplicated) identifier list is authoritative.
		ids = dedupSorted(st.IDs)
		n := int64(len(ids))
		startCount, endCount, authority = n, n, n
	} else {
		// search path: list the species top-level pathways. The listing returns the
		// whole set in one shot; the START listing anchors the authoritative id set.
		// The END re-list is deferred to AFTER the per-entity fetch loop below so the
		// stability bracket spans the WHOLE walk (list -> fetch -> re-list), not just
		// the gap between two back-to-back list calls (a mutation that lands while the
		// entity bodies are being fetched would otherwise be invisible).
		isSearch = true
		first, listed, err := c.listTopPathways(gov, st.Species)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !listed {
			// A 404 listing is NOT an honest empty set — there is no trustworthy
			// authoritative total, so this must never become a confident Complete(0,0).
			listingMissing = true
		}
		ids = dedupSorted(first)
		startCount = int64(len(ids))
		authority = startCount
		endCount = startCount
	}

	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.queryEntity(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// This id is missing upstream; skip it. fetched < authoritative will
			// downgrade the result to BestEffort below (never a false Complete).
			continue
		}
		canonRaw, cerr := canonicalizeJSON(body)
		if cerr != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("reactome: retrieve: canonicalize %q: %w", id, cerr)
		}
		// Verify the body is actually the entity we asked for: a merged/redirected
		// stId returns a 200 body whose own stId differs from the requested id.
		// Counting it under the requested id would let an extraneous entity backfill
		// the count into a false Complete over the wrong record, so compare the
		// version-stripped base stId and skip (=> shortfall => downgrade) on a mismatch.
		if !bodyMatchesID(canonRaw, id) {
			substituted = true
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: canonRaw})
	}

	// search path: END-bracket re-list AFTER the fetch loop, so a listing mutation that
	// lands WHILE the entities were being fetched is caught. Set-equality, not just
	// count-equality: A->B->A keeps len equal but moves the membership, so compare
	// element-by-element on the two sorted slices. (A mutation that reverts entirely
	// between the two samples is irreducibly unobservable with two samples.)
	if isSearch && !listingMissing {
		second, listed, err := c.listTopPathways(gov, st.Species)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !listed {
			listingMissing = true
		} else {
			secondIDs := dedupSorted(second)
			endCount = int64(len(secondIDs))
			mutated = !equalStrings(ids, secondIDs)
		}
	}

	// Defensive re-sort by SourceAccession (the unique stId) before emit; the id
	// list is already sorted, but Normalize will sort again — order is imposed, not
	// inherited from the source (see shared rule).
	sort.Slice(raws, func(i, j int) bool { return raws[i].SourceAccession < raws[j].SourceAccession })

	version, err := c.databaseVersion(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       version,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if c.reconcile && !mutated && !listingMissing && !substituted && startCount == endCount && fetched == authority {
		// Reconciled: counts match, the listing id set was stable across the WHOLE
		// walk, every body matched its requested id, and every authoritative id
		// resolved to a body.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !c.reconcile:
		reason = fmt.Sprintf("reactome: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case listingMissing:
		reason = fmt.Sprintf("reactome: top-pathway listing returned 404 (no trustworthy authoritative total); fetched %d — count not reconciled", fetched)
	case mutated || startCount != endCount:
		reason = fmt.Sprintf("reactome: top-pathway listing mutated across the walk (start=%d end=%d, set-stable=%t); fetched %d — count not reconciled", startCount, endCount, !mutated, fetched)
	case substituted:
		reason = fmt.Sprintf("reactome: a fetched entity body's stId did not match its requested id (merged/redirected); fetched %d of %d — count not reconciled", fetched, authority)
	default:
		reason = fmt.Sprintf("reactome: fetched %d of %d (some entities missing/404) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// bodyMatchesID reports whether a fetched entity body is actually the entity that
// was requested: it compares the version-stripped base stId carried IN the body
// against the version-stripped requested id. A merged/redirected stId returns a 200
// body whose own stId differs, which must NOT be counted under the requested id. A
// body without a decodable stId is treated as a non-match (conservative: downgrade
// rather than trust an unverifiable body).
func bodyMatchesID(canonRaw []byte, requested string) bool {
	var probe struct {
		StID string `json:"stId"`
	}
	if err := json.Unmarshal(canonRaw, &probe); err != nil || probe.StID == "" {
		return false
	}
	return baseStId(probe.StID) == baseStId(requested)
}

// baseStId strips a trailing ".<version>" from a Reactome stId so a versioned
// request (R-HSA-68886.5) and the unversioned canonical body stId (R-HSA-68886)
// compare equal, while a genuinely different stId (a merge target) does not. A
// Reactome stId carries a dot ONLY before the version, so the first dot is the split.
func baseStId(id string) string {
	if i := strings.IndexByte(id, '.'); i >= 0 {
		return id[:i]
	}
	return id
}

// topPathway is the typed view over ONE element of the /data/pathways/top
// listing. Only stId is decoded — it is the only field the walk needs; the listing
// body is volatile metadata and is never a RawRecord (see shared rule).
type topPathway struct {
	StID string `json:"stId"`
}

// listTopPathways performs one GET /data/pathways/top/{species} under a Governor
// permit and returns the stIds of the top-level pathways. A 204/empty body is an
// honest empty listing, not an error. Outcome routing follows the shared rule.
func (c *Connector) listTopPathways(gov *contract.Governor, species string) ([]string, bool, error) {
	u := c.base + "/data/pathways/top/" + url.PathEscape(species)
	payload, status, err := c.get(gov, u, "list top pathways "+species)
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		// A 404 is NOT an honest empty set: the species route/listing is unavailable,
		// so there is no trustworthy authoritative total. listed=false forces the
		// caller to downgrade (never a confident Complete(0,0)).
		return nil, false, nil
	}
	if status == http.StatusNoContent || len(bytes.TrimSpace(payload)) == 0 {
		// A 204 / empty 200 body IS an honest empty listing (the species exists but has
		// no top-level pathways): listed=true with zero ids.
		return nil, true, nil
	}
	var list []topPathway
	if err := json.Unmarshal(payload, &list); err != nil {
		return nil, false, fmt.Errorf("reactome: list top pathways %s: decode: %w", species, err)
	}
	ids := make([]string, 0, len(list))
	for _, p := range list {
		if p.StID != "" {
			ids = append(ids, p.StID)
		}
	}
	return ids, true, nil
}

// queryEntity fetches one /data/query/{id} body under a Governor permit. It
// returns the verbatim body bytes (pre-canonicalization), the HTTP status, and an
// error. A 404 returns (nil, 404, nil) so the caller skips the missing id and
// downgrades. Outcome routing follows the shared rule.
func (c *Connector) queryEntity(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.base + "/data/query/" + url.PathEscape(id)
	payload, status, err := c.get(gov, u, "query entity "+id)
	if err != nil {
		return nil, status, err
	}
	if status == http.StatusNotFound {
		return nil, status, nil
	}
	return payload, status, nil
}

// databaseVersion fetches GET /data/database/version, a bare integer, as the
// RecordSet.SourceVersion watermark for the manifest. It is recorded but is NOT
// part of any per-record hash (see shared rule). A non-OK status yields "" rather
// than failing the whole retrieval — the version is provenance, not data.
func (c *Connector) databaseVersion(gov *contract.Governor) (string, error) {
	u := c.base + "/data/database/version"
	payload, status, err := c.get(gov, u, "database version")
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", nil
	}
	v := strings.TrimSpace(string(payload))
	// Validate it is a bare integer; anything else is recorded as-is but trimmed.
	if _, perr := strconv.Atoi(v); perr != nil {
		return v, nil
	}
	return v, nil
}

// get performs one GET under a Governor permit with the shared throttle/backoff
// loop. It returns the body bytes, the HTTP status, and any transport/upstream
// error. 404 is returned to the caller (not an error) so callers can route it.
func (c *Connector) get(gov *contract.Governor, u, what string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("reactome: %s: governor acquire: %w", what, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("reactome: %s: build request: %w", what, err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("reactome: %s: transport: %w", what, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("reactome: %s: read body: %w", what, rerr)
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
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("reactome: %s: throttled (429) after %d retries", what, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("reactome: %s: upstream %d", what, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("reactome: %s: unexpected status %d", what, status)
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
// function of rs.Records[*].Raw (see shared rule). Reactome specifics: it decodes
// each (already-canonicalized) Raw with json.Decoder.UseNumber so the integer-vs-
// float distinction survives, projects only STABLE entity paths, sorts every
// emitted slice by a Raw-derived key, and reads no clock and no map order.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var e entityDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&e); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("reactome: normalize %q: %w", rr.SourceAccession, err)
		}

		names := append([]string(nil), e.Name...)
		sort.Strings(names)
		speciesNames := e.speciesNames()
		sort.Strings(speciesNames)

		fields := map[string]any{
			"st_id":         e.StID,
			"st_id_version": e.StIDVersion,
			"db_id":         jsonNumberOrNil(e.DbID),
			"display_name":  e.DisplayName,
			"schema_class":  e.SchemaClass,
			"species_name":  e.SpeciesName,
			"species":       toAnySlice(speciesNames),
			"names":         toAnySlice(names),
			"is_in_disease": e.IsInDisease,
			"release_date":  e.ReleaseDate,
			"last_updated":  e.LastUpdatedDate,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
		})
	}
	// Impose the deterministic record-set order by SourceAccession (the unique
	// stId), independent of source/map order (see shared rule).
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

// --- typed view over the STABLE /data/query paths --------------------------

// entityDoc is the typed struct over the load-bearing, stable paths of a Reactome
// ContentService entity body. Decoding into a typed struct (NOT a blind map) means
// server byte-churn outside these paths cannot move the logical-record hash.
type entityDoc struct {
	StID            string      `json:"stId"`
	StIDVersion     string      `json:"stIdVersion"`
	DbID            json.Number `json:"dbId"`
	DisplayName     string      `json:"displayName"`
	SchemaClass     string      `json:"schemaClass"`
	SpeciesName     string      `json:"speciesName"`
	Name            []string    `json:"name"`
	IsInDisease     bool        `json:"isInDisease"`
	ReleaseDate     string      `json:"releaseDate"`
	LastUpdatedDate string      `json:"lastUpdatedDate"`
	Species         []struct {
		DisplayName string `json:"displayName"`
	} `json:"species"`
}

// speciesNames returns a fresh copy of the species displayNames. The caller sorts
// the copy so the emitted slice order is Raw-derived, never source/map order.
func (e *entityDoc) speciesNames() []string {
	out := make([]string, 0, len(e.Species))
	for _, s := range e.Species {
		out = append(out, s.DisplayName)
	}
	return out
}

// --- search filter -> species ----------------------------------------------

// speciesFromFilters extracts the single supported `species` filter (an NCBI
// taxon id) from the normalized filters, defaulting to human. An unknown filter
// field or a malformed species value is a caller-fixable error.
func speciesFromFilters(filters []contract.Filter) (string, error) {
	species := defaultSpecies
	for _, f := range filters {
		if f.Field != "species" {
			return "", fmt.Errorf("unknown filter field %q (only \"species\" is supported)", f.Field)
		}
		if f.Operator != "eq" {
			return "", fmt.Errorf("filter field %q uses operator %q; only \"eq\" is supported", f.Field, f.Operator)
		}
		if !isTaxonID(f.Value) {
			return "", fmt.Errorf("filter %q value %q is not a valid NCBI taxon id", f.Field, f.Value)
		}
		species = f.Value
	}
	return species, nil
}

// isTaxonID reports whether v is a positive integer NCBI taxon id.
func isTaxonID(v string) bool {
	if v == "" {
		return false
	}
	n, err := strconv.Atoi(v)
	return err == nil && n > 0
}

// --- stId validation -------------------------------------------------------

// validateStId rejects a blank or malformed stId so it becomes a caller-fixable
// 422 (UnsatisfiableQuery) at plan time instead of a wasted upstream GET.
func validateStId(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("blank id is not a valid stId")
	}
	if id != strings.TrimSpace(id) {
		return fmt.Errorf("id %q has surrounding whitespace", id)
	}
	if !stIdRe.MatchString(id) {
		return fmt.Errorf("id %q is not a valid Reactome stId (want R-XXX-<n>[.<v>])", id)
	}
	return nil
}

// --- small canon-friendly helpers ------------------------------------------

// dedupSorted returns the distinct elements of ss in sorted order. It is the
// imposed deterministic order over the id set (see shared rule).
func dedupSorted(ss []string) []string {
	seen := make(map[string]struct{}, len(ss))
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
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

// --- per-record Raw canonicalization (connector-local copy; see shared rule) ---

// canonicalizeJSON rewrites a JSON document into a stable, sorted-key byte form so
// the per-record Raw is byte-identical regardless of upstream key order or HTML
// escaping. Numbers are preserved as json.Number tokens (no float widening) and
// HTML escaping is disabled so <, >, & survive verbatim. This is the
// openfda/ensembl connector-local copy (per the determinism contract: each
// connector owns its canonicalizer).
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

// rule is one ORDERED filter-semantics rule. The slice order is load-bearing for
// the semantics Hash (taken over the ordered slice, never a Go map; see shared rule).
type rule struct {
	Field string `json:"field"`
	Op    string `json:"op"`
	Type  string `json:"type"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// Reactome search lists top-level pathways for a species, so the only filter is
// the species taxon id.
func defaultRules() []rule {
	return []rule{
		{Field: "species", Op: "eq", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics; its Hash is
// taken over the ordered rule slice (see shared rule). BenchmarkVerified is false
// until a live BioRetrievalBench run confirms the encoded semantics.
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		panic(fmt.Sprintf("reactome: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField
// list. Derived from the same ordered slice so it never leaks map order.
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
