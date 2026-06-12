// Package pdb is the PDB (RCSB) reference connector — the FIRST L2 connector for
// Pinakes and the pattern the other domain connectors copy. It implements the
// frozen contract.Connector interface over the two RCSB HTTP APIs (the Search
// API at search.rcsb.org and the Data API at data.rcsb.org) and is integrated by
// the wiring layer exactly like resolver/mock_test.go's mockConnector, with ONE
// addition: an injected httpDoer seam so Retrieve is hermetically testable with
// zero network in CI.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE: the logical-record hash must depend
// ONLY on RawRecord.Raw bytes (the verbatim RCSB Data-API /core/entry JSON),
// never on the Search API's query_id/score, never on wall-clock time, never on Go
// map order. The resolver's serveFresh round-trips the RAW RecordSet through the
// content-addressed store and Verify reloads those exact bytes and re-runs
// Normalize to re-derive the same hash (resolver.go serveFresh; verify.go
// rederive). Every byte that moves the hash therefore lives in RawRecord.Raw.
//
// Determinism is engineered, not incidental:
//
//   - Plan FORCES a deterministic Search sort (sort_by rcsb_id asc) and
//     results_content_type:[experimental]. RCSB's default sort is relevance
//     "score", which is non-deterministic; forcing rcsb_id asc is what makes the
//     pagination walk order reproducible.
//   - Retrieve paginates Search only to learn the authoritative total_count and
//     the (sorted) identifier list, then fetches one /core/entry/{id} Data-API
//     body per identifier as the RawRecord.Raw. The Search response (with its
//     volatile query_id/score) is NEVER the RawRecord — only entry bodies are.
//   - Normalize decodes Raw with json.Decoder.UseNumber into a typed struct over
//     STABLE entry paths only (so server byte-churn outside those paths cannot
//     move the hash), sorts every emitted slice by a Raw-derived key, and derives
//     SourceVersion deterministically from the data (max initial_release_date),
//     never from time.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is still exercised on every upstream call.
package pdb

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID is the connector id; it MUST match the Spec.ID, the resolver.Source
// key, and the SourceID stamped on every RecordSet/Plan.
const sourceID = "pdb"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "structures/1.0.0"

// maxPageSize is the RCSB Search API's hard cap on request_options.paginate.rows.
const maxPageSize int64 = 10000

// maxSearchBackoff caps the throttle backoff so a misbehaving upstream cannot
// hang Retrieve indefinitely; the retry budget below also bounds total attempts.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can synthesize
// 204/404/429/500 responses. No transport seam existed in the repo before this
// connector; rate limiting deliberately stays in the Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for RCSB PDB. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	search    string // Search API base, e.g. https://search.rcsb.org
	data      string // Data API base, e.g. https://data.rcsb.org
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the search/data endpoint bases, clamps the page size to the RCSB cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("pdb: New requires a non-nil httpDoer")
	}
	search := s.Endpoints["search"]
	data := s.Endpoints["data"]
	if search == "" || data == "" {
		return nil, fmt.Errorf("pdb: spec must declare both endpoints[\"search\"] and endpoints[\"data\"] (got search=%q data=%q)", search, data)
	}
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = maxPageSize
	}
	return &Connector{
		search:    search,
		data:      data,
		doer:      doer,
		pageSize:  ps,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// SearchBody is the fully-formed RCSB Search API request body for a `search`
	// (with the forced deterministic sort baked in). Empty for a `get`/`resolve`.
	SearchBody json.RawMessage `json:"search_body,omitempty"`
	// IDs is the explicit identifier list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative (total = len(IDs)). For
// search it translates the query's normalized filters into RCSB terminal text
// nodes (via the same rule table FilterSemantics publishes) AND-combined under a
// group node, and ALWAYS injects request_options.sort=[{rcsb_id asc}] and
// results_content_type:[experimental]. Forcing the sort is what makes the walk
// order reproducible; without it RCSB sorts by relevance score (non-deterministic).
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (and any unknown verb is treated as a filter-driven search)
		body, err := buildSearchBody(q.Filters, c.pageSize, 0)
		if err != nil {
			// Caller-fixable filter problem (unknown field/operator/value). 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("pdb: plan: %w", err))
		}
		st.SearchBody = body
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("pdb: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and paginates to completion
// with count reconciliation, honoring the complete-or-fail invariant: it returns
// CompleteState only when the fetched count reconciles against the source's
// authoritative total AND the total did not mutate mid-walk; otherwise BestEffort
// with a reason. NewComplete PANICS on count!=authoritative, so the guard below is
// load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("pdb: retrieve: decode steps: %w", err)
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
	)

	if len(st.IDs) > 0 {
		// get/resolve path: the identifier list is the authoritative set.
		ids = append([]string(nil), st.IDs...)
		n := int64(len(ids))
		startCount, endCount, authority = n, n, n
	} else {
		// search path: paginate to learn total_count + the sorted id list.
		for collected := int64(0); ; {
			page, total, err := c.searchPage(gov, st.SearchBody, collected, st.PageSize)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if collected == 0 {
				startCount = total
			}
			endCount = total
			authority = total
			ids = append(ids, page...)
			collected += int64(len(page))
			// Stop when we have collected the whole reported total, or a page came
			// back empty (defensive: a 0-row page with collected<total would
			// otherwise loop forever; the count mismatch downgrades below).
			if collected >= total || len(page) == 0 {
				break
			}
		}
	}

	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.getEntry(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// This id is missing upstream; skip it. fetched < authoritative will
			// downgrade the result to BestEffort below (never a false Complete).
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: body})
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if c.reconcile && startCount == endCount && fetched == authority {
		// Reconciled: counts match and the total was stable across the walk.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !c.reconcile:
		reason = fmt.Sprintf("pdb: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case startCount != endCount:
		reason = fmt.Sprintf("pdb: total_count mutated mid-walk (%d->%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	default:
		reason = fmt.Sprintf("pdb: fetched %d of %d (some entries missing/404) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// searchResponse is the typed view over the RCSB Search API 200 body. Only the
// stable, load-bearing fields are decoded: total_count and the identifier list.
// query_id and per-hit score are intentionally NOT decoded — they vary run to run
// and must never reach the RawRecord or the hash.
type searchResponse struct {
	TotalCount int64 `json:"total_count"`
	ResultSet  []struct {
		Identifier string `json:"identifier"`
	} `json:"result_set"`
}

// searchPage performs one Search API POST under a Governor permit. It returns the
// page's identifiers (in upstream-returned, already-sorted order) and the reported
// total_count. A 204 (no content) is zero hits, not an error. A 429 is parsed for
// Retry-After, reported as OutcomeThrottled, and retried with capped backoff. A
// 5xx or transport error is reported as OutcomeFailed and returned as an error.
func (c *Connector) searchPage(gov *contract.Governor, baseBody json.RawMessage, start, pageSize int64) ([]string, int64, error) {
	// Re-stamp the paginate.start for this page while preserving the forced sort
	// and filters captured at plan time.
	body, err := rePaginate(baseBody, start, pageSize)
	if err != nil {
		return nil, 0, fmt.Errorf("pdb: search: re-paginate: %w", err)
	}
	url := c.search + "/rcsbsearch/v2/query"

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("pdb: search: governor acquire: %w", err)
		}
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: search: build request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: search: transport: %w", err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: search: read body: %w", rerr)
		}

		switch {
		case status == http.StatusNoContent:
			// 204: no hits. Honest zero total, no body to decode.
			report(contract.OutcomeSuccess, 0)
			return nil, 0, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, fmt.Errorf("pdb: search: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: search: upstream %d", status)
		case status != http.StatusOK:
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: search: unexpected status %d", status)
		}

		report(contract.OutcomeSuccess, 0)
		var sr searchResponse
		dec := json.NewDecoder(bytes.NewReader(payload))
		if err := dec.Decode(&sr); err != nil {
			return nil, 0, fmt.Errorf("pdb: search: decode response: %w", err)
		}
		ids := make([]string, 0, len(sr.ResultSet))
		for _, r := range sr.ResultSet {
			ids = append(ids, r.Identifier)
		}
		return ids, sr.TotalCount, nil
	}
}

// getEntry fetches one /core/entry/{id} body under a Governor permit. It returns
// the verbatim body bytes (the RawRecord payload), the HTTP status, and an error.
// A 404 returns (nil, 404, nil) so the caller can skip the missing id and
// downgrade. A 429 is reported throttled and retried; a 5xx/transport error is
// reported failed and returned.
func (c *Connector) getEntry(gov *contract.Governor, id string) ([]byte, int, error) {
	url := c.data + "/rest/v1/core/entry/" + id

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("pdb: get entry %q: governor acquire: %w", id, err)
		}
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: get entry %q: build request: %w", id, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: get entry %q: transport: %w", id, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pdb: get entry %q: read body: %w", id, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Missing entry: not an error, a downgrade signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("pdb: get entry %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("pdb: get entry %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("pdb: get entry %q: unexpected status %d", id, status)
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
// function of rs.Records[*].Raw: it decodes each Raw with json.Decoder.UseNumber
// (so the integer-vs-float distinction survives into canon), projects only STABLE
// entry paths, sorts every emitted slice by a Raw-derived key, and stamps the
// mandatory unit context. SourceNative carries the verbatim Raw (excluded from the
// digest by canon). It never reads the clock, a Go map iteration order, or the
// Search response.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var e entryDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&e); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("pdb: normalize %q: %w", rr.SourceAccession, err)
		}

		methods := e.methods()
		sort.Strings(methods)
		peIDs := append([]string(nil), e.RcsbEntryContainerIdentifiers.PolymerEntityIDs...)
		sort.Strings(peIDs)
		asmIDs := append([]string(nil), e.RcsbEntryContainerIdentifiers.AssemblyIDs...)
		sort.Strings(asmIDs)

		fields := map[string]any{
			"pdb_id":               e.RcsbID,
			"title":                e.Struct.Title,
			"methods":              toAnySlice(methods),
			"deposit_date":         e.RcsbAccessionInfo.DepositDate,
			"initial_release_date": e.RcsbAccessionInfo.InitialReleaseDate,
			"revision_date":        e.RcsbAccessionInfo.RevisionDate,
			"major_revision":       jsonNumberOrNil(e.RcsbAccessionInfo.MajorRevision),
			"minor_revision":       jsonNumberOrNil(e.RcsbAccessionInfo.MinorRevision),
			"resolution":           resolutionsToAnySlice(e.RcsbEntryInfo.ResolutionCombined),
			"molecular_weight":     jsonNumberOrNil(e.RcsbEntryInfo.MolecularWeight),
			"polymer_entity_ids":   toAnySlice(peIDs),
			"assembly_ids":         toAnySlice(asmIDs),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Measured quantities MUST carry units (records.go section 7.4) so a
			// bare number is never ambiguous.
			Units: map[string]string{
				"resolution":       "angstrom",
				"molecular_weight": "kDa",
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

// deterministicSourceVersion derives the RecordSet.SourceVersion as a PURE,
// order-stable function of the Raw bodies: the maximum initial_release_date over
// the records (lexicographic max of the ISO-8601 strings, which is also
// chronological for this format). It reads no clock and no map order, so the
// snapshot SourceVersion that Verify re-derives from the stored bytes is stable.
// An empty record set yields "" (no records, no version).
func deterministicSourceVersion(raws []contract.RawRecord) string {
	var max string
	for _, rr := range raws {
		var e entryDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&e); err != nil {
			// A body that fails to decode here will also fail Normalize and surface
			// loudly there; for the version watermark we simply skip it.
			continue
		}
		if d := e.RcsbAccessionInfo.InitialReleaseDate; d > max {
			max = d
		}
	}
	return max
}

// --- typed view over the STABLE RCSB /core/entry paths ---------------------

// entryDoc is the typed struct over the load-bearing, stable paths of an RCSB
// Data-API entry body. Decoding into a typed struct (NOT a blind map) means
// server byte-churn outside these paths cannot move the logical-record hash.
// Numbers are kept as json.Number so canon's appendJSONNumber preserves the
// integer-vs-float distinction.
type entryDoc struct {
	RcsbID string `json:"rcsb_id"`
	Struct struct {
		Title string `json:"title"`
	} `json:"struct"`
	Exptl []struct {
		Method string `json:"method"`
	} `json:"exptl"`
	RcsbAccessionInfo struct {
		DepositDate        string      `json:"deposit_date"`
		InitialReleaseDate string      `json:"initial_release_date"`
		RevisionDate       string      `json:"revision_date"`
		MajorRevision      json.Number `json:"major_revision"`
		MinorRevision      json.Number `json:"minor_revision"`
	} `json:"rcsb_accession_info"`
	RcsbEntryInfo struct {
		ResolutionCombined []json.Number `json:"resolution_combined"`
		MolecularWeight    json.Number   `json:"molecular_weight"`
	} `json:"rcsb_entry_info"`
	RcsbEntryContainerIdentifiers struct {
		PolymerEntityIDs []string `json:"polymer_entity_ids"`
		AssemblyIDs      []string `json:"assembly_ids"`
	} `json:"rcsb_entry_container_identifiers"`
}

// methods returns a fresh copy of the experimental methods (exptl[].method). The
// caller sorts the copy so the emitted slice order is Raw-derived, never source-
// or map-order dependent.
func (e *entryDoc) methods() []string {
	out := make([]string, 0, len(e.Exptl))
	for _, x := range e.Exptl {
		out = append(out, x.Method)
	}
	return out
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

// resolutionsToAnySlice widens the resolution_combined json.Number list into
// []any of float64. Resolution is an inherently real-valued measurement (angstrom),
// never an integer identifier, so converting to float64 is loss-free for finite
// values (canon's appendFloat and appendJSONNumber produce identical bytes for a
// finite value, since both ultimately strconv.ParseFloat the same token). The
// payoff is that a non-finite poisoned value (e.g. a "1e400" token that overflows
// to +Inf) becomes a genuine float64(+Inf) that canon rejects LOUDLY via
// ErrNonFiniteFloat — the documented sentinel-vs-silent-corruption behavior — and
// element order is preserved verbatim (the source list is already stable).
//
// A token that is not parseable as a float at all (truly malformed) is left as its
// json.Number, which canon then rejects via ErrUnsupportedType — still a loud
// refusal, never a wrong-but-stable digest.
func resolutionsToAnySlice(ns []json.Number) []any {
	out := make([]any, len(ns))
	for i, n := range ns {
		f, err := strconv.ParseFloat(string(n), 64)
		switch {
		case err == nil:
			out[i] = f
		case math.IsInf(f, 0):
			// Range overflow (e.g. a "1e400" poison token) -> +/-Inf. KEEP the
			// non-finite value so canon raises ErrNonFiniteFloat rather than
			// silently masking the corruption.
			out[i] = f
		default:
			// Truly malformed token: hand the raw json.Number to canon, which
			// rejects it via ErrUnsupportedType. Still a loud refusal.
			out[i] = n
		}
	}
	return out
}

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an
// absent number, so a missing field becomes an explicit canon null rather than a
// spurious zero. An empty json.Number ("") is treated as absent.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// --- Search request body construction --------------------------------------

// buildSearchBody constructs an RCSB Search API request body from the normalized
// filters, with the FORCED deterministic sort and experimental content type baked
// in. It is the determinism-critical function: RCSB's default sort is relevance
// "score" (non-deterministic across runs); forcing sort_by rcsb_id asc is what
// makes the pagination walk reproducible. An empty filter set yields the
// match-all query (all experimental entries).
func buildSearchBody(filters []contract.Filter, pageSize, start int64) (json.RawMessage, error) {
	nodes, err := filtersToNodes(filters)
	if err != nil {
		return nil, err
	}

	var query map[string]any
	switch len(nodes) {
	case 0:
		// Match-all: RCSB accepts a single terminal full_text node with no value as
		// "everything", but the documented match-all is an empty group's terminal;
		// we use the rcsb structures-wide "all entries" terminal text node form.
		query = map[string]any{
			"type":    "terminal",
			"service": "text",
			"parameters": map[string]any{
				"attribute": "rcsb_entry_info.structure_determination_methodology",
				"operator":  "exists",
			},
		}
	case 1:
		query = nodes[0]
	default:
		query = map[string]any{
			"type":             "group",
			"logical_operator": "and",
			"nodes":            nodes,
		}
	}

	body := map[string]any{
		"query":       query,
		"return_type": "entry",
		"request_options": map[string]any{
			"results_content_type": []any{"experimental"},
			// FORCED deterministic sort — the single most important line for
			// reproducible pagination order.
			"sort": []any{
				map[string]any{"sort_by": "rcsb_id", "direction": "asc"},
			},
			"paginate": map[string]any{"start": start, "rows": pageSize},
		},
	}
	return json.Marshal(body)
}

// rePaginate rewrites only request_options.paginate.{start,rows} of an existing
// search body, preserving the forced sort and the filter query verbatim. It is
// used per page during the walk so the sort/query captured at plan time is never
// re-derived (and so cannot drift) between pages.
func rePaginate(base json.RawMessage, start, pageSize int64) (json.RawMessage, error) {
	if len(base) == 0 {
		return nil, fmt.Errorf("pdb: empty search body")
	}
	var m map[string]any
	if err := json.Unmarshal(base, &m); err != nil {
		return nil, err
	}
	ro, _ := m["request_options"].(map[string]any)
	if ro == nil {
		ro = map[string]any{}
		m["request_options"] = ro
	}
	ro["paginate"] = map[string]any{"start": start, "rows": pageSize}
	return json.Marshal(m)
}

// filtersToNodes translates normalized filters into RCSB terminal text nodes
// using the same ordered rule table FilterSemantics publishes. An unknown field
// or operator is a hard error so a caller's filter is never silently dropped.
func filtersToNodes(filters []contract.Filter) ([]map[string]any, error) {
	if len(filters) == 0 {
		return nil, nil
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	nodes := make([]map[string]any, 0, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return nil, fmt.Errorf("pdb: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return nil, fmt.Errorf("pdb: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		params := map[string]any{
			"attribute": r.RCSBAttribute,
			"operator":  r.RCSBOperator,
			"value":     coerceValue(r.Type, f.Value),
		}
		nodes = append(nodes, map[string]any{
			"type":       "terminal",
			"service":    "text",
			"parameters": params,
		})
	}
	return nodes, nil
}

// coerceValue converts a string filter value to the JSON type RCSB expects for
// the rule's declared type. A non-numeric value for a numeric rule falls back to
// the raw string (RCSB will reject it loudly, surfacing the bad value).
func coerceValue(typ, v string) any {
	switch typ {
	case "integer":
		if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
			return iv
		}
	case "number":
		if fv, err := strconv.ParseFloat(v, 64); err == nil {
			return fv
		}
	}
	return v
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an RCSB
// search attribute/operator. The slice order is load-bearing: the semantics Hash
// is computed over json.Marshal of the ordered slice, NEVER a Go map (which would
// leak iteration order into the hash).
type rule struct {
	Field         string   `json:"field"`
	Op            string   `json:"op"`             // normalized operator the caller uses
	RCSBAttribute string   `json:"rcsb_attribute"` // upstream search attribute
	RCSBOperator  string   `json:"rcsb_operator"`  // upstream search operator
	Type          string   `json:"type"`           // JSON-Schema type for catalog
	Enum          []string `json:"enum,omitempty"` // closed value set, if any
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// exptl.method is the UPPERCASE controlled vocabulary RCSB exact_match expects
// (NOT the short rcsb_entry_info.experimental_method values like "X-ray").
func defaultRules() []rule {
	return []rule{
		{
			Field:         "experimental_method",
			Op:            "eq",
			RCSBAttribute: "exptl.method",
			RCSBOperator:  "exact_match",
			Type:          "string",
			Enum: []string{
				"X-RAY DIFFRACTION",
				"ELECTRON MICROSCOPY",
				"SOLUTION NMR",
				"NEUTRON DIFFRACTION",
				"ELECTRON CRYSTALLOGRAPHY",
				"SOLID-STATE NMR",
				"FIBER DIFFRACTION",
			},
		},
		{
			Field:         "organism_name",
			Op:            "eq",
			RCSBAttribute: "rcsb_entity_source_organism.ncbi_scientific_name",
			RCSBOperator:  "exact_match",
			Type:          "string",
		},
		{
			Field:         "organism_taxon_id",
			Op:            "in",
			RCSBAttribute: "rcsb_entity_source_organism.ncbi_taxonomy_id",
			RCSBOperator:  "in",
			Type:          "integer",
		},
		{
			Field:         "uniprot_accession",
			Op:            "in",
			RCSBAttribute: "rcsb_polymer_entity_container_identifiers.reference_sequence_identifiers.database_accession",
			RCSBOperator:  "in",
			Type:          "string",
		},
		{
			Field:         "resolution",
			Op:            "lte",
			RCSBAttribute: "rcsb_entry_info.resolution_combined",
			RCSBOperator:  "less_or_equal",
			Type:          "number",
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the RCSB web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("pdb: marshal semantics rules: %v", err))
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
			Enum:      r.Enum,
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
