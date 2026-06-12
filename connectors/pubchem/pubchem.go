// Package pubchem is the PubChem (PUG-REST) L2 connector for the "compounds"
// domain. It is an offset-into-sorted-ID-list, per-entry-JSON-fetch archetype —
// structurally the PDB connector (search -> ID list -> per-entry fetch) over the
// single PUG-REST base at pubchem.ncbi.nlm.nih.gov/rest/pug. It implements the
// frozen contract.Connector interface with an injected httpDoer seam so Retrieve
// is hermetically testable with zero network.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE: the logical-record hash depends
// ONLY on the content-addressed RecordSet — the verbatim per-CID
// /compound/cid/{cid}/record/JSON body bytes (RawRecord.Raw) plus the
// deterministic per-record accession (the CID, which also feeds LogicalID). It
// NEVER depends on the volatile search/listkey envelope (ListKey, EntrezWebEnv,
// EntrezQueryKey, EntrezURL, Size), the x-throttling-control header, wall-clock
// time, or Go map order. The resolver round-trips the RAW RecordSet through the
// content-addressed store and Verify reloads those exact bytes and re-runs
// Normalize to re-derive the same hash.
//
// Determinism is engineered, not incidental. The decisive PubChem twists vs PDB:
//
//   - NO server-side sort. PubChem returns CIDs in RELEVANCE order, not sorted.
//     Retrieve FORCES a numeric-ascending CID sort client-side after collecting
//     the full listkey set — that forced sort is the reproducible-walk keystone
//     (the analogue of PDB forcing sort_by rcsb_id asc).
//   - The authoritative total is IdentifierList.Size, a BODY field on the
//     listkey search response (like PDB's total_count, but never a header). It is
//     tracked with a totalKnown flag: an absent/unparseable Size is UNKNOWN, not
//     zero, so we never emit a false Complete(0,0).
//   - NO per-record version and NO release endpoint. SourceVersion is a
//     data-derived digest over the sorted CIDs + each Raw body digest (like PDB's
//     deterministicSourceVersion), a pure order-stable function of the verbatim
//     Raw set, attested by Verify.
//   - Throttling is HTTP 503 with NO Retry-After (not 429). 503 maps to
//     OutcomeThrottled + capped exponential backoff; it does NOT trip the breaker
//     (a rate limit is not an outage). A genuine 5xx other than 503 is a hard
//     failure.
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is exercised on every upstream call.
package pubchem

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
)

// sourceID is the connector id; it MUST match the Spec.ID, the resolver.Source
// key, and the SourceID stamped on every RecordSet/Plan.
const sourceID = "pubchem"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "compounds/1.0.0"

// maxPageSize clamps the listkey slice size (listkey_count). PUG-REST handles
// large slices; we clamp generously so a misconfigured spec cannot request an
// absurd page.
const maxPageSize int64 = 10000

// Throttle/backoff budget. PubChem overload is HTTP 503 with NO Retry-After, so
// backoff is always the capped exponential schedule; there is no header to honor.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// hardPageCap is an absolute backstop on the number of listkey pages walked, so a
// pathological upstream (Size huge, pages never empty, never reaching Size)
// cannot loop forever. The walk also stops on Size reached or an empty page.
const hardPageCap = 100000

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can
// synthesize 404/503/500 responses. Rate limiting deliberately stays in the
// Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for PubChem. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // PUG-REST base, e.g. https://pubchem.ncbi.nlm.nih.gov/rest/pug
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the cap, and precomputes
// the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("pubchem: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("pubchem: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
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
	// SearchPath is the PUG-REST search path (with list_return=listkey baked in)
	// for a `search`, relative to the rest base, e.g.
	// "/compound/name/aspirin/cids/JSON?list_return=listkey". Empty for get/resolve.
	SearchPath string `json:"search_path,omitempty"`
	// IDs is the explicit CID list for a `get`/`resolve`. Empty for `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes exactly as planned (honor the plan, not live config).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the CID list is authoritative (total = len(IDs)). For search it
// translates the query's normalized filters into ONE PUG-REST search verb via the
// same ordered rule table FilterSemantics publishes (e.g. name eq -> /name/{v}),
// and bakes list_return=listkey onto the path. The forced numeric-ascending CID
// sort is connector POLICY applied post-listkey in Retrieve, not a server param
// (PubChem has no sort_by), so there is nothing to inject into the path here.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		path, err := buildSearchPath(q.Filters)
		if err != nil {
			// Caller-fixable: search requires exactly one non-empty filter. 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("pubchem: plan: %w", err))
		}
		st.SearchPath = path
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("pubchem: plan: marshal steps: %w", err)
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
// with count reconciliation, honoring complete-or-fail: it returns CompleteState
// only when the fetched count reconciles against IdentifierList.Size AND that
// total was known and stable across the walk; otherwise BestEffort with a reason.
// NewComplete PANICS on count!=authoritative, so the guards below are load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("pubchem: retrieve: decode steps: %w", err)
	}
	// Honor the plan-snapshotted policy, not the connector's current fields.
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = c.pageSize
	}

	var (
		cids                 []int64
		startSize, endSize   int64
		totalKnown           bool
		startKnown, endKnown bool
		unstable             bool // search re-listed a CID -> unstable enumeration
	)

	if len(st.IDs) > 0 {
		// get/resolve path: the CID list is the authoritative set. A caller-supplied
		// duplicate is benign — dedupe it silently and stay reconcilable.
		var derr error
		cids, derr = parseAndDedupGetIDs(st.IDs)
		if derr != nil {
			// Caller-fixable: a get/resolve id that is not a numeric pubchem_cid. 422.
			return contract.RecordSet{}, contract.Completeness{}, contract.UnsatisfiableQuery(fmt.Errorf("pubchem: retrieve: %w", derr))
		}
		n := int64(len(cids))
		startSize, endSize = n, n
		totalKnown, startKnown, endKnown = true, true, true
	} else {
		// search path: GET the listkey search response (authoritative Size + ListKey),
		// then page the CIDs until collected == Size or an empty page.
		listKey, size, sizeOK, err := c.searchListKey(gov, st.SearchPath)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		startSize, startKnown = size, sizeOK
		endSize, endKnown = size, sizeOK
		totalKnown = sizeOK

		seen := make(map[int64]bool)
		for page, collected := int64(0), int64(0); ; page++ {
			if listKey == "" {
				// Known-zero search (404+Fault): no listkey to page, so do NOT issue a
				// spurious GET against a malformed empty-listkey URL. size==0/known ->
				// Complete(0,0) below.
				break
			}
			if page >= hardPageCap {
				unstable = true
				break
			}
			got, pErr := c.listKeyPage(gov, listKey, collected, pageSize)
			if pErr != nil {
				return contract.RecordSet{}, contract.Completeness{}, pErr
			}
			if len(got) == 0 {
				break
			}
			for _, cid := range got {
				if seen[cid] {
					// A re-listed CID on the search path is an unstable-enumeration
					// signal: dedupe (never fetch/count twice) and downgrade.
					unstable = true
					continue
				}
				seen[cid] = true
				cids = append(cids, cid)
			}
			collected += int64(len(got))
			// Stop once we have collected the whole reported total (when known).
			if sizeOK && int64(len(cids)) >= size {
				break
			}
		}
	}

	// FORCED numeric-ascending CID sort — the reproducible walk order. PubChem has
	// no server sort; relevance order is the determinism hazard, so we impose one.
	sort.Slice(cids, func(i, j int) bool { return cids[i] < cids[j] })

	raws := make([]contract.RawRecord, 0, len(cids))
	for _, cid := range cids {
		body, status, err := c.getRecord(gov, cid)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// Missing CID upstream: skip it. fetched < authoritative downgrades to
			// BestEffort below (never a false Complete).
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: strconv.FormatInt(cid, 10), Raw: body})
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       deterministicSourceVersion(raws),
		Records:             raws,
		RetrievalStartCount: startSize,
		RetrievalEndCount:   endSize,
	}

	fetched := int64(len(raws))
	stableSize := startKnown && endKnown && startSize == endSize
	switch {
	case c.reconcile && totalKnown && !unstable && stableSize && fetched == startSize:
		// Reconciled: Size known, stable, and the fetched count matches it.
		return rs, contract.NewComplete(fetched, startSize), nil
	case !c.reconcile:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("pubchem: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)), nil
	case !totalKnown:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("pubchem: IdentifierList.Size absent/unparseable (total UNKNOWN); fetched %d — count not reconciled", fetched)), nil
	case unstable:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("pubchem: unstable enumeration (a CID was re-listed across pages); fetched %d — count not reconciled", fetched)), nil
	case !stableSize:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("pubchem: IdentifierList.Size mutated mid-walk (%d->%d); fetched %d — count not reconciled", startSize, endSize, fetched)), nil
	default:
		return rs, contract.NewBestEffort(fetched, fmt.Sprintf("pubchem: fetched %d of %d (some CIDs missing/404) — count not reconciled", fetched, startSize)), nil
	}
}

// listKeyResponse is the typed view over the listkey-search and listkey-paging
// 200 bodies. Size/ListKey are read ONLY to drive the walk; they are volatile,
// request-echo fields and NEVER enter a RawRecord or the hash. CID is decoded as
// json.Number so an absurd token surfaces loudly rather than truncating.
type listKeyResponse struct {
	IdentifierList struct {
		// ListKey is an OPAQUE transient Entrez-history token delivered as a JSON
		// STRING — it is frequently alphanumeric (e.g. "MCID_..."), so it MUST be
		// decoded as a string, never json.Number (which would hard-fail on it). It is
		// only URL-path-escaped to drive paging; it never enters a RawRecord or the hash.
		ListKey string        `json:"ListKey"`
		Size    *json.Number  `json:"Size"`
		CID     []json.Number `json:"CID"`
	} `json:"IdentifierList"`
}

// searchListKey performs the ONE listkey search GET under a Governor permit and
// returns (ListKey, Size, sizeKnown, error). An absent/unparseable Size yields
// sizeKnown=false (UNKNOWN, never 0). A 404 + Fault is an empty result set
// (Size 0, known) — a missing search term is an honest zero, not an error.
func (c *Connector) searchListKey(gov *contract.Governor, searchPath string) (string, int64, bool, error) {
	body, status, err := c.get(gov, c.rest+searchPath)
	if err != nil {
		return "", 0, false, err
	}
	if status == http.StatusNotFound {
		// PUGREST.NotFound: zero hits. Honest, known-zero total.
		return "", 0, true, nil
	}
	if status != http.StatusOK {
		return "", 0, false, fmt.Errorf("pubchem: search: unexpected status %d", status)
	}
	var lr listKeyResponse
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&lr); err != nil {
		return "", 0, false, fmt.Errorf("pubchem: search: decode response: %w", err)
	}
	listKey := lr.IdentifierList.ListKey
	if listKey == "" {
		return "", 0, false, fmt.Errorf("pubchem: search: response missing IdentifierList.ListKey")
	}
	size, sizeOK := int64(0), false
	if lr.IdentifierList.Size != nil {
		if v, perr := strconv.ParseInt(lr.IdentifierList.Size.String(), 10, 64); perr == nil && v >= 0 {
			size, sizeOK = v, true
		}
	}
	return listKey, size, sizeOK, nil
}

// listKeyPage fetches one offset slice of CIDs from the Entrez-history listkey
// under a Governor permit. A 404 (an expired/transient listkey) returns an empty
// page rather than an error so the walk terminates and downgrades; the count
// mismatch is then reconciled honestly.
func (c *Connector) listKeyPage(gov *contract.Governor, listKey string, start, count int64) ([]int64, error) {
	u := fmt.Sprintf("%s/compound/listkey/%s/cids/JSON?listkey_start=%d&listkey_count=%d",
		c.rest, url.PathEscape(listKey), start, count)
	body, status, err := c.get(gov, u)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("pubchem: listkey page: unexpected status %d", status)
	}
	var lr listKeyResponse
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&lr); err != nil {
		return nil, fmt.Errorf("pubchem: listkey page: decode response: %w", err)
	}
	out := make([]int64, 0, len(lr.IdentifierList.CID))
	for _, n := range lr.IdentifierList.CID {
		v, perr := strconv.ParseInt(n.String(), 10, 64)
		if perr != nil {
			return nil, fmt.Errorf("pubchem: listkey page: invalid CID %q", n.String())
		}
		out = append(out, v)
	}
	return out, nil
}

// getRecord fetches one /compound/cid/{cid}/record/JSON body under a Governor
// permit. The verbatim body bytes are the RawRecord payload (a single-compound
// envelope). A 404 returns (nil, 404, nil) so the caller skips the missing CID
// and downgrades. A 503 is throttled-and-retried; any other 5xx is a hard error.
func (c *Connector) getRecord(gov *contract.Governor, cid int64) ([]byte, int, error) {
	u := fmt.Sprintf("%s/compound/cid/%d/record/JSON", c.rest, cid)
	body, status, err := c.get(gov, u)
	if err != nil {
		return nil, status, err
	}
	return body, status, nil
}

// get performs one GET under a Governor permit with the PubChem throttle policy:
// a 200 is success; a 404 is reported success (a downgrade signal, not an outage);
// a 503 is OutcomeThrottled + capped backoff (NO Retry-After to honor) and is
// retried; any other 5xx is OutcomeFailed and returned as an error.
func (c *Connector) get(gov *contract.Governor, u string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("pubchem: GET %s: governor acquire: %w", u, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pubchem: GET %s: build request: %w", u, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pubchem: GET %s: transport: %w", u, err)
		}
		payload, status, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("pubchem: GET %s: read body: %w", u, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Missing resource: not an error, a downgrade/zero signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusServiceUnavailable:
			// PubChem overload. 503 with NO Retry-After -> throttled + capped backoff;
			// it is NOT a breaker failure (a rate limit is not an outage).
			report(contract.OutcomeThrottled, 0)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("pubchem: GET %s: throttled (503) after %d retries", u, attempt)
			}
			backoff(attempt)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("pubchem: GET %s: upstream %d", u, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("pubchem: GET %s: unexpected status %d", u, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes and status. PubChem
// carries no Retry-After (503 throttling is header-less), so none is parsed.
func readBody(resp *http.Response) ([]byte, int, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return b, resp.StatusCode, nil
}

// backoff sleeps before a throttle retry using capped exponential backoff. There
// is no Retry-After on a PubChem 503, so the schedule is purely time-based. It is
// the only time-dependent call in the connector and never influences the hash.
func backoff(attempt int) {
	d := baseBackoff << attempt
	if d > maxBackoff || d <= 0 {
		d = maxBackoff
	}
	time.Sleep(d)
}

// parseAndDedupGetIDs parses caller-supplied get/resolve CID strings into ints,
// rejecting a non-numeric id loudly, and deduplicates benignly (first-seen order;
// a caller repeating an id is not an error and stays reconcilable).
func parseAndDedupGetIDs(ids []string) ([]int64, error) {
	seen := make(map[int64]bool, len(ids))
	out := make([]int64, 0, len(ids))
	for _, s := range ids {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("pubchem: invalid CID %q (must be a numeric pubchem_cid)", s)
		}
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out, nil
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw: it decodes each verbatim single-compound body
// with json.Decoder.UseNumber (so integer-vs-float survives into canon),
// projects only STABLE compound paths (cid, charge, count.*, and a projected
// props table keyed by urn.label/urn.name), sorts every emitted slice by a
// Raw-derived key, and stamps the mandatory unit context. The large structural
// blocks (atoms/bonds/coords) stay in the verbatim Raw (which is hashed) but are
// NOT re-emitted as normalized fields. It never reads the clock, a Go map
// iteration order, or the listkey envelope.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		comp, err := decodeCompound(rr.Raw)
		if err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("pubchem: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"cid":    jsonNumberOrNil(comp.cid()),
			"charge": jsonNumberOrNil(comp.Charge),
		}
		// count.* projected as a stable nested object (keys are canon-sorted).
		if len(comp.Count) > 0 {
			counts := make(map[string]any, len(comp.Count))
			for k, v := range comp.Count {
				counts[k] = jsonNumberOrNil(v)
			}
			fields["counts"] = counts
		}
		// props[] projected into a sorted array of {key,value} objects. Strings stay
		// verbatim strings (the "180.16" MolecularWeight is NEVER reparsed to a
		// float — that would silently move bytes); numerics stay json.Number.
		props := comp.projectedProps()
		if len(props) > 0 {
			fields["properties"] = props
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Measured quantities MUST carry units (records.go 7.4) so a bare number
			// is never ambiguous. Only emitted properties that carry a unit appear.
			Units: map[string]string{
				"molecular_weight":               "g/mol",
				"exact_mass":                     "g/mol",
				"monoisotopic_mass":              "g/mol",
				"topological_polar_surface_area": "Å²",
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

// deterministicSourceVersion derives RecordSet.SourceVersion as a PURE,
// order-stable function of the Raw bodies. PubChem exposes NO release/version
// field, so the watermark is a digest over the sorted CIDs concatenated with each
// record's Raw digest (like PDB's data-derived version): canon.HashBytes of
// "cid:<n>\n<sha256(raw)>\n" lines, sorted by CID. It reads no clock and no map
// order, so the snapshot SourceVersion Verify re-derives from the stored bytes is
// stable. An empty record set yields "" (no records, no version).
func deterministicSourceVersion(raws []contract.RawRecord) string {
	if len(raws) == 0 {
		return ""
	}
	type entry struct {
		cid    int64
		digest string
	}
	es := make([]entry, 0, len(raws))
	for _, rr := range raws {
		cid, _ := strconv.ParseInt(rr.SourceAccession, 10, 64)
		es = append(es, entry{cid: cid, digest: canon.HashBytes(rr.Raw)})
	}
	sort.Slice(es, func(i, j int) bool { return es[i].cid < es[j].cid })
	var buf []byte
	for _, e := range es {
		buf = append(buf, []byte("cid:"+strconv.FormatInt(e.cid, 10)+"\n")...)
		buf = append(buf, []byte(e.digest+"\n")...)
	}
	return canon.HashBytes(buf)
}

// --- typed view over the STABLE PubChem compound paths ----------------------

// compoundEnvelope is the typed view over a single-compound record/JSON body.
// Decoding into a typed struct (NOT a blind map) means server byte-churn outside
// these paths cannot move the logical-record hash. Numbers are json.Number so
// canon's appendJSONNumber preserves the integer-vs-float distinction.
type compoundEnvelope struct {
	PCCompounds []compound `json:"PC_Compounds"`
}

type compound struct {
	ID struct {
		ID struct {
			CID json.Number `json:"cid"`
		} `json:"id"`
	} `json:"id"`
	Charge json.Number            `json:"charge"`
	Count  map[string]json.Number `json:"count"`
	Props  []propEntry            `json:"props"`
}

type propEntry struct {
	URN struct {
		Label string `json:"label"`
		Name  string `json:"name"`
	} `json:"urn"`
	Value struct {
		IVal *json.Number `json:"ival"`
		FVal *json.Number `json:"fval"`
		SVal *string      `json:"sval"`
		// binary fingerprints (datatype 16) are intentionally NOT projected.
	} `json:"value"`
}

// cid returns the compound's CID as a json.Number (id.id.cid).
func (c compound) cid() json.Number { return c.ID.ID.CID }

// decodeCompound decodes a verbatim single-compound envelope and returns its one
// compound. A body with not-exactly-one compound is a hard error (the connector
// fetches one CID per record so the envelope must hold exactly one).
func decodeCompound(raw []byte) (compound, error) {
	var env compoundEnvelope
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return compound{}, err
	}
	if len(env.PCCompounds) != 1 {
		return compound{}, fmt.Errorf("expected exactly one PC_Compounds entry, got %d", len(env.PCCompounds))
	}
	return env.PCCompounds[0], nil
}

// projectedProps projects the props[] table into a deterministic []any of
// {key,value} objects, sorted by the Raw-derived composite key ("label|name").
// String values stay verbatim strings (json.Number is never applied to a string,
// so MolecularWeight "180.16" stays the string "180.16"); ival/fval stay
// json.Number so the integer-vs-float distinction survives into canon. A prop
// with no scalar value (e.g. a binary fingerprint) is skipped.
func (c compound) projectedProps() []any {
	type kv struct {
		key string
		val any
	}
	kvs := make([]kv, 0, len(c.Props))
	for _, p := range c.Props {
		key := p.URN.Label
		if p.URN.Name != "" {
			key = key + "|" + p.URN.Name
		}
		var val any
		switch {
		case p.Value.SVal != nil:
			val = *p.Value.SVal
		case p.Value.IVal != nil:
			val = *p.Value.IVal
		case p.Value.FVal != nil:
			val = *p.Value.FVal
		default:
			continue // no projectable scalar (e.g. binary fingerprint)
		}
		kvs = append(kvs, kv{key: key, val: val})
	}
	// Sort by the Raw-derived composite key so emit order is never source- or
	// map-order dependent. Keys are unique per (label,name); duplicates would be a
	// source-data anomaly, but a stable sort keeps the result total either way.
	sort.SliceStable(kvs, func(i, j int) bool { return kvs[i].key < kvs[j].key })
	out := make([]any, 0, len(kvs))
	for _, e := range kvs {
		out = append(out, map[string]any{"key": e.key, "value": e.val})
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

// --- search path construction -----------------------------------------------

// buildSearchPath translates the normalized filters into a single PUG-REST search
// verb path with list_return=listkey baked on, using the same ordered rule table
// FilterSemantics publishes. Exactly ONE filter is supported per search (PubChem
// search verbs take one term); zero or multiple filters, an unknown field, or a
// wrong operator are HARD errors so a caller's filter is never silently dropped.
func buildSearchPath(filters []contract.Filter) (string, error) {
	if len(filters) != 1 {
		return "", fmt.Errorf("pubchem: search requires exactly one filter (PubChem search verbs take one term); got %d", len(filters))
	}
	f := filters[0]
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	r, ok := byField[f.Field]
	if !ok {
		return "", fmt.Errorf("pubchem: unknown filter field %q", f.Field)
	}
	if f.Operator != r.Op {
		return "", fmt.Errorf("pubchem: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
	}
	if f.Value == "" {
		return "", fmt.Errorf("pubchem: filter field %q requires a non-empty value", f.Field)
	}
	return fmt.Sprintf("/compound/%s/%s/cids/JSON?list_return=listkey", r.Verb, url.PathEscape(f.Value)), nil
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a
// PUG-REST search verb. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would
// leak iteration order into the hash).
type rule struct {
	Field string `json:"field"` // normalized field the caller uses
	Op    string `json:"op"`    // normalized operator
	Verb  string `json:"verb"`  // PUG-REST search verb segment
	Type  string `json:"type"`  // JSON-Schema type for the catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
func defaultRules() []rule {
	return []rule{
		{Field: "name", Op: "eq", Verb: "name", Type: "string"},
		{Field: "molecular_formula", Op: "eq", Verb: "fastformula", Type: "string"},
		{Field: "smiles", Op: "eq", Verb: "smiles", Type: "string"},
		{Field: "inchikey", Op: "eq", Verb: "inchikey", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the PubChem web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("pubchem: marshal semantics rules: %v", err))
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
