// Package ensembl is the Ensembl (rest.ensembl.org) L2 connector. It implements
// the frozen contract.Connector interface over the Ensembl REST API and is wired
// into the resolver exactly like the PDB reference, with the same injected
// httpDoer seam so Retrieve is hermetically testable with zero network.
//
// Ensembl is its OWN archetype (see .planning/connector-fanout-plan.md §1.E). It
// is lookup-oriented, not search-oriented: there is NO /search endpoint, NO
// total_count body field, and NO count header. So the "search→list→per-entry"
// shape is built on /overlap/region (genomic-region enumeration) and the
// authoritative total is DERIVED in-connector — len(deduped + id-sorted overlap
// array) for a region search, len(ids) for a get/resolve — never a number the
// server hands us.
//
// THE SINGLE LOAD-BEARING DEVIATION FROM PDB: the per-record raw body is NOT
// byte-stable. Ensembl is Perl/Catalyst with hash-key randomization, so the SAME
// logical record comes back with DIFFERENT JSON key order on every request
// (proven live: 3 identical GETs → 3 different sha256). PDB hashes verbatim
// /core/entry bytes; here that would make the snapshot version churn every
// request. So the Raw we store is CANONICALIZED — decoded (UseNumber, so the
// integer-vs-float distinction survives) and re-serialized with recursively
// sorted keys — BEFORE it is stored as RawRecord.Raw. That canonical form is what
// the resolver content-addresses, hashes, and Verify re-derives. Two requests for
// the same gene therefore collapse to ONE snapshot version and ONE logical hash.
//
// Everything else is the engineered-determinism discipline shared with PDB and
// the hardened UniProt/ncbiprotein connectors:
//
//   - Plan FORCES the walk order: there is no upstream sort param and the overlap
//     array order is stable-but-undocumented, so we impose our own sort by gene id
//     ascending in Retrieve, and Plan enforces the hard 5 Mb /overlap/region
//     window cap up front (never a silent truncation that would fake a Complete).
//   - Retrieve reads the integer release from /info/data ONCE at the start and
//     RE-CHECKS it at the end; a release change mid-walk → BestEffort. The release
//     becomes RecordSet.SourceVersion (baked into the content-addressed snapshot,
//     attested by Verify).
//   - ids are de-duplicated (first-seen, preserving the forced sort) so a re-listed
//     id is neither counted toward reconciliation nor fetched twice; an id absent
//     from the lookup response is skipped → fetched < authoritative → BestEffort
//     (never a false Complete).
//   - Normalize is a PURE function of the canonicalized Raw: it decodes a TYPED
//     struct over stable paths with json.Decoder.UseNumber, projects only those
//     paths, and stamps the mandatory unit context. It is 1:1 record-count-
//     preserving (checkedNormalize enforces); drops happen only in Retrieve.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (AcquireWithOutcome on every upstream call),
// not in the transport, so the fake doer in tests is purely a fixture oracle and
// the Governor seam is exercised on every call. 429 Retry-After is honored via the
// Governor backoff path, never on the hash path.
package ensembl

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

// sourceID is the connector id; it MUST match the Spec.ID, the resolver.Source
// key, and the SourceID stamped on every RecordSet/Plan.
const sourceID = "ensembl"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "genomics/1.0.0"

// maxRegionSpan is the Ensembl /overlap/region hard window cap: a request whose
// region length exceeds 5,000,000 bp is rejected upstream with a 400. We enforce
// it at Plan so a single overlap call is the COMPLETE authoritative set for its
// window — there is no hidden server-side truncation that could fake a Complete.
const maxRegionSpan int64 = 5_000_000

// defaultBatchSize is the POST /lookup/id batch size for per-entry hydration when
// the spec does not declare one.
const defaultBatchSize int64 = 1000

// throttle/backoff budget — identical discipline to the PDB reference. The only
// time-dependent calls in the connector; they never influence the hash.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can synthesize
// 404/429/500 responses. Rate limiting deliberately stays in the Governor.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for Ensembl REST. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // REST API base, e.g. https://rest.ensembl.org
	doer      httpDoer
	batchSize int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the batch size, and precomputes the
// filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("ensembl: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("ensembl: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = strings.TrimRight(rest, "/")
	bs := int64(s.Pagination.PageSize)
	if bs <= 0 {
		bs = defaultBatchSize
	}
	return &Connector{
		rest:      rest,
		doer:      doer,
		batchSize: bs,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. It
// snapshots the policy at plan time (BatchSize/Reconcile) so a stored plan
// executes EXACTLY as planned, not against the connector's current fields
// (review-hardening checklist §6.6: honor the plan, not live config).
type planSteps struct {
	// Region search fields. Species + Region + Feature are populated for a
	// `search`; empty for a `get`/`resolve`.
	Species string `json:"species,omitempty"`
	Region  string `json:"region,omitempty"`
	Feature string `json:"feature,omitempty"`
	// IDs is the explicit identifier list for a `get`/`resolve`. Empty for search.
	IDs []string `json:"ids,omitempty"`
	// Reconcile snapshots the reconcile policy at plan time; Retrieve reads it
	// (NOT the connector's live field) so a stored plan executes as planned.
	Reconcile bool `json:"reconcile"`
	// BatchSize is RESERVED for a future POST /lookup hydration-batching path; v1
	// hydrates one id per GET /lookup/id, so it is snapshotted but not yet consumed.
	BatchSize int64 `json:"batch_size,omitempty"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative (total = len(ids) after
// dedup). For search it translates the normalized filters into a species + region
// (+ optional feature) via the same ordered rule table FilterSemantics publishes,
// and REJECTS at plan time any region whose span exceeds the 5 Mb /overlap/region
// cap (a hard error — never a silent truncation). There is no upstream sort param,
// so the forced id-sort that makes the walk reproducible is applied in Retrieve.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{BatchSize: c.batchSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (and any unknown verb is treated as a filter-driven search)
		sp, err := buildRegionSearch(q.Filters)
		if err != nil {
			// Every buildRegionSearch error is a caller-fixable filter problem
			// (missing/blank species or region, a non-region field, an oversize
			// window). Mark it unsatisfiable so the surfaces render a 422 "fix your
			// query" with the specific reason — not a 500 that reads as "retry".
			return contract.Plan{}, fmt.Errorf("ensembl: plan: %w (%w)", err, contract.ErrUnsatisfiableQuery)
		}
		st.Species, st.Region, st.Feature = sp.species, sp.region, sp.feature
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("ensembl: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			// "page" is the closest contract style to a region-window walk; there is
			// no real server pagination (a single overlap call is the whole window).
			Style:          contract.PaginatePage,
			ReconcileCount: c.reconcile,
			PageSize:       c.batchSize,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor, honoring the complete-or-fail
// invariant. It returns CompleteState ONLY when reconcile is enabled, the release
// did not change between the start-of-walk and end-of-walk reads, AND the fetched
// (canonicalized, hydrated) record count equals the derived authoritative total;
// otherwise BestEffort with a reason. NewComplete PANICS on count!=authoritative,
// so the guard below is load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ensembl: retrieve: decode steps: %w", err)
	}

	// 1. Authoritative source version: the integer release from /info/data, read
	// ONCE at the start. This is the only version authority (review-hardening §6.5).
	startRelease, err := c.fetchRelease(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	// 2. Determine the authoritative id set.
	//   - search: GET /overlap/region → dedup → forced id-sort. len = authority.
	//   - get/resolve: the supplied id list IS the authoritative set (also sorted +
	//     deduped so a caller-supplied duplicate is benign and never double-fetched).
	var ids []string
	if len(st.IDs) > 0 {
		ids = dedupSorted(st.IDs)
	} else {
		ids, err = c.overlapIDs(gov, st.Species, st.Region, st.Feature)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
	}
	authority := int64(len(ids))

	// 3. Hydrate each id via GET /lookup/id/{id}. CANONICALIZE every body (decode →
	// sorted-key re-serialize) before storing it as RawRecord.Raw — the load-bearing
	// deviation: the verbatim body's key order randomizes per request. An id absent
	// upstream (404, or a null/empty body) is skipped → fetched < authority →
	// BestEffort below (never a false Complete).
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.lookupID(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound || len(body) == 0 {
			continue
		}
		canonical, err := canonicalizeJSON(body)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("ensembl: canonicalize %q: %w", id, err)
		}
		if canonical == nil {
			// A JSON null payload for a present-looking id: treat as missing → skip.
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: canonical})
	}

	// 4. Re-check the release at the END of the walk. A drift between the start and
	// end reads means the source mutated mid-walk → BestEffort, never Complete
	// (review-hardening §6.4: per-walk drift, not first-vs-last-of-a-paged-list).
	endRelease, err := c.fetchRelease(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       sourceVersion(startRelease),
		Records:             raws,
		RetrievalStartCount: authority,
		RetrievalEndCount:   authority,
	}

	fetched := int64(len(raws))
	// Honor the PLAN-snapshotted reconcile policy (st.Reconcile), not the connector's
	// current field, so a stored plan executes exactly as planned (review-hardening §6.6).
	if st.Reconcile && startRelease == endRelease && fetched == authority {
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("ensembl: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case startRelease != endRelease:
		reason = fmt.Sprintf("ensembl: release mutated mid-walk (%d->%d); fetched %d — count not reconciled", startRelease, endRelease, fetched)
	default:
		reason = fmt.Sprintf("ensembl: fetched %d of %d (some ids missing from /lookup) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// --- upstream calls ---------------------------------------------------------

// infoData is the typed view over GET /info/data — the SourceVersion authority.
// Only the stable releases array is decoded; the REST server version (/info/rest)
// is deliberately NOT consulted (it changes independently of the data release and
// would be a request-echo-style version trap).
type infoData struct {
	Releases []json.Number `json:"releases"`
}

// fetchRelease reads the integer data release from /info/data under a Governor
// permit. It is the SourceVersion authority and is read at both the start and the
// end of the walk so a mid-walk release mutation downgrades to BestEffort.
func (c *Connector) fetchRelease(gov *contract.Governor) (int64, error) {
	u := c.rest + "/info/data/?content-type=application/json"
	body, status, err := c.getJSON(gov, u, "info/data")
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("ensembl: info/data: unexpected status %d", status)
	}
	var info infoData
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&info); err != nil {
		return 0, fmt.Errorf("ensembl: info/data: decode: %w", err)
	}
	if len(info.Releases) == 0 {
		return 0, fmt.Errorf("ensembl: info/data: empty releases array")
	}
	// Take the max release defensively (the array is single-element in practice).
	var maxRel int64 = -1
	for _, r := range info.Releases {
		v, err := r.Int64()
		if err != nil {
			return 0, fmt.Errorf("ensembl: info/data: release %q is not an integer: %w", r, err)
		}
		if v > maxRel {
			maxRel = v
		}
	}
	if maxRel < 0 {
		return 0, fmt.Errorf("ensembl: info/data: no usable release integer")
	}
	return maxRel, nil
}

// overlapGene is the typed view over one element of the /overlap/region array.
// Only the id is load-bearing for the walk (the full record is hydrated via
// /lookup/id afterward); the rest of the overlap element is intentionally ignored.
type overlapGene struct {
	ID string `json:"id"`
}

// overlapIDs fetches GET /overlap/region/{species}/{region}?feature={feature},
// extracts the gene ids, DE-DUPLICATES them (a re-listed id is benign here), and
// imposes the FORCED ascending id-sort that makes the walk order reproducible (the
// upstream returns no sort param and an undocumented array order). The sorted,
// de-duped list is the authoritative set; len(list) is the authoritative total.
func (c *Connector) overlapIDs(gov *contract.Governor, species, region, feature string) ([]string, error) {
	u := c.rest + "/overlap/region/" + species + "/" + region +
		"?feature=" + url.QueryEscape(feature) + "&content-type=application/json"
	body, status, err := c.getJSON(gov, u, "overlap/region")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("ensembl: overlap/region: unexpected status %d", status)
	}
	var genes []overlapGene
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&genes); err != nil {
		return nil, fmt.Errorf("ensembl: overlap/region: decode: %w", err)
	}
	raw := make([]string, 0, len(genes))
	for _, g := range genes {
		if g.ID != "" {
			raw = append(raw, g.ID)
		}
	}
	return dedupSorted(raw), nil
}

// lookupID fetches one GET /lookup/id/{id} body under a Governor permit. It
// returns the VERBATIM body bytes (canonicalization is the caller's job, after the
// HTTP plumbing), the HTTP status, and an error. A 404 returns (nil, 404, nil) so
// the caller can skip the missing id and downgrade. A 429 is reported throttled
// and retried; a 5xx/transport error is reported failed and returned.
func (c *Connector) lookupID(gov *contract.Governor, id string) ([]byte, int, error) {
	u := c.rest + "/lookup/id/" + url.PathEscape(id) + "?content-type=application/json"

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("ensembl: lookup %q: governor acquire: %w", id, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: lookup %q: build request: %w", id, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: lookup %q: transport: %w", id, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: lookup %q: read body: %w", id, rerr)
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
				return nil, status, fmt.Errorf("ensembl: lookup %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("ensembl: lookup %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("ensembl: lookup %q: unexpected status %d", id, status)
		}
	}
}

// getJSON performs one GET under a Governor permit, with the same 429-retry /
// 5xx-fail discipline as lookupID. It is used for the body-only endpoints
// (/info/data, /overlap/region) where a 404 has no special meaning. label is used
// only for error context.
func (c *Connector) getJSON(gov *contract.Governor, u, label string) ([]byte, int, error) {
	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("ensembl: %s: governor acquire: %w", label, err)
		}
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: %s: build request: %w", label, err)
		}
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: %s: transport: %w", label, err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("ensembl: %s: read body: %w", label, rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("ensembl: %s: throttled (429) after %d retries", label, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("ensembl: %s: upstream %d", label, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("ensembl: %s: unexpected status %d", label, status)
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

// --- canonicalization (the load-bearing deviation) --------------------------

// canonicalizeJSON is THE deviation from the PDB verbatim-bytes pattern. Ensembl
// returns the same logical record with different JSON key order on every request
// (Perl/Catalyst hash randomization), so hashing the verbatim body would make the
// snapshot version churn per request. canonicalizeJSON decodes the body (UseNumber
// so the integer-vs-float distinction survives) into a generic value and re-emits
// it with EVERY object's keys recursively sorted, producing byte-identical output
// for any key-order permutation of the same logical JSON. The result is what is
// stored as RawRecord.Raw, content-addressed, hashed, and re-derived by Verify.
//
// A top-level JSON null decodes to a nil value and returns (nil, nil): the caller
// treats that as a missing record (a present-looking id with no data) and skips it.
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
// ascending by their raw string bytes, arrays preserve their element order (the
// /lookup record's nested arrays are themselves order-stable; the hazard is object
// key order only), and scalars are emitted via json.Marshal (which is total and
// deterministic for json.Number, string, bool, and nil). This is intentionally a
// minimal, dependency-free canonicalizer: it is the SAME sorted-key form the
// fixture-generation test asserts collapses the 3 key-order permutations to one
// hash.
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
		// verbatim in the canonical Raw (json.Marshal would rewrite them to < etc.,
		// a needless fidelity drift in the stored SourceNative). The decoded field value
		// is identical either way, so the logical-record hash is unaffected.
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

// geneDoc is the typed struct over the STABLE Ensembl /lookup/id paths. Decoding
// into a typed struct (NOT a blind map) means key churn outside these paths cannot
// move the logical-record hash. Numbers are kept as json.Number so canon's
// appendJSONNumber preserves the integer-vs-float distinction (start/end/strand/
// version are integers and must never serialize as floats).
type geneDoc struct {
	ID                  string      `json:"id"`
	Version             json.Number `json:"version"`
	DisplayName         string      `json:"display_name"`
	Biotype             string      `json:"biotype"`
	ObjectType          string      `json:"object_type"`
	Species             string      `json:"species"`
	AssemblyName        string      `json:"assembly_name"`
	SeqRegionName       string      `json:"seq_region_name"`
	Start               json.Number `json:"start"`
	End                 json.Number `json:"end"`
	Strand              json.Number `json:"strand"`
	Source              string      `json:"source"`
	LogicName           string      `json:"logic_name"`
	CanonicalTranscript string      `json:"canonical_transcript"`
	Description         string      `json:"description"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw (the CANONICALIZED bytes): it decodes each Raw with
// json.Decoder.UseNumber (so the integer-vs-float distinction survives into canon),
// projects only STABLE gene paths, stamps the genome assembly and the mandatory
// coordinate units, and carries the verbatim canonical Raw as SourceNative. It
// never reads the clock, a Go map iteration order, the overlap response, or the
// original JSON key order. It is 1:1 record-count-preserving (checkedNormalize
// enforces this at the resolver seam).
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var g geneDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&g); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("ensembl: normalize %q: %w", rr.SourceAccession, err)
		}

		fields := map[string]any{
			"ensembl_gene_id":      g.ID,
			"gene_version":         jsonNumberOrNil(g.Version),
			"display_name":         g.DisplayName,
			"biotype":              g.Biotype,
			"object_type":          g.ObjectType,
			"species":              g.Species,
			"assembly_name":        g.AssemblyName,
			"chromosome":           g.SeqRegionName,
			"start":                jsonNumberOrNil(g.Start),
			"end":                  jsonNumberOrNil(g.End),
			"strand":               jsonNumberOrNil(g.Strand),
			"source":               g.Source,
			"logic_name":           g.LogicName,
			"canonical_transcript": g.CanonicalTranscript,
			"description":          g.Description,
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Coordinates are genome-assembly-bound; the assembly is MANDATORY for any
			// coordinate-bearing record (records.go §7.4).
			Assembly: g.AssemblyName,
			// Measured/positional quantities MUST carry units so a bare number is
			// never ambiguous (records.go §7.4).
			Units: map[string]string{
				"start": "bp",
				"end":   "bp",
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

// --- helpers ----------------------------------------------------------------

// sourceVersion renders the integer release as the RecordSet.SourceVersion. The
// "ensembl-" prefix makes the watermark self-describing in the manifest, matching
// the UniProt "release"-style provenance convention.
func sourceVersion(release int64) string {
	return "ensembl-" + strconv.FormatInt(release, 10)
}

// dedupSorted returns the input ids de-duplicated and sorted ascending. Sorting
// then deduping (rather than dedup-first) yields the forced, reproducible walk
// order regardless of the upstream/caller-supplied order. A caller-supplied
// duplicate on get/resolve is benign — collapsed silently here so it is neither
// double-fetched nor double-counted (review-hardening §6.2).
func dedupSorted(ids []string) []string {
	cp := append([]string(nil), ids...)
	sort.Strings(cp)
	out := cp[:0]
	var prev string
	first := true
	for _, id := range cp {
		if first || id != prev {
			out = append(out, id)
			prev = id
			first = false
		}
	}
	return append([]string(nil), out...)
}

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing integer field becomes an explicit canon null rather than a
// spurious zero.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// --- region-search request construction -------------------------------------

// regionSearch is the resolved region-search target produced from the normalized
// filters: a species, a "{chr}:{start}-{end}" region, and a feature type.
type regionSearch struct {
	species string
	region  string
	feature string
}

// buildRegionSearch translates the normalized filters into a region-search target
// using the same ordered rule table FilterSemantics publishes. The canonical
// filter is region (eq) + species (eq), optionally feature (eq, gene|transcript).
// It REJECTS any region whose span exceeds the 5 Mb /overlap/region cap (a hard
// error — never a silent truncation that would fake a Complete) and rejects an
// unknown field, a bad operator, a missing required filter, or a malformed region.
func buildRegionSearch(filters []contract.Filter) (regionSearch, error) {
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}

	sp := regionSearch{feature: "gene"} // default feature
	var haveSpecies, haveRegion bool
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return regionSearch{}, fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return regionSearch{}, fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		switch f.Field {
		case "species":
			sp.species = f.Value
			haveSpecies = true
		case "region":
			sp.region = f.Value
			haveRegion = true
		case "feature":
			if r.Enum != nil && !inEnum(f.Value, r.Enum) {
				return regionSearch{}, fmt.Errorf("filter field %q value %q not in {%s}", f.Field, f.Value, strings.Join(r.Enum, ","))
			}
			sp.feature = f.Value
		default:
			return regionSearch{}, fmt.Errorf("filter field %q is not valid for a region search", f.Field)
		}
	}
	if !haveSpecies || sp.species == "" {
		return regionSearch{}, fmt.Errorf("a region search requires a non-empty species (eq) filter")
	}
	if !haveRegion || sp.region == "" {
		return regionSearch{}, fmt.Errorf("a region search requires a non-empty region (eq) filter, e.g. 13:32300000-32420000")
	}
	if span, err := regionSpan(sp.region); err != nil {
		return regionSearch{}, err
	} else if span > maxRegionSpan {
		return regionSearch{}, fmt.Errorf("region %q spans %d bp; /overlap/region caps a single window at %d bp — request a smaller region", sp.region, span, maxRegionSpan)
	}
	return sp, nil
}

// regionSpan parses a "{chr}:{start}-{end}" region and returns its inclusive span
// (end-start+1). It rejects a malformed region or a non-positive span so a bad
// filter never reaches upstream as a silent oversize/empty window.
func regionSpan(region string) (int64, error) {
	colon := strings.LastIndexByte(region, ':')
	if colon <= 0 || colon == len(region)-1 {
		return 0, fmt.Errorf("malformed region %q (want {chr}:{start}-{end})", region)
	}
	coords := region[colon+1:]
	dash := strings.IndexByte(coords, '-')
	if dash <= 0 || dash == len(coords)-1 {
		return 0, fmt.Errorf("malformed region coordinates %q (want {start}-{end})", coords)
	}
	start, err := strconv.ParseInt(coords[:dash], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("malformed region start in %q: %w", region, err)
	}
	end, err := strconv.ParseInt(coords[dash+1:], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("malformed region end in %q: %w", region, err)
	}
	if end < start {
		return 0, fmt.Errorf("region %q has end < start", region)
	}
	return end - start + 1, nil
}

// inEnum reports whether v is in the closed set.
func inEnum(v string, enum []string) bool {
	for _, e := range enum {
		if v == e {
			return true
		}
	}
	return false
}

// --- filter semantics -------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to its
// Ensembl role. The slice order is load-bearing: the semantics Hash is computed
// over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field string   `json:"field"`
	Op    string   `json:"op"`             // normalized operator the caller uses
	Role  string   `json:"role"`           // how the value is used upstream (region/species/feature)
	Type  string   `json:"type"`           // JSON-Schema type for the catalog
	Enum  []string `json:"enum,omitempty"` // closed value set, if any
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// The canonical region search is species (eq) + region (eq); feature (eq) is an
// optional gene|transcript enum.
func defaultRules() []rule {
	return []rule{
		{Field: "species", Op: "eq", Role: "overlap_species", Type: "string"},
		{Field: "region", Op: "eq", Role: "overlap_region", Type: "string"},
		{Field: "feature", Op: "eq", Role: "overlap_feature", Type: "string", Enum: []string{"gene", "transcript"}},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the Ensembl web UI.
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("ensembl: marshal semantics rules: %v", err))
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
