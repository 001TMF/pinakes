// Package chembl is the ChEMBL connector — the FIRST CopyleftIsolated connector
// for Pinakes and the deliberate LICENSE-FENCE prover. It implements the frozen
// contract.Connector interface over the ChEMBL Django/Tastypie REST API
// (https://www.ebi.ac.uk/chembl/api/data) and is integrated by the wiring layer
// exactly like the PDB connector, with the same injected httpDoer seam so
// Retrieve is hermetically testable with zero network in CI. Structurally it is
// the offset-json archetype: clone of connectors/pdb/pdb.go (search -> body total
// -> per-entry JSON fetch), with three adaptations:
//
//   - the authoritative total is the JSON body field page_meta.total_count and
//     pagination is offset+limit (page_meta.next is a request-ECHO URL, NOT an
//     opaque cursor — the walk is driven by offset += limit and `next` is never
//     stored or hashed);
//   - SourceVersion is a UniProt-style side-call: GET /status.json once and read
//     chembl_db_version (the molecule body carries no per-record timestamp);
//   - Normalize DROPS the bulky molecule_structures.molfile 2D-coordinate blob
//     from the projection so coordinate churn cannot move the hash.
//
// THE LICENSE FENCE (the reason this connector exists): ChEMBL is CC-BY-SA-3.0,
// share-alike, so the spec sets copyleft:true / redistribute:false. Spec.Posture()
// then returns CopyleftIsolated and the resolver's materializable() (which
// requires HostServe) returns FALSE — so the engine SERVES LIVE and NEVER
// snapshots, and even a reconciled Complete result comes back ServedLive /
// Reproducible:false. The full determinism discipline below is implemented in
// full; it simply never reaches the store.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE (identical to PDB, latent here):
// everything that would move the logical-record hash or the snapshot version
// lives in the content-addressed RecordSet — the verbatim /molecule/{id}.json Raw
// bodies, the deterministic per-record SourceAccession, and the set-level
// SourceVersion (chembl_db_version) — and NEVER in page_meta.next, the volatile
// x-chembl-retrieval-time / x-chembl-in-cache / date response headers, wall-clock
// time, or Go map iteration order.
//
// Determinism is engineered, not incidental:
//
//   - Plan FORCES order_by=molecule_chembl_id and only=molecule_chembl_id on the
//     list URL. ChEMBL's default order is insertion/unspecified; forcing the
//     order_by is what makes the offset walk order reproducible.
//   - Retrieve walks /molecule.json only to learn page_meta.total_count and the
//     (sorted) id list, then fetches one /molecule/{id}.json body per id as the
//     RawRecord.Raw. The list response is NEVER the RawRecord — only molecule
//     bodies are.
//   - Normalize decodes Raw with json.Decoder.UseNumber into a typed struct over
//     STABLE molecule paths only (dropping molfile), sorts every emitted slice by
//     a Raw-derived key, and reads no clock and no map order.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is still exercised on every upstream call (list pages, status, per-entry).
package chembl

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
const sourceID = "chembl"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "drugs/1.0.0"

// maxPageSize is the ChEMBL list cap: requesting limit>1000 is silently clamped
// to 1000 by the server, so we clamp client-side to keep the offset math honest.
const maxPageSize int64 = 1000

// Throttle backoff bounds: a misbehaving upstream cannot hang Retrieve
// indefinitely, and the retry budget bounds total attempts.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can
// synthesize 204/404/429/500 responses. Rate limiting deliberately stays in the
// Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for ChEMBL. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	rest      string // REST base, e.g. https://www.ebi.ac.uk/chembl/api/data
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the rest endpoint base, clamps the page size to the ChEMBL cap, and
// precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("chembl: New requires a non-nil httpDoer")
	}
	rest := s.Endpoints["rest"]
	if rest == "" {
		return nil, fmt.Errorf("chembl: spec must declare endpoints[\"rest\"] (got %q)", rest)
	}
	rest = trimRightSlash(rest)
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

// trimRightSlash strips a single trailing slash so URL joins are clean without
// importing strings just for this.
func trimRightSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// ListQuery is the fully-formed /molecule.json query string (WITHOUT
	// limit/offset, which Retrieve stamps per page) carrying the forced
	// order_by/only and the translated filters. Empty for a `get`/`resolve`.
	ListQuery string `json:"list_query,omitempty"`
	// IDs is the explicit molecule_chembl_id list for a `get`/`resolve`. Empty for
	// `search`.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so a stored plan
	// executes as planned even if the connector config later changes (§6 item 6).
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the id list is authoritative (total = len(IDs)). For search it
// translates the query's normalized filters into Tastypie query params (via the
// same ordered rule table FilterSemantics publishes) AND-combined, and ALWAYS
// injects order_by=molecule_chembl_id and only=molecule_chembl_id. Forcing the
// order_by is what makes the offset walk order reproducible; ChEMBL's default
// order is insertion/unspecified.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search" (any unknown verb is treated as a filter-driven search)
		query, err := buildListQuery(q.Filters)
		if err != nil {
			// Caller-fixable filter problem (unknown field/operator/value). 422, not 500.
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("chembl: plan: %w", err))
		}
		st.ListQuery = query
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("chembl: plan: marshal steps: %w", err)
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
// CompleteState only when the fetched count reconciles against page_meta.total_count
// AND that total did not mutate mid-walk; otherwise BestEffort with a reason.
// NewComplete PANICS on count!=authoritative, so the guard below is load-bearing.
//
// Note the license fence is enforced by the RESOLVER, not here: this Retrieve can
// legitimately return Complete, and the resolver's materializable() will still
// refuse to snapshot it (CopyleftIsolated) and serve it live. That is intended.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("chembl: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	// pageSize is snapshotted at plan time; clamp defensively before it drives the
	// offset walk (§6 item 6: honor the plan, not live config).
	pageSize := st.PageSize
	if pageSize <= 0 || pageSize > maxPageSize {
		pageSize = maxPageSize
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool // the authoritative total was actually reported
		totalMutated                    bool
	)

	if !searchPath {
		// get/resolve path: the (deduped) id list IS the authoritative set, so its
		// count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete over the distinct set.
		seen := make(map[string]bool, len(st.IDs))
		for _, id := range st.IDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			ids = append(ids, id)
		}
		n := int64(len(ids))
		startCount, endCount, authority, totalKnown = n, n, n, true
	} else {
		// search path: walk /molecule.json by offset to learn total_count + the
		// (sorted) id list. page_meta.next is a request-echo and is NEVER read.
		seen := make(map[string]bool)
		for offset := int64(0); ; {
			pageIDs, total, known, err := c.listPage(gov, st.ListQuery, offset, pageSize)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if offset == 0 {
				startCount = total
				totalKnown = known
			} else if !known || total != startCount {
				// Compare EVERY page against page 0, so an A->B->A mid-walk mutation
				// (that returns to the original on the final page) is still caught.
				totalMutated = true
			}
			endCount = total
			authority = total
			for _, id := range pageIDs {
				if seen[id] {
					// A re-listed id over a mutating index must not be counted twice nor
					// fetched twice (canon rejects a duplicate). Treat it as a mutation
					// signal (downgrade) and skip the duplicate.
					totalMutated = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
			}
			collected := int64(len(ids))
			// Stop when the distinct set covers the authoritative total, or a page came
			// back empty (defensive: a 0-row page with collected<total would otherwise
			// loop forever; the count mismatch downgrades below).
			if (known && collected >= total) || len(pageIDs) == 0 {
				break
			}
			offset += pageSize
		}
	}

	// SourceVersion = the /status.json chembl_db_version (the documented release
	// watermark). It is a UniProt-style side-call: fetched ONCE under a permit and
	// stamped on the RecordSet. The molecule body carries no per-record timestamp,
	// so this is the only honest version authority. (Latent attestation: for a
	// CopyleftIsolated source the snapshot is never written, so Verify never re-
	// derives it — but the discipline is implemented in full.)
	sourceVersion, err := c.statusVersion(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	// Fetch one verbatim /molecule/{id}.json body per DISTINCT id, in sorted order.
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, status, err := c.getMolecule(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if status == http.StatusNotFound {
			// This id is missing upstream; skip it. fetched < authoritative downgrades
			// to BestEffort below (never a false Complete).
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: body})
	}

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       sourceVersion,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if st.Reconcile && totalKnown && !totalMutated && fetched == authority {
		// Reconciled: the authoritative total was KNOWN and stable across the whole
		// walk, and every record was fetched. Only then is the result a true Complete.
		// (The resolver still refuses to materialize it — CopyleftIsolated — so even
		// this Complete is served live with Reproducible:false. That is correct.)
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("chembl: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("chembl: upstream reported no authoritative page_meta.total_count; fetched %d — total unknown, cannot claim Complete", fetched)
	case totalMutated:
		reason = fmt.Sprintf("chembl: page_meta.total_count mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	default:
		reason = fmt.Sprintf("chembl: fetched %d of %d (some molecules missing/404) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// listResponse is the typed view over the /molecule.json 200 body. Only the
// stable, load-bearing fields are decoded: page_meta.total_count and the
// molecule_chembl_id list (we request only=molecule_chembl_id). page_meta.next is
// intentionally NOT decoded — it is a request-echo and must never reach the
// RawRecord or the hash.
type listResponse struct {
	PageMeta struct {
		TotalCount *int64 `json:"total_count"`
	} `json:"page_meta"`
	Molecules []struct {
		MoleculeChEMBLID string `json:"molecule_chembl_id"`
	} `json:"molecules"`
}

// listPage performs one /molecule.json GET under a Governor permit. It returns the
// page's ids (in upstream-returned, already-sorted order), the page_meta.total_count
// (with a known flag: an absent total is UNKNOWN, not zero), and an error. A 204
// (no content) is zero hits, not an error. A 429 is parsed for Retry-After, reported
// as OutcomeThrottled, and retried with capped backoff. A 5xx or transport error is
// reported as OutcomeFailed and returned as an error.
func (c *Connector) listPage(gov *contract.Governor, listQuery string, offset, pageSize int64) (ids []string, total int64, totalKnown bool, err error) {
	pageURL := fmt.Sprintf("%s/molecule.json?%s&limit=%d&offset=%d", c.rest, listQuery, pageSize, offset)

	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, fmt.Errorf("chembl: list: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("chembl: list: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("chembl: list: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("chembl: list: read body: %w", berr)
		}

		switch {
		case status == http.StatusNoContent:
			// 204: no hits, no body. An honest zero only if the body would carry a
			// total; with no body we report unknown so it cannot masquerade as
			// Complete(0,0).
			report(contract.OutcomeSuccess, 0)
			return nil, 0, false, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, fmt.Errorf("chembl: list: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("chembl: list: upstream %d", status)
		case status != http.StatusOK:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("chembl: list: unexpected status %d", status)
		}

		report(contract.OutcomeSuccess, 0)
		var lr listResponse
		dec := json.NewDecoder(bytes.NewReader(payload))
		if derr := dec.Decode(&lr); derr != nil {
			return nil, 0, false, fmt.Errorf("chembl: list: decode response: %w", derr)
		}
		out := make([]string, 0, len(lr.Molecules))
		for _, m := range lr.Molecules {
			out = append(out, m.MoleculeChEMBLID)
		}
		if lr.PageMeta.TotalCount == nil || *lr.PageMeta.TotalCount < 0 {
			// total_count absent/negative: the total is UNKNOWN, not authoritatively
			// zero. The caller must not claim Complete on an unknown total.
			return out, 0, false, nil
		}
		return out, *lr.PageMeta.TotalCount, true, nil
	}
}

// statusVersion fetches /status.json ONCE under a Governor permit and returns
// chembl_db_version (e.g. "ChEMBL_37"). It is the set-level SourceVersion authority
// (the molecule body has no per-record timestamp). A 404/204 yields "" (no version
// watermark, not an error); a 5xx/transport error is reported failed and returned.
func (c *Connector) statusVersion(gov *contract.Governor) (string, error) {
	statusURL := c.rest + "/status.json"

	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return "", fmt.Errorf("chembl: status: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, statusURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("chembl: status: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("chembl: status: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("chembl: status: read body: %w", berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var sr struct {
				ChEMBLDBVersion string `json:"chembl_db_version"`
			}
			if derr := json.Unmarshal(payload, &sr); derr != nil {
				return "", fmt.Errorf("chembl: status: decode response: %w", derr)
			}
			return sr.ChEMBLDBVersion, nil
		case status == http.StatusNoContent, status == http.StatusNotFound:
			// No status watermark available; not an error.
			report(contract.OutcomeSuccess, 0)
			return "", nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return "", fmt.Errorf("chembl: status: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("chembl: status: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("chembl: status: unexpected status %d", status)
		}
	}
}

// getMolecule fetches one /molecule/{id}.json body under a Governor permit. It
// returns the verbatim body bytes (the RawRecord payload), the HTTP status, and an
// error. A 404 returns (nil, 404, nil) so the caller can skip the missing id and
// downgrade. A 429 is reported throttled and retried; a 5xx/transport error is
// reported failed and returned.
func (c *Connector) getMolecule(gov *contract.Governor, id string) ([]byte, int, error) {
	molURL := c.rest + "/molecule/" + url.PathEscape(id) + ".json"

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("chembl: get molecule %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, molURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("chembl: get molecule %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("chembl: get molecule %q: transport: %w", id, derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, fmt.Errorf("chembl: get molecule %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			return payload, status, nil
		case status == http.StatusNotFound:
			// Missing molecule: not an error, a downgrade signal.
			report(contract.OutcomeSuccess, 0)
			return nil, status, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, status, fmt.Errorf("chembl: get molecule %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("chembl: get molecule %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, status, fmt.Errorf("chembl: get molecule %q: unexpected status %d", id, status)
		}
	}
}

// readBody reads and closes resp, returning the body bytes, status, parsed
// Retry-After duration (0 if absent/unparseable), and any read error. The volatile
// x-chembl-retrieval-time / x-chembl-in-cache / date headers are deliberately NOT
// read — they never enter a RawRecord or the hash.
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
// function of each record's Raw bytes and its (deterministic) SourceAccession: it
// decodes each Raw with json.Decoder.UseNumber (so the integer-vs-float distinction
// survives into canon), projects only STABLE molecule paths — DROPPING the bulky
// molecule_structures.molfile 2D-coordinate blob so coordinate churn cannot move the
// hash — sorts every emitted slice by a Raw-derived key, derives the LogicalID from
// sourceID + SourceAccession, and stamps the mandatory unit context. SourceNative
// carries the verbatim Raw (excluded from the digest by canon). It never reads the
// clock, a Go map iteration order, the list response, or any header.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var m moleculeDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&m); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("chembl: normalize %q: %w", rr.SourceAccession, err)
		}

		synonyms := m.synonyms()
		sort.Strings(synonyms)
		atc := m.atcCodes()
		sort.Strings(atc)

		fields := map[string]any{
			"molecule_chembl_id":  m.MoleculeChEMBLID,
			"pref_name":           m.PrefName,
			"molecule_type":       m.MoleculeType,
			"structure_type":      m.StructureType,
			"max_phase":           jsonNumberOrNil(m.MaxPhase),
			"first_approval":      jsonNumberOrNil(m.FirstApproval),
			"withdrawn_flag":      m.WithdrawnFlag,
			"canonical_smiles":    m.MoleculeStructures.CanonicalSMILES,
			"standard_inchi_key":  m.MoleculeStructures.StandardInChIKey,
			"full_mwt":            jsonNumberOrNil(m.MoleculeProperties.FullMWt),
			"mw_freebase":         jsonNumberOrNil(m.MoleculeProperties.MWFreebase),
			"alogp":               jsonNumberOrNil(m.MoleculeProperties.ALogP),
			"psa":                 jsonNumberOrNil(m.MoleculeProperties.PSA),
			"hba":                 jsonNumberOrNil(m.MoleculeProperties.HBA),
			"hbd":                 jsonNumberOrNil(m.MoleculeProperties.HBD),
			"rtb":                 jsonNumberOrNil(m.MoleculeProperties.RTB),
			"qed_weighted":        jsonNumberOrNil(m.MoleculeProperties.QEDWeighted),
			"num_ro5_violations":  jsonNumberOrNil(m.MoleculeProperties.NumRO5Violations),
			"molecule_synonyms":   toAnySlice(synonyms),
			"atc_classifications": toAnySlice(atc),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Measured quantities MUST carry units (records.go section 7.4) so a bare
			// number is never ambiguous. Molecular weights are daltons; PSA is the
			// topological polar surface area in square angstroms.
			Units: map[string]string{
				"full_mwt":    "Da",
				"mw_freebase": "Da",
				"psa":         "angstrom^2",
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

// --- typed view over the STABLE ChEMBL molecule paths ----------------------

// moleculeDoc is the typed struct over the load-bearing, stable paths of a ChEMBL
// /molecule/{id}.json body. Decoding into a typed struct (NOT a blind map) means
// server byte-churn outside these paths cannot move the logical-record hash, and the
// bulky molecule_structures.molfile blob is simply never read (it is dropped from the
// projection). Numbers are kept as json.Number so canon's appendJSONNumber preserves
// the integer-vs-float distinction.
type moleculeDoc struct {
	MoleculeChEMBLID   string      `json:"molecule_chembl_id"`
	PrefName           string      `json:"pref_name"`
	MoleculeType       string      `json:"molecule_type"`
	StructureType      string      `json:"structure_type"`
	MaxPhase           json.Number `json:"max_phase"`
	FirstApproval      json.Number `json:"first_approval"`
	WithdrawnFlag      bool        `json:"withdrawn_flag"`
	MoleculeStructures struct {
		CanonicalSMILES  string `json:"canonical_smiles"`
		StandardInChIKey string `json:"standard_inchi_key"`
		// molfile is intentionally NOT decoded — it is the dropped coordinate blob.
	} `json:"molecule_structures"`
	MoleculeProperties struct {
		FullMWt          json.Number `json:"full_mwt"`
		MWFreebase       json.Number `json:"mw_freebase"`
		ALogP            json.Number `json:"alogp"`
		PSA              json.Number `json:"psa"`
		HBA              json.Number `json:"hba"`
		HBD              json.Number `json:"hbd"`
		RTB              json.Number `json:"rtb"`
		QEDWeighted      json.Number `json:"qed_weighted"`
		NumRO5Violations json.Number `json:"num_ro5_violations"`
	} `json:"molecule_properties"`
	MoleculeSynonyms []struct {
		Synonyms string `json:"molecule_synonym"`
	} `json:"molecule_synonyms"`
	ATCClassifications []string `json:"atc_classifications"`
}

// synonyms returns a fresh copy of the molecule synonyms, skipping any empty entry.
// The caller sorts the copy so the emitted slice order is Raw-derived, never source-
// or map-order dependent.
func (m *moleculeDoc) synonyms() []string {
	out := make([]string, 0, len(m.MoleculeSynonyms))
	for _, s := range m.MoleculeSynonyms {
		if s.Synonyms != "" {
			out = append(out, s.Synonyms)
		}
	}
	return out
}

// atcCodes returns a fresh copy of the ATC classification codes, skipping any empty
// entry. The caller sorts the copy so the emitted slice order is Raw-derived.
func (m *moleculeDoc) atcCodes() []string {
	out := make([]string, 0, len(m.ATCClassifications))
	for _, a := range m.ATCClassifications {
		if a != "" {
			out = append(out, a)
		}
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

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an absent
// number, so a missing field becomes an explicit canon null rather than a spurious
// zero. An empty json.Number ("") is treated as absent. Keeping the value as a
// json.Number lets canon preserve the source's exact int/float token; a malformed
// numeric reaches canon and is refused LOUDLY via ErrUnsupportedType rather than
// producing a wrong-but-stable digest.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// --- list query construction -----------------------------------------------

// buildListQuery constructs the /molecule.json query string (WITHOUT limit/offset,
// which Retrieve stamps per page) from the normalized filters, with the FORCED
// deterministic order_by and the only=molecule_chembl_id projection baked in. It is
// the determinism-critical function: ChEMBL's default order is insertion/unspecified;
// forcing order_by=molecule_chembl_id is what makes the offset walk reproducible. An
// empty filter set yields the match-all list (all molecules in id order).
func buildListQuery(filters []contract.Filter) (string, error) {
	v := url.Values{}
	// FORCED deterministic walk order — the single most important line for a
	// reproducible offset walk.
	v.Set("order_by", "molecule_chembl_id")
	// We only need the id from each list result; the per-molecule body is fetched
	// separately as the RawRecord.
	v.Set("only", "molecule_chembl_id")

	if err := applyFilters(v, filters); err != nil {
		return "", err
	}
	return v.Encode(), nil
}

// applyFilters translates normalized filters into Tastypie query params using the
// same ordered rule table FilterSemantics publishes. An unknown field or disallowed
// operator is a HARD error so a caller's filter is never silently dropped.
func applyFilters(v url.Values, filters []contract.Filter) error {
	if len(filters) == 0 {
		return nil
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return fmt.Errorf("chembl: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return fmt.Errorf("chembl: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		v.Set(r.Param, f.Value)
	}
	return nil
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to a ChEMBL
// Tastypie query param. The slice order is load-bearing: the semantics Hash is
// computed over json.Marshal of the ordered slice, NEVER a Go map (which would leak
// iteration order into the hash).
type rule struct {
	Field string   `json:"field"` // normalized field the caller uses
	Op    string   `json:"op"`    // normalized operator the caller uses
	Param string   `json:"param"` // upstream Tastypie query param (with __lookup)
	Type  string   `json:"type"`  // JSON-Schema type for catalog
	Enum  []string `json:"enum,omitempty"`
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any rule)
// changes the semantics Hash, which is the intended drift-detection signal.
func defaultRules() []rule {
	return []rule{
		{
			Field: "max_phase",
			Op:    "eq",
			Param: "max_phase",
			Type:  "integer",
			Enum:  []string{"0", "1", "2", "3", "4"},
		},
		{
			Field: "molecule_type",
			Op:    "eq",
			Param: "molecule_type",
			Type:  "string",
		},
		{
			Field: "pref_name",
			Op:    "eq",
			Param: "pref_name__iexact",
			Type:  "string",
		},
		{
			Field: "molecular_weight",
			Op:    "lte",
			Param: "molecule_properties__full_mwt__lte",
			Type:  "number",
		},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the encoded
// semantics match the ChEMBL web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("chembl: marshal semantics rules: %v", err))
	}
	return contract.SemanticsSpec{
		Version:           "1.0.0",
		Hash:              canon.HashBytes(b),
		Fields:            rulesToFields(rules),
		BenchmarkVerified: false,
	}
}

// rulesToFields projects the ordered rule table into the catalog SemanticField list
// (used to publish the per-source JSON Schema). It is derived from the same ordered
// slice so it never leaks map order.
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
