// Package clinvar is the ClinVar (NCBI E-utilities, db=clinvar) connector — a
// clone of the ncbi-protein `eutils-xml-twostep` base specialized for ClinVar's
// VCV records. It implements the frozen contract.Connector interface over the NCBI
// E-utilities CGIs on https://eutils.ncbi.nlm.nih.gov and a SECOND host
// (https://ftp.ncbi.nlm.nih.gov) used only to read the release date, with the same
// injected httpDoer seam so Retrieve is hermetically testable with zero network.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE (identical to PDB/UniProt/ncbi-protein):
// the logical-record hash depends ONLY on the content-addressed RecordSet — the
// verbatim per-record <VariationArchive> efetch XML (proven byte-stable across
// repeated pulls, and byte-identical whether a uid is fetched alone or in a batch)
// and the deterministic per-record SourceAccession (the VCV accession, which feeds
// LogicalID and is attested). It NEVER depends on the esearch count/idlist body,
// NEVER on WebEnv/query_key (per-request transient tokens), NEVER on the
// date/ncbi-sid/ncbi-phid/x-ratelimit-* response headers, NEVER on wall-clock,
// NEVER on Go map iteration order, and NEVER on VCV XML attribute/element order
// outside the typed paths Normalize projects.
//
// Four ClinVar-specific deltas distinguish this connector from the ncbi-protein
// base:
//
//   - NO usable server-side sort. esearch db=clinvar REJECTS every sort= value
//     ("Unknown sort schema … ignored"); einfo reports zero issortable fields. Its
//     DEFAULT order is descending VariationID (newest-first) and therefore mutates
//     as submissions land. So the determinism keystone is a CLIENT-SIDE ascending
//     numeric sort of the VariationID list before any per-record fetch — the analog
//     of PDB's forced rcsb_id asc, done by us because the server cannot. (ncbi-protein
//     forces sort=accession upstream; we cannot, so we sort the idlist ourselves.)
//   - efetch rettype=vcv. The per-record body is one <VariationArchive> inside a
//     <ClinVarResult-Set> root (split on <VariationArchive>…</VariationArchive>),
//     NOT a <GBSeq>. A missing/invalid id is HTTP 200 with an empty
//     <ClinVarResult-Set><set/></ClinVarResult-Set> (no <VariationArchive>), the
//     direct analog of ncbi-protein's empty-<GBSet> case — detected by ABSENCE OF A
//     <VariationArchive> element, never by HTTP status.
//   - SourceVersion is the ClinVar ReleaseDate, which lives on a THIRD endpoint:
//     the bulk-release file root on the FTP host. It is NOT in the efetch body. We
//     read it via a cheap Range: bytes=0-200000 GET of
//     ClinVarVCVRelease_00-latest.xml.gz, gunzip the prefix, and regex the root
//     ReleaseDate. It is read at walk START and re-read at walk END; a ReleaseDate
//     that changed across the walk (a release landed under us) downgrades to
//     BestEffort. The START ReleaseDate is the stamped SourceVersion (baked into the
//     content-addressed snapshot, attested by Verify).
//   - VariationID != VCV accession. The esearch idlist carries integer VariationIDs
//     (e.g. 4851990); the record's accession is the zero-padded VCV string
//     (VCV004851990). efetch needs is_variationid + the integer; LogicalID and the
//     RawRecord accession use the VCV string read from the record. get/resolve
//     accepts EITHER form and coerces VCV → integer VariationID for the efetch call.
//
// Determinism is engineered, not incidental:
//
//   - Plan stores the translated Entrez term (search) or the explicit VariationID
//     list (get/resolve, VCV-coerced). The forced db=clinvar + retmode=json are
//     re-applied per page by buildEsearchURL, so a stored plan cannot drift them.
//   - Retrieve walks esearch ONLY to learn the authoritative count and the
//     VariationID list, deduplicates it defensively, then SORTS IT ASCENDING
//     NUMERICALLY (the keystone), then fetches one efetch <VariationArchive> body
//     per VariationID as the RawRecord.Raw.
//   - Normalize decodes each Raw with a TYPED encoding/xml struct over STABLE VCV
//     paths only (so XML attribute/element churn outside those paths cannot move the
//     hash), PROJECTS AWAY the churny per-record clock attrs (DateLastUpdated,
//     DateCreated, MostRecentSubmission, NumberOfSubmissions, NumberOfSubmitters),
//     sorts every emitted set-valued slice by a Raw-derived key, reads no clock and
//     no map order, and is 1:1 record-count-preserving.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome), not in the
// transport, so the fake doer in tests is purely a fixture oracle and the Governor
// seam is still exercised on every upstream call (the two release-header reads,
// every esearch page, every efetch). A 429 carries Retry-After → Governor backoff,
// never the breaker.
package clinvar

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"encoding/xml"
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

// sourceID is the connector id; it MUST match the Spec.ID, the resolver.Source
// key, and the SourceID stamped on every RecordSet/Plan.
const sourceID = "clinvar"

// db is the NCBI Entrez database this connector targets.
const db = "clinvar"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "variants/1.0.0"

// maxPageSize is the esearch idlist page size cap the connector clamps to. NCBI
// accepts very large retmax values, but a practical batch keeps each page bounded.
const maxPageSize int64 = 10000

// releaseFile is the bulk VCV release file whose root carries the ReleaseDate that
// is the SourceVersion. We never download it fully — only a Range prefix.
const releaseFile = "/pub/clinvar/xml/ClinVarVCVRelease_00-latest.xml.gz"

// releaseRangeEnd is the upper byte of the Range read of the release file. The
// root + ReleaseDate live in the first few hundred bytes; 200000 is a generous
// prefix that always contains it without pulling the multi-GB body.
const releaseRangeEnd = 200000

// Throttle backoff bounds: a misbehaving upstream cannot hang Retrieve
// indefinitely, and the retry budget bounds total attempts. A 429 from NCBI
// carries Retry-After, which backoff honors when present.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by method+URL and can
// synthesize a 429 (with Retry-After) for the throttle path. Rate limiting
// deliberately stays in the Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for ClinVar. The SemanticsSpec is
// precomputed once in New so FilterSemantics is cheap and its hash is stable for
// the lifetime of the connector.
type Connector struct {
	eutils    string // E-utilities base, e.g. https://eutils.ncbi.nlm.nih.gov
	ftp       string // FTP-fronted host for the release-header read, e.g. https://ftp.ncbi.nlm.nih.gov
	doer      httpDoer
	pageSize  int64
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the eutils + ftp endpoint bases, clamps the page size to the eutils cap,
// and precomputes the filter-semantics spec. doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("clinvar: New requires a non-nil httpDoer")
	}
	eutils := s.Endpoints["eutils"]
	if eutils == "" {
		return nil, fmt.Errorf("clinvar: spec must declare endpoints[\"eutils\"] (got %q)", eutils)
	}
	ftp := s.Endpoints["ftp"]
	if ftp == "" {
		return nil, fmt.Errorf("clinvar: spec must declare endpoints[\"ftp\"] (got %q)", ftp)
	}
	ps := int64(s.Pagination.PageSize)
	if ps <= 0 || ps > maxPageSize {
		ps = maxPageSize
	}
	return &Connector{
		eutils:    strings.TrimRight(eutils, "/"),
		ftp:       strings.TrimRight(ftp, "/"),
		doer:      doer,
		pageSize:  ps,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does. NOTE:
// it deliberately carries NO WebEnv/query_key — those are per-request transient
// tokens minted at retrieval time and must never be persisted or hashed.
type planSteps struct {
	// Term is the fully-translated Entrez search term (with the ordered rule table
	// applied + AND-joined). Empty for a get/resolve. db=clinvar and retmode=json
	// are NOT stored here — they are invariant and re-applied per page by
	// buildEsearchURL, so a stored plan cannot drift them.
	Term string `json:"term,omitempty"`
	// IDs is the explicit VariationID list for a get/resolve, already coerced from
	// any VCV accession form to the bare integer efetch needs. Empty for a search.
	IDs []string `json:"ids,omitempty"`
	// PageSize / Reconcile snapshot the policy at plan time so Retrieve honors the
	// plan, not the connector's current config.
	PageSize  int64 `json:"page_size"`
	Reconcile bool  `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the id list is authoritative (total = len(IDs)); no esearch is
// needed. Each id is coerced from a VCV accession (VCV004851990) to the bare
// integer VariationID (4851990) efetch needs. For search it translates the
// query's normalized filters into an Entrez term string (via the same ordered
// rule table FilterSemantics publishes), AND-joined.
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	st := planSteps{PageSize: c.pageSize, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		ids := make([]string, 0, len(q.IDs))
		for _, raw := range q.IDs {
			id, err := coerceVariationID(raw)
			if err != nil {
				return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("clinvar: plan: %w", err))
			}
			ids = append(ids, id)
		}
		st.IDs = ids
	default: // "search" (any unknown verb is treated as a filter-driven search)
		term, err := filtersToTerm(q.Filters)
		if err != nil {
			return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("clinvar: plan: %w", err))
		}
		st.Term = term
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("clinvar: plan: marshal steps: %w", err)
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

// Retrieve executes the Plan through the Governor and walks esearch to completion
// with count reconciliation, honoring the complete-or-fail invariant: it returns
// CompleteState only when the fetched count reconciles against esearch's
// authoritative count AND that count did not mutate mid-walk AND the ClinVar
// ReleaseDate was stable from walk start to walk end AND the esearch idlist walk
// was bounded and re-list-free. Otherwise BestEffort with a reason. NewComplete
// PANICS on count!=authoritative, so the guard below is load-bearing.
//
// The esearch walk is BOUNDED so a misbehaving upstream cannot hang Retrieve. The
// VariationID list is DEDUPLICATED as collected, then SORTED ASCENDING NUMERICALLY
// — the determinism keystone, since the server imposes no usable sort and its
// default newest-first order mutates under us.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("clinvar: retrieve: decode steps: %w", err)
	}

	searchPath := len(st.IDs) == 0

	// SourceVersion authority #1: read the ClinVar ReleaseDate at walk START. It is
	// re-read at walk END below; a change between the two reads means a new release
	// landed under us, which downgrades to BestEffort.
	startRelease, err := c.releaseDate(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}

	var (
		ids                             []string
		startCount, endCount, authority int64
		totalKnown                      bool // the authoritative esearch count was actually reported (vs absent/garbled)
		totalMutated                    bool
		sawDuplicate                    bool
		walkTruncated                   bool
		truncReason                     string
	)

	if !searchPath {
		// get/resolve path: the (deduped) id list IS the authoritative set, so its
		// count is always known. A caller-supplied duplicate id is benign — it is
		// deduped silently and the result can still be Complete over the distinct
		// set; only a SEARCH-path re-list (an unstable upstream enumeration) is a
		// downgrade signal.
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
		// search path: page esearch (retstart/retmax over the idlist) to learn the
		// authoritative count + the VariationID list. The WebEnv/query_key tokens some
		// esearch responses carry are NEVER read here.
		seen := make(map[string]bool)
		pageSize := st.PageSize
		if pageSize <= 0 || pageSize > maxPageSize {
			pageSize = maxPageSize
		}
		// hardPageCap is an absolute backstop for the degenerate case where the
		// authoritative count is absent/zero (no count-derived budget exists) yet the
		// upstream keeps returning non-empty pages.
		const hardPageCap = 1 << 20
		pageBudget := hardPageCap
		for page, retstart := 0, int64(0); ; page++ {
			if page >= pageBudget {
				walkTruncated = true
				truncReason = fmt.Sprintf("clinvar: esearch walk exceeded its %d-page budget (authoritative count=%d, page size=%d) — runaway pagination", pageBudget, authority, pageSize)
				break
			}
			pageIDs, count, known, err := c.esearchPage(gov, st.Term, retstart, pageSize)
			if err != nil {
				return contract.RecordSet{}, contract.Completeness{}, err
			}
			if page == 0 {
				startCount = count
				totalKnown = known
				if known && count > 0 {
					// A count-derived page budget (+2 margin), used only when below the
					// hard cap. Guarding on the QUOTIENT before adding the margin means the
					// addition cannot overflow even for an extreme int64 count.
					if q := count / pageSize; q < int64(hardPageCap) {
						pageBudget = int(q) + 2
					}
				}
			} else if !known || count != startCount {
				// Compare EVERY page against page 0, so an A->B->A mid-walk mutation
				// (back to the original on the final page) is still caught.
				totalMutated = true
			}
			endCount = count
			authority = count
			added := 0
			for _, id := range pageIDs {
				if seen[id] {
					sawDuplicate = true
					continue
				}
				seen[id] = true
				ids = append(ids, id)
				added++
			}
			// Terminate as soon as the distinct set covers the authoritative count.
			if totalKnown && authority > 0 && int64(len(ids)) >= authority {
				break
			}
			// LIVENESS GUARD: a page that returned NO NEW distinct ids (an empty page,
			// an all-duplicate page, or a page beyond the real result set) cannot
			// advance the walk toward the authoritative count — stop rather than page
			// forever. The unmet count downgrades to BestEffort below.
			if added == 0 {
				break
			}
			// A short page (fewer rows than requested) is the LAST page of the idlist.
			if int64(len(pageIDs)) < pageSize {
				break
			}
			retstart += int64(len(pageIDs))
		}
	}

	// THE DETERMINISM KEYSTONE: impose a client-side ASCENDING NUMERIC sort over the
	// (deduped) VariationID list. The server has no usable sort and its default
	// order is descending VariationID (newest-first), which mutates as variants
	// land; sorting ourselves makes the walk order — and therefore the record-set
	// order fed to efetch — reproducible. On the get/resolve path this also makes
	// the result order independent of the caller's id order. Sorting numerically
	// (not lexically) so "14" precedes "18180" rather than following it.
	sortVariationIDsAsc(ids)

	// Fetch one verbatim efetch <VariationArchive> body per DISTINCT VariationID, in
	// the sorted order. A 200 body with no <VariationArchive> element is a MISSING
	// record (the empty <ClinVarResult-Set><set/></ClinVarResult-Set> case) — skip
	// it; fetched < authoritative downgrades to BestEffort below (never a false
	// Complete). The per-record slice is byte-identical whether the uid is fetched
	// alone or in a batch, so the hash is invariant to fetch batching.
	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		body, present, err := c.efetchRecord(gov, id)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !present {
			continue
		}
		archive, ok := firstVariationArchive(body)
		if !ok {
			// Defensive: a 200 that claimed presence (hasVariationArchive) but the slice
			// extraction failed is treated as missing rather than panicking.
			continue
		}
		acc := accessionFromArchive(archive, id)
		raws = append(raws, contract.RawRecord{SourceAccession: acc, Raw: archive})
	}

	// SourceVersion authority #2: re-read the ClinVar ReleaseDate at walk END. A
	// ReleaseDate that changed across the walk means a release landed under us -> the
	// snapshot would straddle two source versions -> BestEffort. The START
	// ReleaseDate is the stamped SourceVersion (the release records were enumerated
	// against).
	endRelease, err := c.releaseDate(gov)
	if err != nil {
		return contract.RecordSet{}, contract.Completeness{}, err
	}
	releaseDrift := startRelease != endRelease
	// An empty ReleaseDate means the source-version authority is UNKNOWN. Like an
	// unknown esearch count, an unknown version cannot back a reproducible Complete
	// — it downgrades to BestEffort rather than stamping an empty SourceVersion.
	releaseKnown := startRelease != ""

	rs := contract.RecordSet{
		SourceID:            sourceID,
		SourceVersion:       startRelease,
		Records:             raws,
		RetrievalStartCount: startCount,
		RetrievalEndCount:   endCount,
	}

	fetched := int64(len(raws))
	if st.Reconcile && totalKnown && releaseKnown && !walkTruncated && !sawDuplicate && !totalMutated && !releaseDrift && fetched == authority {
		// Reconciled: the authoritative count was KNOWN and stable across the whole
		// (bounded, re-list-free) walk, the ReleaseDate was coherent start-to-end, and
		// every enumerated record was fetched. Only then is the result a true Complete.
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !st.Reconcile:
		reason = fmt.Sprintf("clinvar: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	case !totalKnown:
		reason = fmt.Sprintf("clinvar: esearch reported no authoritative count; fetched %d — total unknown, cannot claim Complete", fetched)
	case !releaseKnown:
		reason = fmt.Sprintf("clinvar: release-header read reported no ReleaseDate; fetched %d — source version unknown, cannot claim Complete", fetched)
	case walkTruncated:
		reason = truncReason
	case sawDuplicate:
		reason = fmt.Sprintf("clinvar: esearch re-listed a VariationID (unstable enumeration); fetched %d distinct of %d — count not reconciled", fetched, authority)
	case totalMutated:
		reason = fmt.Sprintf("clinvar: esearch count mutated mid-walk (start=%d end=%d); fetched %d — count not reconciled", startCount, endCount, fetched)
	case releaseDrift:
		reason = fmt.Sprintf("clinvar: ClinVar ReleaseDate drifted mid-walk (%q->%q) — a release landed under the walk; fetched %d", startRelease, endRelease, fetched)
	default:
		reason = fmt.Sprintf("clinvar: fetched %d of %d (some VariationIDs missing — empty <ClinVarResult-Set>) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// esearchResponse is the typed view over the esearch 200 JSON body. Only the
// stable, load-bearing fields are decoded: the authoritative count and the idlist.
// translationstack/querytranslation/webenv/querykey are intentionally NOT decoded
// — they are request-echo or per-request transient tokens that must never reach a
// RawRecord or the hash.
type esearchResponse struct {
	ESearchResult struct {
		Count  string   `json:"count"`
		IDList []string `json:"idlist"`
	} `json:"esearchresult"`
}

// esearchPage performs one esearch GET under a Governor permit and returns the
// page's VariationIDs (in upstream-returned order — which we DO NOT trust and
// re-sort later), the authoritative count, and whether that count was actually
// reported (an absent/garbled count is UNKNOWN, not zero). A 429 is parsed for
// Retry-After, reported as OutcomeThrottled, and retried with capped backoff. A
// 5xx or transport error is reported as OutcomeFailed and returned as an error.
func (c *Connector) esearchPage(gov *contract.Governor, term string, retstart, retmax int64) (ids []string, count int64, countKnown bool, err error) {
	pageURL := c.buildEsearchURL(term, retstart, retmax)

	for attempt := 0; ; attempt++ {
		report, gerr := gov.AcquireWithOutcome(sourceID, 1)
		if gerr != nil {
			return nil, 0, false, fmt.Errorf("clinvar: esearch: governor acquire: %w", gerr)
		}
		req, rerr := http.NewRequest(http.MethodGet, pageURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("clinvar: esearch: build request: %w", rerr)
		}
		req.Header.Set("Accept", "application/json")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("clinvar: esearch: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("clinvar: esearch: read body: %w", berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var sr esearchResponse
			dec := json.NewDecoder(bytes.NewReader(payload))
			if derr := dec.Decode(&sr); derr != nil {
				return nil, 0, false, fmt.Errorf("clinvar: esearch: decode response: %w", derr)
			}
			out := append([]string(nil), sr.ESearchResult.IDList...)
			n, known := parseCount(sr.ESearchResult.Count)
			return out, n, known, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, 0, false, fmt.Errorf("clinvar: esearch: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("clinvar: esearch: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, 0, false, fmt.Errorf("clinvar: esearch: unexpected status %d", status)
		}
	}
}

// efetchRecord fetches one efetch VCV XML body for a single VariationID under a
// Governor permit. It returns the verbatim body bytes and a `present` flag:
// present=false means the record is MISSING — the 200 body is an empty
// <ClinVarResult-Set><set/></ClinVarResult-Set> with no <VariationArchive>, which
// is the ClinVar analog of a 404 but signalled in the body, not the status. A 429
// is reported throttled and retried; a 5xx/transport error is reported failed and
// returned.
func (c *Connector) efetchRecord(gov *contract.Governor, id string) ([]byte, bool, error) {
	recURL := c.buildEfetchURL(id)

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, false, fmt.Errorf("clinvar: efetch %q: governor acquire: %w", id, err)
		}
		req, rerr := http.NewRequest(http.MethodGet, recURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("clinvar: efetch %q: build request: %w", id, rerr)
		}
		req.Header.Set("Accept", "application/xml")
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("clinvar: efetch %q: transport: %w", id, derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("clinvar: efetch %q: read body: %w", id, berr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			// Missing-record detection by BODY INSPECTION, not status: a present record
			// carries a <VariationArchive> element; an empty <ClinVarResult-Set><set/>>
			// does not.
			if !hasVariationArchive(payload) {
				return nil, false, nil
			}
			return payload, true, nil
		case status == http.StatusNotFound:
			// Defensive: should not happen on eutils (missing is 200+empty), but if a
			// proxy ever returns a clean 404, treat it as a missing record, not an error.
			report(contract.OutcomeSuccess, 0)
			return nil, false, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, false, fmt.Errorf("clinvar: efetch %q: throttled (429) after %d retries", id, attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("clinvar: efetch %q: upstream %d", id, status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, false, fmt.Errorf("clinvar: efetch %q: unexpected status %d", id, status)
		}
	}
}

// releaseDateRe extracts the ReleaseDate attribute from the bulk-release root.
var releaseDateRe = regexp.MustCompile(`ReleaseDate="([0-9-]+)"`)

// releaseDate reads the ClinVar ReleaseDate from the bulk VCV release file root
// via a cheap Range: bytes=0-200000 GET (the FTP-fronted second host), gunzips the
// prefix, and regexes the root ReleaseDate. It is called at walk start AND walk
// end; a value that changes between the two reads downgrades the result to
// BestEffort. An unreadable/garbled header yields "" (unknown source version),
// which also downgrades. A 429 is retried; a 5xx/transport error is returned.
//
// The gz prefix decode is tolerant of a truncated final member (a Range read cuts
// the gzip stream mid-block), so io.ErrUnexpectedEOF / gzip.ErrUnexpectedEOF after
// some bytes were decoded is NOT an error — we only need the first few hundred
// bytes that carry the root element.
func (c *Connector) releaseDate(gov *contract.Governor) (string, error) {
	relURL := c.ftp + releaseFile

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return "", fmt.Errorf("clinvar: release-header: governor acquire: %w", err)
		}
		req, rerr := http.NewRequest(http.MethodGet, relURL, nil)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("clinvar: release-header: build request: %w", rerr)
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", releaseRangeEnd))
		resp, derr := c.doer.Do(req)
		if derr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("clinvar: release-header: transport: %w", derr)
		}
		payload, status, retryAfter, berr := readBody(resp)
		if berr != nil {
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("clinvar: release-header: read body: %w", berr)
		}

		switch {
		case status == http.StatusOK || status == http.StatusPartialContent:
			report(contract.OutcomeSuccess, 0)
			return parseReleaseDate(payload), nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return "", fmt.Errorf("clinvar: release-header: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("clinvar: release-header: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return "", fmt.Errorf("clinvar: release-header: unexpected status %d", status)
		}
	}
}

// parseReleaseDate gunzips the release-header prefix and extracts the root
// ReleaseDate. A truncated gzip stream (the Range read cuts mid-block) is tolerated
// — we decode as much as we can and regex the prefix. An unreadable header yields ""
// (the UNKNOWN source version that downgrades to BestEffort), never a panic.
func parseReleaseDate(gz []byte) string {
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return ""
	}
	// Read what we can; a Range-truncated stream returns ErrUnexpectedEOF after some
	// bytes, which is fine — the root element is at the very front.
	dec, _ := io.ReadAll(zr)
	if m := releaseDateRe.FindSubmatch(dec); m != nil {
		return string(m[1])
	}
	return ""
}

// readBody reads and closes resp, returning the body bytes, status, the parsed
// Retry-After duration (0 if absent/unparseable), and any read error.
func readBody(resp *http.Response) ([]byte, int, time.Duration, error) {
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	var ra time.Duration
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs >= 0 {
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

// parseCount reads the authoritative total from the esearch `count` string. It
// returns (n, true) only when the value is present and parses to a non-negative
// integer; an absent or garbled value returns (0, false) — the total is UNKNOWN,
// not authoritatively zero. The caller must NOT claim Complete on an unknown total
// (else a malformed/absent count masquerades as "0 results", a false Complete(0,0)).
func parseCount(s string) (int64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// --- VariationID / VCV coercion --------------------------------------------

// vcvRe matches a VCV accession (VCV + zero-padded VariationID), capturing the
// numeric VariationID with leading zeros that coerceVariationID strips.
var vcvRe = regexp.MustCompile(`^VCV0*([0-9]+)$`)

// coerceVariationID normalizes an identifier into the bare integer VariationID
// efetch (is_variationid) needs. It accepts EITHER a VCV accession (VCV004851990,
// case-insensitive on the prefix) — stripping "VCV" and leading zeros — OR a bare
// integer VariationID (4851990). A blank or non-numeric/non-VCV id is a hard error
// so a caller's id is never silently dropped or misrouted.
func coerceVariationID(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("empty identifier")
	}
	if m := vcvRe.FindStringSubmatch(strings.ToUpper(s)); m != nil {
		// m[1] is the VariationID with leading zeros already stripped by 0* in the regex.
		return m[1], nil
	}
	if _, err := strconv.ParseUint(s, 10, 64); err == nil {
		return s, nil
	}
	return "", fmt.Errorf("identifier %q is neither a VCV accession nor an integer VariationID", raw)
}

// sortVariationIDsAsc sorts a slice of integer VariationID strings ASCENDING
// NUMERICALLY (not lexically), the determinism keystone. A non-numeric element
// (which should never reach here, given coercion) sorts deterministically after
// numerics by string, so the order is total and reproducible regardless.
func sortVariationIDsAsc(ids []string) {
	sort.SliceStable(ids, func(i, j int) bool {
		ni, ei := strconv.ParseUint(ids[i], 10, 64)
		nj, ej := strconv.ParseUint(ids[j], 10, 64)
		switch {
		case ei == nil && ej == nil:
			if ni != nj {
				return ni < nj
			}
			return ids[i] < ids[j]
		case ei == nil:
			return true // numeric before non-numeric
		case ej == nil:
			return false
		default:
			return ids[i] < ids[j]
		}
	})
}

// --- per-record framing -----------------------------------------------------

// varArchiveOpen / varArchiveClose are the element framing for a single VCV record.
var (
	varArchiveOpenTag = []byte("<VariationArchive")
	varArchiveClose   = []byte("</VariationArchive>")
)

// hasVariationArchive reports whether the efetch body contains a <VariationArchive>
// element — the presence test that distinguishes a real record from the empty
// <ClinVarResult-Set><set/></ClinVarResult-Set> missing-record body. It scans for
// the start tag (with attributes/whitespace, since VariationArchive always carries
// attributes) rather than full-parsing.
func hasVariationArchive(body []byte) bool {
	return bytes.Contains(body, []byte("<VariationArchive ")) ||
		bytes.Contains(body, []byte("<VariationArchive>")) ||
		bytes.Contains(body, []byte("<VariationArchive\n")) ||
		bytes.Contains(body, []byte("<VariationArchive\t")) ||
		bytes.Contains(body, []byte("<VariationArchive\r"))
}

// firstVariationArchive extracts the verbatim
// <VariationArchive …>…</VariationArchive> byte slice from an efetch body. This
// slice (NOT the surrounding <ClinVarResult-Set> root, which carries no
// per-record data) is the byte-stable RawRecord.Raw: it is identical whether the
// VariationID was fetched alone or inside a multi-id batch (verified against the
// live API). It returns (slice, true) on success, (nil, false) if no archive is
// present or the element is unbalanced.
func firstVariationArchive(body []byte) ([]byte, bool) {
	i := bytes.Index(body, varArchiveOpenTag)
	if i < 0 {
		return nil, false
	}
	// Confirm the open tag is a real element start (next byte is space/newline/>),
	// not a longer element name that happens to share the prefix.
	after := i + len(varArchiveOpenTag)
	if after >= len(body) {
		return nil, false
	}
	switch body[after] {
	case ' ', '\t', '\n', '\r', '>':
	default:
		return nil, false
	}
	j := bytes.Index(body[i:], varArchiveClose)
	if j < 0 {
		return nil, false
	}
	end := i + j + len(varArchiveClose)
	return body[i:end], true
}

// accessionFromArchive returns the VCV accession used as the RawRecord
// SourceAccession (and, downstream, the LogicalID). It reads the Accession
// attribute from the verbatim archive bytes; if absent it synthesizes the VCV
// accession by zero-padding the VariationID to the canonical 9 digits (VCV +
// %09d). This keeps the per-record accession deterministic from the Raw, never from
// the volatile esearch idlist.
func accessionFromArchive(archive []byte, variationID string) string {
	if acc := attrFromArchive(archive, "Accession"); acc != "" {
		return acc
	}
	if n, err := strconv.ParseUint(variationID, 10, 64); err == nil {
		return fmt.Sprintf("VCV%09d", n)
	}
	return "VCV" + variationID
}

// attrFromArchive reads a single attribute value off the OPENING <VariationArchive>
// tag of the archive bytes (a cheap scan over the first tag only — the attribute
// values we read, Accession, are simple unescaped tokens). It is used only for the
// stable accession; full field projection happens in Normalize via encoding/xml.
func attrFromArchive(archive []byte, attr string) string {
	end := bytes.IndexByte(archive, '>')
	if end < 0 {
		return ""
	}
	openTag := archive[:end]
	needle := []byte(attr + `="`)
	k := bytes.Index(openTag, needle)
	if k < 0 {
		return ""
	}
	rest := openTag[k+len(needle):]
	q := bytes.IndexByte(rest, '"')
	if q < 0 {
		return ""
	}
	return string(rest[:q])
}

// --- URL construction ------------------------------------------------------

// buildEsearchURL forms one esearch.fcgi page URL. db=clinvar and retmode=json are
// FORCED here so a stored plan cannot drift them. NO sort= is sent — ClinVar
// rejects every sort schema; the determinism keystone is the CLIENT-SIDE numeric
// sort of the returned idlist, applied in Retrieve. An empty term yields a
// match-all "all[filter]" Entrez query. retstart/retmax page over the idlist.
func (c *Connector) buildEsearchURL(term string, retstart, retmax int64) string {
	if term == "" {
		term = "all[filter]"
	}
	v := url.Values{}
	v.Set("db", db)
	v.Set("term", term)
	v.Set("retmode", "json")
	v.Set("retstart", strconv.FormatInt(retstart, 10))
	v.Set("retmax", strconv.FormatInt(retmax, 10))
	return c.eutils + "/entrez/eutils/esearch.fcgi?" + v.Encode()
}

// buildEfetchURL forms the efetch.fcgi URL for one VariationID: the verbatim VCV
// XML body that becomes RawRecord.Raw. rettype=vcv + is_variationid (a bare flag,
// no value) + retmode=xml is the byte-stable per-record form. The is_variationid
// flag is appended raw (url.Values.Encode would render a "=" we don't want) after
// the encoded value pairs.
func (c *Connector) buildEfetchURL(id string) string {
	v := url.Values{}
	v.Set("db", db)
	v.Set("id", id)
	v.Set("rettype", "vcv")
	v.Set("retmode", "xml")
	return c.eutils + "/entrez/eutils/efetch.fcgi?" + v.Encode() + "&is_variationid"
}

// --- Normalize -------------------------------------------------------------

// variationArchive is the typed view over a single <VariationArchive> record.
// Decoding into a TYPED struct over NAMED paths (NOT a blind generic tree walk)
// means VCV XML attribute/element churn OUTSIDE these paths cannot move the
// logical-record hash. The churny per-record clock attrs (DateLastUpdated,
// DateCreated, MostRecentSubmission, NumberOfSubmissions, NumberOfSubmitters) are
// deliberately NOT decoded, so they are projected away from the hash.
type variationArchive struct {
	XMLName          xml.Name `xml:"VariationArchive"`
	VariationID      string   `xml:"VariationID,attr"`
	Accession        string   `xml:"Accession,attr"`
	Version          string   `xml:"Version,attr"`
	VariationType    string   `xml:"VariationType,attr"`
	RecordType       string   `xml:"RecordType,attr"`
	ClassifiedRecord struct {
		SimpleAllele struct {
			GeneList struct {
				Genes []struct {
					Symbol string `xml:"Symbol,attr"`
					GeneID string `xml:"GeneID,attr"`
				} `xml:"Gene"`
			} `xml:"GeneList"`
			CanonicalSPDI string `xml:"CanonicalSPDI"`
			Location      struct {
				SequenceLocations []struct {
					Assembly string `xml:"Assembly,attr"`
					Chr      string `xml:"Chr,attr"`
					Start    string `xml:"start,attr"`
					Stop     string `xml:"stop,attr"`
					RefVCF   string `xml:"referenceAlleleVCF,attr"`
					AltVCF   string `xml:"alternateAlleleVCF,attr"`
				} `xml:"SequenceLocation"`
			} `xml:"Location"`
			HGVSList struct {
				HGVS []struct {
					MolecularConsequences []struct {
						Type string `xml:"Type,attr"`
					} `xml:"MolecularConsequence"`
				} `xml:"HGVS"`
			} `xml:"HGVSlist"`
		} `xml:"SimpleAllele"`
		Classifications struct {
			Germline struct {
				ReviewStatus string `xml:"ReviewStatus"`
				Description  string `xml:"Description"`
			} `xml:"GermlineClassification"`
			Oncogenicity struct {
				ReviewStatus string `xml:"ReviewStatus"`
				Description  string `xml:"Description"`
			} `xml:"OncogenicityClassification"`
			ClinicalImpact struct {
				ReviewStatus string `xml:"ReviewStatus"`
				Description  string `xml:"Description"`
			} `xml:"ClinicalImpactClassification"`
		} `xml:"Classifications"`
		RCVList struct {
			RCVAccessions []struct {
				Accession string `xml:"Accession,attr"`
			} `xml:"RCVAccession"`
		} `xml:"RCVList"`
		ClinicalAssertionList struct {
			ClinicalAssertions []struct {
				ClinVarAccession struct {
					Accession string `xml:"Accession,attr"`
				} `xml:"ClinVarAccession"`
			} `xml:"ClinicalAssertion"`
		} `xml:"ClinicalAssertionList"`
	} `xml:"ClassifiedRecord"`
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of each record's Raw bytes (the verbatim <VariationArchive> XML) and its
// deterministic SourceAccession (the VCV accession): it decodes each Raw with
// encoding/xml into a typed struct over STABLE VCV paths, projects those fields,
// sorts every emitted set-valued slice by a Raw-derived key, derives the LogicalID
// from "clinvar:" + the VCV accession, and refuses a malformed coordinate LOUDLY.
// It NEVER reads the clock, a Go map order, the esearch body, the ReleaseDate, or
// any header, and is 1:1 record-count-preserving. SourceNative carries the verbatim
// Raw (excluded from the digest by canon).
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var va variationArchive
		dec := xml.NewDecoder(bytes.NewReader(rr.Raw))
		if err := dec.Decode(&va); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("clinvar: normalize %q: %w", rr.SourceAccession, err)
		}
		cr := va.ClassifiedRecord

		// Gene symbols + ids, sorted by a Raw-derived key.
		geneSymbols := make([]string, 0, len(cr.SimpleAllele.GeneList.Genes))
		geneIDs := make([]string, 0, len(cr.SimpleAllele.GeneList.Genes))
		for _, g := range cr.SimpleAllele.GeneList.Genes {
			if g.Symbol != "" {
				geneSymbols = append(geneSymbols, g.Symbol)
			}
			if g.GeneID != "" {
				geneIDs = append(geneIDs, g.GeneID)
			}
		}
		sort.Strings(geneSymbols)
		sort.Strings(geneIDs)

		// Molecular consequences (deduped + sorted) from the HGVS list.
		consSeen := make(map[string]bool)
		var consequences []string
		for _, h := range cr.SimpleAllele.HGVSList.HGVS {
			for _, mc := range h.MolecularConsequences {
				if mc.Type == "" || consSeen[mc.Type] {
					continue
				}
				consSeen[mc.Type] = true
				consequences = append(consequences, mc.Type)
			}
		}
		sort.Strings(consequences)

		// Sequence locations, sorted by assembly then chr/start so the emitted order is
		// never source- or map-order dependent. A malformed numeric coordinate is
		// refused LOUDLY so a bad position never silently becomes a spurious value.
		type seqLoc struct {
			assembly, chr string
			start, stop   any
			ref, alt      any
		}
		locs := make([]seqLoc, 0, len(cr.SimpleAllele.Location.SequenceLocations))
		for _, sl := range cr.SimpleAllele.Location.SequenceLocations {
			start, err := parseCoord(sl.Start)
			if err != nil {
				return contract.NormalizedRecords{}, fmt.Errorf("clinvar: normalize %q: sequence_location start %q: %w", rr.SourceAccession, sl.Start, err)
			}
			stop, err := parseCoord(sl.Stop)
			if err != nil {
				return contract.NormalizedRecords{}, fmt.Errorf("clinvar: normalize %q: sequence_location stop %q: %w", rr.SourceAccession, sl.Stop, err)
			}
			locs = append(locs, seqLoc{
				assembly: sl.Assembly, chr: sl.Chr,
				start: start, stop: stop,
				ref: emptyToNil(sl.RefVCF), alt: emptyToNil(sl.AltVCF),
			})
		}
		sort.SliceStable(locs, func(i, j int) bool {
			if locs[i].assembly != locs[j].assembly {
				return locs[i].assembly < locs[j].assembly
			}
			if locs[i].chr != locs[j].chr {
				return locs[i].chr < locs[j].chr
			}
			return coordLess(locs[i].start, locs[j].start)
		})
		seqLocations := make([]any, 0, len(locs))
		for _, l := range locs {
			seqLocations = append(seqLocations, map[string]any{
				"assembly": emptyToNil(l.assembly),
				"chr":      emptyToNil(l.chr),
				"start":    l.start,
				"stop":     l.stop,
				"ref":      l.ref,
				"alt":      l.alt,
			})
		}

		// RCV + SCV accessions, sorted by a Raw-derived key.
		rcvAccessions := make([]string, 0, len(cr.RCVList.RCVAccessions))
		for _, r := range cr.RCVList.RCVAccessions {
			if r.Accession != "" {
				rcvAccessions = append(rcvAccessions, r.Accession)
			}
		}
		sort.Strings(rcvAccessions)
		scvAccessions := make([]string, 0, len(cr.ClinicalAssertionList.ClinicalAssertions))
		for _, a := range cr.ClinicalAssertionList.ClinicalAssertions {
			if a.ClinVarAccession.Accession != "" {
				scvAccessions = append(scvAccessions, a.ClinVarAccession.Accession)
			}
		}
		sort.Strings(scvAccessions)

		fields := map[string]any{
			"variation_id":           emptyToNil(va.VariationID),
			"vcv_accession":          emptyToNil(va.Accession),
			"version":                parseIntField(va.Version),
			"variation_type":         emptyToNil(va.VariationType),
			"record_type":            emptyToNil(va.RecordType),
			"gene_symbols":           toAnySlice(geneSymbols),
			"gene_ids":               toAnySlice(geneIDs),
			"canonical_spdi":         emptyToNil(cr.SimpleAllele.CanonicalSPDI),
			"molecular_consequences": toAnySlice(consequences),
			"sequence_locations":     seqLocations,
			"germline_classification": classification(
				cr.Classifications.Germline.Description, cr.Classifications.Germline.ReviewStatus),
			"oncogenicity_classification": classification(
				cr.Classifications.Oncogenicity.Description, cr.Classifications.Oncogenicity.ReviewStatus),
			"clinical_impact_classification": classification(
				cr.Classifications.ClinicalImpact.Description, cr.Classifications.ClinicalImpact.ReviewStatus),
			"rcv_accessions": toAnySlice(rcvAccessions),
			"scv_accessions": toAnySlice(scvAccessions),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       logicalID(va.Accession, rr.SourceAccession),
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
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

// logicalID derives the canonical, namespace-qualified logical identifier:
// "clinvar:<vcv-accession>", falling back to "clinvar:<source-accession>" when the
// record carries no Accession attr (the SourceAccession is itself the VCV-derived
// accession, so the fallback is still a VCV string).
func logicalID(vcvAccession, sourceAccession string) string {
	key := vcvAccession
	if key == "" {
		key = sourceAccession
	}
	return "clinvar:" + key
}

// --- small canon-friendly helpers ------------------------------------------

// classification projects a {description, review_status} pair into a canon value:
// nil when BOTH are empty (so an absent classification is a clean null, never an
// empty object), else a map with empty members nulled.
func classification(description, reviewStatus string) any {
	if description == "" && reviewStatus == "" {
		return nil
	}
	return map[string]any{
		"description":   emptyToNil(description),
		"review_status": emptyToNil(reviewStatus),
	}
}

// parseCoord parses a VCF/sequence coordinate as a non-negative integer, returned
// as a json.Number so canon preserves the integer token exactly. An empty value is
// an explicit canon null (the coordinate is simply absent); a NON-EMPTY but
// non-integer value is a LOUD error (a malformed coordinate must never silently
// become a spurious value).
func parseCoord(s string) (any, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return nil, fmt.Errorf("not an integer")
	}
	return json.Number(s), nil
}

// coordLess orders two coordinate values (json.Number or nil) for the
// sequence-location sort. nil sorts first; numerics compare by integer value.
func coordLess(a, b any) bool {
	an, aok := a.(json.Number)
	bn, bok := b.(json.Number)
	switch {
	case !aok && !bok:
		return false
	case !aok:
		return true
	case !bok:
		return false
	default:
		ai, _ := strconv.ParseInt(an.String(), 10, 64)
		bi, _ := strconv.ParseInt(bn.String(), 10, 64)
		return ai < bi
	}
}

// parseIntField parses a small integer attribute (e.g. Version) as a json.Number
// so canon preserves the integer token exactly. An empty or malformed value becomes
// an explicit canon null rather than a spurious zero.
func parseIntField(s string) any {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return nil
	}
	return json.Number(s)
}

// emptyToNil maps an absent (empty) string field to an explicit canon null so a
// missing element is never confused with a present empty value.
func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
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

// --- Entrez term construction ----------------------------------------------

// filtersToTerm translates normalized filters into an Entrez `term` string using
// the same ordered rule table FilterSemantics publishes. Terms are AND-joined in
// filter order. An unknown field or disallowed operator is a hard error so a
// caller's filter is never silently dropped. An empty filter set yields "" (the
// match-all term is applied later in buildEsearchURL).
func filtersToTerm(filters []contract.Filter) (string, error) {
	if len(filters) == 0 {
		return "", nil
	}
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	terms := make([]string, 0, len(filters))
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", fmt.Errorf("clinvar: unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("clinvar: filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		term, err := renderTerm(r, f.Value)
		if err != nil {
			return "", err
		}
		terms = append(terms, term)
	}
	return strings.Join(terms, " AND "), nil
}

// renderTerm renders one filter into an Entrez term. A multi-value `in` (a
// comma-separated set) is expanded into a parenthesized OR group
// "(v1[field] OR v2[field])" — valid Entrez syntax — rather than a single
// malformed term; a single value renders bare with no redundant parentheses.
func renderTerm(r rule, value string) (string, error) {
	if r.Op == "in" {
		parts := strings.Split(value, ",")
		ors := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			ors = append(ors, p+"["+r.EntrezField+"]")
		}
		switch len(ors) {
		case 0:
			return "", fmt.Errorf("clinvar: filter field %q (in) has no values", r.Field)
		case 1:
			return ors[0], nil
		default:
			return "(" + strings.Join(ors, " OR ") + ")", nil
		}
	}
	return value + "[" + r.EntrezField + "]", nil
}

// --- filter semantics ------------------------------------------------------

// rule is one ORDERED filter-semantics rule mapping a normalized field to an
// Entrez search field/operator. The slice order is load-bearing: the semantics
// Hash is computed over json.Marshal of the ordered slice, NEVER a Go map (which
// would leak iteration order into the hash).
type rule struct {
	Field       string `json:"field"`        // normalized field the caller uses
	Op          string `json:"op"`           // normalized operator the caller uses
	EntrezField string `json:"entrez_field"` // upstream Entrez field tag (e.g. "gene")
	Type        string `json:"type"`         // JSON-Schema type for catalog
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// The Entrez field tags are the verified db=clinvar search fields.
func defaultRules() []rule {
	return []rule{
		{Field: "gene", Op: "eq", EntrezField: "gene", Type: "string"},
		{Field: "clinical_significance", Op: "in", EntrezField: "clinical significance", Type: "string"},
		{Field: "variation_type", Op: "eq", EntrezField: "type of variation", Type: "string"},
		{Field: "review_status", Op: "eq", EntrezField: "review status", Type: "string"},
		{Field: "molecular_consequence", Op: "eq", EntrezField: "molecular consequence", Type: "string"},
		{Field: "free_text", Op: "contains", EntrezField: "All Fields", Type: "string"},
	}
}

// buildSemantics builds the SemanticsSpec returned by FilterSemantics. The Hash is
// canon.HashBytes over json.Marshal of the ORDERED rule slice — never a map.
// BenchmarkVerified is false until a live BioRetrievalBench run confirms the
// encoded semantics match the ClinVar web UI (the network-gated follow-up).
func buildSemantics() contract.SemanticsSpec {
	rules := defaultRules()
	b, err := json.Marshal(rules)
	if err != nil {
		// defaultRules contains only JSON-encodable values; Marshal cannot fail.
		panic(fmt.Sprintf("clinvar: marshal semantics rules: %v", err))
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
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
