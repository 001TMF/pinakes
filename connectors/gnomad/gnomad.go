// Package gnomad is the gnomAD (Genome Aggregation Database) L2 connector — the
// GraphQL archetype for Pinakes. Where the PDB reference connector talks to two
// REST APIs (a Search API for total_count + ids and a Data API for per-entry
// bodies), gnomAD exposes a SINGLE GraphQL POST endpoint
// (https://gnomad.broadinstitute.org/api). It implements the frozen
// contract.Connector interface and is wired exactly like the PDB connector, with
// the same injected httpDoer seam so Retrieve is hermetically testable with zero
// network in CI.
//
// THE SINGLE NON-NEGOTIABLE CORRECTNESS RULE (identical to PDB): the logical-
// record hash depends ONLY on the content-addressed RecordSet — the verbatim
// per-entity GraphQL data.<field> JSON object in RawRecord.Raw plus the
// deterministic per-record accession — never on the GraphQL response envelope
// ({"data":…}/{"errors":…}), never on wall-clock time, never on Go map order.
//
// Determinism is engineered, not incidental, and is SPECIALIZED to GraphQL:
//
//   - FROZEN QUERY STRINGS. GraphQL returns response keys in the SAME ORDER the
//     query lists its fields. So the list query and the detail query MUST be
//     compile-time const strings (strListQuery / strDetailQuery). Editing a query
//     reorders the Raw bytes and moves the hash; a test asserts the frozen query
//     is the one actually sent. This REPLACES PDB's forced-sort as the #1 hazard.
//   - RAW = THE INNER data.<field> OBJECT ONLY. gqlPost decodes the envelope into
//     json.RawMessage sub-objects and hands Retrieve only data.short_tandem_repeat
//     (re-marshaled), so the {"data":…}/{"errors":…} envelope never enters Raw.
//   - DEFENSIVE SORT. The server already returns the STR list sorted by id, but
//     Retrieve re-sorts ids (and dedups) before the per-entry walk so the walk
//     order is reproducible by construction, not by trusting the server.
//   - SourceVersion = the dataset enum (e.g. "gnomad_r4"), data-derived from the
//     plan and baked into the content-addressed snapshot (attested by Verify). No
//     server version header/field exists anywhere in the gnomAD API; the dataset
//     enum is the only release signal (the data-derived PDB pattern, not the
//     UniProt response-header pattern).
//   - NOT-FOUND IS HTTP 200. A missing record returns 200 with data.<field>:null
//     and an errors array ("Tandem repeat not found"). Retrieve reads the GraphQL
//     PAYLOAD, not the HTTP status, to detect a missing record and skip it
//     (downgrading to BestEffort) — never smuggling an error envelope into Raw.
//   - FilterSemantics's Hash is canon.HashBytes over a json.Marshal of an ORDERED
//     rule slice (never a Go map, which would leak iteration order).
//
// Scope (v1): the short_tandem_repeats(dataset) collection — the ONLY enumerable
// whole collection in the gnomAD schema (every other top-level field is a keyed
// or region-scoped lookup with no authoritative total). The list comes back whole
// in one POST, so total = len(list) is genuinely authoritative and the result is
// a true single-shot Complete (PaginateNone): there is no pagination and no mid-
// walk mutation possible. The STR path is cleanly CC0 (it carries no SpliceAI /
// CC-BY-NC in-silico-predictor fields, so the materialized snapshot is pure CC0).
//
// Rate limiting stays in the Governor (driven via AcquireWithOutcome on EVERY
// POST), not in the transport, so the fake doer in tests is purely a fixture
// oracle and the Governor seam is still exercised on every upstream call.
package gnomad

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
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
const sourceID = "gnomad"

// schemaVersion is the normalized domain schema these records conform to. A
// change to the projected field set bumps it; it participates in the manifest.
const schemaVersion = "variants/1.0.0"

// defaultDataset is the gnomAD release enum used when a query does not pin one.
// It is the de-facto data version (there is no server version field); it is
// stamped on the RecordSet as SourceVersion and baked into the snapshot.
const defaultDataset = "gnomad_r4"

// maxThrottleRetries / baseBackoff / maxBackoff bound the throttle backoff so a
// misbehaving upstream cannot hang Retrieve indefinitely.
const (
	maxThrottleRetries = 6
	baseBackoff        = 250 * time.Millisecond
	maxBackoff         = 8 * time.Second
)

// --- FROZEN query strings — the #1 determinism hazard ----------------------
//
// GraphQL returns response keys in the SAME ORDER as the query lists its fields,
// so these MUST be compile-time const strings. Editing either query reorders the
// Raw bytes and moves the logical-record hash. TestFrozenQuery_* asserts the body
// actually sent over the wire is byte-for-byte one of these constants.
//
// strListQuery enumerates the WHOLE short_tandem_repeats collection for a dataset.
// The projection is intentionally small (id + the gene cross-ref + repeat unit) —
// the list exists to learn the authoritative id set; per-entry detail is fetched
// separately. $dataset is a query variable so the query TEXT never changes (the
// variable value travels in the "variables" map, which does not affect key order).
const strListQuery = `query STRList($dataset: DatasetId!) { short_tandem_repeats(dataset: $dataset) { id gene { ensembl_id symbol region } reference_repeat_unit } }`

// strDetailQuery fetches one short_tandem_repeat by id. The field order here IS
// the byte order of RawRecord.Raw, so it is frozen. The projection is restricted
// to STABLE scalar/sub-object paths (no SpliceAI / CC-BY-NC fields exist on STR,
// so the snapshot stays purely CC0).
const strDetailQuery = `query STRDetail($id: String!, $dataset: DatasetId!) { short_tandem_repeat(id: $id, dataset: $dataset) { id gene { ensembl_id symbol region } reference_repeat_unit main_reference_region { reference_genome chrom start stop } reference_regions { reference_genome chrom start stop } stripy_id strchive_id } }`

// httpDoer is the ONLY injected seam: production passes an *http.Client, tests
// pass a fake that serves recorded fixtures keyed by the GraphQL QUERY BODY (the
// endpoint URL is single, so the request body discriminates list-vs-detail-vs-
// which-id) and can synthesize 429/500 responses. Rate limiting deliberately
// stays in the Governor, not here.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Connector implements contract.Connector for gnomAD over its single GraphQL
// endpoint. The SemanticsSpec is precomputed once in New so FilterSemantics is
// cheap and its hash is stable for the lifetime of the connector.
type Connector struct {
	endpoint  string // single GraphQL POST endpoint
	doer      httpDoer
	reconcile bool
	sem       contract.SemanticsSpec
}

// New builds a Connector from the declarative spec and an injected httpDoer. It
// reads the single graphql endpoint and precomputes the filter-semantics spec.
// doer must be non-nil.
func New(s connectors.Spec, doer httpDoer) (*Connector, error) {
	if doer == nil {
		return nil, fmt.Errorf("gnomad: New requires a non-nil httpDoer")
	}
	endpoint := s.Endpoints["graphql"]
	if endpoint == "" {
		return nil, fmt.Errorf("gnomad: spec must declare endpoints[\"graphql\"] (got %q)", endpoint)
	}
	return &Connector{
		endpoint:  endpoint,
		doer:      doer,
		reconcile: s.Pagination.ReconcileCount,
		sem:       buildSemantics(),
	}, nil
}

// planSteps is the connector-private, JSON-serialized plan carried opaquely in
// contract.Plan.Steps. The engine never interprets it; only Retrieve does.
type planSteps struct {
	// Dataset is the gnomAD release enum the list/detail queries run against. It
	// is the SourceVersion and the FilterSemantics default; snapshotted at plan
	// time so a stored plan executes against the dataset it was planned for.
	Dataset string `json:"dataset"`
	// IDs is the explicit STR id list for a `get`/`resolve` (total = len(IDs)).
	// Empty for a `search`/`list`, which enumerates the whole collection.
	IDs []string `json:"ids,omitempty"`
	// Reconcile snapshots the policy at plan time (honor-the-plan, §6.6).
	Reconcile bool `json:"reconcile"`
}

// Plan resolves a NormalizedQuery into an execution Plan. It MUST NOT retrieve.
//
// For get/resolve the identifier list is authoritative (total = len(IDs)). For
// search/list it stores only the dataset; Retrieve enumerates the whole
// short_tandem_repeats collection and total = len(list). The dataset is resolved
// from the query's filters via the SAME ordered rule table FilterSemantics
// publishes, defaulting to gnomad_r4; an unknown filter field, a bad operator, or
// a dataset value outside the DatasetId enum is a HARD error (never silently
// dropped).
func (c *Connector) Plan(q contract.NormalizedQuery) (contract.Plan, error) {
	dataset, err := datasetFromFilters(q.Filters)
	if err != nil {
		// Caller-fixable filter problem (unknown field/operator, dataset outside enum). 422.
		return contract.Plan{}, contract.UnsatisfiableQuery(fmt.Errorf("gnomad: plan: %w", err))
	}
	st := planSteps{Dataset: dataset, Reconcile: c.reconcile}
	switch q.Operation {
	case "get", "resolve":
		st.IDs = append([]string(nil), q.IDs...)
	default: // "search"/"list" (and any unknown verb) enumerates the collection.
	}
	steps, err := json.Marshal(st)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("gnomad: plan: marshal steps: %w", err)
	}
	return contract.Plan{
		SourceID: sourceID,
		Query:    q,
		Pagination: contract.PaginationPolicy{
			// Single-shot: the STR list comes back whole in one POST and keyed
			// detail fetches are single records — there is no pagination.
			Style:          contract.PaginateNone,
			ReconcileCount: c.reconcile,
		},
		Steps: steps,
	}, nil
}

// Retrieve executes the Plan through the Governor and honors the complete-or-fail
// invariant. The STR collection is a SINGLE-SHOT whole list, so there is no
// pagination walk and no mid-walk mutation possible: authority = len(ids) is
// genuinely the total. It returns CompleteState only when reconcile is on AND
// every id's detail body was fetched (fetched == authority); a detail not-found
// (HTTP 200 + data:null + errors) skips that id and downgrades to BestEffort.
// NewComplete PANICS on count != authoritative, so the guard below is load-bearing.
func (c *Connector) Retrieve(p contract.Plan, gov *contract.Governor) (contract.RecordSet, contract.Completeness, error) {
	var st planSteps
	if err := json.Unmarshal(p.Steps, &st); err != nil {
		return contract.RecordSet{}, contract.Completeness{}, fmt.Errorf("gnomad: retrieve: decode steps: %w", err)
	}
	dataset := st.Dataset
	if dataset == "" {
		dataset = defaultDataset
	}
	// Honor the plan-snapshotted policy (§6.6), not the connector's live field, so
	// a stored plan executes exactly as planned.
	reconcile := st.Reconcile

	var ids []string
	if len(st.IDs) > 0 {
		// get/resolve: the caller's id list is the authoritative set. A caller-
		// supplied duplicate is benign — dedupe silently and stay reconcilable.
		ids = dedupStrings(st.IDs)
	} else {
		// search/list: one POST of the FROZEN list query learns the whole id set.
		listed, err := c.listSTR(gov, dataset)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		ids = dedupStrings(listed)
	}

	// Defensive: re-sort the id set ourselves so the per-entry walk order is
	// reproducible by construction, even though the server already sorts the list.
	sort.Strings(ids)
	authority := int64(len(ids))

	raws := make([]contract.RawRecord, 0, len(ids))
	for _, id := range ids {
		raw, found, err := c.getSTRDetail(gov, id, dataset)
		if err != nil {
			return contract.RecordSet{}, contract.Completeness{}, err
		}
		if !found {
			// data.short_tandem_repeat == null (+ "not found" error): this id is
			// missing upstream. Skip it; fetched < authority downgrades below
			// (never a false Complete, never an error envelope in Raw).
			continue
		}
		raws = append(raws, contract.RawRecord{SourceAccession: id, Raw: raw})
	}

	rs := contract.RecordSet{
		SourceID:      sourceID,
		SourceVersion: dataset, // data-derived from the dataset enum; no server header exists.
		Records:       raws,
		// Single-shot whole list: the authoritative total is stable by
		// construction (start == end == authority).
		RetrievalStartCount: authority,
		RetrievalEndCount:   authority,
	}

	fetched := int64(len(raws))
	if reconcile && fetched == authority {
		return rs, contract.NewComplete(fetched, authority), nil
	}

	var reason string
	switch {
	case !reconcile:
		reason = fmt.Sprintf("gnomad: reconcile_count disabled; fetched %d (no authoritative total to reconcile)", fetched)
	default:
		reason = fmt.Sprintf("gnomad: fetched %d of %d (some STR ids missing/not-found) — count not reconciled", fetched, authority)
	}
	return rs, contract.NewBestEffort(fetched, reason), nil
}

// listSTR runs the FROZEN list query for dataset and returns the STR id list. The
// list is the whole bounded collection in one response; its length is the
// authoritative total. A GraphQL errors-with-null-data response is a hard failure
// (the whole collection is unavailable — never a silent empty Complete).
func (c *Connector) listSTR(gov *contract.Governor, dataset string) ([]string, error) {
	data, errs, err := c.gqlPost(gov, strListQuery, map[string]any{"dataset": dataset}, "short_tandem_repeats")
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, fmt.Errorf("gnomad: list: short_tandem_repeats unavailable (graphql errors: %s)", joinGQLErrors(errs))
	}
	var list []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("gnomad: list: decode short_tandem_repeats: %w", err)
	}
	ids := make([]string, 0, len(list))
	for _, r := range list {
		ids = append(ids, r.ID)
	}
	return ids, nil
}

// getSTRDetail runs the FROZEN detail query for one id and returns the verbatim
// data.short_tandem_repeat object bytes (the RawRecord payload), a found flag, and
// an error. NOT-FOUND is HTTP 200 + data.short_tandem_repeat:null + an errors
// array; it returns (nil, false, nil) so the caller skips the id and downgrades.
// The envelope ({"data":…}/{"errors":…}) NEVER enters Raw — only the inner object.
func (c *Connector) getSTRDetail(gov *contract.Governor, id, dataset string) ([]byte, bool, error) {
	data, _, err := c.gqlPost(gov, strDetailQuery, map[string]any{"id": id, "dataset": dataset}, "short_tandem_repeat")
	if err != nil {
		return nil, false, err
	}
	if len(data) == 0 || string(data) == "null" {
		// data.short_tandem_repeat == null: missing record (read the PAYLOAD, not
		// the 200 status). Downgrade signal, not an error.
		return nil, false, nil
	}
	return data, true, nil
}

// gqlEnvelope is the typed view over a GraphQL 200 body. data is kept as a raw
// map of json.RawMessage so the requested field's inner object can be extracted
// VERBATIM (re-marshaled) — that inner object, never the envelope, is the
// RawRecord. errors is decoded only to detect/report a not-found or failure.
type gqlEnvelope struct {
	Data   map[string]json.RawMessage `json:"data"`
	Errors []gqlError                 `json:"errors"`
}

type gqlError struct {
	Message string `json:"message"`
}

// gqlPost performs one GraphQL POST under a Governor permit and returns the inner
// data.<field> bytes (json.RawMessage of just that sub-object), the GraphQL errors
// (if any), and a transport/status error. A 429 is reported OutcomeThrottled and
// retried with capped backoff; a 5xx or transport error is reported OutcomeFailed
// and returned. The single endpoint URL is constant; the request BODY (query +
// variables) is what the fake doer keys fixtures by.
func (c *Connector) gqlPost(gov *contract.Governor, query string, variables map[string]any, field string) (json.RawMessage, []gqlError, error) {
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return nil, nil, fmt.Errorf("gnomad: gql: marshal request: %w", err)
	}

	for attempt := 0; ; attempt++ {
		report, err := gov.AcquireWithOutcome(sourceID, 1)
		if err != nil {
			return nil, nil, fmt.Errorf("gnomad: gql: governor acquire: %w", err)
		}
		req, err := http.NewRequest(http.MethodPost, c.endpoint, bytes.NewReader(body))
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("gnomad: gql: build request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.doer.Do(req)
		if err != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("gnomad: gql: transport: %w", err)
		}
		payload, status, retryAfter, rerr := readBody(resp)
		if rerr != nil {
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("gnomad: gql: read body: %w", rerr)
		}

		switch {
		case status == http.StatusOK:
			report(contract.OutcomeSuccess, 0)
			var env gqlEnvelope
			dec := json.NewDecoder(bytes.NewReader(payload))
			if err := dec.Decode(&env); err != nil {
				return nil, nil, fmt.Errorf("gnomad: gql: decode envelope: %w", err)
			}
			// Extract ONLY the requested field's inner object — never the envelope.
			inner := env.Data[field]
			return inner, env.Errors, nil
		case status == http.StatusTooManyRequests:
			report(contract.OutcomeThrottled, retryAfter)
			if attempt >= maxThrottleRetries {
				return nil, nil, fmt.Errorf("gnomad: gql: throttled (429) after %d retries", attempt)
			}
			backoff(attempt, retryAfter)
			continue
		case status >= 500:
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("gnomad: gql: upstream %d", status)
		default:
			report(contract.OutcomeFailed, 0)
			return nil, nil, fmt.Errorf("gnomad: gql: unexpected status %d", status)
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

// dedupStrings returns the input with duplicates removed, preserving first-seen
// order. On the search/list path a server re-list would otherwise double-count
// toward reconciliation; on the get/resolve path a caller-supplied duplicate is
// benign and silently collapsed (canon rejects a duplicate (logical_id,
// accession) end-to-end, so dedup here keeps a benign caller input from tripping it).
func dedupStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// joinGQLErrors renders the GraphQL errors array into a stable diagnostic string.
// It is used only for error messages, never on the hash path.
func joinGQLErrors(errs []gqlError) string {
	if len(errs) == 0 {
		return "(none)"
	}
	msgs := make([]string, 0, len(errs))
	for _, e := range errs {
		msgs = append(msgs, e.Message)
	}
	return fmt.Sprintf("%v", msgs)
}

// Normalize maps the source-native RecordSet to NormalizedRecords. It is a PURE
// function of rs.Records[*].Raw: it decodes each Raw (the verbatim
// data.short_tandem_repeat object) with json.Decoder.UseNumber (so integer
// coordinates survive as integers into canon), projects only STABLE STR paths,
// sorts every emitted slice by a Raw-derived key, and stamps the unit context. It
// never reads the clock, a Go map iteration order, or the GraphQL envelope.
func (c *Connector) Normalize(rs contract.RecordSet) (contract.NormalizedRecords, error) {
	out := make([]contract.NormalizedRecord, 0, len(rs.Records))
	for _, rr := range rs.Records {
		var d strDoc
		dec := json.NewDecoder(bytes.NewReader(rr.Raw))
		dec.UseNumber()
		if err := dec.Decode(&d); err != nil {
			return contract.NormalizedRecords{}, fmt.Errorf("gnomad: normalize %q: %w", rr.SourceAccession, err)
		}

		// Emit reference_regions sorted by a Raw-derived key so source slice order
		// never leaks into the hash. The main reference region is projected as
		// scalar coordinate fields (it is a single object, no ordering hazard).
		regions := d.sortedReferenceRegions()

		fields := map[string]any{
			"str_id":                d.ID,
			"gene_ensembl_id":       d.Gene.EnsemblID,
			"gene_symbol":           d.Gene.Symbol,
			"gene_region":           d.Gene.Region,
			"reference_repeat_unit": d.ReferenceRepeatUnit,
			"reference_genome":      d.MainReferenceRegion.ReferenceGenome,
			"reference_chrom":       d.MainReferenceRegion.Chrom,
			"reference_start":       jsonNumberOrNil(d.MainReferenceRegion.Start),
			"reference_stop":        jsonNumberOrNil(d.MainReferenceRegion.Stop),
			"reference_regions":     regions,
			"stripy_id":             stringOrNil(d.StripyID),
			"strchive_id":           stringOrNil(d.StrchiveID),
		}

		out = append(out, contract.NormalizedRecord{
			LogicalID:       sourceID + ":" + rr.SourceAccession,
			SourceAccession: rr.SourceAccession,
			Fields:          fields,
			SourceNative:    rr.Raw,
			// Genomic coordinates are 1-based positions on the named reference
			// genome; carry the unit so a bare integer is never ambiguous.
			Units: map[string]string{
				"reference_start": "bp",
				"reference_stop":  "bp",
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

// --- typed view over the STABLE STR detail paths ---------------------------

// strDoc is the typed struct over the load-bearing, stable paths of a
// data.short_tandem_repeat object. Decoding into a typed struct (NOT a blind map)
// means server byte-churn outside these paths cannot move the logical-record hash.
// Coordinates are kept as json.Number so canon preserves the integer encoding.
type strDoc struct {
	ID   string `json:"id"`
	Gene struct {
		EnsemblID string `json:"ensembl_id"`
		Symbol    string `json:"symbol"`
		Region    string `json:"region"`
	} `json:"gene"`
	ReferenceRepeatUnit string               `json:"reference_repeat_unit"`
	MainReferenceRegion strReferenceRegion   `json:"main_reference_region"`
	ReferenceRegions    []strReferenceRegion `json:"reference_regions"`
	StripyID            string               `json:"stripy_id"`
	StrchiveID          string               `json:"strchive_id"`
}

// strReferenceRegion is one reference region: a reference-genome label plus 1-based
// integer coordinates (kept as json.Number).
type strReferenceRegion struct {
	ReferenceGenome string      `json:"reference_genome"`
	Chrom           string      `json:"chrom"`
	Start           json.Number `json:"start"`
	Stop            json.Number `json:"stop"`
}

// sortedReferenceRegions returns the reference_regions projected to canon-friendly
// ordered maps, sorted by a Raw-derived composite key (genome, chrom, start, stop)
// so source slice order never leaks into the hash. Coordinates stay json.Number.
func (d *strDoc) sortedReferenceRegions() []any {
	rs := append([]strReferenceRegion(nil), d.ReferenceRegions...)
	sort.Slice(rs, func(i, j int) bool {
		if rs[i].ReferenceGenome != rs[j].ReferenceGenome {
			return rs[i].ReferenceGenome < rs[j].ReferenceGenome
		}
		if rs[i].Chrom != rs[j].Chrom {
			return rs[i].Chrom < rs[j].Chrom
		}
		if string(rs[i].Start) != string(rs[j].Start) {
			return string(rs[i].Start) < string(rs[j].Start)
		}
		return string(rs[i].Stop) < string(rs[j].Stop)
	})
	out := make([]any, len(rs))
	for i, r := range rs {
		out[i] = map[string]any{
			"reference_genome": r.ReferenceGenome,
			"chrom":            r.Chrom,
			"start":            jsonNumberOrNil(r.Start),
			"stop":             jsonNumberOrNil(r.Stop),
		}
	}
	return out
}

// --- small canon-friendly helpers ------------------------------------------

// jsonNumberOrNil returns the json.Number as-is when present, or nil for an
// absent number, so a missing coordinate becomes an explicit canon null rather
// than a spurious zero. An empty json.Number ("") is treated as absent.
func jsonNumberOrNil(n json.Number) any {
	if n == "" {
		return nil
	}
	return n
}

// stringOrNil returns nil for an empty string (an absent optional field like
// stripy_id/strchive_id) so a missing value is an explicit canon null, never a
// spurious empty string.
func stringOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// --- dataset filter resolution + filter semantics --------------------------

// datasetFromFilters resolves the dataset enum from the query's filters via the
// ordered rule table, defaulting to gnomad_r4. Only the rules in defaultRules are
// honored; an unknown field, a wrong operator, or a dataset value outside the
// DatasetId enum is a HARD error so a caller's filter is never silently dropped.
func datasetFromFilters(filters []contract.Filter) (string, error) {
	dataset := defaultDataset
	byField := make(map[string]rule, len(defaultRules()))
	for _, r := range defaultRules() {
		byField[r.Field] = r
	}
	for _, f := range filters {
		r, ok := byField[f.Field]
		if !ok {
			return "", fmt.Errorf("unknown filter field %q", f.Field)
		}
		if f.Operator != r.Op {
			return "", fmt.Errorf("filter field %q uses operator %q; only %q is supported", f.Field, f.Operator, r.Op)
		}
		if len(r.Enum) > 0 && !inEnum(f.Value, r.Enum) {
			return "", fmt.Errorf("filter field %q value %q is outside the allowed set %v", f.Field, f.Value, r.Enum)
		}
		if f.Field == "dataset" {
			dataset = f.Value
		}
	}
	return dataset, nil
}

func inEnum(v string, enum []string) bool {
	for _, e := range enum {
		if v == e {
			return true
		}
	}
	return false
}

// rule is one ORDERED filter-semantics rule. The slice order is load-bearing: the
// semantics Hash is computed over json.Marshal of the ordered slice, NEVER a Go
// map (which would leak iteration order into the hash).
type rule struct {
	Field string   `json:"field"`
	Op    string   `json:"op"`             // normalized operator the caller uses
	Type  string   `json:"type"`           // JSON-Schema type for the catalog
	Enum  []string `json:"enum,omitempty"` // closed value set, if any
}

// defaultRules is the ORDERED rule table. Order is frozen; changing it (or any
// rule) changes the semantics Hash, which is the intended drift-detection signal.
// dataset is the DatasetId enum (the de-facto data version); gene_symbol and
// gene_region scope the STR collection. Coordinates are not filterable in v1.
func defaultRules() []rule {
	return []rule{
		{
			Field: "dataset",
			Op:    "eq",
			Type:  "string",
			Enum: []string{
				"gnomad_r4",
				"gnomad_r4_non_ukb",
				"gnomad_r3",
				"gnomad_r2_1",
				"exac",
			},
		},
		{
			Field: "gene_symbol",
			Op:    "eq",
			Type:  "string",
		},
		{
			Field: "gene_region",
			Op:    "eq",
			Type:  "string",
		},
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
		panic(fmt.Sprintf("gnomad: marshal semantics rules: %v", err))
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
			Enum:      r.Enum,
		})
	}
	return out
}

// Ensure *Connector satisfies the frozen contract at compile time.
var _ contract.Connector = (*Connector)(nil)
