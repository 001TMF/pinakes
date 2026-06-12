export const meta = {
  name: 'pdb-reference-connector-research',
  description: 'Ground the first REFERENCE biology connector (PDB / RCSB) before implementation: the real RCSB API, the contract.Connector seam, and the hermetic-testing pattern — synthesized into one implementation-ready design',
  phases: [
    { title: 'Research', detail: 'RCSB API + connector seam + hermetic testing (parallel)' },
    { title: 'Synthesize', detail: 'one implementation-ready PDB reference design' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const CONTEXT = [
  'Pinakes is a deterministic data layer for AI agents (Go; downloadable engine). A connector implements the FROZEN contract.Connector interface (Plan, Retrieve(Plan,*Governor), Normalize(RecordSet), FilterSemantics) to make ONE biology source queryable, complete-or-fail, and byte-reproducible. We are building PDB (RCSB Protein Data Bank) as the FIRST L2 reference connector — the pattern 9 more will copy. It must be correct, hermetically testable (no network in tests), and produce a byte-identical canonical logical-record hash on re-resolution.',
].join('\n')

const SEAM_FILES = [
  'GROUND EVERYTHING in the ACTUAL frozen contract + the working resolver/governor (read these, cite file:line):',
  REPO + '/engine/contract/connector.go (the 4 methods), records.go (RecordSet/RawRecord/NormalizedRecords/NormalizedRecord/Ambiguity), query.go (NormalizedQuery/Plan/PaginationPolicy), semantics.go (SemanticsSpec + Hash), maturity.go, license.go, completeness.go (NewComplete PANICS on count!=authoritative; NewBestEffort needs a reason), governor.go (Acquire / AcquireWithOutcome / ReportFunc / Outcome).',
  REPO + '/engine/resolver/mock_test.go — the MockConnector is the WORKING template of how a connector plugs into the resolver (Plan/Retrieve/Normalize/FilterSemantics + governor.Acquire + json.Number normalization). The reference connector must integrate the same way.',
  REPO + '/engine/resolver/resolver.go + verify.go — how Resolve drives the connector and how Verify re-runs Normalize over the raw RecordSet (so Normalize MUST be deterministic and the RawRecord.Raw bytes are what is re-normalized).',
  REPO + '/engine/canon/canon.go — the canonical serializer rules the normalized records must satisfy (NFC, sorted keys, float policy via json.Number, no maps leaking order, duplicate (logical_id, source_accession) is an error).',
  REPO + '/connectors/spec.go + ensembl.yaml — the declarative Spec shape the connector ships with (id/domain/maturity/endpoints/auth/upstream_limit/identifiers/license/pagination/outputs/manifest/plugin) and Spec.Validate.',
].join('\n')

const DESIGN_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    summary: { type: 'string' },
    findings: { type: 'string' },
    api_or_pattern_details: { type: 'string' },
    pitfalls: { type: 'array', items: { type: 'string' } },
    citations: { type: 'array', items: { type: 'string' } },
  },
  required: ['summary', 'findings', 'api_or_pattern_details', 'pitfalls', 'citations'],
}

const LANES = [
  {
    key: 'rcsb-api',
    web: true,
    brief: 'Research the REAL RCSB PDB public APIs (use WebSearch/WebFetch on search.rcsb.org and data.rcsb.org docs). Produce implementation-ready detail: (1) the Search API — endpoint/method, query JSON shape for a simple field query, how it returns total_count (the AUTHORITATIVE count for reconciliation) and result identifiers, and pagination (request_options paginate start/rows; max page size; how to walk to completion). (2) The Data API — how to fetch a single entry record (REST endpoint for /core/entry/{id}; what a representative entry JSON looks like; the source_version / release info field). (3) Rate limits / acceptable RPS + burst and 429 behavior (for the spec upstream_limit + Governor). (4) License = CC0 (confirm) and any attribution. (5) Which identifiers PDB exposes (pdb entry id, plus cross-refs like uniprot) for the spec.identifiers + idgraph. (6) The web-UI filter semantics worth encoding first (the simplest high-value filter, e.g. by experimental method or organism) and how the Search API expresses it. Provide concrete example request/response JSON snippets so hermetic fixtures can be hand-built faithfully.',
  },
  {
    key: 'connector-seam',
    web: false,
    brief: 'Define the connector IMPLEMENTATION PATTERN against the frozen contract by reading the cited repo files. Specify: (1) how to inject an HTTP transport so Retrieve is hermetically testable (an interface like httpDoer { Do(*http.Request)(*http.Response,error) } injected at construction; production = real client, tests = fake returning recorded fixtures) — mirror how the resolver/mock injects deps. (2) Exactly how Retrieve drives the Governor (AcquireWithOutcome per upstream call; report OutcomeThrottled on 429 with Retry-After, OutcomeFailed on 5xx, OutcomeSuccess otherwise; honor on_429) and paginates to completion reconciling retrieved count vs total_count -> NewComplete only on match, else NewBestEffort(reason). (3) What Plan.Steps should carry (connector-private serialized plan). (4) RecordSet construction (SourceID, SourceVersion, per-record SourceAccession + Raw verbatim bytes, RetrievalStartCount/EndCount). (5) Normalize: decode each RawRecord.Raw with json.Number, map to NormalizedRecord (LogicalID = "pdb:"+id namespace-qualified, Fields, Units where measured, no map-order leaks) so canon.Hash is byte-stable and Verify re-derives. (6) FilterSemantics: how to build a SemanticsSpec with a STABLE content Hash over the encoded filter rules. (7) The connectors/pdb.yaml Spec contents + how the connector is constructed and registered as a resolver.Source for an end-to-end test. Give Go-shaped sketches grounded in the real types.',
  },
  {
    key: 'hermetic-testing',
    web: false,
    brief: 'Define the HERMETIC TEST + reproducibility-gate strategy for a network connector, reading the cited files (esp. mock_test.go and how the snapshot store + resolver prove byte-identity). Specify: (1) the fake HTTP transport returning RECORDED fixtures keyed by request (so Retrieve is deterministic, no network) — and how to capture/hand-build faithful fixtures from the RCSB examples. (2) The end-to-end test: construct the PDB connector with the fake transport + a resolver.Source + an in-memory snapshot store + a zero-hook governor, Resolve a query, assert Completeness=Complete with reconciled count, then Verify the manifest passes AND a second Resolve yields a byte-identical LogicalRecordHash (the roadmap gate: "PDB verifies byte-identical twice"). (3) Failure-case tests (count mismatch -> BestEffort -> reproducible:false; 429 handling; malformed upstream JSON). (4) The boundary: which validation REQUIRES the live API (BioRetrievalBench against real RCSB to prove the encoded filter semantics match the web UI) and therefore must be flagged as a network-gated FOUNDER_ACTION, NOT run in CI. Be explicit about what the hermetic suite proves vs what only a live run can.',
  },
]

phase('Research')
const research = await parallel(LANES.map((l) => () =>
  agent(
    CONTEXT + '\n\n' + (l.web ? '' : SEAM_FILES + '\n\n') + 'YOUR RESEARCH LANE: ' + l.brief + '\n\nBe concrete, implementation-ready, and cite sources (URLs for web research, file:line for code). Flag uncertainties honestly rather than guessing.',
    { label: 'research:' + l.key, phase: 'Research', schema: DESIGN_SCHEMA },
  ).then((d) => ({ lane: l.key, design: d })).catch(() => null),
))
const valid = research.filter(Boolean)
log('PDB reference research: ' + valid.length + '/' + LANES.length + ' lanes returned; synthesizing.')

phase('Synthesize')
const SYNTH_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    thesis: { type: 'string' },
    spec_yaml: { type: 'string' },
    connector_design: { type: 'string' },
    go_sketches: { type: 'string' },
    test_plan: { type: 'string' },
    fixtures_needed: { type: 'array', items: { type: 'string' } },
    network_gated_followups: { type: 'array', items: { type: 'string' } },
    open_risks: { type: 'array', items: { type: 'string' } },
  },
  required: ['thesis', 'spec_yaml', 'connector_design', 'go_sketches', 'test_plan', 'fixtures_needed', 'network_gated_followups', 'open_risks'],
}
const synthesis = await agent(
  CONTEXT + '\n\n' + SEAM_FILES + '\n\nThree research lanes were completed (RCSB API, connector seam, hermetic testing). Synthesize ONE implementation-ready design for the PDB reference connector: the connectors/pdb.yaml spec, the connector package design (types + the four methods, grounded in the REAL contract types and the REAL RCSB API), Go sketches, the hermetic test plan that proves byte-identical-twice + failure cases, the exact fixtures to hand-build, and the network-gated follow-ups (live BioRetrievalBench). Be decisive and concrete — this will be implemented as-is by the core agent.\n\nTHE RESEARCH:\n' + JSON.stringify(valid, null, 2),
  { label: 'synthesize', phase: 'Synthesize', schema: SYNTH_SCHEMA },
)
return synthesis
