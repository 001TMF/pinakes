export const meta = {
  name: 'pdb-reference-implement',
  description: 'Implement the PDB reference connector from the synthesized design (real RCSB fixtures, hermetic byte-identical-twice gate), then dual adversarial review',
  phases: [
    { title: 'Implement', detail: 'build connectors/pdb + real fixtures + tests, green under -race' },
    { title: 'Review', detail: 'determinism + correctness adversarial review' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'
const DESIGN = '/private/tmp/claude-501/-Users-tristanfarmer-Projects-operon/3f0245aa-d8a8-4130-928b-d68a3f2fd3c3/tasks/wlgo6yhfy.output'

const GROUND = [
  'You are building the PDB (RCSB) connector — the FIRST L2 reference connector for Pinakes, the pattern 9 more will copy. It must be CORRECT, hermetically testable (no network in the test run), and byte-reproducible (re-resolving yields an identical logical-record hash).',
  '',
  'THE FULL SYNTHESIZED DESIGN IS HERE — read it first and implement it faithfully:',
  '  ' + DESIGN + '  (a JSON file; the .result object has spec_yaml, connector_design, go_sketches, test_plan, fixtures_needed, open_risks — follow them).',
  '',
  'GROUND IN THE REAL FROZEN CONTRACT + RESOLVER (read, do not modify):',
  REPO + '/engine/contract/connector.go (the 4 methods), records.go (RecordSet/RawRecord/NormalizedRecords/NormalizedRecord), query.go (NormalizedQuery/Plan/PaginationPolicy/PaginateOffset), completeness.go (NewComplete PANICS on count!=authoritative; NewBestEffort needs a non-empty reason), semantics.go (SemanticsSpec), maturity.go, license.go, governor.go (Acquire/AcquireWithOutcome/ReportFunc/Outcome{Success,Throttled,Failed}).',
  REPO + '/engine/canon/canon.go (Hash/HashBytes/SerializerVersion; json.Number -> integer-vs-float; ErrNonFiniteFloat; duplicate (logical_id,source_accession) is an error; NFC + sorted keys; NO map-order leaks).',
  REPO + '/engine/resolver/resolver.go + verify.go (Resolve/Verify; serveFresh round-trips the RAW RecordSet and Verify re-runs Normalize over those exact bytes — so the hash MUST depend only on RawRecord.Raw).',
  REPO + '/engine/resolver/mock_test.go + resolver_test.go — CLONE these test harness patterns (newMemStore, testGovernor, memBackend.poison, the byte-identical-twice gate) for the end-to-end tests. The mockConnector already uses id "pdb"; the real connector integrates the same way + an injected httpDoer.',
  REPO + '/connectors/spec.go (the Spec shape + Spec.Validate the pdb.yaml must pass; ContractLicense/Posture).',
].join('\n')

const IMPL_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    files_created: { type: 'array', items: { type: 'string' } },
    fixtures_captured: { type: 'string' },
    build_vet_result: { type: 'string' },
    test_result: { type: 'string' },
    golden_hash: { type: 'string' },
    tests_implemented: { type: 'array', items: { type: 'string' } },
    deviations_from_design: { type: 'string' },
    unresolved_issues: { type: 'array', items: { type: 'string' } },
  },
  required: ['files_created', 'fixtures_captured', 'build_vet_result', 'test_result', 'golden_hash', 'tests_implemented', 'deviations_from_design', 'unresolved_issues'],
}

phase('Implement')
const impl = await agent(
  GROUND + '\n\nIMPLEMENT NOW, in the working tree at ' + REPO + ' (you are on branch feat/connector-pdb). Steps:\n' +
  '1. Add the connectors/pdb/ package: pdb.go (the httpDoer interface + Connector struct + New(spec,doer) + Plan/Retrieve/Normalize/FilterSemantics), the typed entry struct over STABLE paths, buildSearchBody (FORCE sort rcsb_id asc + results_content_type experimental), searchPage + getEntry (drive the Governor via AcquireWithOutcome; 429->OutcomeThrottled+backoff, 5xx/transport->OutcomeFailed+error, 204->zero hits, 404->skip entry), deterministicSourceVersion (PURE function of Raw bytes — max initial_release_date, order-stable), buildSemantics (Hash = canon.HashBytes over json.Marshal of an ORDERED rule slice, never a map; BenchmarkVerified=false).\n' +
  '2. Write connectors/pdb.yaml exactly per the design spec_yaml; confirm it passes connectors.Spec.Validate (write a tiny test or assert in code).\n' +
  '3. CAPTURE REAL FIXTURES via curl into connectors/pdb/testdata/: the network works — GET https://data.rcsb.org/rest/v1/core/entry/4HHB and .../1MBN for the real entry bodies; capture/derive a real Search response shape (POST https://search.rcsb.org/rcsbsearch/v2/query). Then hand-derive the variant fixtures (scrambled-slice-order, non-finite-poisoned, 404 marker, 204 marker) from the real ones. Use the REAL captured values — do not invent.\n' +
  '4. Write the full test suite (the design lists 16 tests) in connectors/pdb/: a fake httpDoer that serves testdata keyed by method+URL (and can return 204/404/429/500), unit tests (Plan forces sort; Retrieve complete/204/404-downgrade/mid-walk-mutation/429-throttle/500-fail; Normalize deterministic+UseNumber-integer+slice-order-stable+NaN-reject+dup-reject; FilterSemantics hash stable), and the END-TO-END byte-identical gate cloning resolver_test.go (Resolve via a resolver.Source over the real connector+fake doer: Complete+reproducible+snapshot-served+Verify-passes; Resolve twice -> identical LogicalRecordHash + SnapshotVersion + pinned read does not re-hit upstream; poison -> ErrCorrupt refusal; best-effort -> not reproducible). Pin the golden hash in testdata/expected_hash.txt.\n' +
  '5. Make it green: export PATH="$PATH:/opt/homebrew/bin"; go build ./... ; go vet ./connectors/pdb/ ; go test ./connectors/pdb/... -race -count=1 -timeout 90s ; and go test ./engine/resolver/... -race to confirm nothing broke. Iterate until ALL green.\n' +
  '6. DO NOT touch git (no add/commit/push/checkout) — leave all changes in the working tree; the orchestrator handles the branch + PR.\n\n' +
  'Report exactly what you built, the real test output, the golden hash, any deviations, and any unresolved issue. Be honest if something is not green.',
  { label: 'implement:pdb', phase: 'Implement', schema: IMPL_SCHEMA },
)
log('PDB implement: build=' + (impl ? impl.build_vet_result : 'NULL') + ' | tests=' + (impl ? impl.test_result : 'NULL'))

phase('Review')
const REVIEW_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    pass: { type: 'boolean' },
    findings: { type: 'array', items: { type: 'object', additionalProperties: false, properties: {
      title: { type: 'string' }, severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low'] },
      file: { type: 'string' }, line: { type: 'string' }, detail: { type: 'string' }, suggested_fix: { type: 'string' },
    }, required: ['title', 'severity', 'file', 'line', 'detail', 'suggested_fix'] } },
    assessment: { type: 'string' },
  },
  required: ['pass', 'findings', 'assessment'],
}
const LENSES = [
  { key: 'determinism', brief: 'DETERMINISM/REPRODUCIBILITY. Verify the logical-record hash depends ONLY on the verbatim /core/entry RawRecord.Raw bytes: the Search response (query_id, score, ordering) must NEVER leak into Fields or the hash; Plan must force sort rcsb_id asc; deterministicSourceVersion must be a PURE order-stable function of Raw (no time, no map iteration); every slice in Fields must be sorted by a Raw-derived key (not source order); Normalize must use json.Number so integers do not become floats; the byte-identical-twice end-to-end test must ACTUALLY prove re-resolution + pinned-read give the same hash and Verify passes. Try to find any nondeterminism leak.' },
  { key: 'correctness', brief: 'CORRECTNESS/CONTRACT-FIT. Verify: NewComplete is only ever called when fetched==authoritative (never panics; the 404/mid-walk paths downgrade to NewBestEffort with a non-empty reason); the Governor is driven via AcquireWithOutcome with correct Outcome per status (429 Throttled, 5xx/transport Failed, 204/200 Success) and 429 never yields Complete on its own; pdb.yaml passes Spec.Validate (https endpoints, burst>=rps, valid on_429, sha256, CC0->HostServe materializable); fixtures carry REAL RCSB values (not invented); the test suite covers the design 16 cases; go build/vet/test -race are genuinely green; and the open-risk gaps (UniProt edge deferred) are honestly handled, not silently wrong.' },
]
const reviews = await parallel(LENSES.map((l) => () =>
  agent(
    GROUND + '\n\nThe PDB connector was just implemented in ' + REPO + '/connectors/pdb/ (+ connectors/pdb.yaml). Adversarially review it. YOUR LENS: ' + l.brief + '\n\nRead the actual files + run go test if useful. Report real, code-grounded findings (file:line); set pass=false if any real defect. Empty findings if clean.',
    { label: 'review:' + l.key, phase: 'Review', schema: REVIEW_SCHEMA, agentType: 'Explore' },
  ).then((v) => ({ lens: l.key, verdict: v })).catch(() => ({ lens: l.key, verdict: null })),
))

const findings = reviews.filter((r) => r.verdict).flatMap((r) => (r.verdict.findings || []).map((f) => ({ lens: r.lens, ...f })))
log('PDB review: ' + findings.length + ' finding(s) across ' + reviews.filter((r) => r.verdict).length + ' lenses.')
return { impl, reviews: reviews.map((r) => ({ lens: r.lens, pass: r.verdict && r.verdict.pass, assessment: r.verdict && r.verdict.assessment })), findings }
