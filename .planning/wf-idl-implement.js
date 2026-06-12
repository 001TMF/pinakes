export const meta = {
  name: 'idl-freeze-implement',
  description: 'Implement the FROZEN IDL contract (registry + request/response types + error model + seam interface + parity anchor), then dual adversarial review. Defers codegen + surfaces to the surfaces track.',
  phases: [
    { title: 'Implement', detail: 'idl/ frozen contract + tests, green under -race' },
    { title: 'Review', detail: 'contract-fit + completeness/parity adversarial review' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'
const DESIGN = '/private/tmp/claude-501/-Users-tristanfarmer-Projects-operon/3f0245aa-d8a8-4130-928b-d68a3f2fd3c3/tasks/wfrlxjw5y.output'

const GROUND = [
  'You are implementing the FROZEN IDL contract for Pinakes — the single source of truth from which the CLI, MCP, and REST surfaces will later be generated. The IDL is built ON TOP of the already-frozen engine/contract types and drives the already-built engine/resolver (Resolve/Verify). This task FREEZES THE CONTRACT ONLY — it does NOT build the code generators or the surface handlers (those are the separate Surfaces track, built later against this frozen IDL).',
  '',
  'THE FULL SYNTHESIZED IDL DESIGN IS HERE — read it first (the .result.synthesized_design object: decisions, go_signatures, wiring_seam, build_order step 1, test_plan, deferred, risks):',
  '  ' + DESIGN,
  '',
  'GROUND IN THE REAL CODE (read; do NOT modify engine/contract or any frozen file):',
  REPO + '/idl/doc.go (the intended IDL role — FROZEN, generates 3 surfaces, parity test).',
  REPO + '/engine/contract/query.go (NormalizedQuery + Filter — what search/get/resolve/estimate requests coerce to), manifest.go + records.go + completeness.go + servedfrom.go (what responses render), semantics.go (SemanticsSpec.Fields -> per-source catalog schema), maturity.go, license.go.',
  REPO + '/engine/resolver/resolver.go + verify.go + errors.go — the Resolve/Verify entry points the verbs map to, AND the full set of sentinel errors (ErrUnknownSource, ErrSnapshotNotFound, ErrNotReproducible, ErrNoSources, ErrMultiSourceUnsupported, ErrImmatureSource, ErrUnpinnedSource, ErrEngineMismatch, ErrSpecDrift, ErrFilterDrift, ErrSerializerDrift, ErrSchemaDrift, ErrGraphDrift, ErrProvenanceDrift, ErrManifestSchemaDrift, ErrQuerySnapshotMismatch, ErrCompletenessDrift, ErrServedFromDrift, ErrLicenseDrift, ErrManifestDrift, ErrHashMismatch) that the IDL error model must translate.',
  REPO + '/connectors/spec.go (Spec — the catalog source metadata) and ' + REPO + '/CONTRACTS.md (freeze policy).',
].join('\n')

const IMPL_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    files_created: { type: 'array', items: { type: 'string' } },
    verbs_implemented: { type: 'array', items: { type: 'string' } },
    error_model: { type: 'string' },
    parity_anchor: { type: 'string' },
    seam: { type: 'string' },
    build_vet_result: { type: 'string' },
    test_result: { type: 'string' },
    deferred_to_surfaces_track: { type: 'string' },
    deviations: { type: 'string' },
    unresolved_issues: { type: 'array', items: { type: 'string' } },
  },
  required: ['files_created', 'verbs_implemented', 'error_model', 'parity_anchor', 'seam', 'build_vet_result', 'test_result', 'deferred_to_surfaces_track', 'deviations', 'unresolved_issues'],
}

phase('Implement')
const impl = await agent(
  GROUND + '\n\nIMPLEMENT NOW in the working tree at ' + REPO + ' (you are on branch feat/idl-contract). SCOPE = the frozen IDL contract ONLY (design build_order step 1 + the parity anchor + the seam interface). Deliver:\n' +
  '1. idl/spec.go: Verb enum (the 8 verbs catalog/search/get/resolve/estimate/export/jobs/verify) + VerbSpec{Verb, Name, CLIName, MCPToolName, RESTMethod, RESTPath, RequestType, ResponseType, Errors []Error, Doc} + a Registry (NewRegistry/Spec(verb)/Verbs()) wiring each verb to its request/response types + applicable errors + names for each surface. idl.Version = contract.ManifestSchemaVersion.\n' +
  '2. idl/requests.go + idl/responses.go: HAND-WRITTEN typed request/response structs per verb (do NOT rely on reflection — explicit fields, per the design risk note), with JSON tags + docstrings tying each field to the contract type it maps to (NormalizedQuery fields for search/get/resolve/estimate; Manifest + records for results; SemanticsSpec.Fields + maturity/license for catalog). Keep them serializer-stable (no maps where order matters).\n' +
  '3. idl/errors.go: the IDL Error code enum + a Translate(err error) Error that maps EVERY resolver/verify sentinel error (listed above; read engine/resolver/errors.go for the complete set) to a stable IDL code, plus the local-validation codes (BAD_ENUM/UNKNOWN_FIELD/INVALID_FILTER). Unmapped/nil -> a sane default.\n' +
  '4. idl/seam.go: the ResolverProvider interface (yields a *resolver.Resolver built from connector specs + Governor + snapshot store + idgraph + engine version) + a documented SurfaceHandler contract describing the 5-step handler pattern (parse -> validate-vs-catalog -> coerce to NormalizedQuery -> Resolve/Verify -> translate error + render). INTERFACE/DOC ONLY — no concrete provider impl (that is the surfaces track).\n' +
  '5. THE PARITY ANCHOR: a deterministic CanonicalJSON() over the Registry (verbs + per-verb request/response field names + errors + surface names — a JSON-serialized SPEC STRUCTURE, NOT code text, per the design risk mitigation), a checked-in golden idl/testdata/registry.golden.json, and a test asserting Registry serializes byte-identically to the golden (drift detection from day one; regenerate deliberately with an env flag).\n' +
  '6. idl/spec_test.go (+ idl/errors_test.go): assert the Registry is COMPLETE (all 8 verbs, unique CLIName/MCPToolName/RESTPath, non-nil request+response types, every verb has a non-empty Doc and >=1 error); assert Translate covers every resolver/verify sentinel with a non-zero code; assert the golden matches.\n' +
  '7. Update idl/doc.go: this package is FROZEN; it is the registry the 3 surfaces generate from; the generators + surface handlers + the cross-surface parity test are the SURFACES TRACK (built later against this frozen IDL).\n\n' +
  'Make it green: export PATH="$PATH:/opt/homebrew/bin"; go build ./... ; go vet ./idl/... ; gofmt -l idl/ ; go test ./idl/... -race -count=1 -timeout 60s ; and go test ./... -count=1 to confirm nothing broke. Iterate until ALL green.\n' +
  'EXPLICITLY DEFER (do NOT build, but leave a clear doc/TODO note): the idl/gen codegenerators, cli/mcp/api generated code + handlers, and the cross-surface parity test — they belong to the surfaces track and depend on THIS frozen IDL.\n' +
  'DO NOT touch git (no add/commit/push/checkout) — leave changes in the working tree; the orchestrator handles the branch + PR.\n\n' +
  'Report what you built, the test output, the error model + parity anchor, what you deferred, deviations, and any unresolved issue. Be honest if anything is not green.',
  { label: 'implement:idl', phase: 'Implement', schema: IMPL_SCHEMA },
)
log('IDL implement: build=' + (impl ? impl.build_vet_result : 'NULL') + ' | tests=' + (impl ? impl.test_result : 'NULL'))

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
  { key: 'contract-fit', brief: 'CONTRACT FIT. Verify every IDL request/response field maps correctly to the REAL frozen contract types (NormalizedQuery/Filter, Manifest/SourceProvenance/Completeness/ServedFrom, SemanticsSpec.Fields, MaturityLevel, License) — no invented or mis-mapped fields; the error Translate covers EVERY resolver/verify sentinel in engine/resolver/errors.go with a stable non-zero IDL code (find any missing sentinel); idl.Version ties to contract.ManifestSchemaVersion; NO frozen-contract file was edited; the seam interface is sufficient for a surface handler to do parse->validate->coerce->Resolve/Verify->translate->render against a MockConnector-backed resolver.' },
  { key: 'completeness-parity', brief: 'COMPLETENESS + PARITY ANCHOR. Verify all 8 verbs are present and well-formed (unique names per surface, non-nil request+response types, doc + errors each); the parity anchor CanonicalJSON()+golden is DETERMINISTIC and actually drift-detecting (no maps with unstable order, no timestamps; two runs identical; a verb/field/error change flips it); the deferred items (codegenerators, surface handlers, cross-surface parity test) are HONESTLY deferred with clear notes, not silently missing or half-built; go build/vet/test -race genuinely green; and the IDL is a sound FROZEN foundation the surfaces track can build on without needing to edit it.' },
]
const reviews = await parallel(LENSES.map((l) => () =>
  agent(
    GROUND + '\n\nThe frozen IDL contract was just implemented in ' + REPO + '/idl/. Adversarially review it. YOUR LENS: ' + l.brief + '\n\nRead the actual files + run go test if useful. Report real, code-grounded findings (file:line); set pass=false if any real defect. Empty findings if clean.',
    { label: 'review:' + l.key, phase: 'Review', schema: REVIEW_SCHEMA, agentType: 'Explore' },
  ).then((v) => ({ lens: l.key, verdict: v })).catch(() => ({ lens: l.key, verdict: null })),
))
const findings = reviews.filter((r) => r.verdict).flatMap((r) => (r.verdict.findings || []).map((f) => ({ lens: r.lens, ...f })))
log('IDL review: ' + findings.length + ' finding(s).')
return { impl, reviews: reviews.map((r) => ({ lens: r.lens, pass: r.verdict && r.verdict.pass, assessment: r.verdict && r.verdict.assessment })), findings }
