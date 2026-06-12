export const meta = {
  name: 'idl-contract-design-panel',
  description: 'Design the frozen IDL: the single source-of-truth from which the CLI, MCP, and REST surfaces are generated with a parity conformance test — 3 independent designs, judged and synthesized',
  phases: [
    { title: 'Design', detail: '3 independent IDL designs' },
    { title: 'Synthesize', detail: 'one implementation-ready IDL design' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const BRIEF = [
  'Design package idl (engine/../idl) for Pinakes — the FROZEN single source-of-truth interface-definition language from which all THREE surfaces are generated: CLI flags, MCP tool JSON Schemas, and the OpenAPI 3.1 / REST /v1 handlers — with a HARD PARITY conformance test in CI (PRD section 9.1). REST is the substrate; CLI and MCP are thin clients over the same engine. The IDL is built ON TOP of the already-frozen engine/contract types and drives the already-built engine/resolver. Do NOT redesign the engine; design the IDL + how the surfaces generate from it + the parity test + the wiring seam.',
  '',
  'THE VERB SET (from mcp/doc.go): catalog, search, get, resolve, estimate, export, jobs, verify. Each maps to engine calls (search/get/resolve -> resolver.Resolve over a NormalizedQuery; verify -> resolver.Verify; estimate -> connector Plan dry-run; catalog -> connector/source metadata + per-source JSON Schema from SemanticsSpec.Fields; export -> output formatting; jobs -> async job status).',
  '',
  'READ THESE FIRST (ground every decision in the ACTUAL committed code + docs, cite file:line):',
  REPO + '/idl/doc.go, ' + REPO + '/cli/doc.go, ' + REPO + '/mcp/doc.go, ' + REPO + '/api/doc.go — the intended shape of the IDL + the 3 surfaces (all currently placeholders).',
  REPO + '/engine/contract/query.go — NormalizedQuery + Filter + Plan (the request the surfaces parse down to).',
  REPO + '/engine/contract/manifest.go, completeness.go, servedfrom.go, records.go, semantics.go, maturity.go, license.go — the result/manifest/catalog types the surfaces render.',
  REPO + '/engine/resolver/resolver.go + verify.go — Resolve(ctx,q)->(records,manifest,err) and Verify(ctx,m)->err and the resolver.Source registry (the wiring seam the surfaces invoke).',
  REPO + '/CONTRACTS.md (freeze policy + how the IDL relates to engine/contract) and ' + REPO + '/Operon_PRD.md section 9 (surfaces/IDL/verbs/errors) and ' + REPO + '/BUILD_ROADMAP.md (Stage 2 = Surfaces).',
  '',
  'RESOLVE, with rationale + Go sketches:',
  '1. IDL REPRESENTATION: how the verb set + per-verb request/response shapes are declared ONCE in Go as the source of truth (a typed spec structure? annotated request/response structs + a verb registry?), such that all three generators and the parity test consume the same declaration. Map each verb to its engine entry point and to a NormalizedQuery / Manifest / catalog payload.',
  '2. GENERATION to 3 surfaces: how CLI flags (per verb), MCP tool JSON Schemas (typed tools an agent calls), and the OpenAPI 3.1 spec + REST /v1 handlers are each derived from the single IDL declaration. Code-gen step vs reflection-at-runtime — pick and justify (determinism, testability, no drift).',
  '3. PARITY CONFORMANCE TEST: the CI test that PROVES the three surfaces expose the identical verb/parameter/type set (no surface drifts). What it asserts and how it is total.',
  '4. WIRING SEAM: how a surface obtains a populated *resolver.Resolver — the registry construction (sourceID -> resolver.Source built from connector Spec + plugin), dependency injection, and how a surface handler turns a parsed request into resolver.Resolve/Verify and renders the result + manifest. This is the seam where the SURFACES track meets the CONNECTORS track; define it so both can build against it independently.',
  '5. ERRORS + LOCAL VALIDATION: the typed error model (e.g. BAD_ENUM, INCOMPLETE, NOT_REPRODUCIBLE) surfaced uniformly across CLI/MCP/REST, and local query validation from the per-source JSON Schema (SemanticsSpec.Fields) before a call (PRD section 9.3).',
  '6. AGENT ERGONOMICS (MCP is the north-star surface): self-describing tool schemas, estimate/verify as first-class, honest completeness/served-from/reproducible in every response.',
  '7. TEST STRATEGY: parity test; a per-surface generation test; an end-to-end test (a surface request -> resolver over a MockConnector -> manifest -> verify) proving the surface is a faithful thin client. The surfaces must be testable WITHOUT real connectors (against the MockConnector), so the SURFACES track is independent of the CONNECTORS track.',
  '',
  'Be concrete and implementation-ready. The IDL is FROZEN once shipped — favor a representation that makes drift impossible and parity provable. Flag open questions and risks. Do NOT edit engine/contract or any frozen file.',
].join('\n')

const DESIGN_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    one_line_thesis: { type: 'string' },
    idl_representation: { type: 'string' },
    generation_approach: { type: 'string' },
    parity_test: { type: 'string' },
    wiring_seam: { type: 'string' },
    errors_and_validation: { type: 'string' },
    go_sketches: { type: 'string' },
    test_strategy: { type: 'string' },
    open_questions: { type: 'array', items: { type: 'string' } },
    key_risks: { type: 'array', items: { type: 'string' } },
  },
  required: ['one_line_thesis', 'idl_representation', 'generation_approach', 'parity_test', 'wiring_seam', 'errors_and_validation', 'go_sketches', 'test_strategy', 'open_questions', 'key_risks'],
}

const ANGLES = [
  { key: 'codegen-pragmatic', lean: 'Bias to the SIMPLEST representation that provably generates all three surfaces and passes parity with the least machinery. Prefer a single typed verb/param spec in Go + a small generator; avoid heavyweight frameworks. Smallest frozen surface, easiest to keep drift-free.' },
  { key: 'parity-rigorous', lean: 'Bias to making DRIFT IMPOSSIBLE and parity PROVABLE: one declarative spec consumed by all three generators + a total conformance test that fails if any surface exposes a different verb/param/type. Obsess over the single-source-of-truth guarantee and CI enforcement.' },
  { key: 'agent-ergonomics', lean: 'Bias to the MCP/agent experience (the north star): self-describing typed tools, per-source JSON Schema validation before calls, first-class estimate/verify, honest completeness/served-from/reproducible in every response, clear typed errors. Ensure the IDL captures everything an agent needs to use Pinakes well.' },
]

phase('Design')
const designs = await parallel(ANGLES.map((a) => () =>
  agent(BRIEF + '\n\nYOUR DESIGN PRIORITY: ' + a.lean + '\n\nProduce a complete, implementation-ready IDL design. Read the cited files first; ground all types in the real frozen contract + resolver.',
    { label: 'design:' + a.key, phase: 'Design', schema: DESIGN_SCHEMA, agentType: 'Explore' })
    .then((d) => ({ angle: a.key, design: d })).catch(() => null)
))
const valid = designs.filter(Boolean)
log('IDL design panel: ' + valid.length + '/3 designs produced; synthesizing.')

phase('Synthesize')
const SYNTH_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    scores: { type: 'array', items: { type: 'object', additionalProperties: false, properties: { angle: { type: 'string' }, parity_guarantee: { type: 'number' }, simplicity: { type: 'number' }, contract_fit: { type: 'number' }, agent_ergonomics: { type: 'number' }, note: { type: 'string' } }, required: ['angle', 'parity_guarantee', 'simplicity', 'contract_fit', 'agent_ergonomics', 'note'] } },
    winner: { type: 'string' },
    synthesized_design: {
      type: 'object', additionalProperties: false,
      properties: {
        thesis: { type: 'string' },
        decisions: { type: 'string' },
        go_signatures: { type: 'string' },
        generation_and_parity: { type: 'string' },
        wiring_seam: { type: 'string' },
        build_order: { type: 'string' },
        test_plan: { type: 'string' },
        deferred: { type: 'array', items: { type: 'string' } },
        risks_to_watch: { type: 'array', items: { type: 'string' } },
      },
      required: ['thesis', 'decisions', 'go_signatures', 'generation_and_parity', 'wiring_seam', 'build_order', 'test_plan', 'deferred', 'risks_to_watch'],
    },
  },
  required: ['scores', 'winner', 'synthesized_design'],
}
const synthesis = await agent(
  BRIEF + '\n\n' + valid.length + ' independent IDL designs were produced. Score each on parity_guarantee, simplicity, contract_fit, agent_ergonomics (0-10), pick a winner, and SYNTHESIZE one implementation-ready design — winner as base, grafting the best of the rest. Resolve every decision concretely, ESPECIALLY the single-source-of-truth representation, the generation+parity mechanism, and the wiring seam (so the surfaces and connectors tracks can build in parallel). Be decisive: this will be implemented as-is.\n\nTHE DESIGNS:\n' + JSON.stringify(valid, null, 2),
  { label: 'synthesize', phase: 'Synthesize', schema: SYNTH_SCHEMA, agentType: 'Explore' }
)
return synthesis
