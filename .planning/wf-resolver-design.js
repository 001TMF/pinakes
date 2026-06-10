export const meta = {
  name: 'resolver-design-panel',
  description: 'Design panel for engine/resolver + verify(): 3 independent designs of the reproducibility keystone, judged and synthesized',
  phases: [
    { title: 'Design', detail: '3 independent resolver designs' },
    { title: 'Synthesize', detail: 'judge + merge into one implementation-ready design' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const BRIEF = [
  'Design the resolver package (engine/resolver) + verify() for Pinakes — the KEYSTONE that ties the engine into its reproducibility guarantee (PRD 6.1/6.2/6.3/8.2). It is pure ORCHESTRATION composing already-built, already-frozen, already-tested pieces. Do NOT redesign those pieces; design how the resolver drives them.',
  '',
  'READ THESE FIRST (ground every decision in the ACTUAL committed code):',
  REPO + '/engine/contract/connector.go — the FROZEN Connector interface: Plan, Retrieve(Plan, Governor), Normalize(RecordSet), FilterSemantics.',
  REPO + '/engine/contract/manifest.go — Manifest (all fields), SerializerCodec, DefaultSerializerCodec, and Manifest.SetReproducible (the SOLE authority for the reproducible flag).',
  REPO + '/engine/contract/completeness.go — Completeness; NewComplete PANICS if count != authoritative; NewBestEffort; NewPartial; IsComplete; Reconciled. Complete-or-fail lives here.',
  REPO + '/engine/contract/servedfrom.go — ServedFrom; NewSnapshot/Cache/Live; DeterminismClaimable true ONLY for a pinned snapshot.',
  REPO + '/engine/contract/records.go, query.go, maturity.go, semantics.go — RecordSet, RawRecord, NormalizedRecords, NormalizedQuery, MaturityLevel.DeterminismClaimable, SemanticsSpec.Hash.',
  REPO + '/engine/canon/canon.go — Marshal(NormalizedRecords), Hash(NormalizedRecords), HashBytes(bytes), SerializerVersion. THE logical-record hash.',
  REPO + '/engine/snapshot/ — content-addressed snapshot store + Backend seam (Put/Get/Has/List/Delete, SHA-256 keys) + chunking. Where pinned snapshots live.',
  REPO + '/engine/idgraph/idgraph.go — Build, Graph.Resolve(fromID,fromNS,toNS,asOf), Version; emits contract.Ambiguity.',
  REPO + '/CONTRACTS.md and ' + REPO + '/Operon_PRD.md sections 6 and 8.2.',
  '',
  'TWO entry points:',
  '1. Resolve(query): plan -> retrieve through the Governor (complete-or-fail count reconciliation) -> normalize -> resolve cross-source identifiers (idgraph) -> compute the canonical logical-record hash (canon) -> assemble the Manifest (pin SnapshotVersion, SerializerCodec, FilterLogicHash, per-source provenance, Completeness, ServedFrom, IdentifierGraphVersion) -> SetReproducible -> return (NormalizedRecords, Manifest). For a reproducible snapshot result the retrieved RecordSet is materialized into the content-addressed snapshot store; SnapshotVersion is its content hash.',
  '2. Verify(manifest): prove the manifest reproduces. KEY TENSION: verify must RE-DERIVE the logical-record hash, not reload-and-rehash stored NDJSON (circular, proves nothing). It must reload the PINNED source-native data from the snapshot store by SnapshotVersion, RE-RUN the pinned connector Normalize (+ filter semantics), RE-HASH via canon, compare to manifest.LogicalRecordHash. Refusal rules: refuse if the manifest is not Reproducible (latest/L1/cache/best-effort); refuse on FilterLogicHash drift; refuse on SerializerCodec drift; refuse on engine/connector-spec mismatch.',
  '',
  'RESOLVE, with rationale + Go sketches:',
  '1. Resolver API + dependency injection: exact Resolve and Verify signatures; connector registry sourceID->Connector; how the snapshot Backend, Governor, idgraph Graph, engine version and serializer version are injected.',
  '2. What is snapshotted + its canonical serialization: the RAW source-native RecordSet (so Verify can re-run Normalize) vs normalized records; define a deterministic RecordSet serialization for content-addressing (same RecordSet -> same SnapshotVersion); resolve the circularity explicitly.',
  '3. Verify re-derivation path: precisely what Verify reloads vs recomputes; the exact comparison; every refusal rule and the error returned; how Verify obtains the pinned connector.',
  '4. Complete-or-fail aggregation, single AND multi-source: fail-closed join (one upstream fails -> Partial + per-source breakdown + resume cursor; no authoritative total -> BestEffort + reason; all reconcile -> Complete). NEVER call NewComplete unless reconciled (it panics).',
  '5. Manifest assembly: where every field comes from; how ServedFrom (snapshot/live/cache) is decided and gates SetReproducible; the non-reproducible paths (latest, L1, live, cache).',
  '6. Determinism + verifiability: same query + same snapshot + same connector -> byte-identical hash and a passing Verify; latest/L1/cache correctly stamped reproducible:false; canonical ordering; no map-iteration leaks.',
  '7. Test strategy: a MOCK connector to prove END-TO-END query->complete->manifest->verify byte-identical, PLUS failure cases (count mismatch fails/downgrades; latest -> reproducible:false; an L1 source never reproducible; a multi-source partial; FilterLogicHash drift refused; a tampered snapshot fails Verify).',
  '',
  'Be concrete and implementation-ready. Flag open questions and key risks. This is the determinism keystone — favor correctness, loud failure, verifiability. Do NOT edit any frozen contract files.',
].join('\n')

const DESIGN_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    one_line_thesis: { type: 'string' },
    api_and_injection: { type: 'string' },
    what_is_snapshotted: { type: 'string' },
    verify_path: { type: 'string' },
    completeness_aggregation: { type: 'string' },
    manifest_assembly: { type: 'string' },
    determinism_notes: { type: 'string' },
    test_strategy: { type: 'string' },
    go_signatures: { type: 'string' },
    open_questions: { type: 'array', items: { type: 'string' } },
    key_risks: { type: 'array', items: { type: 'string' } },
  },
  required: ['one_line_thesis', 'api_and_injection', 'what_is_snapshotted', 'verify_path', 'completeness_aggregation', 'manifest_assembly', 'determinism_notes', 'test_strategy', 'go_signatures', 'open_questions', 'key_risks'],
}

const ANGLES = [
  { key: 'correctness-minimal', lean: 'Bias to the SIMPLEST provably-correct, loud-on-failure design. Smallest API; single-source path first, multi-source a clean generalization; delegate every invariant to the contract constructors (NewComplete/SetReproducible). Defer anything not needed to prove the end-to-end + failure cases.' },
  { key: 'verifiability-first', lean: 'Bias to verify() being airtight and NON-circular: obsess over what is snapshotted and re-derived so Verify proves the Normalize+hash chain, not a tautology. Canonical content-addressed RecordSet snapshot; every refusal rule explicit; a tampered snapshot or drifted filter logic is caught.' },
  { key: 'completeness-multisource', lean: 'Bias to the messy real cases: multi-source joins, fail-closed Partial with resume cursors, BestEffort when no authoritative count, per-source completeness + provenance, cache(stale) under Governor pressure. Aggregation correct; reproducible:false stamped wherever determinism is not claimable.' },
]

phase('Design')
const designs = await parallel(ANGLES.map((a) => () =>
  agent(BRIEF + '\n\nYOUR DESIGN PRIORITY: ' + a.lean + '\n\nProduce a complete, implementation-ready resolver design. Read the cited files first; ground all types in the real frozen contract.',
    { label: 'design:' + a.key, phase: 'Design', schema: DESIGN_SCHEMA, agentType: 'Explore' })
    .then((d) => ({ angle: a.key, design: d })).catch(() => null)
))
const valid = designs.filter(Boolean)
log('resolver design panel: ' + valid.length + '/3 designs produced; synthesizing.')

phase('Synthesize')
const SYNTH_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    scores: { type: 'array', items: { type: 'object', additionalProperties: false, properties: { angle: { type: 'string' }, correctness: { type: 'number' }, verifiability: { type: 'number' }, contract_fit: { type: 'number' }, simplicity: { type: 'number' }, completeness: { type: 'number' }, note: { type: 'string' } }, required: ['angle', 'correctness', 'verifiability', 'contract_fit', 'simplicity', 'completeness', 'note'] } },
    winner: { type: 'string' },
    synthesized_design: {
      type: 'object', additionalProperties: false,
      properties: {
        thesis: { type: 'string' },
        decisions: { type: 'string' },
        go_signatures: { type: 'string' },
        verify_contract: { type: 'string' },
        test_plan: { type: 'string' },
        deferred: { type: 'array', items: { type: 'string' } },
        risks_to_watch: { type: 'array', items: { type: 'string' } },
      },
      required: ['thesis', 'decisions', 'go_signatures', 'verify_contract', 'test_plan', 'deferred', 'risks_to_watch'],
    },
  },
  required: ['scores', 'winner', 'synthesized_design'],
}
const synthesis = await agent(
  BRIEF + '\n\n' + valid.length + ' independent designs were produced for engine/resolver. Score each on correctness, verifiability, contract_fit, simplicity, completeness (0-10), pick a winner, and SYNTHESIZE one implementation-ready design — winner as base, grafting the best from the rest. Resolve every brief decision concretely, ESPECIALLY the snapshot/verify non-circularity. Be decisive: this will be implemented as-is.\n\nTHE DESIGNS:\n' + JSON.stringify(valid, null, 2),
  { label: 'synthesize', phase: 'Synthesize', schema: SYNTH_SCHEMA, agentType: 'Explore' }
)
return synthesis
