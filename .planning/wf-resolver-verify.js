export const meta = {
  name: 'resolver-adversarial-verify',
  description: 'Adversarial review of engine/resolver (the reproducibility keystone): N diverse lenses find bugs, each finding independently confirmed before it surfaces',
  phases: [
    { title: 'Review', detail: 'diverse-lens adversarial review of engine/resolver' },
    { title: 'Confirm', detail: 'independently confirm or refute each finding' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const GROUND = [
  'You are adversarially reviewing engine/resolver — the REPRODUCIBILITY KEYSTONE of Pinakes (a deterministic data layer for AI agents). It is PURE ORCHESTRATION composing already-frozen, already-tested engine layers. Your job is to BREAK it: find any way it can (a) claim a result reproduces when it does not, (b) refuse a result that genuinely reproduces, (c) leak nondeterminism, (d) violate a frozen contract invariant, or (e) mishandle an adversarial/degenerate input.',
  '',
  'READ THE IMPLEMENTATION (ground every claim in the actual committed code, with file:line):',
  REPO + '/engine/resolver/doc.go — design intent + the non-circularity discipline.',
  REPO + '/engine/resolver/resolver.go — NewResolver, Resolve, serveFresh (materialize gate), servePinned, assembleManifest, stampGraph, writeSnapshot, loadSnapshot.',
  REPO + '/engine/resolver/verify.go — Verify and its ORDERED refusal rules + the re-derivation.',
  REPO + '/engine/resolver/recordset.go — recordSetToJSON / jsonToRecordSet (the snapshot serialization).',
  REPO + '/engine/resolver/errors.go — the sentinel refusals.',
  REPO + '/engine/resolver/mock_test.go, resolver_test.go, verify_test.go — the EXISTING tests. Find what they MISS, and any test that asserts the wrong thing.',
  '',
  'THE FROZEN CONTRACT THE RESOLVER MUST RESPECT (do NOT propose changing these — they are frozen; find where the resolver MISUSES them):',
  REPO + '/engine/contract/manifest.go — Manifest, SetReproducible (the SOLE authority for the reproducible flag; read its exact gate), DefaultSerializerCodec.',
  REPO + '/engine/contract/completeness.go — NewComplete PANICS if count != authoritative; NewBestEffort/NewPartial require a reason; IsComplete.',
  REPO + '/engine/contract/servedfrom.go — DeterminismClaimable true ONLY for a pinned snapshot.',
  REPO + '/engine/contract/maturity.go — DeterminismClaimable true only L2+. license.go — Posture, Snapshot, Cacheable, GatedPassThrough.',
  REPO + '/engine/contract/connector.go, records.go, query.go, semantics.go — the Connector seam and record/query shapes.',
  REPO + '/engine/canon/canon.go — Marshal/Hash/HashBytes/SerializerVersion; the canonical-serialization rules (NFC, sorted keys, float policy, duplicate detection).',
  REPO + '/engine/snapshot/store.go + backend.go — WriteSnapshot (rejects "latest" and ErrVersionExists), ReadSnapshot (self-verifying Get -> ErrCorrupt/ErrNotFound), the Backend seam.',
  REPO + '/engine/idgraph/idgraph.go — Graph.Resolve / Version.',
  REPO + '/CONTRACTS.md — the canonical-serialization + freeze policy.',
  '',
  'HARD INVARIANTS (a violation of any is at least a HIGH finding):',
  '1. verify() must be NON-CIRCULAR: it must RE-DERIVE the logical hash by re-running Connector.Normalize over the pinned RAW RecordSet, never by reloading-and-rehashing stored output. A tautology is a critical bug.',
  '2. A reproducible:true manifest must NEVER be emittable for: a "latest"/empty pin, an L0/L1 source, a best-effort/partial result, a cache/live serve, or a snapshot-forbidden/gated source.',
  '3. Determinism: identical (query, snapshot, connector code) MUST give a byte-identical logical hash and a passing Verify; ANY difference in the logical records MUST change the hash. Hunt for map-iteration leaks, json.Marshal nondeterminism, RecordSet round-trip infidelity (nil vs empty []byte; field loss), float/int collisions, NFC gaps.',
  '4. complete-or-fail: the resolver must never construct a false Complete (NewComplete panics on mismatch — is there a path that panics in production instead of failing gracefully? is there a path that fabricates a Complete on the pinned-read path that is actually wrong?).',
  '5. Loud failure: no error is swallowed; every refusal is a typed sentinel; ErrVersionExists-as-success is only safe because the version IS the content hash — verify that reasoning holds and there is no collision/overwrite hazard.',
  '',
  'Also scrutinize: the materialize gate (serveFresh: is the capability predicate exactly right? off-by-one in maturity/license/posture?), the manifest field sourcing (assembleManifest: is every field correct? is Query.SnapshotVersion rewrite honest and safe?), the Verify refusal ORDER (can a cheaper check be bypassed? can a check use attacker-controlled manifest data to skip a real check?), context handling, concurrency (Resolver is documented concurrent-safe — is it?), and the pinned-read Completeness fabrication (NewComplete(n,n) — is that ever a lie?).',
  '',
  'Report ONLY real, specific, code-grounded defects with file:line. No style nits, no speculative "could add a test" unless it hides a real correctness gap. For each: a concrete trigger/repro and the precise consequence.',
].join('\n')

const FINDINGS_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    findings: {
      type: 'array',
      items: {
        type: 'object', additionalProperties: false,
        properties: {
          title: { type: 'string' },
          severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low'] },
          category: { type: 'string', enum: ['circularity', 'determinism', 'contract-invariant', 'security-adversarial', 'completeness', 'correctness', 'other'] },
          file: { type: 'string' },
          line: { type: 'string' },
          explanation: { type: 'string' },
          repro: { type: 'string' },
          consequence: { type: 'string' },
          suggested_fix: { type: 'string' },
        },
        required: ['title', 'severity', 'category', 'file', 'line', 'explanation', 'repro', 'consequence', 'suggested_fix'],
      },
    },
  },
  required: ['findings'],
}

const VERDICT_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    is_real: { type: 'boolean' },
    confirmed_severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low', 'not-a-bug'] },
    confidence: { type: 'string', enum: ['high', 'medium', 'low'] },
    reasoning: { type: 'string' },
  },
  required: ['is_real', 'confirmed_severity', 'confidence', 'reasoning'],
}

const LENSES = [
  { key: 'circularity-verify', lean: 'VERIFY SOUNDNESS & NON-CIRCULARITY. Prove or disprove that Verify re-derives rather than re-reads. Try to construct a wrong manifest that passes Verify, and a correct manifest that fails. Scrutinize the refusal-rule order and whether any rule can be skipped using attacker-controlled manifest fields. Check the round-trip-normalize-from-store reasoning in both Resolve and Verify.' },
  { key: 'determinism-canon', lean: 'DETERMINISM & CONTENT-ADDRESSING. Hunt nondeterminism: json.Marshal of RecordSet (any map? any unstable ordering? base64 nil-vs-empty []byte?), RecordSet round-trip fidelity, the snapshot version = HashBytes(payload) reasoning, float/int via json.Number into canon, NFC, and whether two different logical record sets could ever collide to the same hash or the same snapshot version.' },
  { key: 'contract-fit-completeness', lean: 'FROZEN-CONTRACT FIT & COMPLETE-OR-FAIL. Does the resolver ever (a) emit reproducible:true when it must not, (b) construct a false/lying Completeness (esp. the pinned-read NewComplete(n,n) fabrication), (c) panic in production via NewComplete/NewBestEffort/NewPartial, (d) mis-source a manifest field, (e) mis-gate materialization (maturity/license/posture/snapshot flag off-by-one)? Read SetReproducible exactly and compare to the resolver gate.' },
  { key: 'adversarial-edge', lean: 'ADVERSARIAL / EDGE / CONCURRENCY. Degenerate inputs (empty record set, empty RawRecord.Raw, nil fields, unicode, duplicate accessions), ErrVersionExists/collision/overwrite hazards, context cancellation gaps, concurrent Resolve/Verify safety vs the documented claim, error-swallowing, and any panic reachable from connector-returned or store-returned data.' },
]

phase('Review')
const reviewed = await pipeline(
  LENSES,
  (lens) => agent(
    GROUND + '\n\nYOUR ATTACK LENS: ' + lens.lean + '\n\nReturn every real defect you can substantiate, grounded in file:line. If after a genuine effort you find none in your lens, return an empty findings array — do not invent.',
    { label: 'review:' + lens.key, phase: 'Review', schema: FINDINGS_SCHEMA, agentType: 'Explore' },
  ).then((r) => ({ lens: lens.key, findings: (r && r.findings) || [] })).catch(() => ({ lens: lens.key, findings: [] })),
  (r) => parallel(((r && r.findings) || []).map((f) => () =>
    agent(
      'You are an INDEPENDENT skeptic confirming or REFUTING a claimed defect in engine/resolver (the Pinakes reproducibility keystone). Read the cited code at ' + REPO + '/engine/resolver/ and the frozen contract under ' + REPO + '/engine/contract, canon, snapshot, idgraph. Default to is_real=false and confirmed_severity="not-a-bug" if you cannot independently reproduce the defect from the actual code. Be precise about whether the trigger is reachable and what the real consequence is.\n\nCLAIMED DEFECT (lens ' + r.lens + '):\n' + JSON.stringify(f, null, 2),
      { label: 'confirm:' + (f.file || '').split('/').pop() + ':' + (f.line || '?'), phase: 'Confirm', schema: VERDICT_SCHEMA, agentType: 'Explore' },
    ).then((v) => ({ finding: f, lens: r.lens, verdict: v })).catch(() => null),
  )),
)

const confirmed = reviewed.flat().filter(Boolean).filter((x) => x.verdict && x.verdict.is_real && x.verdict.confirmed_severity !== 'not-a-bug')
const refuted = reviewed.flat().filter(Boolean).filter((x) => !(x.verdict && x.verdict.is_real && x.verdict.confirmed_severity !== 'not-a-bug'))
log('resolver adversarial review: ' + confirmed.length + ' confirmed defect(s), ' + refuted.length + ' refuted/not-a-bug.')

return {
  confirmed: confirmed.map((x) => ({ severity: x.verdict.confirmed_severity, confidence: x.verdict.confidence, lens: x.lens, finding: x.finding, verdict_reasoning: x.verdict.reasoning })),
  refuted_count: refuted.length,
  refuted_titles: refuted.map((x) => x.finding && x.finding.title).filter(Boolean),
}
