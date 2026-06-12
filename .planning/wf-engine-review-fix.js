export const meta = {
  name: 'engine-review-and-fix',
  description: 'Comprehensive multi-dimension review of the engine spine + adversarial confirmation of each finding, producing a confirmed, fix-ready findings set (cross-cutting/integration focus)',
  phases: [
    { title: 'Review', detail: 'parallel multi-dimension review of engine/*' },
    { title: 'Confirm', detail: 'adversarially confirm or refute each finding' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const GROUND = [
  'You are reviewing the Pinakes ENGINE SPINE — the foundation the whole product builds on. It is a deterministic data layer: same query + pinned snapshot -> byte-identical records, complete-or-fail-loudly, re-runnable provenance manifest + verify(). The packages:',
  '  ' + REPO + '/engine/contract (FROZEN types: Connector, NormalizedQuery/Plan, RecordSet/NormalizedRecords, Manifest, Completeness [NewComplete PANICS on count!=authoritative], ServedFrom, Maturity, License, SemanticsSpec, Governor)',
  '  ' + REPO + '/engine/canon (canonical NDJSON serializer + logical-record hash — NFC, sorted keys, float policy, json.Number int-vs-float, duplicate detection, ErrNonFiniteFloat)',
  '  ' + REPO + '/engine/snapshot (content-addressed store + Backend seam + chunker + version index + GC; self-verifying Get -> ErrCorrupt/ErrNotFound)',
  '  ' + REPO + '/engine/governor (per-source token-bucket budgets + adaptive 429/Retry-After + per-tenant weighted-fair-queuing + work-conserving free-class reserve + circuit breaker; single dispatcher per source)',
  '  ' + REPO + '/engine/idgraph (versioned content-addressed identifier graph; direct-edge resolution; per-pair authority; conflicts -> contract.Ambiguity)',
  '  ' + REPO + '/engine/resolver (the KEYSTONE: Resolve = plan->retrieve(governor)->normalize->hash->materialize; Verify re-derives the canonical manifest from the pinned raw snapshot and compares field-by-field — non-circular)',
  '',
  'NOTE: each package has ALREADY been adversarially reviewed in isolation (governor 2x, idgraph 1x, resolver 3x) and is green under -race. So do NOT re-surface already-handled patterns. Hunt the SUBTLE and the CROSS-CUTTING: bugs at the SEAMS BETWEEN components, composition/integration invariants no single-package review could see, edge cases, and anything that could break determinism, complete-or-fail, or loud-failure when the pieces run together.',
  '',
  'Build/test (the half-built idl/ on this branch may not compile, so scope to engine): export PATH="$PATH:/opt/homebrew/bin"; go test ./engine/... -race -count=1 -timeout 120s ; go vet ./engine/... . Read the real code; cite file:line. Report ONLY real, specific, code-grounded defects (no style nits, no speculation). If your dimension is clean, return an empty findings array — do not invent.',
].join('\n')

const FINDINGS_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    findings: { type: 'array', items: { type: 'object', additionalProperties: false, properties: {
      title: { type: 'string' },
      severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low'] },
      category: { type: 'string', enum: ['correctness', 'determinism', 'concurrency', 'complete-or-fail', 'composition', 'test-gap', 'security', 'other'] },
      file: { type: 'string' }, line: { type: 'string' },
      explanation: { type: 'string' }, repro: { type: 'string' }, consequence: { type: 'string' }, suggested_fix: { type: 'string' },
    }, required: ['title', 'severity', 'category', 'file', 'line', 'explanation', 'repro', 'consequence', 'suggested_fix'] } },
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
    precise_fix: { type: 'string' },
  },
  required: ['is_real', 'confirmed_severity', 'confidence', 'reasoning', 'precise_fix'],
}

const DIMENSIONS = [
  { key: 'correctness', lean: 'CORRECTNESS & EDGE CASES. Logic bugs, off-by-one, nil/empty/zero handling, integer overflow, reachable panics, mishandled error returns, boundary conditions — across all engine packages, especially where one package consumes another package\'s output.' },
  { key: 'determinism', lean: 'DETERMINISM end-to-end. Any nondeterminism that could leak into a logical-record hash or a snapshot/graph version when the WHOLE pipeline runs: map iteration order, time/clock, float formatting, NFC gaps, unstable sorts, ordering assumptions BETWEEN canon/snapshot/idgraph/resolver. Could two equal inputs ever hash differently, or two different inputs collide?' },
  { key: 'concurrency', lean: 'CONCURRENCY & RACES. The governor single-dispatcher + token buckets + breaker, the snapshot store mutex, the resolver\'s documented concurrent-safety claim. Look for data races, lost updates, deadlock/livelock, goroutine leaks, busy-spins, and unsafe sharing — beyond what -race alone catches.' },
  { key: 'complete-or-fail', lean: 'COMPLETE-OR-FAIL & LOUD FAILURE. Any path that could emit a false Complete or a reproducible:true it should not, swallow an error, present partial as whole, or fail silently. Trace the completeness + reproducible + served-from flags through retrieve->normalize->materialize->verify. Verify NewComplete/NewBestEffort/SetReproducible are never bypassed or misused.' },
  { key: 'composition', lean: 'COMPOSITION / INTEGRATION AT THE SEAMS. This is the highest-value lens: do the packages COMPOSE correctly? The governor<->connector permit/outcome seam, resolver<->snapshot store round-trip, resolver<->canon hash, resolver<->idgraph version pinning, snapshot Backend<->store invariants. Cross-component invariants, mismatched assumptions, version/format coupling, anything that works per-package but breaks when wired together (the parts no single-package review examined).' },
  { key: 'test-gaps', lean: 'TEST COVERAGE GAPS that hide real risk. Critical untested paths, weak/tautological assertions, missing failure-case or cross-component end-to-end coverage, places where a real bug could ship green. Only report gaps that correspond to a plausible real defect, not coverage for its own sake.' },
]

phase('Review')
const reviewed = await parallel(DIMENSIONS.map((d) => () =>
  agent(GROUND + '\n\nYOUR REVIEW DIMENSION: ' + d.lean, { label: 'review:' + d.key, phase: 'Review', schema: FINDINGS_SCHEMA, agentType: 'Explore' })
    .then((r) => ({ dim: d.key, findings: (r && r.findings) || [] })).catch(() => ({ dim: d.key, findings: [] }))
))
const all = reviewed.flatMap((r) => r.findings.map((f) => ({ dim: r.dim, ...f })))
log('engine review: ' + all.length + ' raw finding(s) across ' + reviewed.length + ' dimensions; confirming.')

phase('Confirm')
const verdicts = await parallel(all.map((f) => () =>
  agent(
    'You are an INDEPENDENT skeptic confirming or REFUTING a claimed defect in the Pinakes engine. Read the cited code under ' + REPO + '/engine and run go test ./engine/... if useful. Default to is_real=false / "not-a-bug" unless you can independently reproduce the defect from the ACTUAL code and show its real, reachable consequence. If real, give the precise minimal fix.\n\nCLAIMED DEFECT (dimension ' + f.dim + '):\n' + JSON.stringify(f, null, 2),
    { label: 'confirm:' + (f.file || '').split('/').pop() + ':' + (f.line || '?'), phase: 'Confirm', schema: VERDICT_SCHEMA, agentType: 'Explore' },
  ).then((v) => ({ finding: f, verdict: v })).catch(() => null)
))

const confirmed = verdicts.filter(Boolean).filter((x) => x.verdict.is_real && x.verdict.confirmed_severity !== 'not-a-bug')
const refuted = verdicts.filter(Boolean).filter((x) => !(x.verdict.is_real && x.verdict.confirmed_severity !== 'not-a-bug'))
log('engine review-and-confirm: ' + confirmed.length + ' CONFIRMED defect(s), ' + refuted.length + ' refuted/not-a-bug.')

return {
  confirmed: confirmed.map((x) => ({ severity: x.verdict.confirmed_severity, confidence: x.verdict.confidence, dim: x.finding.dim, category: x.finding.category, title: x.finding.title, file: x.finding.file, line: x.finding.line, explanation: x.finding.explanation, consequence: x.finding.consequence, precise_fix: x.verdict.precise_fix, verdict_reasoning: x.verdict.reasoning })),
  refuted_count: refuted.length,
  refuted_titles: refuted.map((x) => x.finding.title),
}
