export const meta = {
  name: 'resolver-fix-verify',
  description: 'Confirm the two adversarial-review fixes to engine/resolver are correct, complete, and regression-free',
  phases: [
    { title: 'Confirm', detail: 'independently verify each fix + a fresh sweep' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const COMMON = [
  'engine/resolver is the Pinakes reproducibility KEYSTONE (pure orchestration over frozen layers). Two adversarial-review findings were just fixed. Independently verify the fix is CORRECT, COMPLETE (no remaining bypass), and REGRESSION-FREE (does not falsely reject legitimate results). Ground every claim in the actual committed code with file:line.',
  '',
  'Read the implementation:',
  REPO + '/engine/resolver/resolver.go, verify.go, errors.go, recordset.go, doc.go',
  REPO + '/engine/resolver/resolver_test.go, verify_test.go, mock_test.go',
  'Frozen contract to respect: ' + REPO + '/engine/contract/{license,manifest,completeness,servedfrom,maturity,records,query,semantics}.go, ' + REPO + '/engine/canon/canon.go, ' + REPO + '/engine/snapshot/{store,backend}.go, ' + REPO + '/engine/idgraph/idgraph.go',
].join('\n')

const VERDICT_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    fix_correct: { type: 'boolean' },
    fix_complete: { type: 'boolean' },
    regression_free: { type: 'boolean' },
    remaining_issues: {
      type: 'array',
      items: {
        type: 'object', additionalProperties: false,
        properties: {
          title: { type: 'string' },
          severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low'] },
          file: { type: 'string' },
          line: { type: 'string' },
          detail: { type: 'string' },
          suggested_fix: { type: 'string' },
        },
        required: ['title', 'severity', 'file', 'line', 'detail', 'suggested_fix'],
      },
    },
    assessment: { type: 'string' },
  },
  required: ['fix_correct', 'fix_complete', 'regression_free', 'remaining_issues', 'assessment'],
}

const CHECKS = [
  {
    key: 'materialize-gate',
    brief: 'FIX 1 — the materialization license gate. resolver.go now gates `capable` on materializable(src.License) = (l.Redistribute && l.Snapshot && l.Posture == contract.HostServe). Verify this is correct and complete: (a) does it correctly EXCLUDE IndexProxy, CopyleftIsolated, and GatedPassThrough from being snapshotted-and-served? (b) does it still ALLOW a legitimate HostServe+redistribute+snapshot L2/L3 source to materialize (no false rejection)? (c) is requiring all three of Redistribute, Snapshot, and Posture==HostServe correct, or does it wrongly exclude a case the contract permits (e.g. is there a contract-sanctioned path where a reproducible snapshot SHOULD be allowed but is now blocked)? (d) any OTHER license/posture/maturity bypass still letting non-redistributable data be materialized? Cross-check License/LicensePosture semantics in contract/license.go exactly.',
  },
  {
    key: 'provenance-drift',
    brief: 'FIX 2 — the Verify provenance comparison. verify.go now, after re-running Normalize and stampGraph, compares nr.Provenance.IdentifierGraphVersion to m.Provenance.IdentifierGraphVersion and returns ErrProvenanceDrift on mismatch. Verify this closes the tamper gap WITHOUT false rejection: (a) does it catch a manifest tampered to drop/alter the graph version while Query.AsOfSnapshot stays true? (b) does a legitimately-produced manifest (as-of and non-as-of) still PASS? (c) is IdentifierGraphVersion the ONLY provenance field that can drift, or can Provenance.Transforms (or any other re-derived-but-unhashed manifest field) be tampered without detection — i.e. is the fix complete or just plugging one hole? (d) interaction with refusal rule 12 (graph-exists): is the ORDER right, and can the two checks contradict?',
  },
  {
    key: 'fresh-sweep',
    brief: 'FRESH SWEEP of the just-edited surface. Re-read resolver.go and verify.go end-to-end as if for the first time. Did the two edits introduce ANY new bug (a broken predicate, a wrong error, a determinism leak, a swallowed error, a panic)? Are there manifest fields that Verify still does NOT re-derive-and-compare that an attacker could tamper while keeping the logical hash valid (the hash only covers per-record fields — every OTHER manifest field is a potential tamper vector unless an explicit Verify rule guards it)? Enumerate any unguarded manifest field and whether it matters.',
  },
]

phase('Confirm')
const results = await parallel(CHECKS.map((c) => () =>
  agent(
    COMMON + '\n\nYOUR TASK: ' + c.brief + '\n\nBe rigorous and skeptical. Set fix_correct/fix_complete/regression_free honestly; list any remaining_issues with file:line (empty array if none). Do not invent issues; report only code-grounded ones.',
    { label: 'confirm:' + c.key, phase: 'Confirm', schema: VERDICT_SCHEMA, agentType: 'Explore' },
  ).then((v) => ({ check: c.key, verdict: v })).catch(() => ({ check: c.key, verdict: null })),
))

const valid = results.filter((r) => r.verdict)
const issues = valid.flatMap((r) => (r.verdict.remaining_issues || []).map((i) => ({ check: r.check, ...i })))
log('fix re-verification: ' + valid.length + '/' + CHECKS.length + ' checks returned; ' + issues.length + ' remaining issue(s) flagged.')

return {
  summary: valid.map((r) => ({ check: r.check, correct: r.verdict.fix_correct, complete: r.verdict.fix_complete, regression_free: r.verdict.regression_free, assessment: r.verdict.assessment })),
  remaining_issues: issues,
}
