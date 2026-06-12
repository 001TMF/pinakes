export const meta = {
  name: 'resolver-final-gate',
  description: 'Final adversarial gate on the rewritten engine/resolver Verify (re-derive-and-compare): soundness, false-rejection, and a fresh bug sweep',
  phases: [
    { title: 'Gate', detail: 'three independent final-gate checks' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'

const COMMON = [
  'engine/resolver is the Pinakes reproducibility KEYSTONE. Verify was just REWRITTEN to a re-derive-and-compare design: it reconstructs the canonical EXPECTED manifest from TRUSTED inputs only (the pinned raw snapshot bytes reloaded from the content-addressed store, the registered Source, and this engine) via the SAME servePinned/assembleManifest path Resolve uses, then compares the presented manifest to the expected one field-by-field (scalars directly; slice-bearing fields and a whole-manifest backstop via canonical JSON equality). Your job is a FINAL adversarial gate. Ground every claim in the actual committed code with file:line. Read:',
  REPO + '/engine/resolver/verify.go (Verify + jsonEqual), resolver.go (Resolve, serveFresh, servePinned, rederive, assembleManifest, materializable, writeSnapshot, loadSnapshot), recordset.go, errors.go, doc.go',
  REPO + '/engine/resolver/{resolver,verify,mock}_test.go',
  'Frozen contract: ' + REPO + '/engine/contract/{manifest,completeness,servedfrom,license,maturity,records,query,semantics,connector}.go ; ' + REPO + '/engine/{canon/canon.go,snapshot/store.go,snapshot/backend.go,idgraph/idgraph.go}',
].join('\n')

const SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    pass: { type: 'boolean' },
    findings: {
      type: 'array',
      items: {
        type: 'object', additionalProperties: false,
        properties: {
          title: { type: 'string' },
          severity: { type: 'string', enum: ['critical', 'high', 'medium', 'low'] },
          file: { type: 'string' },
          line: { type: 'string' },
          detail: { type: 'string' },
          repro: { type: 'string' },
          suggested_fix: { type: 'string' },
        },
        required: ['title', 'severity', 'file', 'line', 'detail', 'repro', 'suggested_fix'],
      },
    },
    assessment: { type: 'string' },
  },
  required: ['pass', 'findings', 'assessment'],
}

const CHECKS = [
  {
    key: 'soundness',
    brief: 'SOUNDNESS — can a TAMPERED manifest pass Verify? Enumerate EVERY field of contract.Manifest (and nested Sources[0], Completeness, ServedFrom, Provenance, SerializerCodec, Query) and classify each as (A) re-derived from TRUSTED inputs and compared, or (B) taken from the presented manifest and therefore NOT independently verified. For every (B) field, state whether an attacker tampering it is caught (by a comparison or by SetReproducible) or slips through, and whether that matters. Critically check: does `expected` (the re-derived manifest) ever derive from an UNTRUSTED field of the presented manifest in a way that would let `expected` shift to match a tampered value (e.g. rederive uses m.Query — can a tampered m.Query make expected match a lie)? Is the Query-pin re-pinned to the SOURCE pin (sp.SnapshotVersion) so a tampered Query.SnapshotVersion cannot redirect the load? Can SetReproducible be satisfied on a manifest whose Sources/ServedFrom/Completeness were tampered but Reproducible forced true, in a way the comparisons miss?',
  },
  {
    key: 'false-rejection',
    brief: 'FALSE REJECTION & DETERMINISM — can a LEGITIMATE manifest be wrongly refused? (a) Confirm contract.Manifest and its ENTIRE nested type graph contain NO Go maps, so json.Marshal is deterministic (if any map exists, jsonEqual is nondeterministic and Verify is flaky — report it). (b) Does the JSON round-trip path (marshal a real manifest, unmarshal, Verify) pass for all realistic field shapes — nil vs empty slices on Completeness.PerSource, Provenance.Transforms, Query.IDs/Filters? (c) Could two semantically-equal manifests ever marshal to different bytes (field omitempty asymmetry, integer formatting, string escaping)? (d) Does the precise scalar comparison of ServedFrom/License/SerializerCodec (== on structs) risk a false reject vs the JSON path? (e) Is the early-precise-check ordering vs the re-derive consistent (no path returns a different error for the same tamper depending on store state)?',
  },
  {
    key: 'fresh-sweep',
    brief: 'FRESH BUG SWEEP of the FINAL code after all edits. Re-read resolver.go, verify.go, recordset.go end to end. Look for: any NewComplete panic path (servePinned uses NewComplete(n,n); is n ever such that it panics? what about an empty snapshot n=0?), the materializable() gate correctness, writeSnapshot ErrVersionExists-as-success (collision/overwrite safety given the version IS the content hash), loadSnapshot error mapping, context handling, dead/unreachable code, any swallowed error, any place determinism could leak, and whether recordSetToJSON round-trip is truly lossless for the fields Normalize depends on (nil vs empty RawRecord.Raw, base64). Report any real defect.',
  },
]

phase('Gate')
const results = await parallel(CHECKS.map((c) => () =>
  agent(
    COMMON + '\n\nYOUR FINAL-GATE CHECK: ' + c.brief + '\n\nBe rigorous and skeptical; set pass=false if you find any real defect. Report only code-grounded findings with file:line (empty array if clean).',
    { label: 'gate:' + c.key, phase: 'Gate', schema: SCHEMA, agentType: 'Explore' },
  ).then((v) => ({ check: c.key, verdict: v })).catch(() => ({ check: c.key, verdict: null })),
))

const valid = results.filter((r) => r.verdict)
const findings = valid.flatMap((r) => (r.verdict.findings || []).map((f) => ({ check: r.check, ...f })))
log('resolver final gate: ' + valid.length + '/' + CHECKS.length + ' checks; ' + findings.length + ' finding(s).')

return {
  pass: findings.length === 0,
  per_check: valid.map((r) => ({ check: r.check, pass: r.verdict.pass, assessment: r.verdict.assessment })),
  findings,
}
