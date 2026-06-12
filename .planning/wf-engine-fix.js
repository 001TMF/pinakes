export const meta = {
  name: 'engine-hardening-fix',
  description: 'Apply the confirmed engine review fixes (complete-or-fail completeness honesty, snapshot validation/overflow/TOCTOU, manifest hardening, test gaps) on fix/engine-hardening, then adversarial review',
  phases: [
    { title: 'Fix', detail: 'apply all confirmed fixes + regression tests, green under -race' },
    { title: 'Review', detail: 'verify fixes correct, complete, regression-free' },
  ],
}

const REPO = '/Users/tristanfarmer/Projects/operon'
const FINDINGS = '/private/tmp/claude-501/-Users-tristanfarmer-Projects-operon/3f0245aa-d8a8-4130-928b-d68a3f2fd3c3/tasks/w2ucr3mto.output'

const GROUND = [
  'You are fixing CONFIRMED defects in the Pinakes engine (the deterministic data layer). An adversarial review confirmed 14 findings (1 refuted). The full confirmed list with precise fixes is here — READ IT:',
  '  ' + FINDINGS + '  (JSON; .result.confirmed[] each has file/line/explanation/consequence/precise_fix)',
  '',
  'You are on branch fix/engine-hardening (clean, off main, baseline green). Read the real code under ' + REPO + '/engine before changing it; cite what you change.',
].join('\n')

const FIXSET = [
  'APPLY EXACTLY THIS DEDUPED FIX SET (findings dedup to these; the precise per-finding fixes are in the findings file):',
  '',
  'A. COMPLETENESS REFLECTS THE DELIVERED (NORMALIZED) RECORDS, ENFORCED (findings #1,#4,#6,#13 — one bug). The resolver builds Completeness from the RAW record count but delivers+hashes the NORMALIZED records; if a connector Normalize changes the count, the manifest carries a false count and Verify cannot catch it. FIX: Normalize MUST be record-count-preserving (a connector that needs to drop records filters in Retrieve, where it is reconciled against the authoritative total — NOT in Normalize). Add a small checked-normalize helper in engine/resolver/resolver.go that calls Connector.Normalize and, if len(nr.Records) != len(rs.Records), returns a LOUD error naming the source and counts. Use it at ALL THREE Normalize call sites (serveFresh capable path, serveFresh live path, servePinned). In servePinned, build NewComplete from the delivered normalized count (len(nr.Records)), which equals len(rs.Records) after the check. Document the invariant on Normalize usage.',
  '',
  'B. ROUND-TRIP COUNT VALIDATION (finding #5). In serveFresh materialize path, after jsonToRecordSet(payload), assert len(roundTripped.Records) == len(rs.Records); loud error otherwise (the content-addressed round-trip must not drop records).',
  '',
  'C. SetReproducible USES Reconciled() NOT IsComplete() (finding #7). In engine/contract/manifest.go SetReproducible, change m.Completeness.IsComplete() to m.Completeness.Reconciled() so a Complete state with mismatched reconciled/authoritative counts cannot claim reproducibility. This is a FROZEN contract file: make ONLY this one-token strengthening (it is a no-op for valid NewComplete-built manifests, which already have count==authoritative; it only hardens against hand-built/tampered Complete states). Add a one-line comment noting the deliberate hardening. Touch no other frozen-contract behavior. Verify engine/contract tests still pass.',
  '',
  'D. SNAPSHOT MANIFEST FormatVersion VALIDATION (finding #8, CRITICAL). In engine/snapshot/manifest.go validate(), add a check that m.FormatVersion == ManifestFormatVersion, returning a loud error on mismatch (format drift must fail loudly, not silently degrade). Place it early in validate().',
  '',
  'E. SNAPSHOT MANIFEST CHUNK-LENGTH OVERFLOW GUARD (finding #2). In the same validate(), guard the int64 chunk-length sum against overflow (e.g. if sum > math.MaxInt64 - int64(c.Length) -> error) and reject a negative chunk length; add the math import.',
  '',
  'F. SNAPSHOT STORE TOCTOU (finding #3). In engine/snapshot/store.go Resolve() and ResolveLatest(), hold the store mutex THROUGH the resolveEntry() manifest fetch (currently the lock is released before the backend fetch, so a concurrent GC can delete the manifest between the index read and the fetch). Use a single lock/defer-unlock spanning loadIndex+find+resolveEntry. Add a doc comment: this serializes reads behind the mutex (acceptable for the fast FS backend; a future high-latency backend may warrant a non-blocking re-validate-after-fetch), and note the chunk-read path (readChunks) remains a known GC-coordination item (loud ErrNotFound, never corruption). Do NOT introduce a deadlock (resolveEntry must not re-lock).',
  '',
  'G. TEST GAPS (findings #9,#10,#11,#12,#14). Extend the resolver test mockConnector (mock_test.go) to be poisonable with optional fields: planErr error, retrieveErr error, and connector variants that (a) emit a non-finite float (NaN/Inf) in a normalized field, (b) filter records in Normalize. Then add to resolver_test.go: TestResolve_PlanError (Plan error -> wrapped), TestResolve_RetrieveError (Retrieve error -> wrapped), TestResolve_GovernorAcquisitionFails (a governor acquire hook returning an error -> propagated/wrapped), TestResolve_NonFiniteFloatRejected (a connector emitting a non-finite float -> canon.ErrNonFiniteFloat surfaced at materialize), and TestResolve_NormalizeCountMismatchRefused (a connector that filters in Normalize -> the new LOUD refusal from fix A; this is the proper compiling regression test for the completeness bug). Keep tests deterministic and in the existing harness style.',
  '',
  'H. GOFMT HYGIENE. Run gofmt -w over the repo to fix 4 pre-existing gofmt-dirty files (engine/canon/canon_adversarial_test.go, engine/governor/adaptive.go, breaker.go, source.go). Do not otherwise change them.',
  '',
  'GATE: export PATH="$PATH:/opt/homebrew/bin"; go build ./... ; go vet ./... ; gofmt -l . (must be empty) ; go test ./... -race -count=1 -timeout 150s (ALL green). Iterate until green. DO NOT touch git (no add/commit/push). Leave changes in the working tree.',
].join('\n')

const FIX_SCHEMA = {
  type: 'object', additionalProperties: false,
  properties: {
    files_changed: { type: 'array', items: { type: 'string' } },
    fixes_applied: { type: 'array', items: { type: 'string' } },
    tests_added: { type: 'array', items: { type: 'string' } },
    build_vet_fmt: { type: 'string' },
    test_result: { type: 'string' },
    frozen_contract_change: { type: 'string' },
    deviations: { type: 'string' },
    unresolved: { type: 'array', items: { type: 'string' } },
  },
  required: ['files_changed', 'fixes_applied', 'tests_added', 'build_vet_fmt', 'test_result', 'frozen_contract_change', 'deviations', 'unresolved'],
}

phase('Fix')
const fix = await agent(GROUND + '\n\n' + FIXSET, { label: 'fix:engine', phase: 'Fix', schema: FIX_SCHEMA })
log('engine fix: build/vet/fmt=' + (fix ? fix.build_vet_fmt : 'NULL') + ' | tests=' + (fix ? fix.test_result : 'NULL'))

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
  { key: 'fix-correctness', brief: 'Verify EACH fix (A-H) is correct and complete: the Normalize-count-preservation check is at all 3 call sites and the completeness now reflects delivered records; the round-trip count check is present; SetReproducible uses Reconciled() and engine/contract tests still pass; manifest validate() rejects format drift AND guards overflow AND negative length; the store holds the lock through resolveEntry without deadlock; the new tests actually exercise the fixed paths (esp. TestResolve_NormalizeCountMismatchRefused asserting the LOUD refusal). Flag any fix that is missing, wrong, or incomplete.' },
  { key: 'regression-safety', brief: 'Verify the fixes introduce NO regression and NO false rejection: the frozen-contract change is a safe strengthening only (no valid manifest now fails); the Normalize-count check does not wrongly reject the real PDB/mock connectors (they ARE 1:1); the store lock change does not deadlock or serialize incorrectly; go build/vet/gofmt clean and go test ./... -race genuinely green; the 4 gofmt files are clean; no unrelated behavior changed. Confirm the PDB connector (connectors/pdb) and all engine packages still pass.' },
]
const reviews = await parallel(LENSES.map((l) => () =>
  agent(GROUND + '\n\nThe fixes were applied in the working tree. Adversarially review. YOUR LENS: ' + l.brief + '\n\nRead the changed files + run go test if useful. Report real code-grounded findings (file:line); set pass=false on any real defect. Empty findings if clean.',
    { label: 'review:' + l.key, phase: 'Review', schema: REVIEW_SCHEMA, agentType: 'Explore' })
    .then((v) => ({ lens: l.key, verdict: v })).catch(() => ({ lens: l.key, verdict: null }))
))
const rfindings = reviews.filter((r) => r.verdict).flatMap((r) => (r.verdict.findings || []).map((f) => ({ lens: r.lens, ...f })))
log('engine fix review: ' + rfindings.length + ' finding(s).')
return { fix, reviews: reviews.map((r) => ({ lens: r.lens, pass: r.verdict && r.verdict.pass, assessment: r.verdict && r.verdict.assessment })), findings: rfindings }
