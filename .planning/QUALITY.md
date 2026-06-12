# Pinakes — Internal Quality Assessment (QUALITY.md)

## Overall Grade: A-

**One-line verdict:** The determinism core — the entire product thesis — is genuinely airtight in code, with every adversarial probe already anticipated and tested; what holds Pinakes back from an unqualified A is that this airtight core is *unenforced by any CI*, and the supporting surface/UX layer is adequate rather than airtight.

This is an honest, skeptical synthesis of six independent dimension audits, each grounded in file:line evidence. I independently re-verified the load-bearing claims: the verify keystone, the absence of CI/Makefile, `q.Limit` never reaching connectors, ensembl's raw-byte (non-NFC) sort at `ensembl.go:556`, the `CodeInternal` fallback at `errors.go:239`, gnomad/alphafold verbatim Raw, and the full suite — **all 26 test packages pass, `go vet ./...` clean, no failures**.

---

## Per-Dimension Scores

| Dimension | Score | One-line |
|---|---|---|
| Determinism & Reproducibility Rigor (the moat) | **5 / 5** | Airtight; every nondeterminism source controlled and every adversarial probe pre-anticipated. The keystone delivers. |
| Test Quality & Coverage | **4 / 5** | Strong adversarial determinism suite, load-bearing goldens, -race clean — but no CI enforcement, no fuzz, untested MCP wrappers + contract validators. |
| Architecture & Contract Integrity | **4 / 5** | Disciplined layering, single-authority via unexported fields, rigorous parity test — held back by zero mechanical freeze enforcement and a hand-typed spec-version anchor. |
| Connector Robustness | **4 / 5** | §6 hardening checklist implemented uniformly; complete-or-fail structurally enforced — one real gap: 2/10 connectors store verbatim non-canonical Raw with an untested byte-stability bet. |
| Surfaces & Agent/Developer UX | **3 / 5** | Rigorous transport spine, clean error split — but caller errors leak as 500/INTERNAL, no field-level guidance reaches any surface, runtime parity drifts. |
| Security & Safety Posture | **4 / 5** | SSRF/injection closed by construction, tamper-resistance airtight, license fences enforced in code — gaps: unbounded result materialization, no dual-use fence. |
| **Composite** | **~4.0 → A-** | A keystone-weighted product where the keystone is a 5. |

*Reconciliation note:* The two test-related audits agree on substance; I take the detailed 4 (strong suite, no CI/fuzz) over the terse summary. Scores are not a flat average — for a product whose entire thesis is determinism, the 5/5 moat is correctly the heaviest factor, which is why a set of 4s-and-a-3 lands at A- rather than B+.

---

## Top Strengths — and yes, the moat is genuinely airtight

The central question for this audit is: **is the determinism moat airtight?** On the evidence, **yes** — and this is the most important finding in the document.

1. **canon.Marshal is a total, strict canonical serializer.** Map iteration order is laundered through NFC-byte sorting; NFC-colliding keys are a hard `ErrDuplicateKey` (not an order-dependent pick); the float policy forbids NaN/Inf, canonicalizes -0.0, normalizes exponents, and widens float32 via shortest-decimal-of-the-float32 (a pure function of the bits, verified empirically); candidate tie-breaking is extended to a *provably total* order so discovery order cannot leak into the digest. Confirmed deterministic across 64 goroutines × 200 iters under `-race`.
2. **Verify is non-circular and re-derives everything.** It rebuilds the *entire* manifest from the pinned raw snapshot bytes through the same `servePinned` path Resolve uses, then a canonical-JSON backstop catches any derived field that differs — present or future (`verify.go:196-210`).
3. **Complete-or-fail is defended in depth and cannot be hand-forged** (`completeness.go:105`, `resolver.go:192-194`, `resolver.go:149-160`, `manifest.go:174`).
4. **Single-authority is enforced by unexported fields, not convention** — connectors physically cannot bypass the budget, forge the reproducible flag, or fake completeness.
5. **The ebola demo proves the chain offline** — a `denyTransport` asserts zero upstream calls while tampered manifest and corrupted snapshot both fail loudly (`demo/ebola/ebola_test.go:153-201`).

The determinism auditor scored 5 because *every adversarial probe they designed was already anticipated and tested*; the residual items are forward-looking sharp edges, not defects in the current claim. I concur. The moat is airtight **in the code as it stands today** — the qualifier matters, and leads directly to the top risk.

---

## Top Risks — ranked by severity

### 1. (HIGH leverage) No CI / Makefile enforces any determinism gate — the airtight moat is unguarded
Confirmed: **no `.github/workflows`, no `Makefile`** anywhere in the tree, while `CONTRACTS.md` A.2 claims a CI that does not exist. The `-race`, golden-hash, parity, and freeze-policy gates that *make* the moat airtight are run by hand only. This single gap is flagged independently by three dimensions (Test, Architecture, Freeze Policy) and is the highest-leverage risk in the report: the moat is airtight today but one unreviewed merge away from silent rot, with nothing mechanical to catch a frozen-path edit or a red parity test. *Ref: repo root; `CONTRACTS.md`.*

### 2. (HIGH) Caller-fixable query errors render as 500 / INTERNAL
A search missing a required co-filter raises a plain `fmt.Errorf` (`connectors/ensembl/ensembl.go:791`) that matches no sentinel, falls through `idl.Translate` to `CodeInternal` (`idl/errors.go:239`), and maps to HTTP 500 (`surface/core/status.go`). The most common agent mistake gets a "transient server fault, retry" signal — an agent may retry forever instead of fixing the query. Directly undermines the "learnable, stable error model" claim.

### 3. (MEDIUM) Verbatim non-canonical Raw on gnomad + alphafold — untested byte-stability bet
gnomad (`gnomad.go:250`) and alphafold (`alphafold.go:354`) store verbatim Raw and rely on an *assumption* of upstream byte-stability. Since the content-addressed snapshot version depends on Raw bytes, a server-side reformat between two retrievals of the same pinned query could mint two different snapshot versions for an identical logical set. ensembl proves this matters (`canonicalizeJSON` + 3-permutation collapse test); these two do not, and the "byte-identical twice" tests reuse identical fixtures so they cannot catch it. Does not break the determinism *claim* (verify re-derives from stored bytes, so any given pin always reproduces) but can churn pins and split snapshots on reformat.

### 4. (MEDIUM) Runtime behavioral parity drifts and is untested
MCP rejects unknown body fields (`mcp/render.go:123`); REST silently ignores them (`api/handlers.go:155`) and can then 500. The parity test compares static descriptors only — this "learn one surface, know all three"-breaking divergence is invisible to the suite.

### 5. (MEDIUM) Multi-source verification deferred — a lockstep landmine
`Verify` refuses multi-source manifests (`verify.go:103`). Harmless today (assembleManifest emits one source) but will silently refuse ALL reproducible multi-source results the moment a join lands, unless extended in the same change.

### 6. (MEDIUM/LOW) Two unenforced anchors
`ConnectorSpecVersion` is a hand-typed literal (`registry.go`) stamped into every manifest and never cross-checked — a stale value passes verify's spec-drift gate. Separately, `query.Limit` is documented "0 = unbounded" but never consumed by any connector (confirmed: zero hits), so a complete search against a large source walks every page into memory (memory-pressure DoS on the in-process engine).

### 7. (LOW) Determinism sharp-edges, latent today
ensembl's snapshot canonicalizer sorts keys by raw bytes without NFC (`ensembl.go:556`), unlike `canon` — the snapshot pin is not NFC-stable. `verify.go`'s backstop depends on `contract.Manifest` containing no Go map (true today, documented in a comment but unenforced). `canon.appendValue` fail-loud errors on typed slices/maps — unreachable with current UseNumber connectors but a connector-author footgun.

---

## Prioritized Recommendations

### Quick wins (do first — small, high-value)
1. **Add CI** running `go build ./... && go vet ./... && go test ./... -race`, plus the golden-hash and parity tests as required checks. This is the single highest-ROI action in the report: it converts the airtight-today moat into airtight-and-mechanically-guaranteed, and closes the #1 risk that three dimensions independently flagged. Add a path-guard failing PRs that touch `engine`/`idl`/`schema` without a platform-agent label so `CONTRACTS.md` A.2 stops being aspirational.
2. **Add a stable caller-error code band** (e.g. `CodeUnsatisfiableQuery` / `CodeMissingRequiredFilter`); have connectors return a typed sentinel instead of plain `fmt.Errorf` (`ensembl.go:791`); map to 400/422 in `status.go`. Stops the most common agent mistake rendering as a 500.
3. **canonicalizeJSON gnomad + alphafold** (mirror `ensembl.go:524`) and add a determinism test that serves the same logical record with reordered keys / reformatted bytes across two Resolve calls and asserts identical `SnapshotVersion`. Closes the only gap touching snapshot-level determinism.
4. **Guard `source_id` and emit field-level descriptions:** add a `Doc` field to `idl.Field` sourced from the `requests.go` docstrings (the determinism-critical "empty snapshot_version is non-reproducible" guidance) and emit it to MCP/CLI/OpenAPI at once.
5. **Plumb `query.Limit`** into the resolve/retrieve path as a hard record ceiling with a sane default when `Limit==0` (the field, doc, and coercion already exist — only enforcement is missing).
6. **Add a reflection test** asserting `contract.Manifest` and nested compared types contain no Go map (protects the verify backstop), and a test asserting each registry `specVersion` matches its key/semver.

### Strategic (larger, sequence after quick wins)
1. **Add a runtime cross-surface conformance harness** that drives all three surfaces with identical inputs and asserts identical `idl.Code` — closes the static-descriptor blind spot (risk #4) that the current parity test structurally cannot catch.
2. **Implement multi-source `Verify` in lockstep** with the first multi-source join (risk #5); add an explicit doc/TODO link from `assembleManifest` (`resolver.go:351`) to `verify.go:103` so the requirement is impossible to miss.
3. **Add fuzz targets** (`FuzzCanonStable`, connector body-parsing) and tests for the untested MCP per-verb wrappers and contract `Valid` validators.
4. **Derive the registry from a single typed table** so adding a connector is one data row, eliminating the per-connector merge-conflict chokepoint and the stale-spec-version hazard at the source.
5. **Write a short `SECURITY.md`** documenting the deliberate posture (https-only egress, auth:none/no-secrets, loopback-only REST, the `materializable()` copyleft fence, the explicit Verify scope: data-not-request-text) and a reviewed stance on the absent biosecurity/dual-use fence.

---

## Bottom line
Pinakes delivers on its hardest promise: **the determinism core is airtight, defended in depth, and proven offline.** The gap between this and a top grade is not in the moat itself — it is that the moat is **unenforced** (no CI), and the agent-facing surface that sits in front of it is **adequate, not airtight** (caller errors leak as 500s, no field-level guidance, parity unproven at runtime). Close the CI gap and the caller-error band first; those two quick wins alone move the honest grade from A- toward A.