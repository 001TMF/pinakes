# Contributing to Pinakes

Thanks for your interest in Pinakes. This file covers how to get a change merged
and what the project guarantees about its core surface.

By contributing, you agree that your contribution is licensed under Apache-2.0,
the same license as the project (see [LICENSE](LICENSE)). Sign off your commits
with the [Developer Certificate of Origin](https://developercertificate.org/):

```sh
git commit -s -m "your message"
```

The `-s` flag appends a `Signed-off-by` line, which states that you wrote the
code or have the right to submit it under the project license.

## The gate: `make ci`

Every PR must pass `make ci` before it can merge. Run it locally first:

```sh
make ci
```

It runs gofmt-check, `go vet`, the codegen drift check, the build, the full test
suite with the race detector (offline), and `govulncheck`. CI runs the same
target on your PR. If `make ci` is green locally it will be green in CI, because
it is the same command.

## The frozen contract surface

Three paths are the frozen contract spine. They are the single source of truth
that every connector and engine component builds against:

- `engine/` (the resolver/serializer and its exported determinism surface)
- `idl/` (the IDL that CLI flags, MCP tool schemas, and the OpenAPI spec are
  generated from)
- `schema/manifest.schema.json` (the manifest JSON Schema, frozen as a pair with
  the Go `contract.Manifest` type)

A PR that touches any of these requires the **`spine-change`** label and is
governed by [CONTRACTS.md](CONTRACTS.md) section A.2. The manifest type and its
JSON Schema move together; changing one without the other will be rejected. If
you are adding a connector, you do not touch these paths at all — CI rejects a
connector PR that edits them.

## Adding a connector

Mirror an existing connector. Pick one close to your source (REST, GraphQL,
paginated, etc.) and copy its shape. A connector is three pieces:

1. **`connectors/<name>/<name>.go`** — the connector implementation.
2. **`surface/provider/specs/<name>.yaml`** — the declarative spec (endpoints,
   auth, license posture, upstream rate limit, filter schema). `Spec.Validate`
   checks it at load time.
3. **`connectors/<name>/<name>_test.go`** plus a `testdata/` directory of
   **fixture** responses. Tests run offline against the fixtures — no live
   network calls in the suite.

Your connector must honor the determinism bar documented in
`engine/contract/doc.go`. The three invariants, in short:

- **Imposed deterministic sort.** Where the source exposes no stable order,
  impose one — server-side (`order_by`/`sort=`) when the source supports it, else
  client-side over a key derived from the raw record — so the walk and the
  emitted record order are reproducible. `Normalize` sorts every emitted slice by
  a raw-derived key and reads no clock and no map iteration order.
- **Complete-or-fail (count reconciliation).** Reconcile the fetched count
  against an authoritative source total. A match yields `Complete`; any shortfall
  or a total that mutates mid-walk downgrades to best-effort. Never emit
  `Complete` without a reconciled count.
- **Canonical raw bytes / hash purity.** The logical-record hash depends only on
  the normalized raw bytes (the verbatim per-record source body plus the
  per-record `SourceAccession` that `Normalize` projects from it). Exclude
  everything transient: pagination cursors, response headers, wall-clock time,
  backoff durations, retry counts, map iteration order.

**License posture.** Declare the source's license in the spec. `Spec.Validate`
rejects a copyleft (share-alike) source marked redistributable, and requires a
non-empty attribution string for CC-BY / CC-BY-SA / ODbL sources. Run
`pinakes catalog` to see how existing sources declare their SPDX id, posture, and
attribution. Use that output as the model for your spec.

Add a fixture-backed test that asserts a checked-in golden hash for your
connector's output (see any connector's `testdata/expected_hash.txt`). A stable
golden hash is the proof that your connector is deterministic.

## Commit and PR conventions

- Keep PRs focused. One connector, one fix, or one feature per PR.
- Write a clear PR description: what changed and why. The
  [pull request template](.github/PULL_REQUEST_TEMPLATE.md) has the checklist.
- Add or update tests for behavior you change.
- Update docs when you change user-facing behavior.
- Sign off your commits (`git commit -s`).
- Apply the `spine-change` label if your PR touches `engine/`, `idl/`, or
  `schema/manifest.schema.json`.

## Reporting bugs and proposing features

Open an issue using the [bug report](.github/ISSUE_TEMPLATE/bug_report.md) or
[feature request](.github/ISSUE_TEMPLATE/feature_request.md) template. For
security issues, do not open a public issue — follow [SECURITY.md](SECURITY.md).

## Code of conduct

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). By taking
part you agree to uphold it.
