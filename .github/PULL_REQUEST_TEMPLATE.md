<!-- Describe what this PR changes and why. Link any related issue. -->

## Summary

## Checklist

- [ ] `make ci` passes locally (format, vet, IDL drift check, tests with `-race`, vuln scan).
- [ ] Tests added or updated. A bug fix includes a regression test that fails without the fix.
- [ ] Docs updated if user-facing behavior changed.
- [ ] If this touches the frozen contract surface (`engine/`, `idl/`, `schema/manifest.schema.json`),
      the PR carries the `spine-change` label (see [CONTRACTS.md](../CONTRACTS.md)).
- [ ] Commits are signed off (`git commit -s`).
