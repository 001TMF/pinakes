Hand-rolled stdlib `flag` dispatch (zero cobra), driven by the generated `cli/gen_flags.go` table → `idl.<Verb>Request` → shared `core`. JSON to stdout on success; `CODE: message` to stderr + nonzero exit on error.

**Review fixes:**
- Reject stray positional args after the flag tail (was silently ignored).
- Stat-guard the `--manifest @path` read: reject directories, 256 MiB cap before reading.

**Correctly deferred** 2 real cross-cutting validation gaps — negative `--limit` and empty `--ids` elements — to shared `core` rather than patching CLI-only. Fixing them per-surface would make the CLI the lone surface that refuses locally, breaking cross-surface parity against the same core. Tracked for a small core-hardening pass.

`gofmt`/`vet` clean · `go test ./cli/... -race` green.
