Stdlib `net/http` mux binding each verb's `RESTPath`/`RESTMethod` (from the registry) → shared `core`, HTTP status via `core.StatusFor`. `NewMux(h)` for httptest; `Serve(ctx,h,addr)` for local `pinakes serve`.

**Review caught & fixed (major):**
- The verb render path serialized `idl.Error` verbatim — **leaking its untagged `Cause` field and emitting uppercase JSON keys** (`{"error":{"Code":...,"Cause":{}}}`), diverging from the OpenAPI error descriptor. Now renders the tagged contract error shape.
- `Serve` bound all interfaces → **localhost only** (no off-host exposure for the in-process surface).

3 nits rejected: 1 spurious for go1.26 (`MaxBytesReader(nil,…)` doesn't panic), 2 test-only/documented.

`gofmt`/`vet` clean · `go test ./api/... -race` green.
