# The stable error-code vocabulary, grouped by action

These are the **exact** stable codes from `idl/errors.go`. They are
**surface-independent**: the same engine condition produces the same code on MCP,
CLI, and REST, so an agent that learns one surface's error model has learned all
three. The string forms are frozen and golden-tested — invent none, and match
these verbatim.

There are **27 codes** in four bands. Read the band, not the code: the band tells
you whether to **recover** (and how) or **stop**.

---

## Band 1 — Local validation: self-correct BEFORE any network call (3 codes)

Raised by the surface handler's validate-vs-catalog step from the per-source
filter schema, *before* a query ever reaches the engine. Cheap to fix.

| Code | Condition | Recovery |
|------|-----------|----------|
| `BAD_ENUM` | Filter value outside a field's closed enum set | Re-read the field's allowed enum from `catalog`; use a permitted value |
| `UNKNOWN_FIELD` | Filter names a field absent from the source's schema | Re-read `catalog --source-id <id>`; use a field that exists |
| `INVALID_FILTER` | Operator the field doesn't permit, or a value that doesn't parse to the field's type | Fix the operator/value to match the schema's declared type/operators |

**Action: recover locally.** Re-read the catalog schema and correct the
field/operator/value. Never send the same bad filter to the network.

---

## Band 2 — Connector caller-refusal: self-correct the QUERY (1 code)

A well-formed query (it passed validate-vs-catalog) that the source still cannot
satisfy as posed — a source-specific rule the generic schema cannot express. Maps
to **HTTP 422**, a 4xx — it is caller-fixable, not a server fault.

| Code | Condition | Recovery |
|------|-----------|----------|
| `UNSATISFIABLE_QUERY` | Missing required co-filter, oversize region window, malformed id, out-of-range value — the message carries the source-specific reason | Read the message; **change** the query (add the co-filter, shrink the window, fix the id). **Never retry the identical query** |

**Action: recover by changing the query.** The single biggest failure mode is
retrying an `UNSATISFIABLE_QUERY` unchanged in a loop. Read the reason and adjust.

---

## Band 3 — Pin / source / manifest-input problems: fix the input (8 codes)

Caller-supplied source id, pin, or manifest is wrong or unverifiable as posed.

| Code | Condition | Recovery |
|------|-----------|----------|
| `UNKNOWN_SOURCE` | Query/manifest names a source id not in the registry | Fix the `source_id`; check `catalog` for valid ids |
| `SNAPSHOT_NOT_FOUND` | The pinned snapshot version is not in the store | Use a snapshot the catalog/case study actually pins |
| `UNPINNED_SOURCE` | A source's snapshot is empty or the reserved `latest` — not pinned | Supply a concrete `sha256:…` pin |
| `IMMATURE_SOURCE` | A source's maturity is below L2 — determinism is not claimable | Pick an L2+ source; reproducibility is impossible below L2 |
| `MANIFEST_NIL` | `verify` was handed a nil manifest | Pass the actual manifest bytes |
| `NOT_REPRODUCIBLE` | The manifest never claimed reproducibility — nothing for `verify` to prove | Expected for a `latest`/live result; do not present it as verified |
| `NO_SOURCES` | The manifest carries no sources | The manifest is malformed/empty; re-produce it |
| `MULTI_SOURCE_UNSUPPORTED` | `verify` of a multi-source manifest is deferred | Verify single-source manifests; split the query |

**Action: fix the input** (source id / pin / manifest), then re-run. Several of
these (`NOT_REPRODUCIBLE`, `IMMATURE_SOURCE`, `UNPINNED_SOURCE`) are the engine
**honestly refusing** to claim determinism it cannot back — accept the verdict.

---

## Band 4 — Drift refusals: STOP and report — this is a FEATURE (14 codes)

These come from `verify` re-deriving the manifest from the pinned snapshot and
pinned connector code and finding a field that does **not** reproduce. A drift
refusal means the result **does not reproduce** — it caught a real problem. **Do
not retry around it; report the exact code and refuse to cite.**

| Code | What drifted |
|------|--------------|
| `HASH_MISMATCH` | The terminal refusal: re-derived logical-record hash ≠ the manifest's anchor — the result does NOT reproduce |
| `COMPLETENESS_DRIFT` | Re-derived completeness ≠ the manifest's (e.g. a shortened snapshot no longer reconciles) |
| `SPEC_DRIFT` | The registered connector spec version no longer matches the manifest |
| `FILTER_DRIFT` | The connector's filter-semantics hash no longer matches the manifest's filter-logic hash |
| `SERIALIZER_DRIFT` | The engine's canonical serializer version no longer matches the manifest |
| `SCHEMA_DRIFT` | The re-derived normalized-schema version no longer matches the manifest |
| `GRAPH_DRIFT` | The manifest pins an identifier-graph version the current graph doesn't match |
| `PROVENANCE_DRIFT` | The re-derived set-level normalization provenance ≠ the manifest |
| `SERVED_FROM_DRIFT` | The manifest's served-from stamp ≠ the pinned snapshot's |
| `LICENSE_DRIFT` | The manifest's per-source license/attribution ≠ the registered source |
| `ENGINE_MISMATCH` | The manifest's engine version ≠ this engine |
| `MANIFEST_SCHEMA_DRIFT` | The manifest's schema version ≠ the engine's frozen manifest schema version |
| `QUERY_SNAPSHOT_MISMATCH` | The manifest's query pin disagrees with its source's snapshot pin |
| `MANIFEST_DRIFT` | Airtight backstop: any re-derived manifest field differs from the presented one |

**Action: stop.** A tampered or stale snapshot, or genuine drift in
connector/engine/serializer, is exactly what `verify` exists to catch. Report the
code; do not paper over it; do not cite the result.

---

## Band 5 — Fallback (1 code)

| Code | Condition | Recovery |
|------|-----------|----------|
| `INTERNAL` | Unrecognized or nil error — the total fallback so no engine error leaks an empty code | Unexpected; report the message verbatim, do not fabricate a result |

---

## Which verbs can emit which bands

From the registry's per-verb error sets (`idl/spec.go`):

- **`catalog`** — `UNKNOWN_SOURCE`, `INTERNAL` only (registry introspection).
- **`search` / `estimate` / `export`** — Band 1 (local validation) + Band 2
  (`UNSATISFIABLE_QUERY`) + common engine (`UNKNOWN_SOURCE`,
  `SNAPSHOT_NOT_FOUND`, `INTERNAL`).
- **`get`** — `GRAPH_DRIFT` (as-of resolution) + Band 2 + common engine.
- **`resolve`** — `GRAPH_DRIFT`, `PROVENANCE_DRIFT` + Band 2 + common engine.
- **`jobs`** — `INTERNAL` (the async lifecycle is deferred).
- **`verify`** — the full Band 3 + Band 4 + `INTERNAL`: every reproducibility
  refusal the resolver's verify path can surface.

**Rule of thumb:** Bands 1–2 are *your query* to fix; Band 3 is *your input* to
fix or the engine's honest refusal to accept; Band 4 is the engine *protecting
you* — stop and report. Treat a Band-4 drift as a successful catch, never as a
tooling bug to retry past.
