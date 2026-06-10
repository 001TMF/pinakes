# Provenir — Frozen Contracts

This document governs the **frozen contract surface** of Provenir and specifies,
in implementable detail, the **canonical-serialization digest spec** the
resolver/serializer must implement. It is authoritative. Where it disagrees with
a code comment, this file and the PRD win; where it disagrees with the PRD on
*product behaviour*, the PRD wins (Build Handoff §1).

The contract spine was authored and frozen by the single **platform agent**
(DECISIONS F8, BUILD_ROADMAP Stage 0). Freezing it *before* connector fan-out is
the gate that turns "all primary databases" from a sequential slog into a safe
parallel build (BUILD_ROADMAP §1).

---

## A. Freeze policy

### A.1 What is frozen (read-only contract)

The following are **read-only contract code**. They are the single source of
truth that every connector and engine component vendors and builds against:

| Frozen artifact | What it is |
|---|---|
| `engine/contract/` | The canonical Go package of core types: `MaturityLevel`, `LicensePosture` + `License`, `ServedFrom`, `Completeness`, `NormalizedQuery`, `Plan`, `RecordSet`, `NormalizedRecords`, `SemanticsSpec`, `Manifest`, `Governor` (placeholder), and the **`Connector` interface**. |
| `engine/` (resolver/serializer surface) | The engine library that implements this spec against the contract types. Its *exported determinism surface* (the canonical serializer, the logical-record hasher, `verify`) is contract. |
| `idl/` | The single source-of-truth IDL from which CLI flags, MCP tool JSON Schema, and the OpenAPI 3.1 spec are generated (PRD §9.1). |
| `schema/manifest.schema.json` | The JSON Schema (draft 2020-12) for the manifest. It is frozen **as a pair** with the Go `contract.Manifest` type — change one only by changing both, together with `ManifestSchemaVersion`. |
| `connectors.Spec` (the connector-spec struct + `Validate`) | The *shape* of the declarative connector YAML. Connectors fill it in; they do not change its shape. |

### A.2 The rules

1. **Connector code must never edit `engine/`, `idl/`, or
   `schema/manifest.schema.json`.** CI rejects any connector PR that touches
   those paths (DECISIONS F8; BUILD_ROADMAP §1). A connector adds its own
   `connectors/<source>.yaml` + `connectors/<source>_plugin.go` and nothing else
   under the frozen paths.
2. **All interface changes route through the single platform agent**, serialized.
   There is no parallel editing of the spine.
3. **The manifest type and its JSON Schema move together.** Any change bumps
   `contract.ManifestSchemaVersion`, the schema `$id` version, and both files in
   the same review.
4. **Determinism rules are encoded once, in the contract, and never re-derived
   ad hoc.** `Manifest.SetReproducible` is the *only* authority for the
   `reproducible` flag; `Completeness` is the *only* place `complete:true` is
   constructed (`NewComplete` enforces count reconciliation); `ServedFrom`
   is the *only* place a determinism claim is gated to a pinned snapshot. Do not
   set these fields directly.

### A.3 The hard invariants the contract enforces (do not violate)

These restate Build Handoff §3 / PRD §6 and are mechanically enforced by the
frozen types:

- **Reproducibility is snapshot-pinned, never query-pinned.** `verify(manifest)`
  runs against a content-addressed snapshot + vendored pinned connector code. A
  result against `latest` is `reproducible:false`. **L0/L1 sources are never
  reproducible/deterministic.** (`MaturityLevel.DeterminismClaimable`,
  `ServedFrom.DeterminismClaimable`, `Manifest.SetReproducible`.)
- **Hash the normalized logical record set, not the file bytes.** Parquet is a
  derived artifact (`Manifest.LogicalRecordHash`; `SerializerCodec.CanonicalForm
  == "ndjson"`).
- **Complete or explicit failure.** Never emit `complete:true` without
  reconciling against the source's authoritative count; otherwise downgrade to
  `best_effort` (with a reason) or fail (`Completeness`, `NewComplete`).
- **Controlled-access data never transits multi-tenant infra; no controlled
  payload in cache, logs, or manifests** (`LicensePosture.GatedPassThrough`,
  `.Cacheable() == false`).

---

## B. Canonical-serialization digest spec (implement this exactly)

This is what the next agent (Stage 0 engine work) implements. It defines the
**logical-record hash** carried in `Manifest.LogicalRecordHash` and pinned by
`Manifest.SerializerCodec`. The hash is the reproducibility anchor: two runs that
produce the same normalized logical records MUST produce the same hash, and any
difference in the logical records MUST change it.

The output is:

```
logical_record_hash = "sha256:" + lowerhex( SHA-256( canonical_ndjson_bytes ) )
```

where `canonical_ndjson_bytes` is the byte stream defined below. **The hash is
computed over the canonical NDJSON logical-record set — NEVER over the Parquet
(or any other export) bytes**, which are derived and not byte-stable across
writer versions/codecs (PRD §6.1; Build Handoff invariant 2).

### B.1 Inputs and scope

The digest input is the `NormalizedRecords.Records` slice produced by
`Connector.Normalize`, plus the set-level `SchemaVersion`. The serializer
operates on the **normalized logical view of each record**, defined as the
object:

```
{ "logical_id", "source_accession", "fields", "assembly", "ontology_version",
  "units", "ambiguities" }
```

**Excluded from the digest input:**

- `NormalizedRecord.SourceNative` — the verbatim source-native bytes are
  preserved in the record and the export, but are **not** hashed. Source-side
  byte churn (whitespace, key order, added non-semantic fields) must not break
  reproducibility of the *normalized* view. (The source-native payload's own
  integrity is covered by the per-source snapshot version, not the logical hash.)
- Any field whose value is "absent" per the missing-field rule (B.6).

The `SchemaVersion` is bound into the manifest (`Manifest.SchemaVersion`) and the
`SerializerCodec`, so a schema change is detectable; it is not interleaved into
the record bytes.

### B.2 Per-record canonical object

For each record, build a canonical JSON object with these keys, **emitted in this
fixed key order** (top-level keys are NOT sorted; they use this frozen order):

1. `logical_id`
2. `source_accession`
3. `assembly` — omitted entirely if absent (B.6)
4. `ontology_version` — omitted if absent
5. `units` — omitted if the map is empty; otherwise an object with keys sorted
   per B.3
6. `ambiguities` — omitted if empty; otherwise an array, each element a
   canonical object (B.7), in the deterministic ambiguity order of B.7
7. `fields` — an object whose keys are sorted per B.3

Within `units`, `fields`, and every nested object, **keys are sorted** (B.3).
The seven top-level keys above are the one fixed-order exception.

### B.3 Deterministic key ordering

- Every JSON **object**'s keys are sorted in ascending order by their **UTF-8
  byte sequence** (equivalently, code-point order for valid UTF-8), after the
  key string itself has been NFC-normalized (B.4). This is a plain byte
  comparison of the normalized key bytes — not locale-aware, not
  case-insensitive.
- The one exception is the **top-level per-record object**, which uses the fixed
  7-key order in B.2 (this keeps the most-significant identity fields first and
  is itself deterministic).
- **Arrays preserve their semantic order** and are NOT sorted, EXCEPT where this
  spec defines an explicit ordering (the record-set order in B.8 and the
  ambiguity-candidate order in B.7). Array element order is meaningful data and
  is part of the logical record.

### B.4 Encoding normalization (UTF-8 NFC)

- All strings — object keys and string values — are normalized to **Unicode
  Normalization Form C (NFC)** before serialization (`SerializerCodec
  .UnicodeNormalization == "NFC"`).
- The output stream is **UTF-8**. No BOM. No `\uXXXX` escaping of non-ASCII
  characters: emit NFC UTF-8 bytes directly. The only escapes used are the
  mandatory JSON escapes (B.5).
- NFC is applied **before** key sorting (B.3) and before hashing, so two inputs
  that differ only by Unicode composition produce identical bytes.

### B.5 JSON value encoding (the canonical JSON profile)

The serializer emits a restricted, canonical JSON (RFC 8259) profile:

- **No insignificant whitespace.** No spaces after `:` or `,`. One record per
  line; the only newline is the NDJSON record separator (B.8).
- **Strings:** escape exactly the JSON-required set and nothing else —
  `"` → `\"`, `\` → `\\`, and the C0 control characters `U+0000`–`U+001F` using
  the two-char short escapes where defined (`\b \t \n \f \r`) and `\u00XX`
  (lowercase hex) otherwise. Do **not** escape `/`. Do **not** escape non-ASCII.
- **Booleans / null:** `true`, `false`, `null` (but see B.6 — `null` is only ever
  *explicitly present*, never used for "missing").
- **Integers:** emit in base-10 with no leading zeros, no `+`, a leading `-` only
  for negatives, and no decimal point or exponent. `-0` is emitted as `0`.
- **Floats:** see B.5.1.

#### B.5.1 Float formatting policy

Floating-point values are the most common source of cross-platform digest drift,
so the policy is strict and total:

- Format every IEEE-754 `float64` with Go's **`strconv.FormatFloat(f, 'e', -1,
  64)`** — i.e. **scientific notation with the shortest round-tripping mantissa**
  (`-1` precision = the minimal digits that round-trip to the same `float64`),
  exponent form `e`. This yields one canonical decimal string per distinct
  `float64` bit pattern across all platforms.
- Normalize the exponent to have a sign and **no leading zeros** in the exponent
  digits (e.g. `1.5e2`, `1e-7`, not `1.5e+02`). Mantissa retains a single leading
  digit before the point.
- `-0.0` is emitted as `0e0` (negative zero is canonicalized to positive zero).
- `NaN` and `±Inf` are **forbidden** in normalized records — the serializer MUST
  error if it encounters one (they are not representable in JSON and signal a
  normalization bug). Connectors must map non-finite source values to a
  documented sentinel field, never to a float.
- **Integral values that are semantically integers must be typed as integers,
  not floats** (a count is an integer, a measurement is a float). The normalized
  schema decides the type per field; the serializer trusts the Go type
  (`int64`/`json.Number` integer → integer encoding; `float64` → float
  encoding). This avoids `5` vs `5e0` ambiguity by making the type, not the
  value, decide.

### B.6 Integer / null / empty / missing handling

This is the precise four-way distinction (it must be unambiguous so two
connectors encode the same logical state identically):

- **Missing / absent:** a field that the normalized schema does not populate for
  this record is **omitted entirely** from the canonical object — the key does
  not appear. Absence is never represented as `null`, `""`, `0`, or `[]`.
- **Explicit null:** `null` appears **only** when the normalized value is
  *semantically null* (a known, asserted "no value") AND the schema models the
  field as nullable. Encoded as the literal `null`.
- **Empty string vs empty collection:** `""`, `[]`, and `{}` are **distinct,
  present values** and are encoded literally (`""`, `[]`, `{}`). They are not
  collapsed to absence. An empty `units`/`ambiguities` at the *top level* is
  omitted (B.2), but a nested empty collection that is a real field value is
  preserved.
- **Integer zero:** `0` is a present value, encoded as `0`; it is never treated
  as missing.

Rule of thumb for connectors: *absent means "we have nothing to say about this
field"; null means "we assert there is no value"; empty means "the value is the
empty string/collection."* These are three different logical records and produce
three different hashes.

### B.7 Ambiguities canonical form

Each `Ambiguity` is canonicalized as an object with fixed top-level key order:

1. `field`
2. `candidates` — an array of candidate objects, **sorted** by the tuple
   `(value, source, source_version)` compared as NFC UTF-8 bytes (ascending), so
   the set of candidates has one canonical order regardless of discovery order.
3. `resolved_by` — omitted if empty.

Each candidate object uses fixed key order: `value`, `source`, `source_version`
(omitted if empty), `confidence` (float per B.5.1), `valid_from` (omitted if
empty), `valid_until` (omitted if empty).

### B.8 Record-set ordering rule and NDJSON framing

- The record set is **sorted** before serialization by the tuple
  **`(logical_id, source_accession)`**, compared as NFC UTF-8 byte sequences in
  ascending order. This makes the digest invariant to the order in which the
  source returned or the connector retrieved records (live sources reorder; PRD
  §6.1). Ties on `logical_id` are broken by `source_accession`; the pair is
  required to be unique within a normalized record set (the serializer MUST error
  on a true duplicate `(logical_id, source_accession)`, which signals a
  normalization bug).
- The canonical stream is **NDJSON**: each record's canonical object (B.2) is
  emitted on its own line, in the sorted order above, with a single **`\n`**
  (`U+000A`) terminator **after every record, including the last**. There is no
  surrounding array, no leading/trailing whitespace, and no `\r`.
- `canonical_ndjson_bytes` is the concatenation of these lines.

### B.9 The digest

```
canonical_ndjson_bytes = for record in sort(records, by (logical_id, source_accession)):
                             emit canonical_object(record) + "\n"
logical_record_hash    = "sha256:" + lowerhex(SHA-256(canonical_ndjson_bytes))
```

- The algorithm is **SHA-256** (`SerializerCodec.DigestAlgorithm == "sha256"`;
  Build Handoff invariant 2). The hex is **lowercase**, 64 chars, prefixed
  `sha256:` (this exact format is validated by `schema/manifest.schema.json`).
- The digest is computed over the canonical NDJSON bytes only. It does **not**
  include the manifest, the snapshot version, the engine version, or the export
  file — those are pinned separately in the `Manifest`. (The cache *key* combines
  `{canonical_query, connector_version, snapshot_version, serializer_version}`
  per PRD §7.2, but that is a separate, distinct hash from this logical-record
  digest.)

### B.10 Stability obligations

- Any change to this spec is a **breaking serializer change** and MUST bump
  `SerializerCodec.SerializerVersion`; old manifests continue to verify against
  the vendored older serializer (PRD §6.1 — `verify` runs vendored pinned code).
- The Stage-0 implementation MUST ship an **exhaustive property-test suite**
  proving: order-independence of input record order; NFC idempotence; float
  round-trip canonicality; the missing/null/empty/integer-zero distinctions; and
  golden-vector stability (a fixed input → a fixed, checked-in hash). This suite
  being 100% green is the gate that unlocks all parallelism (BUILD_ROADMAP Stage
  0).
