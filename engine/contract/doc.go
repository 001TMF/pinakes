// Package contract defines the FROZEN core types that every connector and
// engine component is built against. It is the single canonical contract
// package the whole repository imports — nothing else may redefine these types.
//
// # Freeze policy
//
// This package, together with the IDL in package idl and the JSON Schema in
// schema/manifest.schema.json, is read-only contract code. Connector worktrees
// must never edit it. CI rejects any connector PR that touches engine/ or idl/
// (DECISIONS F8; BUILD_ROADMAP section 1). All interface changes route through
// the single platform agent. See CONTRACTS.md for the full freeze policy and
// the canonical-serialization digest spec that package engine implements
// against these types.
//
// # The determinism spine
//
// Pinakes's entire value is determinism-correctness: the same query returns
// byte-identical normalized logical records every time, retrieval is
// complete-or-fails-loudly, and every result ships a re-runnable provenance
// manifest. The types here encode that contract directly:
//
//   - MaturityLevel scopes the determinism claim per source (L0..L3).
//   - ServedFrom records where bytes came from; determinism is claimable ONLY
//     for a pinned snapshot.
//   - Completeness carries the complete-or-fail invariant: Complete is only ever
//     emitted with a reconciled count.
//   - NormalizedRecords keeps the source-native record alongside the normalized
//     view and the mandatory assembly / ontology-version / unit / ambiguity
//     fields.
//   - Manifest pins everything needed to re-run verify(): engine version,
//     connector-spec version, filter-logic hash, serializer/codec params, source
//     snapshot version(s), the logical-record SHA-256, completeness, served_from,
//     and per-source license/attribution.
//
// The reproducibility anchor is a SHA-256 over the canonical NDJSON logical
// record set — NOT over the Parquet bytes, which are a derived, non-byte-stable
// artifact (the frozen serialization rule; see CONTRACTS.md).
//
// # Connector determinism contract (the shared rule)
//
// This is the single canonical statement of the three invariants every
// connector implements. Connector package headers point here instead of
// restating it; their headers carry ONLY this source's specific deltas.
//
//  1. HASH PURITY. The logical-record hash depends ONLY on the normalized Raw
//     bytes — the verbatim per-record source body plus the deterministic
//     per-record SourceAccession that Normalize projects from it. Everything
//     transient is EXCLUDED from the hash: pagination cursors / next-page tokens,
//     Link / X-Total-* / any response headers, wall-clock time, backoff/Retry-
//     After sleep durations, retry counts, and Go map iteration order. The
//     set-level SourceVersion is baked into the content-addressed snapshot
//     payload — so it is ATTESTED by Verify — but is NOT part of the per-record
//     logical hash. Verify reloads the exact stored Raw bytes and re-runs
//     Normalize to re-derive the same hash and manifest; this only holds because
//     every hash-/version-moving value was frozen into the snapshot.
//
//  2. COMPLETE-OR-FAIL. Retrieval reconciles the fetched record count against an
//     authoritative source total. A reconciled match yields Completeness.Complete;
//     any shortfall, or an authoritative total that mutates mid-walk (e.g. a
//     release lands under the walk), downgrades to BestEffort rather than
//     silently returning a partial set. Complete is never emitted without a
//     reconciled count.
//
//  3. IMPOSED DETERMINISTIC SORT. Where the source exposes no stable order, the
//     connector imposes one so the walk and the emitted record order are
//     reproducible — forced server-side (e.g. order_by/sort= on the query) when
//     the source supports it, else applied client-side over a Raw-derived key
//     before any per-record fetch. Normalize likewise sorts every emitted slice
//     by a Raw-derived key and reads no clock and no map order.
//
// Corollary seams shared by all connectors: the injected httpDoer is the ONLY
// transport seam (rate limiting lives in the Governor, never the transport, so
// the backoff sleep stays off the hash path); and FilterSemantics.Hash is taken
// over an ORDERED rule slice, never a Go map.
package contract
