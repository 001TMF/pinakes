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
// Provenir's entire value is determinism-correctness: the same query returns
// byte-identical normalized logical records every time, retrieval is
// complete-or-fails-loudly, and every result ships a re-runnable provenance
// manifest (PRD sections 1, 6). The types here encode that contract directly:
//
//   - MaturityLevel scopes the determinism claim per source (L0..L3).
//   - ServedFrom records where bytes came from; determinism is claimable ONLY
//     for a pinned snapshot.
//   - Completeness carries the complete-or-fail invariant: Complete is only ever
//     emitted with a reconciled count.
//   - NormalizedRecords keeps the source-native record alongside the normalized
//     view and the mandatory assembly / ontology-version / unit / ambiguity
//     fields (PRD section 7.4).
//   - Manifest pins everything needed to re-run verify(): engine version,
//     connector-spec version, filter-logic hash, serializer/codec params, source
//     snapshot version(s), the logical-record SHA-256, completeness, served_from,
//     and per-source license/attribution (PRD section 6.1).
//
// The reproducibility anchor is a SHA-256 over the canonical NDJSON logical
// record set — NOT over the Parquet bytes, which are a derived, non-byte-stable
// artifact (PRD section 6.1; Build Handoff invariant 2).
package contract
