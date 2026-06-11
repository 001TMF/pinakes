// Package resolver is the reproducibility KEYSTONE of the Pinakes engine: it is
// the pure orchestration layer that composes the already-frozen, already-tested
// engine pieces — the Connector contract, the Governor, the canonical serializer
// (canon), the content-addressed snapshot store, and the versioned identifier
// graph (idgraph) — into the two operations the determinism promise rests on
// (PRD sections 6.1, 6.2, 6.3, 8.2):
//
//	Resolve(query)   -> (NormalizedRecords, Manifest, error)
//	Verify(manifest) -> error
//
// The resolver REDESIGNS none of those layers; it drives them. Every invariant
// (complete-or-fail, the reproducible flag, determinism-claimable serving, the
// canonical digest) is enforced by the contract constructors the resolver calls,
// not re-implemented here.
//
// # The non-circularity discipline (the whole point of Verify)
//
// A naive verify() that reloads the stored NDJSON and re-hashes it proves
// nothing — it is a tautology over its own output. Verify instead RE-DERIVES the
// logical-record hash from the RAW, source-native RecordSet:
//
//  1. Resolve, when a result is determinism-capable, materializes the RAW
//     RecordSet (exactly what the upstream returned, before normalization) into
//     the content-addressed snapshot store. The snapshot's version is the content
//     hash of that raw payload, so it is reproducible by construction.
//  2. The logical-record hash that anchors the manifest is computed over
//     Normalize(RAW), where RAW is read back through the store's round-trip — so
//     it is byte-identical to what Verify will see.
//  3. Verify reloads the pinned RAW RecordSet, RE-RUNS Connector.Normalize, and
//     RE-COMPUTES the canonical hash, then compares to the manifest anchor. The
//     Normalize+hash chain is re-executed, never assumed.
//
// Because both Resolve and Verify normalize the bytes as read back from the
// content-addressed store, the hash is invariant to any serialization-fidelity
// gap: the store preserves the raw payload byte-for-byte, and Normalize and
// canon.Hash are total and deterministic.
//
// Verify does not stop at the hash: it re-derives the ENTIRE canonical manifest
// from trusted inputs (the pinned raw snapshot, the registered source, this
// engine) and compares every DERIVED field — completeness, served-from,
// provenance, license, schema/version pins — so no metadata outside the hash is a
// silent tamper vector. The one field it cannot re-derive is the caller's
// recorded Query: a data snapshot does not encode the request that produced it,
// so only the load-bearing Query.SnapshotVersion is verified. A passing Verify
// attests that re-issuing the query against the pinned snapshot reproduces the
// records and the derived manifest exactly — not that the recorded request text
// is the original.
//
// # Serving modes and honesty
//
// The serving mode decides whether a determinism claim is even possible
// (contract.ServedFrom.DeterminismClaimable), and the contract's SetReproducible
// is the SOLE authority for the reproducible flag. The resolver only ever
// materializes (and thus only ever claims determinism) when ALL hold: the source
// is L2+ (contract.MaturityLevel.DeterminismClaimable), the retrieval reconciled
// Complete (contract.Completeness.IsComplete), and the source's license permits a
// materialized snapshot and is not gated pass-through. A "latest" query, an L0/L1
// source, a best-effort/partial result, or a redirect-only/gated source is served
// live and is honestly stamped reproducible:false.
//
// # Layering
//
// The resolver depends only on engine packages and the frozen contract
// (contract, canon, snapshot, idgraph) and holds a *contract.Governor — the exact
// type Connector.Retrieve consumes. It NEVER imports the connectors package: the
// per-source metadata it needs beyond the bare Connector interface (maturity,
// license, connector-spec version) is supplied by the wiring layer as a Source
// registry entry, so the engine core does not depend on its plugins.
//
// Multi-source join orchestration (fail-closed Partial with resume cursors,
// per-source completeness aggregation) and record-level idgraph edge resolution
// for the `resolve` verb are deferred to Stage 1+; this package implements the
// single-source keystone end to end.
package resolver
