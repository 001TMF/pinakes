// Package idl holds the single source-of-truth interface-definition language
// from which the three surfaces — CLI flags, MCP tool JSON Schema, and the
// OpenAPI 3.1 spec — are generated, with a hard parity conformance test in CI
// (PRD section 9.1).
//
// FROZEN CONTRACT. Together with package engine/contract and
// schema/manifest.schema.json, the IDL is read-only contract code: connector
// worktrees must never edit it (see CONTRACTS.md, FREEZE POLICY). All interface
// changes route through the single platform agent.
//
// # What this package IS (the frozen contract)
//
// This package is the FROZEN registry the three surfaces are generated from. It
// is built ON TOP of the already-frozen engine/contract types and drives the
// already-built engine/resolver (Resolve/Verify). It contains:
//
//   - spec.go — the Verb enum (the eight verbs: catalog, search, get, resolve,
//     estimate, export, jobs, verify), the VerbSpec, and the Registry
//     (NewRegistry / Spec / Verbs) wiring each verb to its request/response types,
//     its applicable error set, and its per-surface names. idl.Version is pinned
//     to contract.ManifestSchemaVersion (they move together).
//   - requests.go / responses.go — the HAND-WRITTEN, explicit request/response
//     structs per verb, with a docstring on every field tying it to the
//     engine/contract type it maps to (NormalizedQuery for search/get/resolve/
//     estimate; Manifest + records for results; SemanticsSpec.Fields + maturity/
//     license for catalog). They are reflection-free by design (the design's risk
//     note) and serializer-stable (no order-significant maps).
//   - errors.go — the IDL error Code enum and Translate, which maps EVERY
//     resolver/verify sentinel (engine/resolver/errors.go) to a stable code, plus
//     the local-validation codes (BAD_ENUM / UNKNOWN_FIELD / INVALID_FILTER).
//     Translate is total: nil/unmapped -> CodeInternal.
//   - seam.go — the ResolverProvider interface (yields a *resolver.Resolver built
//     from connector specs + Governor + snapshot store + idgraph + engine version)
//     and the documented SurfaceHandler five-step pattern (parse -> validate-vs-
//     catalog -> coerce to NormalizedQuery -> Resolve/Verify -> translate + render).
//     INTERFACE/DOC ONLY — no concrete provider lives here.
//   - the PARITY ANCHOR — Registry.CanonicalJSON, a deterministic JSON
//     serialization of the registry STRUCTURE (verbs + per-verb request/response
//     field names + error codes + per-surface names), pinned by the checked-in
//     golden testdata/registry.golden.json and asserted byte-identical by the
//     tests, so any drift in the contract is caught from day one. Regenerate the
//     golden deliberately with PINAKES_REGEN_GOLDEN=1.
//
// # What this package is NOT (the SURFACES TRACK, deferred)
//
// The code generators, the generated CLI/MCP/REST code and surface handlers, and
// the CROSS-SURFACE parity test are the SURFACES TRACK. They are built LATER,
// against THIS frozen IDL, and are NOT in this package:
//
//   - idl/gen — the deterministic CLI / MCP / OpenAPI code generators (TODO:
//     surfaces track). They read this Registry and emit cli/, mcp/, api/ code.
//   - cli/, mcp/, api/ generated code + per-verb handlers (TODO: surfaces track).
//     Handlers implement the SurfaceHandler five-step pattern over a concrete
//     ResolverProvider.
//   - the cross-surface parity test that regenerates all three surfaces and
//     asserts they match (TODO: surfaces track). The contract-level anchor here
//     (CanonicalJSON + golden) is its foundation: the surfaces parity test asserts
//     the generated surfaces match THIS registry.
//
// The concrete ResolverProvider (loading connectors.Spec from disk, building the
// Governor / snapshot store / idgraph) is also surfaces-track work.
package idl
