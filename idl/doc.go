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
// This is a placeholder so the package tree compiles. The verb set and request/
// response shapes are filled in during Stage 2 (Surfaces); they are built on
// top of the already-frozen core types in package engine/contract.
package idl
