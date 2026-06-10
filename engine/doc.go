// Package engine is the core resolver library shared by the CLI, MCP, and REST
// surfaces (PRD section 8.1). It parses a NormalizedQuery, plans source calls,
// applies encoded filter semantics, enforces complete-or-fail with count
// reconciliation, computes the canonical logical-record digest, and assembles
// the result plus manifest.
//
// The FROZEN contract types every component is built against live in the
// subpackage engine/contract. The canonical serializer + logical-record hasher,
// the snapshot store, the resolver, the Governor implementation, the identifier
// graph, and the manifest/verify service are authored in Stage 0 against those
// frozen types (BUILD_ROADMAP Stage 0).
//
// This is a placeholder so the package tree compiles.
package engine
