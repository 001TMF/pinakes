// Package provider is the concrete idl.ResolverProvider: the single place the
// frozen connector specs, the typed connector plugins, the rate Governor, the
// snapshot store, and the engine version are assembled into ONE
// *resolver.Resolver that every surface (CLI, MCP, REST) runs against.
//
// It lives under surface/ (NOT engine/) on purpose: the engine core's documented
// invariant is that it never imports the connectors package (engine/resolver/
// resolver.go). This package is the one allowed to import all 10 connector
// packages and the connectors spec loader, so the engine core stays connector-
// agnostic while the surfaces share a single, drift-free engine construction.
package provider

// EngineVersion is the single pinned engine-version token stamped into every
// manifest the resolver produces and re-checked at Verify (a manifest is only
// verified against the exact engine that built it). Bumping it is a deliberate
// act that invalidates every previously issued manifest via the resolver's
// engine-mismatch check, so it changes only when the engine's reproducibility-
// relevant behavior changes.
const EngineVersion = "pinakes/0.1.0"
