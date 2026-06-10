// Package connectors holds the declarative connector specs and their typed
// plugins — one <source>.yaml plus <source>_plugin.go per source (PRD section
// 7.1; Build Handoff section 6.2). Each plugin implements the frozen
// contract.Connector interface from package engine/contract.
//
// This package also defines the connector-spec SCHEMA — the Go struct (with yaml
// tags) that a <source>.yaml deserializes into, plus its Validate method. The
// spec struct is part of the frozen contract surface: connectors fill it in,
// they do not change its shape (see CONTRACTS.md, FREEZE POLICY).
//
// The reference and breadth connectors themselves are authored in Stages 1 and 3
// (BUILD_ROADMAP). This package currently carries only the frozen Spec schema.
package connectors
