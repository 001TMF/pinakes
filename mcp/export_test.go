package mcp

// This file exposes package internals to the external mcp_test package, the
// idiomatic Go pattern for testing unexported state without widening the public
// API. It compiles only under `go test`.

// GenToolsForTest returns the embedded gen_tools.json bytes so a test can assert
// the advertised tool schemas stay in parity with the idl request structs the
// surface decodes into. It is test-only (export_test.go) and not part of the
// package's public surface.
func GenToolsForTest() []byte { return genTools }
