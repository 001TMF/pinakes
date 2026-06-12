package core

import (
	"net/http"

	"github.com/pinakes/pinakes/idl"
)

// StatusFor maps a stable idl.Code to the HTTP status the REST surface renders. It
// is owned HERE (Foundation), not in the REST surface, so REST cannot drift from a
// hand-maintained copy; it is golden-tested alongside the OpenAPI error responses
// (plan section 4, minimal-machinery REST-status mitigation). The MCP and CLI
// surfaces render the Code itself unchanged; only REST needs a numeric status.
//
// The mapping, by band (idl/errors.go):
//
//   - LOCAL VALIDATION (BAD_ENUM / UNKNOWN_FIELD / INVALID_FILTER) -> 400 Bad
//     Request: the caller's filter is malformed, caught before any engine call.
//   - UNKNOWN_SOURCE / SNAPSHOT_NOT_FOUND -> 404 Not Found: a named source or
//     pinned snapshot does not exist.
//   - every DRIFT / verify-refusal code (the manifest does not reproduce, or a
//     determinism precondition fails) -> 422 Unprocessable Entity: the request was
//     well-formed but the engine refuses to attest it.
//   - INTERNAL (and any unmapped/zero Code) -> 500 Internal Server Error: the
//     fallback so StatusFor is TOTAL, mirroring idl.Translate's totality.
//
// statusByCode is exhaustive over the non-fallback idl.Code values; a code added to
// idl without a row here resolves to 500 via the default, and the golden test
// catches the omission.
var statusByCode = map[idl.Code]int{
	// Local validation -> 400.
	idl.CodeBadEnum:       http.StatusBadRequest,
	idl.CodeUnknownField:  http.StatusBadRequest,
	idl.CodeInvalidFilter: http.StatusBadRequest,

	// Connector caller-refusal: a well-formed query the source cannot satisfy as
	// posed (a missing required co-filter, an oversize window). Caller-fixable, so a
	// 4xx — 422, since the request parsed but is semantically unprocessable — NEVER a
	// 500 (which would tell an agent to retry a permanently-bad query).
	idl.CodeUnsatisfiableQuery: http.StatusUnprocessableEntity,

	// Missing source / snapshot -> 404.
	idl.CodeUnknownSource:    http.StatusNotFound,
	idl.CodeSnapshotNotFound: http.StatusNotFound,

	// Verify refusals and determinism-precondition / drift codes -> 422.
	idl.CodeManifestNil:            http.StatusUnprocessableEntity,
	idl.CodeNotReproducible:        http.StatusUnprocessableEntity,
	idl.CodeNoSources:              http.StatusUnprocessableEntity,
	idl.CodeMultiSourceUnsupported: http.StatusUnprocessableEntity,
	idl.CodeImmatureSource:         http.StatusUnprocessableEntity,
	idl.CodeUnpinnedSource:         http.StatusUnprocessableEntity,
	idl.CodeEngineMismatch:         http.StatusUnprocessableEntity,
	idl.CodeSpecDrift:              http.StatusUnprocessableEntity,
	idl.CodeFilterDrift:            http.StatusUnprocessableEntity,
	idl.CodeSerializerDrift:        http.StatusUnprocessableEntity,
	idl.CodeSchemaDrift:            http.StatusUnprocessableEntity,
	idl.CodeGraphDrift:             http.StatusUnprocessableEntity,
	idl.CodeProvenanceDrift:        http.StatusUnprocessableEntity,
	idl.CodeManifestSchemaDrift:    http.StatusUnprocessableEntity,
	idl.CodeQuerySnapshotMismatch:  http.StatusUnprocessableEntity,
	idl.CodeCompletenessDrift:      http.StatusUnprocessableEntity,
	idl.CodeServedFromDrift:        http.StatusUnprocessableEntity,
	idl.CodeLicenseDrift:           http.StatusUnprocessableEntity,
	idl.CodeManifestDrift:          http.StatusUnprocessableEntity,
	idl.CodeHashMismatch:           http.StatusUnprocessableEntity,

	// Fallback -> 500.
	idl.CodeInternal: http.StatusInternalServerError,
}

// StatusFor returns the HTTP status for code, defaulting to 500 for the fallback
// CodeInternal and any code not in the table, so the function is TOTAL.
func StatusFor(code idl.Code) int {
	if s, ok := statusByCode[code]; ok {
		return s
	}
	return http.StatusInternalServerError
}
