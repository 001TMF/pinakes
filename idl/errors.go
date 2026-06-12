package idl

import (
	"errors"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
)

// Code is the stable, surface-independent IDL error code. It is the single
// vocabulary the CLI, MCP, and REST surfaces all render: the same engine
// condition produces the same Code on every surface, so an agent that learns one
// surface's error model has learned all three (PRD section 9.6). The string forms
// are FROZEN — they are part of the IDL contract and the parity golden — so a
// renamed code is a breaking change that the golden test catches.
//
// Codes fall into three bands:
//
//   - LOCAL VALIDATION (caught before any resolver call, by the surface handler's
//     validate-vs-catalog step): BadEnum, UnknownField, InvalidFilter. These are
//     raised from the per-source SemanticsSpec.Fields schema, NOT from a resolver
//     sentinel, so a malformed query never reaches upstream.
//   - ENGINE REFUSALS (translated from a resolver/verify sentinel): every
//     resolver.Err* in engine/resolver/errors.go maps to exactly one Code here.
//   - FALLBACK: Internal for an unrecognized/nil error, so Translate is total.
type Code string

// Local-validation codes. These are produced by the surface handler's
// validate-vs-catalog step (the per-source SemanticsSpec.Fields schema), BEFORE a
// NormalizedQuery is ever coerced or a resolver call is made. They have no
// resolver sentinel because they never reach the engine.
const (
	// CodeBadEnum is a filter value outside a field's closed Enum set
	// (SemanticField.Enum). Raised locally (PRD section 9.3).
	CodeBadEnum Code = "BAD_ENUM"

	// CodeUnknownField is a filter naming a field absent from the source's
	// SemanticsSpec.Fields. Raised locally (PRD section 9.3).
	CodeUnknownField Code = "UNKNOWN_FIELD"

	// CodeInvalidFilter is a structurally invalid filter: an operator the field
	// does not permit (SemanticField.Operators), a value that does not parse to
	// the field's Type, or a malformed predicate. Raised locally (PRD section 9.3).
	CodeInvalidFilter Code = "INVALID_FILTER"
)

// Connector caller-refusal code. This is a fourth, narrow band between local
// validation and engine refusal: a CALLER-fixable query a connector rejects DURING
// planning/retrieval because it violates a source-specific rule the generic catalog
// schema cannot express (so validate-vs-catalog passes, but the source still cannot
// satisfy the query as posed). It is translated from contract.ErrUnsatisfiableQuery
// and, like the local-validation band, maps to a 4xx — never a 500.
const (
	// CodeUnsatisfiableQuery <- contract.ErrUnsatisfiableQuery. A well-formed query a
	// source cannot satisfy as posed (e.g. a missing required co-filter, an oversize
	// region window). Caller-fixable; the message carries the source-specific reason.
	// Maps to HTTP 422 (StatusFor) — the difference between an agent self-correcting
	// and retrying a permanently-bad query forever.
	CodeUnsatisfiableQuery Code = "UNSATISFIABLE_QUERY"
)

// Engine-refusal codes. Each is the translation target of exactly one resolver
// or verify sentinel (engine/resolver/errors.go). The mapping is enumerated in
// translations below and asserted total by errors_test.go.
const (
	// CodeUnknownSource <- resolver.ErrUnknownSource. The query/manifest names a
	// source id absent from the registry.
	CodeUnknownSource Code = "UNKNOWN_SOURCE"

	// CodeSnapshotNotFound <- resolver.ErrSnapshotNotFound. A pinned snapshot
	// version is not in the store.
	CodeSnapshotNotFound Code = "SNAPSHOT_NOT_FOUND"

	// CodeManifestNil <- resolver.ErrManifestNil. Verify was handed a nil manifest.
	CodeManifestNil Code = "MANIFEST_NIL"

	// CodeNotReproducible <- resolver.ErrNotReproducible. The manifest never
	// claimed reproducibility, so there is nothing for Verify to prove.
	CodeNotReproducible Code = "NOT_REPRODUCIBLE"

	// CodeNoSources <- resolver.ErrNoSources. The manifest carries no sources.
	CodeNoSources Code = "NO_SOURCES"

	// CodeMultiSourceUnsupported <- resolver.ErrMultiSourceUnsupported. Verify of a
	// multi-source manifest is deferred; the engine refuses rather than verify only
	// the first source.
	CodeMultiSourceUnsupported Code = "MULTI_SOURCE_UNSUPPORTED"

	// CodeImmatureSource <- resolver.ErrImmatureSource. A source's maturity is
	// below L2, so determinism is not claimable.
	CodeImmatureSource Code = "IMMATURE_SOURCE"

	// CodeUnpinnedSource <- resolver.ErrUnpinnedSource. A source's snapshot version
	// is empty or the reserved "latest" — not pinned.
	CodeUnpinnedSource Code = "UNPINNED_SOURCE"

	// CodeEngineMismatch <- resolver.ErrEngineMismatch. The manifest's engine
	// version does not match this engine.
	CodeEngineMismatch Code = "ENGINE_MISMATCH"

	// CodeSpecDrift <- resolver.ErrSpecDrift. The registered connector spec version
	// no longer matches the manifest.
	CodeSpecDrift Code = "SPEC_DRIFT"

	// CodeFilterDrift <- resolver.ErrFilterDrift. The connector's filter-semantics
	// hash no longer matches the manifest's FilterLogicHash.
	CodeFilterDrift Code = "FILTER_DRIFT"

	// CodeSerializerDrift <- resolver.ErrSerializerDrift. The engine's canonical
	// serializer version no longer matches the manifest's serializer version.
	CodeSerializerDrift Code = "SERIALIZER_DRIFT"

	// CodeSchemaDrift <- resolver.ErrSchemaDrift. The re-derived normalized-schema
	// version no longer matches the manifest's SchemaVersion.
	CodeSchemaDrift Code = "SCHEMA_DRIFT"

	// CodeGraphDrift <- resolver.ErrGraphDrift. The manifest pins an
	// identifier-graph version the resolver's current graph does not match.
	CodeGraphDrift Code = "GRAPH_DRIFT"

	// CodeProvenanceDrift <- resolver.ErrProvenanceDrift. The re-derived set-level
	// normalization provenance does not match the manifest.
	CodeProvenanceDrift Code = "PROVENANCE_DRIFT"

	// CodeManifestSchemaDrift <- resolver.ErrManifestSchemaDrift. The manifest's
	// schema version is not the engine's frozen ManifestSchemaVersion.
	CodeManifestSchemaDrift Code = "MANIFEST_SCHEMA_DRIFT"

	// CodeQuerySnapshotMismatch <- resolver.ErrQuerySnapshotMismatch. The
	// manifest's query pin disagrees with its source's snapshot pin.
	CodeQuerySnapshotMismatch Code = "QUERY_SNAPSHOT_MISMATCH"

	// CodeCompletenessDrift <- resolver.ErrCompletenessDrift. The manifest's
	// completeness does not match what the pinned snapshot re-derives.
	CodeCompletenessDrift Code = "COMPLETENESS_DRIFT"

	// CodeServedFromDrift <- resolver.ErrServedFromDrift. The manifest's
	// served-from stamp does not match the pinned snapshot's.
	CodeServedFromDrift Code = "SERVED_FROM_DRIFT"

	// CodeLicenseDrift <- resolver.ErrLicenseDrift. The manifest's per-source
	// license/attribution does not match the registered source.
	CodeLicenseDrift Code = "LICENSE_DRIFT"

	// CodeManifestDrift <- resolver.ErrManifestDrift. The airtight backstop: a
	// re-derived manifest field differs from the presented one.
	CodeManifestDrift Code = "MANIFEST_DRIFT"

	// CodeHashMismatch <- resolver.ErrHashMismatch. The terminal refusal: the
	// re-derived logical-record hash does not equal the manifest's anchor — the
	// result does NOT reproduce.
	CodeHashMismatch Code = "HASH_MISMATCH"

	// CodeInternal is the fallback for an unrecognized or nil error. It is the only
	// Code with no fixed source condition; Translate returns it so the function is
	// total and no engine error can leak as an empty code.
	CodeInternal Code = "INTERNAL"
)

// Error is the surface-neutral error value the IDL exposes to every surface
// renderer. The surfaces map it to their own envelope (REST -> JSON body + HTTP
// status, MCP -> tool error result, CLI -> stderr text) but never invent codes.
// The Cause is the original engine error (preserved for logging and errors.Is);
// the wire-rendered form carries only Code and Message.
type Error struct {
	// Code is the stable IDL error code.
	Code Code

	// Message is a human-readable, surface-neutral description. For a translated
	// engine error it is the sentinel's own message; for a local-validation error
	// the handler supplies a field-specific message.
	Message string

	// Cause is the wrapped origin error, retained for errors.Is/As and structured
	// logging. It is nil for a locally constructed validation Error and is NOT part
	// of the wire rendering.
	Cause error
}

// Error implements the error interface so an idl.Error can flow through Go error
// plumbing unchanged.
func (e Error) Error() string {
	if e.Message != "" {
		return string(e.Code) + ": " + e.Message
	}
	return string(e.Code)
}

// Unwrap exposes the wrapped engine error so errors.Is(idlErr, resolver.ErrX)
// still works after translation.
func (e Error) Unwrap() error { return e.Cause }

// translations is the single, exhaustive map from every resolver/verify sentinel
// to its stable IDL Code. It is the authority Translate consults and the set
// errors_test.go asserts covers every sentinel in engine/resolver/errors.go with
// a non-empty code. Adding a resolver sentinel without adding it here is caught by
// that test.
var translations = []struct {
	sentinel error
	code     Code
}{
	{resolver.ErrUnknownSource, CodeUnknownSource},
	{resolver.ErrSnapshotNotFound, CodeSnapshotNotFound},
	{resolver.ErrManifestNil, CodeManifestNil},
	{resolver.ErrNotReproducible, CodeNotReproducible},
	{resolver.ErrNoSources, CodeNoSources},
	{resolver.ErrMultiSourceUnsupported, CodeMultiSourceUnsupported},
	{resolver.ErrImmatureSource, CodeImmatureSource},
	{resolver.ErrUnpinnedSource, CodeUnpinnedSource},
	{resolver.ErrEngineMismatch, CodeEngineMismatch},
	{resolver.ErrSpecDrift, CodeSpecDrift},
	{resolver.ErrFilterDrift, CodeFilterDrift},
	{resolver.ErrSerializerDrift, CodeSerializerDrift},
	{resolver.ErrSchemaDrift, CodeSchemaDrift},
	{resolver.ErrGraphDrift, CodeGraphDrift},
	{resolver.ErrProvenanceDrift, CodeProvenanceDrift},
	{resolver.ErrManifestSchemaDrift, CodeManifestSchemaDrift},
	{resolver.ErrQuerySnapshotMismatch, CodeQuerySnapshotMismatch},
	{resolver.ErrCompletenessDrift, CodeCompletenessDrift},
	{resolver.ErrServedFromDrift, CodeServedFromDrift},
	{resolver.ErrLicenseDrift, CodeLicenseDrift},
	{resolver.ErrManifestDrift, CodeManifestDrift},
	{resolver.ErrHashMismatch, CodeHashMismatch},
}

// Translate maps any error returned by resolver.Resolve / resolver.Verify (or a
// locally constructed *Error from validate-vs-catalog) into a stable IDL Error.
// It is TOTAL: a nil error returns the zero Error with CodeInternal, and any error
// matching no sentinel returns CodeInternal with the original message — no engine
// error ever leaks an empty code. errors.Is is used so a sentinel wrapped with
// %w (as the resolver does, e.g. "%w: %q") is still matched.
//
// This is the single error-model seam every surface routes through (the design's
// step-4 "translate error"); it guarantees the three surfaces emit identical codes
// for identical conditions.
func Translate(err error) Error {
	if err == nil {
		return Error{Code: CodeInternal, Message: "no error"}
	}

	// If the error is already an idl.Error (e.g. a local-validation refusal raised
	// by the handler's validate-vs-catalog step), pass it through unchanged so the
	// code and field-specific message are preserved.
	var already Error
	if errors.As(err, &already) {
		return already
	}

	// A connector caller-refusal (contract.ErrUnsatisfiableQuery, wrapped with %w):
	// the query is well-formed but unsatisfiable for this source. It is caller-fixable,
	// so it gets a distinct caller code and is matched HERE — before the
	// resolver-sentinel table — which keeps that table in exact lockstep with
	// engine/resolver/errors.go (errors_test.go asserts len/contents equality).
	if errors.Is(err, contract.ErrUnsatisfiableQuery) {
		return Error{Code: CodeUnsatisfiableQuery, Message: err.Error(), Cause: err}
	}

	for _, t := range translations {
		if errors.Is(err, t.sentinel) {
			return Error{Code: t.code, Message: err.Error(), Cause: err}
		}
	}

	return Error{Code: CodeInternal, Message: err.Error(), Cause: err}
}

// NewValidationError constructs a local-validation Error for the surface handler's
// validate-vs-catalog step (PRD section 9.3). code MUST be one of CodeBadEnum,
// CodeUnknownField, or CodeInvalidFilter; the handler supplies a field-specific
// message. The result has no Cause because it never originated from the engine.
func NewValidationError(code Code, message string) Error {
	return Error{Code: code, Message: message}
}
