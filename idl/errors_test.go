package idl

import (
	"errors"
	"fmt"
	"testing"

	"github.com/pinakes/pinakes/engine/resolver"
)

// allResolverSentinels is the COMPLETE set of sentinel errors the resolver/verify
// path can return (engine/resolver/errors.go). The IDL error model MUST translate
// every one to a non-zero, distinct code. If a new sentinel is added to the
// resolver without a translation, this list (kept in lockstep with errors.go) plus
// TestTranslateCoversEverySentinel catches it.
var allResolverSentinels = []error{
	resolver.ErrUnknownSource,
	resolver.ErrSnapshotNotFound,
	resolver.ErrManifestNil,
	resolver.ErrNotReproducible,
	resolver.ErrNoSources,
	resolver.ErrMultiSourceUnsupported,
	resolver.ErrImmatureSource,
	resolver.ErrUnpinnedSource,
	resolver.ErrEngineMismatch,
	resolver.ErrSpecDrift,
	resolver.ErrFilterDrift,
	resolver.ErrSerializerDrift,
	resolver.ErrSchemaDrift,
	resolver.ErrGraphDrift,
	resolver.ErrProvenanceDrift,
	resolver.ErrManifestSchemaDrift,
	resolver.ErrQuerySnapshotMismatch,
	resolver.ErrCompletenessDrift,
	resolver.ErrServedFromDrift,
	resolver.ErrLicenseDrift,
	resolver.ErrManifestDrift,
	resolver.ErrHashMismatch,
}

// TestTranslateCoversEverySentinel asserts every resolver/verify sentinel
// translates to a non-empty, non-Internal IDL code (a real mapping, not the
// fallback). This is the core guarantee of the error model: no engine refusal
// leaks as INTERNAL.
func TestTranslateCoversEverySentinel(t *testing.T) {
	for _, sentinel := range allResolverSentinels {
		e := Translate(sentinel)
		if e.Code == "" {
			t.Errorf("Translate(%v) returned empty code", sentinel)
		}
		if e.Code == CodeInternal {
			t.Errorf("Translate(%v) fell through to CodeInternal (no specific mapping)", sentinel)
		}
	}
}

// TestTranslateSentinelCodesDistinct asserts each sentinel maps to a UNIQUE code,
// so two different refusals are never collapsed to one (which would hide which
// invariant failed).
func TestTranslateSentinelCodesDistinct(t *testing.T) {
	seen := map[Code]error{}
	for _, sentinel := range allResolverSentinels {
		c := Translate(sentinel).Code
		if prev, dup := seen[c]; dup {
			t.Errorf("code %q is shared by %v and %v", c, prev, sentinel)
		}
		seen[c] = sentinel
	}
}

// TestTranslateMatchesTranslationsTable asserts every entry in the production
// translations table is one of the listed sentinels and vice versa, so the table
// and the resolver's sentinel set cannot silently diverge.
func TestTranslateMatchesTranslationsTable(t *testing.T) {
	if len(translations) != len(allResolverSentinels) {
		t.Fatalf("translations table has %d entries, sentinel list has %d — they must match exactly",
			len(translations), len(allResolverSentinels))
	}
	tableSet := map[error]Code{}
	for _, tr := range translations {
		tableSet[tr.sentinel] = tr.code
	}
	for _, sentinel := range allResolverSentinels {
		if _, ok := tableSet[sentinel]; !ok {
			t.Errorf("sentinel %v is not in the translations table", sentinel)
		}
	}
}

// TestTranslatePreservesWrappedSentinel asserts a sentinel wrapped with %w (as the
// resolver does, e.g. fmt.Errorf("%w: %q", ErrUnknownSource, id)) still translates
// to the sentinel's code and that errors.Is survives translation through Unwrap.
func TestTranslatePreservesWrappedSentinel(t *testing.T) {
	wrapped := fmt.Errorf("%w: %q", resolver.ErrUnknownSource, "ensembl")
	e := Translate(wrapped)
	if e.Code != CodeUnknownSource {
		t.Fatalf("Translate(wrapped ErrUnknownSource) = %q, want %q", e.Code, CodeUnknownSource)
	}
	if !errors.Is(e, resolver.ErrUnknownSource) {
		t.Fatal("errors.Is(translated, ErrUnknownSource) is false — Unwrap chain broken")
	}
}

// TestTranslateNilIsTotal asserts Translate(nil) returns a sane default rather than
// panicking or returning an empty code.
func TestTranslateNilIsTotal(t *testing.T) {
	e := Translate(nil)
	if e.Code != CodeInternal {
		t.Fatalf("Translate(nil) = %q, want %q", e.Code, CodeInternal)
	}
}

// TestTranslateUnknownErrorIsInternal asserts an unrecognized error falls back to
// CodeInternal with its message preserved, so Translate is total.
func TestTranslateUnknownErrorIsInternal(t *testing.T) {
	e := Translate(errors.New("some unmapped error"))
	if e.Code != CodeInternal {
		t.Fatalf("Translate(unknown) = %q, want %q", e.Code, CodeInternal)
	}
	if e.Message != "some unmapped error" {
		t.Fatalf("Translate(unknown).Message = %q, want it preserved", e.Message)
	}
}

// TestTranslatePassthroughIdlError asserts an already-constructed idl.Error (e.g. a
// local validation refusal) passes through Translate unchanged, so the validate-vs-
// catalog step's BAD_ENUM/UNKNOWN_FIELD/INVALID_FILTER codes are preserved.
func TestTranslatePassthroughIdlError(t *testing.T) {
	for _, c := range []Code{CodeBadEnum, CodeUnknownField, CodeInvalidFilter} {
		orig := NewValidationError(c, "field x bad")
		got := Translate(orig)
		if got.Code != c {
			t.Errorf("Translate(local %q) = %q, want passthrough", c, got.Code)
		}
		if got.Message != "field x bad" {
			t.Errorf("Translate(local %q) lost message: %q", c, got.Message)
		}
	}
}

// TestErrorImplementsError asserts idl.Error satisfies the error interface and
// renders code+message.
func TestErrorImplementsError(t *testing.T) {
	var err error = Error{Code: CodeHashMismatch, Message: "boom"}
	if err.Error() != "HASH_MISMATCH: boom" {
		t.Fatalf("Error() = %q", err.Error())
	}
	bare := Error{Code: CodeNoSources}
	if bare.Error() != "NO_SOURCES" {
		t.Fatalf("bare Error() = %q", bare.Error())
	}
}
