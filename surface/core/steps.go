package core

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/idl"
)

// validateVsCatalog is step 2 of the five-step pattern: it checks every filter a
// surface received against the source's published filter schema
// (SemanticsSpec.Fields, the seam's catalog view), BEFORE any NormalizedQuery is
// coerced or any engine call is made (seam.go; PRD section 9.3). It is a PURE
// function over the catalog entry — ZERO engine calls — so a malformed query is
// refused locally and never reaches upstream.
//
// Per FilterInput, in order:
//
//   - Field absent from entry.Semantics.Fields          -> CodeUnknownField
//   - Operator not in the field's Operators set         -> CodeInvalidFilter
//   - Value outside a closed Enum (when Enum is present) -> CodeBadEnum
//   - Value unparseable to the field's Type              -> CodeInvalidFilter
//
// Errors are constructed with idl.NewValidationError so they pass through
// idl.Translate unchanged (errors.go) and render with the same Code on every
// surface. The first failing filter short-circuits; the message names the field so
// the agent can fix the exact predicate.
func validateVsCatalog(entry idl.SourceCatalogEntry, filters []idl.FilterInput) error {
	for _, f := range filters {
		field, ok := lookupField(entry.Semantics.Fields, f.Field)
		if !ok {
			return idl.NewValidationError(idl.CodeUnknownField,
				fmt.Sprintf("unknown field %q for source %q", f.Field, entry.SourceID))
		}
		if !operatorAllowed(field, f.Operator) {
			return idl.NewValidationError(idl.CodeInvalidFilter,
				fmt.Sprintf("operator %q not permitted on field %q (allowed: %v)", f.Operator, field.Name, field.Operators))
		}
		if len(field.Enum) > 0 && !enumAllowed(field, f.Value) {
			return idl.NewValidationError(idl.CodeBadEnum,
				fmt.Sprintf("value %q outside the closed enum for field %q (allowed: %v)", f.Value, field.Name, field.Enum))
		}
		if err := valueParses(field, f.Value); err != nil {
			return idl.NewValidationError(idl.CodeInvalidFilter,
				fmt.Sprintf("value %q does not parse to type %q for field %q: %v", f.Value, field.Type, field.Name, err))
		}
	}
	return nil
}

// validateIDs rejects an id list containing an empty or blank element. The
// empty-LIST case is each id-driven verb's own required-field rule (handler.go); this
// guards element emptiness, which is a caller typo or an unfilled template slot. A
// blank id is refused locally as INVALID_FILTER — before any engine call — instead of
// becoming an opaque downstream miss. Shared here so every surface inherits it (parity).
func validateIDs(ids []string) error {
	for i, id := range ids {
		if strings.TrimSpace(id) == "" {
			return idl.NewValidationError(idl.CodeInvalidFilter,
				fmt.Sprintf("ids[%d] is empty — every id must be a non-empty value", i))
		}
	}
	return nil
}

// validateLimit rejects a negative record limit. NormalizedQuery.Limit is "0 =
// unbounded" (requests.go), so a negative value is meaningless and a caller mistake;
// it is refused locally as INVALID_FILTER rather than silently coerced or passed to a
// connector. Shared here so every surface inherits it (parity).
func validateLimit(limit int64) error {
	if limit < 0 {
		return idl.NewValidationError(idl.CodeInvalidFilter,
			fmt.Sprintf("limit must not be negative (got %d; 0 means unbounded)", limit))
	}
	return nil
}

// lookupField finds the SemanticField named name in fields (ordered slice; the
// frozen contract carries no maps, so a linear scan preserves serializer
// stability). It returns the field and whether it was found.
func lookupField(fields []contract.SemanticField, name string) (contract.SemanticField, bool) {
	for _, f := range fields {
		if f.Name == name {
			return f, true
		}
	}
	return contract.SemanticField{}, false
}

// operatorAllowed reports whether op is in the field's permitted Operators set. A
// field that declares no Operators permits none (a filter on it is INVALID_FILTER).
func operatorAllowed(field contract.SemanticField, op string) bool {
	for _, o := range field.Operators {
		if o == op {
			return true
		}
	}
	return false
}

// enumAllowed reports whether value is in the field's closed Enum set. Only called
// when the field declares a non-empty Enum.
func enumAllowed(field contract.SemanticField, value string) bool {
	for _, e := range field.Enum {
		if e == value {
			return true
		}
	}
	return false
}

// valueParses checks the string-encoded filter value parses to the field's
// JSON-Schema-compatible Type. The catalog keeps values as strings (the connector
// interprets them), so this is a local, conservative parse check only: "string"
// and any unknown/empty type accept anything; "integer", "number", and "boolean"
// must parse. Enum membership (already checked) supersedes the type check for enum
// fields, but a typed-and-enumerated value still must parse to its type.
func valueParses(field contract.SemanticField, value string) error {
	switch field.Type {
	case "integer":
		if _, err := strconv.ParseInt(value, 10, 64); err != nil {
			return err
		}
	case "number":
		if _, err := strconv.ParseFloat(value, 64); err != nil {
			return err
		}
	case "boolean":
		if _, err := strconv.ParseBool(value); err != nil {
			return err
		}
	}
	return nil
}
