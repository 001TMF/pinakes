package gen

import (
	"reflect"
	"sort"

	"github.com/pinakes/pinakes/idl"
)

// Verb is the pure, surface-neutral projection of one idl.VerbSpec that all three
// generators AND the cross-surface parity test consume. It carries the per-surface
// names, the REST route, the request/response field lists (declaration order, via
// idl.Fields — the ONE reflection path), the error code set, and the docstring. It
// holds no engine types; it is a flat view a deterministic emitter can range over.
type Verb struct {
	// Name is the stable, surface-neutral verb name (idl.VerbSpec.Name).
	Name string
	// CLIName is the CLI subcommand name (idl.VerbSpec.CLIName).
	CLIName string
	// MCPToolName is the MCP tool name (idl.VerbSpec.MCPToolName).
	MCPToolName string
	// RESTMethod is the HTTP method on the REST surface (idl.VerbSpec.RESTMethod).
	RESTMethod string
	// RESTPath is the REST route template (idl.VerbSpec.RESTPath).
	RESTPath string
	// Request is the verb's request fields in declaration order (idl.Fields over
	// the hand-written request struct).
	Request []idl.Field
	// Response is the verb's response fields in declaration order (idl.Fields over
	// the hand-written response struct).
	Response []idl.Field
	// Errors is the verb's IDL error code set as stable string codes, in
	// declaration order (idl.VerbSpec.Errors).
	Errors []string
	// Doc is the human-readable verb description (idl.VerbSpec.Doc).
	Doc string

	// requestType is the verb's request exemplar, retained so a generator can
	// reflect a field's Go kind (for JSON-schema/flag type mapping) without
	// re-deriving the field SET — that always comes from Request (idl.Fields).
	requestType any
	// responseType is the verb's response exemplar, retained for the same reason:
	// scalar response fields get a concrete OpenAPI type via reflection over it.
	responseType any
}

// VerbView projects the whole registry into the sorted []Verb the generators emit
// from. The verbs are sorted by Name so iteration over the registry's Go map (whose
// order is random) can never change the emitted bytes — exactly the discipline
// idl.CanonicalJSON uses. The field lists come from idl.Fields, so the generated
// descriptors and the parity golden describe the hand-written struct shape through
// one code path and cannot disagree about the field set.
func VerbView(reg *idl.Registry) []Verb {
	specs := reg.Verbs()
	out := make([]Verb, 0, len(specs))
	for _, s := range specs {
		out = append(out, Verb{
			Name:         s.Name,
			CLIName:      s.CLIName,
			MCPToolName:  s.MCPToolName,
			RESTMethod:   s.RESTMethod,
			RESTPath:     s.RESTPath,
			Request:      idl.Fields(s.RequestType),
			Response:     idl.Fields(s.ResponseType),
			Errors:       codeStrings(s.Errors),
			Doc:          s.Doc,
			requestType:  s.RequestType,
			responseType: s.ResponseType,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// codeStrings converts the verb's idl.Code error set to plain strings in
// declaration order, never sorted — the order is part of the contract the golden
// pins.
func codeStrings(codes []idl.Code) []string {
	out := make([]string, len(codes))
	for i, c := range codes {
		out[i] = string(c)
	}
	return out
}

// fieldKind is the abstract type bucket a request field maps to across all three
// surfaces: a JSON-schema type, a CLI flag type, and an OpenAPI type all derive
// from it. It is computed by reflecting the field's Go type on the request
// exemplar; the field SET is never re-derived here (that is idl.Fields' job).
type fieldKind int

const (
	// kindString is a Go string -> JSON "string", CLI string flag.
	kindString fieldKind = iota
	// kindInteger is a Go int64 -> JSON "integer", CLI int flag.
	kindInteger
	// kindBool is a Go bool -> JSON "boolean", CLI bool flag.
	kindBool
	// kindStringArray is a Go []string -> JSON "array" of "string".
	kindStringArray
	// kindFilterArray is a Go []idl.FilterInput -> JSON "array" of the FilterInput
	// object schema.
	kindFilterArray
	// kindBytes is a Go []byte -> JSON "string" with contentEncoding "base64"
	// (the verify verb's Manifest field).
	kindBytes
)

// kindOf reports the field bucket for the request field named goName on exemplar.
// goName is an idl.Field.Name (the Go field name), so the lookup is exact. An
// unknown field or unrecognized type defaults to kindString — the generators only
// pass fields that came from idl.Fields over the same exemplar, so this never fires
// in practice; it keeps the mapping total.
func kindOf(exemplar any, goName string) fieldKind {
	t := reflect.TypeOf(exemplar)
	if t == nil {
		return kindString
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return kindString
	}
	f, ok := t.FieldByName(goName)
	if !ok {
		return kindString
	}
	ft := f.Type
	switch ft.Kind() {
	case reflect.String:
		return kindString
	case reflect.Bool:
		return kindBool
	case reflect.Int64, reflect.Int, reflect.Int32:
		return kindInteger
	case reflect.Slice:
		switch ft.Elem().Kind() {
		case reflect.Uint8: // []byte
			return kindBytes
		case reflect.String:
			return kindStringArray
		case reflect.Struct:
			// The only struct-element slice in any request is []idl.FilterInput.
			return kindFilterArray
		default:
			return kindString
		}
	default:
		return kindString
	}
}

// responseKind is the abstract OpenAPI type bucket a RESPONSE field maps to.
// Response fields are not request primitives: they are the embedded frozen contract
// result types (pointer-to-struct like *contract.NormalizedRecords, slice-of-struct
// like []SourceSummary, *Error) plus a few scalars (string/int/bool). The request-
// oriented kindOf collapses every non-scalar to kindString, so responses need their
// own classifier.
type responseKind int

const (
	// respString is a Go string -> OpenAPI "string".
	respString responseKind = iota
	// respInteger is a Go int64 -> OpenAPI "integer".
	respInteger
	// respBool is a Go bool -> OpenAPI "boolean".
	respBool
	// respObject is a struct or pointer-to-struct -> OpenAPI "object" (the embedded
	// contract result types; their authoritative shape is the frozen contract type).
	respObject
	// respArray is a slice -> OpenAPI "array" (e.g. []SourceSummary); the item shape
	// is described as an object since the element is a struct.
	respArray
)

// responseKindOf reports the OpenAPI type bucket for the response field named goName
// on exemplar. It dereferences a pointer field to its element type, then maps struct
// -> object, slice -> array, and the scalar kinds to their concrete OpenAPI types.
// An unknown field or unhandled kind defaults to respObject, since every non-scalar
// response field is an embedded contract type that is shape-authoritative elsewhere;
// generators only pass fields from idl.Fields over the same exemplar, so the unknown
// path never fires in practice.
func responseKindOf(exemplar any, goName string) responseKind {
	t := reflect.TypeOf(exemplar)
	if t == nil {
		return respObject
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return respObject
	}
	f, ok := t.FieldByName(goName)
	if !ok {
		return respObject
	}
	ft := f.Type
	if ft.Kind() == reflect.Pointer {
		ft = ft.Elem()
	}
	switch ft.Kind() {
	case reflect.String:
		return respString
	case reflect.Bool:
		return respBool
	case reflect.Int64, reflect.Int, reflect.Int32:
		return respInteger
	case reflect.Slice:
		return respArray
	default:
		return respObject
	}
}

// filterInputFields is the FilterInput object's field list, derived through the
// same idl.Fields path so the FilterInput object schema (used by every array-of-
// filter property) stays in lockstep with the hand-written struct.
func filterInputFields() []idl.Field {
	return idl.Fields(idl.FilterInput{})
}

// isRequired reports whether the request field named goName on exemplar is required
// on the wire: a field is required iff its json tag carries no ",omitempty" (and is
// not "-"). This is a deterministic projection of the hand-written struct tags —
// the SAME signal a caller observes — so the generated "required" lists and CLI
// required flags match the contract exactly. An unknown field is treated as not
// required (it never appears, since callers pass idl.Fields output).
func isRequired(exemplar any, goName string) bool {
	t := reflect.TypeOf(exemplar)
	if t == nil {
		return false
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return false
	}
	f, ok := t.FieldByName(goName)
	if !ok {
		return false
	}
	tag, ok := f.Tag.Lookup("json")
	if !ok {
		// No json tag: serialized under the Go name, always present.
		return true
	}
	// Split on commas; the first segment is the name, the rest are options.
	name := tag
	opts := ""
	if i := indexByte(tag, ','); i >= 0 {
		name = tag[:i]
		opts = tag[i+1:]
	}
	if name == "-" {
		return false
	}
	return !hasOption(opts, "omitempty")
}

// indexByte returns the index of the first b in s, or -1.
func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

// hasOption reports whether the comma-separated option list opts contains opt.
func hasOption(opts, opt string) bool {
	for opts != "" {
		var seg string
		if i := indexByte(opts, ','); i >= 0 {
			seg, opts = opts[:i], opts[i+1:]
		} else {
			seg, opts = opts, ""
		}
		if seg == opt {
			return true
		}
	}
	return false
}
