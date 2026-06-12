package idl

import "reflect"

// Field is one exported struct field in the canonical serialization view: the Go
// field name plus the JSON tag name a caller actually sees on the wire, in
// declaration order. It is the single, exported result type of the reflection
// walk over the hand-written request/response structs.
//
// The reflection here is used ONLY to describe the already-fixed, hand-written
// shape (for the parity golden and for the surface generators); it is NOT the
// contract authority. The contract shape is the hand-written struct in
// requests.go / responses.go — Field merely projects it deterministically.
type Field struct {
	// Name is the Go field name (the exported identifier).
	Name string
	// JSON is the name the field serializes under: its json tag name with any
	// ",omitempty" (and friends) stripped, or the Go field name when there is no
	// json tag. A json:"-" field is omitted entirely (never appears in the slice).
	JSON string
}

// Fields reflects the exported fields of a struct exemplar (or pointer to one) in
// declaration order, returning each field's Go name and the JSON tag name it
// serializes under. It is the ONE reflection path the IDL uses to derive field
// lists, shared by the parity anchor (spec.go's canonical serialization) and the
// surface generators so the contract shape is described in exactly one place.
//
// Rules (matched to the hand-written struct conventions and the parity golden):
//
//   - a nil exemplar, or a non-struct, yields nil;
//   - a pointer exemplar is dereferenced to its element type;
//   - unexported fields are skipped;
//   - the json tag is honored: ",omitempty" and friends are stripped to the bare
//     name, an empty name (e.g. json:",omitempty") falls back to the Go field
//     name, and json:"-" drops the field entirely.
func Fields(exemplar any) []Field {
	t := reflect.TypeOf(exemplar)
	if t == nil {
		return nil
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil
	}
	out := make([]Field, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		jsonName := f.Name
		if tag, ok := f.Tag.Lookup("json"); ok {
			// Strip ",omitempty" and friends; "-" means not serialized.
			name := tag
			if idx := indexComma(tag); idx >= 0 {
				name = tag[:idx]
			}
			if name == "-" {
				continue
			}
			if name != "" {
				jsonName = name
			}
		}
		out = append(out, Field{Name: f.Name, JSON: jsonName})
	}
	return out
}

// indexComma returns the index of the first comma in s, or -1.
func indexComma(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			return i
		}
	}
	return -1
}
