// Package gen is the deterministic surface-descriptor generator library. It reads
// ONLY the frozen idl.Registry (and the request/response field lists derived
// through idl.Fields) and emits the three machine-shaped surface descriptors:
//
//   - MCP tool descriptors (JSON Schema draft-2020-12 input schemas) — MCP,
//   - an OpenAPI 3.1 document — OpenAPI,
//   - a self-contained Go flag table for package cli — CLIFlags.
//
// It does NOT generate handler bodies; the 5-step handler is hand-written in
// surface/core. The cmd/pinakes-gen driver writes the seeded surface artifacts
// (mcp/gen_tools.json, api/openapi.json, cli/gen_flags.go) and refreshes the
// idl/gen testdata goldens from these emitters.
//
// DETERMINISM DISCIPLINE (mirrors idl.CanonicalJSON exactly): verbs are emitted
// in Name-sorted order; no Go map is ever ranged into output; JSON object members
// (e.g. JSON Schema "properties") are written in declaration order through an
// ordered writer, never a map[string]any (which would alphabetize); the shared
// encoder sets SetEscapeHTML(false) and SetIndent("", "  "); there is no
// wall-clock, hostname, or absolute-path input. The emitted Go is run through
// go/format.Source so its bytes are gofmt-stable.
package gen

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// canonicalJSON renders v to deterministic, human-reviewable JSON using exactly
// the discipline idl.CanonicalJSON uses: HTML escaping off and a fixed two-space
// indent. Every value passed here MUST be an ordered structure (a struct or a
// slice, never a Go map), so the byte output is reproducible.
func canonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("gen: encode canonical json: %w", err)
	}
	return buf.Bytes(), nil
}

// orderedObject is a JSON object whose member order is fixed at construction time
// (declaration order), serialized as a real JSON object. It is the ordered key
// writer the determinism discipline mandates for JSON Schema "properties" and any
// other object whose member order must match the hand-written struct rather than
// being alphabetized by a Go map.
type orderedObject struct {
	keys   []string
	values map[string]any
}

// newOrderedObject returns an empty ordered object.
func newOrderedObject() *orderedObject {
	return &orderedObject{values: make(map[string]any)}
}

// set appends key (in declaration order) with value. A repeated key overwrites the
// value but keeps the original position; generators never repeat a key.
func (o *orderedObject) set(key string, value any) {
	if _, ok := o.values[key]; !ok {
		o.keys = append(o.keys, key)
	}
	o.values[key] = value
}

// len reports the number of members.
func (o *orderedObject) len() int { return len(o.keys) }

// MarshalJSON writes the members in declaration order. The internal map is used
// only for lookup; iteration is over the ordered keys slice, so the bytes are
// deterministic. Both keys and values are serialized via marshalNoEscape so the
// HTML-escaping policy matches canonicalJSON's SetEscapeHTML(false) — a stray <, >,
// or & in any summary/description/enum must not be escaped here while the
// surrounding document leaves it raw, or the two would disagree.
func (o *orderedObject) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range o.keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := marshalNoEscape(k)
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		vb, err := marshalNoEscape(o.values[k])
		if err != nil {
			return nil, err
		}
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// marshalNoEscape marshals v with HTML escaping OFF — the same policy as
// canonicalJSON — and trims the trailing newline json.Encoder appends. It is the
// no-escape replacement for json.Marshal (which forces SetEscapeHTML(true)) so
// every byte an orderedObject emits honors the generator's no-escape discipline.
func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
