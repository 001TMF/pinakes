package gen

import (
	"strings"

	"github.com/pinakes/pinakes/idl"
)

// openapiVersion is the OpenAPI specification version the generated document
// declares. 3.1 aligns OpenAPI's schema dialect with JSON Schema 2020-12, matching
// the MCP input schemas so both surfaces describe the same field shapes the same
// way.
const openapiVersion = "3.1.0"

// openapiDoc is the top-level OpenAPI 3.1 document. info, paths, and components are
// emitted in a fixed member order via ordered writers, and every map-shaped section
// (paths keyed by route, schemas keyed by name) is an ordered object keyed in
// verb-name-sorted order, so the bytes are deterministic.
type openapiDoc struct {
	OpenAPI    string         `json:"openapi"`
	Info       openapiInfo    `json:"info"`
	Paths      *orderedObject `json:"paths"`
	Components openapiComps   `json:"components"`
}

// openapiInfo is the document's info block; version is pinned to idl.Version so the
// REST contract version moves with the IDL contract.
type openapiInfo struct {
	Title       string `json:"title"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

// openapiComps carries the reusable request/response schemas, keyed by
// "<Verb>Request"/"<Verb>Response" in verb-name order.
type openapiComps struct {
	Schemas *orderedObject `json:"schemas"`
}

// OpenAPI emits the OpenAPI 3.1 document for the registry: one path per verb (keyed
// by RESTPath), the method from RESTMethod, a requestBody referencing a
// components/schemas/<Verb>Request schema, a 200 response referencing
// <Verb>Response, and one documented error response per VerbSpec error code (stable
// code strings). info.version is idl.Version. Everything is ordered (verbs by name,
// schema properties in declaration order) so the output is byte-deterministic.
func OpenAPI(reg *idl.Registry) ([]byte, error) {
	verbs := VerbView(reg)

	paths := newOrderedObject()
	schemas := newOrderedObject()
	for _, v := range verbs {
		title := pascal(v.Name)
		reqName := title + "Request"
		respName := title + "Response"

		schemas.set(reqName, requestObjectSchema(v))
		schemas.set(respName, responseObjectSchema(v))

		op := newOrderedObject()
		op.set("operationId", v.Name)
		op.set("summary", v.Doc)
		// GET verbs carry their request fields as query parameters (a GET has no
		// body); every other method carries them in a requestBody referencing the
		// <Verb>Request schema. Either way the request field SET is visible to an
		// OpenAPI consumer.
		if v.RESTMethod == "GET" {
			if params := queryParameters(v); len(params) > 0 {
				op.set("parameters", params)
			}
		} else {
			op.set("requestBody", requestBody(reqName))
		}
		op.set("responses", responses(respName, v.Errors))

		method := strings.ToLower(v.RESTMethod)
		item := newOrderedObject()
		item.set(method, op)
		paths.set(v.RESTPath, item)
	}

	doc := openapiDoc{
		OpenAPI: openapiVersion,
		Info: openapiInfo{
			Title:       "Pinakes",
			Version:     idl.Version,
			Description: "Deterministic data layer for agents. Generated from the frozen IDL registry; do not edit by hand.",
		},
		Paths:      paths,
		Components: openapiComps{Schemas: schemas},
	}
	return canonicalJSON(doc)
}

// queryParameters builds the OpenAPI "parameters" array for a GET verb: one
// in:query parameter per request field, in declaration order, carrying the field's
// schema and required flag. A GET has no requestBody, so this is how a GET verb's
// request fields (e.g. catalog's source_id, jobs' job_id/cancel) become visible to
// an OpenAPI consumer. The slice order is the field declaration order, so the bytes
// are deterministic.
func queryParameters(v Verb) []*orderedObject {
	params := make([]*orderedObject, 0, len(v.Request))
	for _, f := range v.Request {
		p := newOrderedObject()
		p.set("name", f.JSON)
		p.set("in", "query")
		if isRequired(v.requestType, f.Name) {
			p.set("required", true)
		}
		p.set("schema", fieldSchema(v.requestType, f))
		params = append(params, p)
	}
	return params
}

// requestBody builds the requestBody object referencing the named request schema.
func requestBody(schemaName string) *orderedObject {
	media := newOrderedObject()
	media.set("schema", ref(schemaName))
	content := newOrderedObject()
	content.set("application/json", media)
	rb := newOrderedObject()
	rb.set("required", true)
	rb.set("content", content)
	return rb
}

// responses builds the responses object: a 200 referencing the response schema plus
// one entry per error code, each documenting the stable code string. The error
// entries are keyed by a synthetic numeric-free code key so the parity test can
// recover the exact VerbSpec.Errors set; codes are emitted in declaration order.
func responses(respName string, errors []string) *orderedObject {
	ok := newOrderedObject()
	ok.set("description", "Success. The verb's response envelope; on a refusal the same envelope carries a non-null error.")
	okContent := newOrderedObject()
	okMedia := newOrderedObject()
	okMedia.set("schema", ref(respName))
	okContent.set("application/json", okMedia)
	ok.set("content", okContent)

	r := newOrderedObject()
	r.set("200", ok)

	// Error codes are documented under a single "default" response whose schema
	// enumerates the stable code strings, in declaration order. This keeps the
	// documented code set recoverable verbatim by the parity test while remaining
	// valid OpenAPI (one response object, an explicit code enum).
	errEnum := make([]string, len(errors))
	copy(errEnum, errors)
	codeSchema := newOrderedObject()
	codeSchema.set("type", "string")
	codeSchema.set("enum", errEnum)
	errProps := newOrderedObject()
	errProps.set("code", codeSchema)
	errSchema := newOrderedObject()
	errSchema.set("type", "object")
	errSchema.set("properties", errProps)
	errContent := newOrderedObject()
	errMedia := newOrderedObject()
	errMedia.set("schema", errSchema)
	errContent.set("application/json", errMedia)
	def := newOrderedObject()
	def.set("description", "Refusal. The response envelope's error.code is one of the documented stable codes.")
	def.set("content", errContent)
	r.set("default", def)
	return r
}

// requestObjectSchema is the OpenAPI schema for a verb's request: an object whose
// properties are the request fields in declaration order, with a required list.
func requestObjectSchema(v Verb) *orderedObject {
	props := newOrderedObject()
	required := make([]string, 0, len(v.Request))
	for _, f := range v.Request {
		props.set(f.JSON, fieldSchema(v.requestType, f))
		if isRequired(v.requestType, f.Name) {
			required = append(required, f.JSON)
		}
	}
	o := newOrderedObject()
	o.set("type", "object")
	o.set("properties", props)
	if len(required) > 0 {
		o.set("required", required)
	}
	return o
}

// responseObjectSchema is the OpenAPI schema for a verb's response: an object whose
// properties are the response fields in declaration order. Response field types are
// frozen contract types embedded by pointer (records/manifest/error); they are
// described as opaque objects here (the response shape's authority is the contract
// type, not this descriptor — the parity test only pins the property NAME set).
func responseObjectSchema(v Verb) *orderedObject {
	props := newOrderedObject()
	for _, f := range v.Response {
		props.set(f.JSON, responseFieldSchema(v, f))
	}
	o := newOrderedObject()
	o.set("type", "object")
	o.set("properties", props)
	return o
}

// responseFieldSchema maps a response field to an OpenAPI fragment using a
// response-aware classifier (responseKindOf). Scalar response fields
// (string/integer/boolean) get a concrete type; pointer-to-struct contract types
// (records, manifest, error, schema) are objects; slice-of-struct fields (sources)
// are arrays whose items are objects. The embedded contract types stay opaque
// objects because their authoritative shape is the frozen contract type, not this
// generated descriptor.
func responseFieldSchema(v Verb, f idl.Field) *orderedObject {
	o := newOrderedObject()
	switch responseKindOf(v.responseType, f.Name) {
	case respString:
		o.set("type", "string")
	case respInteger:
		o.set("type", "integer")
	case respBool:
		o.set("type", "boolean")
	case respArray:
		o.set("type", "array")
		item := newOrderedObject()
		item.set("type", "object")
		o.set("items", item)
	default:
		o.set("type", "object")
	}
	return o
}

// ref builds a JSON Schema $ref to a component schema by name.
func ref(schemaName string) *orderedObject {
	o := newOrderedObject()
	o.set("$ref", "#/components/schemas/"+schemaName)
	return o
}

// pascal converts a lowercase verb name ("search") to PascalCase ("Search") for
// the component schema names. Verb names are single lowercase tokens, so this is a
// simple first-letter upcase.
func pascal(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
