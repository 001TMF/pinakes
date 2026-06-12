package gen

import (
	"github.com/pinakes/pinakes/idl"
)

// jsonSchemaDraft is the JSON Schema dialect every MCP tool inputSchema declares.
// MCP tool input schemas are JSON Schema; pinning draft 2020-12 makes the dialect
// explicit and stable in the generated descriptor.
const jsonSchemaDraft = "https://json-schema.org/draft/2020-12/schema"

// mcpDocument is the top-level MCP tools descriptor: a single document carrying the
// generated tool list, sorted by tool name (== verb name order). It is the document
// the MCP surface's tools/list returns and the parity test projects back.
type mcpDocument struct {
	Tools []mcpTool `json:"tools"`
}

// mcpTool is one MCP tool: its namespaced name, the verb docstring as description,
// and the JSON Schema input schema derived from the verb's request fields.
type mcpTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema *orderedObject `json:"inputSchema"`
}

// MCP emits the MCP tool descriptors document for the registry: one tool per verb
// (keyed by MCPToolName, sorted by verb name), each with a JSON Schema draft-2020-12
// input schema whose "properties" are the verb's request fields in declaration
// order (ordered writer, never a Go map). Per-source filter enums/operators are NOT
// in the static schema — they are runtime/per-source from the catalog verb; the
// description points the agent at `catalog` for per-source validation.
func MCP(reg *idl.Registry) ([]byte, error) {
	verbs := VerbView(reg)
	tools := make([]mcpTool, 0, len(verbs))
	for _, v := range verbs {
		tools = append(tools, mcpTool{
			Name:        v.MCPToolName,
			Description: v.Doc,
			InputSchema: requestInputSchema(v),
		})
	}
	return canonicalJSON(mcpDocument{Tools: tools})
}

// requestInputSchema builds the JSON Schema (draft 2020-12) object for a verb's
// request: an object schema whose "properties" preserve the request field
// declaration order and whose "required" list names the non-omitempty fields. The
// "$schema" / "type" / "properties" / "required" / "additionalProperties" members
// are themselves emitted in a fixed order via the ordered writer.
func requestInputSchema(v Verb) *orderedObject {
	props := newOrderedObject()
	required := make([]string, 0, len(v.Request))
	for _, f := range v.Request {
		props.set(f.JSON, fieldSchema(v.requestType, f))
		if isRequired(v.requestType, f.Name) {
			required = append(required, f.JSON)
		}
	}

	schema := newOrderedObject()
	schema.set("$schema", jsonSchemaDraft)
	schema.set("type", "object")
	schema.set("properties", props)
	if len(required) > 0 {
		schema.set("required", required)
	}
	schema.set("additionalProperties", false)
	return schema
}

// fieldSchema maps one request field to its JSON Schema fragment, by the field's Go
// kind. Scalars are a single {"type": ...}; []string is an array of strings;
// []idl.FilterInput is an array of the FilterInput object schema; []byte is a
// base64 string. The fragment members are emitted in a fixed order.
func fieldSchema(exemplar any, f idl.Field) *orderedObject {
	o := newOrderedObject()
	switch kindOf(exemplar, f.Name) {
	case kindString:
		o.set("type", "string")
	case kindInteger:
		o.set("type", "integer")
	case kindBool:
		o.set("type", "boolean")
	case kindBytes:
		o.set("type", "string")
		o.set("contentEncoding", "base64")
	case kindStringArray:
		o.set("type", "array")
		item := newOrderedObject()
		item.set("type", "string")
		o.set("items", item)
	case kindFilterArray:
		o.set("type", "array")
		o.set("items", filterInputSchema())
	default:
		o.set("type", "string")
	}
	return o
}

// filterInputSchema is the JSON Schema object for one idl.FilterInput: a closed
// object with field/operator/value string properties in declaration order. Used as
// the items schema of every []idl.FilterInput property.
func filterInputSchema() *orderedObject {
	props := newOrderedObject()
	required := make([]string, 0, 3)
	for _, f := range filterInputFields() {
		s := newOrderedObject()
		s.set("type", "string")
		props.set(f.JSON, s)
		if isRequired(idl.FilterInput{}, f.Name) {
			required = append(required, f.JSON)
		}
	}
	o := newOrderedObject()
	o.set("type", "object")
	o.set("properties", props)
	if len(required) > 0 {
		o.set("required", required)
	}
	o.set("additionalProperties", false)
	return o
}
