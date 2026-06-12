// Package parity holds the CROSS-SURFACE PARITY CONFORMANCE TEST — the capstone
// proof that the three generated surface descriptors (mcp/gen_tools.json,
// api/openapi.json, cli/gen_flags.go) are byte-consistent projections of the ONE
// frozen idl.Registry, and that none of the three surfaces has silently drifted
// from the contract.
//
// It is a top-level package (not under any surface) so it can import idl, idl/gen,
// and read every checked-in surface artifact without coupling to a surface package.
// It edits NO foundation or surface file; it only OBSERVES their generated outputs.
//
// Two layers of proof:
//
//  1. DRIFT GUARD (TestGeneratedArtifactsByteIdentical): re-running the emitters
//     gen.MCP / gen.OpenAPI / gen.CLIFlags over idl.NewRegistry() reproduces the
//     checked-in artifacts byte-for-byte. A stale artifact (someone changed the
//     registry but did not re-run cmd/pinakes-gen) fails here.
//
//  2. CROSS-SURFACE PROJECTION (TestCrossSurfaceParity): each artifact is PARSED
//     BACK into a canonical per-verb view {surface name; request field json-names;
//     error codes (where the surface carries them)} and asserted equal to the
//     projection of gen.VerbView(idl.NewRegistry()). A missing verb, a renamed
//     field, or a dropped error code on ANY surface fails — independently per
//     surface, so the failure names which surface drifted.
package parity

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/idl/gen"
)

// repoRoot locates the module root robustly from this test file's own location
// (runtime.Caller), then walks up to the directory containing go.mod. It does NOT
// assume a working directory, so the test passes regardless of where `go test` is
// invoked from.
func repoRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("parity: runtime.Caller failed; cannot locate the repo root")
	}
	dir := filepath.Dir(thisFile)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("parity: go.mod not found above %s", filepath.Dir(thisFile))
		}
		dir = parent
	}
}

// artifactPaths are the three checked-in surface descriptors, relative to the repo
// root. Each is the seeded output of the matching gen emitter.
var artifactPaths = struct{ mcp, openapi, cliFlags string }{
	mcp:      filepath.Join("mcp", "gen_tools.json"),
	openapi:  filepath.Join("api", "openapi.json"),
	cliFlags: filepath.Join("cli", "gen_flags.go"),
}

// -----------------------------------------------------------------------------
// Layer 1: DRIFT GUARD — the emitters reproduce the checked-in bytes exactly.
// -----------------------------------------------------------------------------

func TestGeneratedArtifactsByteIdentical(t *testing.T) {
	root := repoRoot(t)
	reg := idl.NewRegistry()

	cases := []struct {
		name    string
		relPath string
		gen     func(*idl.Registry) ([]byte, error)
	}{
		{"mcp/gen_tools.json", artifactPaths.mcp, gen.MCP},
		{"api/openapi.json", artifactPaths.openapi, gen.OpenAPI},
		{"cli/gen_flags.go", artifactPaths.cliFlags, gen.CLIFlags},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.gen(reg)
			if err != nil {
				t.Fatalf("parity: emitter for %s failed: %v", c.name, err)
			}
			want, err := os.ReadFile(filepath.Join(root, c.relPath))
			if err != nil {
				t.Fatalf("parity: read checked-in %s: %v", c.relPath, err)
			}
			if string(got) != string(want) {
				t.Errorf("parity: %s has drifted from the registry emitter.\n"+
					"the checked-in artifact and gen.%s are not byte-identical; re-run: go run ./cmd/pinakes-gen\n"+
					"emitted %d bytes, checked-in %d bytes; first diff at offset %d",
					c.name, emitterName(c.name), len(got), len(want), firstDiff(got, want))
			}
		})
	}
}

// emitterName maps an artifact path to the emitter that produces it, for a helpful
// drift message.
func emitterName(artifact string) string {
	switch {
	case strings.Contains(artifact, "gen_tools"):
		return "MCP"
	case strings.Contains(artifact, "openapi"):
		return "OpenAPI"
	default:
		return "CLIFlags"
	}
}

// firstDiff returns the byte offset of the first difference between a and b, or the
// length of the shorter slice if one is a prefix of the other.
func firstDiff(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// -----------------------------------------------------------------------------
// Layer 2: CROSS-SURFACE PROJECTION.
//
// surfaceVerb is the canonical, surface-neutral view recovered from ONE surface's
// descriptor for ONE verb. Every surface populates the subset of fields its
// descriptor actually carries:
//
//   - SurfaceName: the per-surface identity (MCPToolName | "METHOD PATH" | CLIName).
//   - RequestFields: the request field json-names, in declaration order.
//   - Errors: the verb's error code strings (OpenAPI carries these; MCP/CLI do not,
//     and leave this nil — the comparison below only checks Errors for surfaces
//     that carry them).
//
// The expected view per surface is derived from gen.VerbView(idl.NewRegistry()),
// so a drift on ANY surface (a renamed tool, a dropped flag, a missing error code)
// is a mismatch against the same single source of truth.
// -----------------------------------------------------------------------------

type surfaceVerb struct {
	SurfaceName   string
	RequestFields []string
	Errors        []string // nil for surfaces that do not carry error codes
	// OpID is the OpenAPI operationId for the REST surface (the per-operation
	// verb identity). Only the REST surface carries it; other surfaces leave it "".
	// Asserting it closes a verb-identity blind spot: a generator could keep the
	// route, fields, and errors while dropping or renaming the operationId, and a
	// route-only check would not bite.
	OpID string
}

// verbViewByName indexes gen.VerbView by stable verb name for expectation lookup.
func verbViewByName(t *testing.T) map[string]gen.Verb {
	t.Helper()
	view := gen.VerbView(idl.NewRegistry())
	if len(view) == 0 {
		t.Fatal("parity: gen.VerbView returned no verbs; the registry is empty")
	}
	m := make(map[string]gen.Verb, len(view))
	for _, v := range view {
		m[v.Name] = v
	}
	return m
}

// requestJSONNames projects a gen.Verb's request fields to their wire json-names,
// in declaration order — the exact set every surface descriptor must encode.
func requestJSONNames(v gen.Verb) []string {
	out := make([]string, 0, len(v.Request))
	for _, f := range v.Request {
		out = append(out, f.JSON)
	}
	return out
}

// TestCrossSurfaceParity is the core proof: parse each generated descriptor back to
// its per-verb surfaceVerb view and assert it matches the registry's projection —
// same verb set, same per-surface names, same request field names, and (for the
// surfaces that carry them) the same error codes.
func TestCrossSurfaceParity(t *testing.T) {
	root := repoRoot(t)
	reg := idl.NewRegistry()
	view := gen.VerbView(reg)
	want := verbViewByName(t)

	// Non-vacuous: the registry must have a positive, complete verb set, and that
	// count is the yardstick every surface is held to below.
	wantCount := len(view)
	if wantCount == 0 {
		t.Fatal("parity: registry has zero verbs; nothing to prove")
	}
	if got := len(reg.Verbs()); got != wantCount {
		t.Fatalf("parity: gen.VerbView count %d != registry verb count %d", wantCount, got)
	}

	// ---- MCP surface: name == MCPToolName; request fields == inputSchema properties.
	t.Run("mcp", func(t *testing.T) {
		got := parseMCP(t, filepath.Join(root, artifactPaths.mcp))
		assertContributed(t, "mcp", got, wantCount)
		// The MCP descriptor keys by MCPToolName, so build the expected view keyed the
		// same way and prove the two key sets and every per-verb view agree.
		expect := make(map[string]surfaceVerb, wantCount)
		for name, v := range want {
			_ = name
			expect[v.MCPToolName] = surfaceVerb{
				SurfaceName:   v.MCPToolName,
				RequestFields: requestJSONNames(v),
				// MCP tool schemas do not encode the verb's error code set; leave nil.
			}
		}
		assertSurfaceEqual(t, "mcp", expect, got)
	})

	// ---- REST surface: name == "METHOD PATH"; request fields == request schema /
	// query params; errors == default-response code enum.
	t.Run("rest", func(t *testing.T) {
		got := parseOpenAPI(t, filepath.Join(root, artifactPaths.openapi))
		assertContributed(t, "rest", got, wantCount)
		expect := make(map[string]surfaceVerb, wantCount)
		for _, v := range want {
			key := v.RESTMethod + " " + v.RESTPath
			expect[key] = surfaceVerb{
				SurfaceName:   key,
				RequestFields: requestJSONNames(v),
				Errors:        append([]string(nil), v.Errors...),
				// The OpenAPI generator sets operationId to the stable verb name, so the
				// REST surface's per-operation identity must equal v.Name. Asserting it
				// makes verb-identity drift in the descriptor (a dropped or renamed
				// operationId on a route that otherwise still matches) bite here.
				OpID: v.Name,
			}
		}
		assertSurfaceEqual(t, "rest", expect, got)
	})

	// ---- CLI surface: name == CLIName; request fields == flag names mapped back to
	// json snake_case.
	t.Run("cli", func(t *testing.T) {
		got := parseCLIFlags(t, filepath.Join(root, artifactPaths.cliFlags))
		assertContributed(t, "cli", got, wantCount)
		expect := make(map[string]surfaceVerb, wantCount)
		for _, v := range want {
			expect[v.CLIName] = surfaceVerb{
				SurfaceName:   v.CLIName,
				RequestFields: requestJSONNames(v),
				// The CLI flag table does not encode error codes; leave nil.
			}
		}
		assertSurfaceEqual(t, "cli", expect, got)
	})
}

// assertContributed proves the surface actually produced a non-empty descriptor
// covering exactly the registry's verb count — guarding against a parser that
// silently yields an empty map (the vacuous-pass failure mode).
func assertContributed(t *testing.T, surface string, got map[string]surfaceVerb, wantCount int) {
	t.Helper()
	if len(got) == 0 {
		t.Fatalf("parity: %s surface contributed an EMPTY descriptor; the parser recovered no verbs", surface)
	}
	if len(got) != wantCount {
		t.Fatalf("parity: %s surface descriptor has %d verbs; registry has %d", surface, len(got), wantCount)
	}
}

// assertSurfaceEqual compares the recovered per-verb views against the expected
// views keyed identically. It checks the key SET (so a missing or extra verb on the
// surface fails), then per verb the surface name, the request field names, and —
// only when the expectation carries error codes — the error code set.
func assertSurfaceEqual(t *testing.T, surface string, expect, got map[string]surfaceVerb) {
	t.Helper()
	if !reflect.DeepEqual(keySet(expect), keySet(got)) {
		t.Fatalf("parity: %s verb/key set drift\n want keys: %v\n  got keys: %v", surface, keySet(expect), keySet(got))
	}
	// Iterate the keys in sorted order (not the map's random range order) so a
	// multi-verb failure prints its lines deterministically across runs — readable
	// and diffable diagnostics.
	for _, key := range keySet(expect) {
		exp := expect[key]
		g := got[key]
		if g.SurfaceName != exp.SurfaceName {
			t.Errorf("parity: %s %q surface-name drift: want %q got %q", surface, key, exp.SurfaceName, g.SurfaceName)
		}
		if !reflect.DeepEqual(exp.RequestFields, g.RequestFields) {
			t.Errorf("parity: %s %q request-field drift:\n want %v\n  got %v", surface, key, exp.RequestFields, g.RequestFields)
		}
		// Only assert error codes for surfaces that carry them (exp.Errors non-nil).
		if exp.Errors != nil {
			if !reflect.DeepEqual(exp.Errors, g.Errors) {
				t.Errorf("parity: %s %q error-code drift:\n want %v\n  got %v", surface, key, exp.Errors, g.Errors)
			}
		}
		// Only assert the operationId for surfaces that carry it (exp.OpID non-empty,
		// i.e. REST). A dropped or renamed operationId — verb-identity drift in the
		// OpenAPI descriptor — bites here even when route/fields/errors are unchanged.
		if exp.OpID != "" && g.OpID != exp.OpID {
			t.Errorf("parity: %s %q operationId drift: want %q got %q", surface, key, exp.OpID, g.OpID)
		}
	}
}

// keySet returns the sorted key set of a map, for set-equality reporting.
func keySet(m map[string]surfaceVerb) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// -----------------------------------------------------------------------------
// Surface parsers — recover a surfaceVerb view from each descriptor.
// -----------------------------------------------------------------------------

// mcpDoc mirrors the generated MCP tools document just enough to recover, per tool,
// the tool name and its inputSchema property names in declaration order. Properties
// is a json.RawMessage so the declaration order can be recovered from the raw bytes
// (a decoded map would lose order).
type mcpDoc struct {
	Tools []struct {
		Name        string `json:"name"`
		InputSchema struct {
			Properties json.RawMessage `json:"properties"`
		} `json:"inputSchema"`
	} `json:"tools"`
}

// parseMCP recovers the MCP surface view: tool name -> {name, ordered request
// property names}. MCP tool schemas do not encode error codes.
func parseMCP(t *testing.T, path string) map[string]surfaceVerb {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("parity: read %s: %v", path, err)
	}
	var doc mcpDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatalf("parity: parse MCP descriptor: %v", err)
	}
	out := make(map[string]surfaceVerb, len(doc.Tools))
	for _, tool := range doc.Tools {
		out[tool.Name] = surfaceVerb{
			SurfaceName:   tool.Name,
			RequestFields: orderedJSONKeys(t, tool.InputSchema.Properties),
		}
	}
	return out
}

// openapiDoc mirrors the generated OpenAPI document enough to recover, per verb, the
// route (method+path), the request field names (request schema for body verbs, query
// parameters for GET verbs), and the documented error code enum. Ordered maps are
// kept as json.RawMessage so member order is recoverable.
type openapiDoc struct {
	Paths      map[string]json.RawMessage `json:"paths"`
	Components struct {
		Schemas map[string]struct {
			Properties json.RawMessage `json:"properties"`
		} `json:"schemas"`
	} `json:"components"`
}

// openapiOperation is one method's operation object inside a path item.
type openapiOperation struct {
	OperationID string `json:"operationId"`
	Parameters  []struct {
		Name string `json:"name"`
	} `json:"parameters"`
	RequestBody *struct {
		Content struct {
			AppJSON struct {
				Schema struct {
					Ref string `json:"$ref"`
				} `json:"schema"`
			} `json:"application/json"`
		} `json:"content"`
	} `json:"requestBody"`
	Responses struct {
		Default struct {
			Content struct {
				AppJSON struct {
					Schema struct {
						Properties struct {
							Code struct {
								Enum []string `json:"enum"`
							} `json:"code"`
						} `json:"properties"`
					} `json:"schema"`
				} `json:"application/json"`
			} `json:"content"`
		} `json:"default"`
	} `json:"responses"`
}

// parseOpenAPI recovers the REST surface view: "METHOD PATH" -> {route, ordered
// request field names, error code enum}. For a body verb the request fields come
// from the referenced <Verb>Request component schema (in declaration order); for a
// GET verb they come from the in:query parameters. The error codes come from the
// default response's code enum (emitted in declaration order by the generator).
func parseOpenAPI(t *testing.T, path string) map[string]surfaceVerb {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("parity: read %s: %v", path, err)
	}
	var doc openapiDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatalf("parity: parse OpenAPI descriptor: %v", err)
	}

	out := make(map[string]surfaceVerb, len(doc.Paths))
	for routePath, rawItem := range doc.Paths {
		// A path item is an object keyed by lowercase HTTP method; recover that key
		// from the raw bytes so we get the method without hard-coding it.
		var methodObj map[string]json.RawMessage
		if err := json.Unmarshal(rawItem, &methodObj); err != nil {
			t.Fatalf("parity: parse path item %q: %v", routePath, err)
		}
		for method, rawOp := range methodObj {
			var op openapiOperation
			if err := json.Unmarshal(rawOp, &op); err != nil {
				t.Fatalf("parity: parse operation %s %s: %v", method, routePath, err)
			}

			var fields []string
			if op.RequestBody != nil && op.RequestBody.Content.AppJSON.Schema.Ref != "" {
				// Body verb: request fields are the referenced component schema's
				// properties, in declaration order.
				schemaName := refName(op.RequestBody.Content.AppJSON.Schema.Ref)
				sc, ok := doc.Components.Schemas[schemaName]
				if !ok {
					t.Fatalf("parity: OpenAPI %s %s references missing schema %q", method, routePath, schemaName)
				}
				fields = orderedJSONKeys(t, sc.Properties)
			} else {
				// GET verb: request fields are the query parameters, in array order.
				fields = make([]string, 0, len(op.Parameters))
				for _, p := range op.Parameters {
					fields = append(fields, p.Name)
				}
				// Hardening: a GET verb has no requestBody, so without this the
				// emitted <Verb>Request component schema (the generator still emits one
				// for GET verbs) is never dereferenced and the projection layer is blind
				// to a tampered/renamed property inside it. Cross-check that the
				// component schema's properties — when one is present — equal the query
				// parameter set, so the projection layer alone bites on a drift in the
				// GET verb's component schema, not only the byte-identity guard.
				if schemaName := getRequestSchemaName(op.OperationID); schemaName != "" {
					if sc, ok := doc.Components.Schemas[schemaName]; ok {
						compProps := orderedJSONKeys(t, sc.Properties)
						if !reflect.DeepEqual(compProps, fields) {
							t.Errorf("parity: OpenAPI GET %s component schema %q properties %v != query parameters %v",
								routePath, schemaName, compProps, fields)
						}
					}
				}
			}

			key := strings.ToUpper(method) + " " + routePath
			out[key] = surfaceVerb{
				SurfaceName:   key,
				RequestFields: fields,
				Errors:        append([]string(nil), op.Responses.Default.Content.AppJSON.Schema.Properties.Code.Enum...),
				OpID:          op.OperationID,
			}
		}
	}
	return out
}

// refName extracts the component schema name from a "#/components/schemas/<Name>"
// $ref.
func refName(ref string) string {
	i := strings.LastIndex(ref, "/")
	if i < 0 {
		return ref
	}
	return ref[i+1:]
}

// getRequestSchemaName derives the OpenAPI request component schema name for a GET
// verb from its operationId. The generator names schemas "<Pascal(verb)>Request"
// and sets operationId to the verb name, so the schema name is the PascalCase of the
// operationId plus "Request" — the same construction the emitter uses. An empty
// operationId yields "" (no cross-check), so this never invents a lookup.
func getRequestSchemaName(operationID string) string {
	if operationID == "" {
		return ""
	}
	return strings.ToUpper(operationID[:1]) + operationID[1:] + "Request"
}

// parseCLIFlags recovers the CLI surface view by parsing the generated
// cli/gen_flags.go with go/parser (the cli package exports no accessor for its
// flagSpecs table, and this test must not edit the cli package). It reads the
// `var flagSpecs = map[string][]flagSpec{...}` literal: each map key is a CLIName,
// each element's Name field is a kebab flag name mapped back to its json snake_case.
// CLI flags do not encode error codes.
func parseCLIFlags(t *testing.T, path string) map[string]surfaceVerb {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		t.Fatalf("parity: parse %s with go/parser: %v", path, err)
	}

	lit := findFlagSpecsLiteral(t, file)
	out := make(map[string]surfaceVerb, len(lit.Elts))
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			t.Fatalf("parity: flagSpecs element is not a key:value entry: %T", elt)
		}
		cliName := stringLit(t, kv.Key)
		flagsLit, ok := kv.Value.(*ast.CompositeLit)
		if !ok {
			t.Fatalf("parity: flagSpecs[%q] value is not a composite literal: %T", cliName, kv.Value)
		}

		fields := make([]string, 0, len(flagsLit.Elts))
		for _, fe := range flagsLit.Elts {
			specLit, ok := fe.(*ast.CompositeLit)
			if !ok {
				t.Fatalf("parity: flagSpecs[%q] entry is not a struct literal: %T", cliName, fe)
			}
			name := flagSpecName(t, cliName, specLit)
			// Map the kebab flag name back to the json wire name (snake_case). The json
			// tags are lowercase snake_case, so this substitution is exact and reversible.
			fields = append(fields, strings.ReplaceAll(name, "-", "_"))
		}
		out[cliName] = surfaceVerb{
			SurfaceName:   cliName,
			RequestFields: fields,
		}
	}
	return out
}

// findFlagSpecsLiteral returns the composite literal assigned to the package-level
// `var flagSpecs = map[string][]flagSpec{...}`.
func findFlagSpecsLiteral(t *testing.T, file *ast.File) *ast.CompositeLit {
	t.Helper()
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range vs.Names {
				if name.Name != "flagSpecs" || i >= len(vs.Values) {
					continue
				}
				lit, ok := vs.Values[i].(*ast.CompositeLit)
				if !ok {
					t.Fatalf("parity: flagSpecs is not a composite literal: %T", vs.Values[i])
				}
				return lit
			}
		}
	}
	t.Fatal("parity: flagSpecs var not found in cli/gen_flags.go")
	return nil
}

// flagSpecName extracts the Name field value from one `flagSpec{Name: "...", ...}`
// literal. The generated literal uses keyed fields, so the Name is looked up by key
// (order-independent and robust to added fields).
func flagSpecName(t *testing.T, cliName string, lit *ast.CompositeLit) string {
	t.Helper()
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok || key.Name != "Name" {
			continue
		}
		return stringLit(t, kv.Value)
	}
	t.Fatalf("parity: flagSpecs[%q] has a flagSpec with no Name field", cliName)
	return ""
}

// stringLit unquotes a string-literal AST expression, failing the test on anything
// that is not a quoted string.
func stringLit(t *testing.T, expr ast.Expr) string {
	t.Helper()
	bl, ok := expr.(*ast.BasicLit)
	if !ok || bl.Kind != token.STRING {
		t.Fatalf("parity: expected a string literal, got %T", expr)
	}
	s, err := strconv.Unquote(bl.Value)
	if err != nil {
		t.Fatalf("parity: unquote %q: %v", bl.Value, err)
	}
	return s
}

// -----------------------------------------------------------------------------
// Ordered-key recovery for JSON objects.
// -----------------------------------------------------------------------------

// orderedJSONKeys recovers the member keys of a JSON object in DECLARATION ORDER
// (the order they appear in the bytes), using a streaming json.Decoder rather than
// unmarshalling into a Go map (which would lose order). A nil/empty raw object
// yields an empty slice. The generators emit properties in request-field declaration
// order, so this recovers exactly the contract's request field order.
func orderedJSONKeys(t *testing.T, raw json.RawMessage) []string {
	t.Helper()
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	tok, err := dec.Token()
	if err != nil {
		t.Fatalf("parity: read object open token: %v", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		t.Fatalf("parity: expected a JSON object, got %v", tok)
	}
	var keys []string
	depth := 0
	for dec.More() {
		// At object top level (depth 0) the next token is a member key.
		keyTok, err := dec.Token()
		if err != nil {
			t.Fatalf("parity: read object key: %v", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			t.Fatalf("parity: expected a string object key, got %v", keyTok)
		}
		keys = append(keys, key)
		// Consume the member's value, skipping over any nested object/array so the
		// next loop iteration is positioned at the following top-level key.
		if err := skipValue(dec, &depth); err != nil {
			t.Fatalf("parity: skip value for key %q: %v", key, err)
		}
	}
	return keys
}

// skipValue consumes exactly one JSON value from dec (a scalar, or a balanced
// object/array), leaving the decoder positioned after it. depth is a scratch
// counter used to balance nested delimiters.
func skipValue(dec *json.Decoder, depth *int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		// A scalar value is fully consumed by the single Token() read above.
		return nil
	}
	if delim == '{' || delim == '[' {
		*depth++
		for *depth > 0 {
			inner, err := dec.Token()
			if err != nil {
				return err
			}
			if d, ok := inner.(json.Delim); ok {
				switch d {
				case '{', '[':
					*depth++
				case '}', ']':
					*depth--
				}
			}
		}
	}
	return nil
}
