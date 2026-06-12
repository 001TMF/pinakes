package mcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/mcp"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// rawFrame wraps an arbitrary (possibly malformed) JSON body in the
// Content-Length framing Serve reads. Unlike the frame helper in server_test.go
// it does not marshal or inject jsonrpc, so a test can hand the server bytes that
// are not a valid request object.
func rawFrame(body string) string {
	return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(body), body)
}

// serveRaw drives Serve over a single pre-framed input string and returns the
// raw output stream (framing intact) plus any transport error Serve surfaced. It
// is the low-level counterpart to runSession for adversarial framing tests.
func serveRaw(t *testing.T, framed string) (string, error) {
	t.Helper()
	h := core.New(provider.NewMock(t))
	var out strings.Builder
	err := mcp.Serve(context.Background(), h, strings.NewReader(framed), &out)
	return out.String(), err
}

// frameBody extracts the JSON body of the first (and, in these single-message
// tests, only) response frame, so a test can assert on the raw bytes — in
// particular the presence and value of the id field, which a decode into a map
// would normalize away.
func frameBody(t *testing.T, framed string) string {
	t.Helper()
	_, body, ok := strings.Cut(framed, "\r\n\r\n")
	if !ok {
		t.Fatalf("response is not Content-Length framed: %q", framed)
	}
	return strings.TrimRight(body, "\r\n")
}

// TestParseErrorEmitsNullID asserts a frame whose body is not valid JSON is
// answered with a JSON-RPC parse error whose id is an EXPLICIT null, not an
// omitted field — JSON-RPC 2.0 §5 requires id to be null when it cannot be
// determined, and strict clients reject a response object lacking id.
func TestParseErrorEmitsNullID(t *testing.T) {
	out, err := serveRaw(t, rawFrame("{ this is not json "))
	if err != nil {
		t.Fatalf("Serve returned a transport error on a parse-error frame: %v", err)
	}
	body := frameBody(t, out)
	if !strings.Contains(body, `"id":null`) {
		t.Fatalf("parse-error response must carry \"id\":null, got %s", body)
	}
	// The id key must be present (an absent id is the bug being guarded against).
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatalf("decode parse-error response: %v", err)
	}
	idRaw, ok := raw["id"]
	if !ok {
		t.Fatalf("parse-error response is missing the id field entirely: %s", body)
	}
	if string(idRaw) != "null" {
		t.Fatalf("parse-error id = %s, want null", idRaw)
	}
	if _, isErr := raw["error"]; !isErr {
		t.Fatalf("parse-error response must carry an error object: %s", body)
	}
}

// TestOversizedContentLengthRejected asserts a frame declaring a Content-Length
// past the max-frame bound is refused as a transport error BEFORE the body is
// allocated — an attacker-controlled length must never reach make([]byte, N).
func TestOversizedContentLengthRejected(t *testing.T) {
	// A huge declared length with no body present: the guard must trip before any
	// allocation or read, so the absent body never matters.
	framed := "Content-Length: 999999999999\r\n\r\n"
	_, err := serveRaw(t, framed)
	if err == nil {
		t.Fatalf("an oversized Content-Length must be a transport error, got nil")
	}
	if !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("error = %q, want it to report the frame-size bound", err)
	}
}

// TestOversizedHeaderRejected asserts a header block that never terminates (a
// single absurdly long header line) is bounded by the header budget rather than
// accumulated without limit.
func TestOversizedHeaderRejected(t *testing.T) {
	// A header line far past the budget with no terminating blank line.
	huge := "X-Pad: " + strings.Repeat("a", 1<<20)
	_, err := serveRaw(t, huge)
	if err == nil {
		t.Fatalf("an oversized header must be a transport error, got nil")
	}
	if !strings.Contains(err.Error(), "header exceeds max") {
		t.Fatalf("error = %q, want it to report the header-size bound", err)
	}
}

// TestNotificationMethodWithIDEmitsValidEnvelope asserts that a notification
// method (notifications/initialized) mistakenly sent WITH an id still produces a
// structurally valid JSON-RPC response: an envelope carrying the echoed id and an
// explicit result, never one missing both result and error.
func TestNotificationMethodWithIDEmitsValidEnvelope(t *testing.T) {
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  "notifications/initialized",
	})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	out, serveErr := serveRaw(t, rawFrame(string(body)))
	if serveErr != nil {
		t.Fatalf("Serve returned a transport error: %v", serveErr)
	}
	respBody := frameBody(t, out)
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(respBody), &raw); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if string(raw["id"]) != "99" {
		t.Fatalf("response id = %s, want 99", raw["id"])
	}
	_, hasResult := raw["result"]
	_, hasError := raw["error"]
	if !hasResult && !hasError {
		t.Fatalf("response envelope must carry result or error, got neither: %s", respBody)
	}
	if hasError {
		t.Fatalf("a notification method sent with an id must not be a JSON-RPC error here: %s", respBody)
	}
}

// TestInvalidIDTypeRejected asserts a request whose id is neither string, number,
// nor null (here a bool and an array) is refused with -32600 invalid request and
// an explicit null id — JSON-RPC 2.0 §4 restricts the id type.
func TestInvalidIDTypeRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   string
	}{
		{"bool", "true"},
		{"array", "[1,2]"},
		{"object", `{"a":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"initialize"}`, tc.id)
			out, err := serveRaw(t, rawFrame(body))
			if err != nil {
				t.Fatalf("Serve returned a transport error: %v", err)
			}
			respBody := frameBody(t, out)
			var raw map[string]json.RawMessage
			if err := json.Unmarshal([]byte(respBody), &raw); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if string(raw["id"]) != "null" {
				t.Fatalf("invalid-id response id = %s, want null", raw["id"])
			}
			rawErr, isErr := raw["error"]
			if !isErr {
				t.Fatalf("an invalid id type must produce a JSON-RPC error: %s", respBody)
			}
			var rpcErr struct {
				Code int `json:"code"`
			}
			if err := json.Unmarshal(rawErr, &rpcErr); err != nil {
				t.Fatalf("decode rpc error: %v", err)
			}
			if rpcErr.Code != -32600 {
				t.Fatalf("invalid-id code = %d, want -32600 (invalid request)", rpcErr.Code)
			}
		})
	}
}

// TestValidIDTypesAccepted guards the id-type validator against over-rejection:
// a string id, a numeric id, and an explicit null id are all permitted and must
// route normally (initialize succeeds).
func TestValidIDTypesAccepted(t *testing.T) {
	for _, tc := range []struct {
		name   string
		id     string
		wantID string
	}{
		{"number", "7", "7"},
		{"string", `"abc"`, `"abc"`},
		{"null", "null", "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"initialize"}`, tc.id)
			out, err := serveRaw(t, rawFrame(body))
			if err != nil {
				t.Fatalf("Serve returned a transport error: %v", err)
			}
			respBody := frameBody(t, out)
			var raw map[string]json.RawMessage
			if err := json.Unmarshal([]byte(respBody), &raw); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if _, isErr := raw["error"]; isErr {
				t.Fatalf("a valid %s id must not be rejected: %s", tc.name, respBody)
			}
			if string(raw["id"]) != tc.wantID {
				t.Fatalf("echoed id = %s, want %s", raw["id"], tc.wantID)
			}
		})
	}
}

// TestToolsCallJobsMissingJobID asserts a pinakes_jobs call with no job_id (a
// required field) is refused as an isError tool result carrying the stable
// INVALID_FILTER code, rather than silently succeeding with an empty job id.
func TestToolsCallJobsMissingJobID(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     20,
		"method": "tools/call",
		"params": map[string]any{
			"name":      "pinakes_jobs",
			"arguments": map[string]any{},
		},
	})
	if len(resps) != 1 {
		t.Fatalf("tools/call produced %d responses, want 1", len(resps))
	}
	if _, isErr := resps[0]["error"]; isErr {
		t.Fatalf("a missing required field must be a tool RESULT, not a JSON-RPC error: %s", resps[0]["error"])
	}
	result := decodeToolResult(t, resps[0]["result"])
	if !result.IsError {
		t.Fatalf("a jobs call with no job_id must be an isError result, got %+v", result)
	}
	if !strings.HasPrefix(result.Content[0].Text, string(idl.CodeInvalidFilter)+":") {
		t.Fatalf("error content = %q, want it to lead with %s", result.Content[0].Text, idl.CodeInvalidFilter)
	}
}

// TestToolsCallJobsWithJobID guards the new job_id check against over-rejection:
// a jobs call WITH a job_id reaches the control-plane stub and echoes it back.
func TestToolsCallJobsWithJobID(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     21,
		"method": "tools/call",
		"params": map[string]any{
			"name":      "pinakes_jobs",
			"arguments": map[string]any{"job_id": "job-123"},
		},
	})
	result := decodeToolResult(t, resps[0]["result"])
	if result.IsError {
		t.Fatalf("a jobs call with a job_id must not be an error, got %q", result.Content[0].Text)
	}
	var jobs idl.JobsResponse
	if err := json.Unmarshal([]byte(result.Content[0].Text), &jobs); err != nil {
		t.Fatalf("decode jobs response: %v", err)
	}
	if jobs.JobID != "job-123" {
		t.Fatalf("jobs response echoed job_id = %q, want job-123", jobs.JobID)
	}
}

// TestSchemaPropertiesMatchRequestTags pins the implicit coupling between the
// embedded gen_tools.json inputSchemas and the idl request structs: decodeArgs
// uses DisallowUnknownFields, so every property the schema advertises MUST have a
// matching json tag on the corresponding idl request struct, or a schema-valid
// call would be wrongly rejected as INVALID_FILTER. This makes a future
// schema/struct divergence fail loudly here instead of silently in production.
func TestSchemaPropertiesMatchRequestTags(t *testing.T) {
	var doc struct {
		Tools []struct {
			Name        string `json:"name"`
			InputSchema struct {
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(mcp.GenToolsForTest(), &doc); err != nil {
		t.Fatalf("decode gen_tools.json: %v", err)
	}

	// Map each tool name to its idl request struct type.
	reg := idl.NewRegistry().Verbs()
	reqByTool := map[string]any{
		reg[idl.VerbCatalog].MCPToolName:  idl.CatalogRequest{},
		reg[idl.VerbSearch].MCPToolName:   idl.SearchRequest{},
		reg[idl.VerbGet].MCPToolName:      idl.GetRequest{},
		reg[idl.VerbResolve].MCPToolName:  idl.ResolveRequest{},
		reg[idl.VerbEstimate].MCPToolName: idl.EstimateRequest{},
		reg[idl.VerbExport].MCPToolName:   idl.ExportRequest{},
		reg[idl.VerbJobs].MCPToolName:     idl.JobsRequest{},
		reg[idl.VerbVerify].MCPToolName:   idl.VerifyRequest{},
	}

	for _, tool := range doc.Tools {
		req, ok := reqByTool[tool.Name]
		if !ok {
			t.Fatalf("gen_tools.json advertises tool %q with no matching idl request", tool.Name)
		}
		tags := jsonTags(reflect.TypeOf(req))
		for prop := range tool.InputSchema.Properties {
			if !tags[prop] {
				t.Fatalf("tool %q schema property %q has no matching json tag on %T (a schema-valid call would be wrongly rejected)", tool.Name, prop, req)
			}
		}
	}
}

// jsonTags returns the set of top-level json field names declared on a struct
// type (the name before any ,omitempty), used to assert schema/struct parity.
func jsonTags(t reflect.Type) map[string]bool {
	out := make(map[string]bool, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		tag := t.Field(i).Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if name != "" {
			out[name] = true
		}
	}
	return out
}
