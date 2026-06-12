package mcp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/mcp"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// runSession drives Serve over an in-memory request stream: it frames each
// request in reqs, feeds them through Serve against a handler backed by the
// network-free mock engine, and returns the decoded responses in order. The
// writer is drained after Serve returns (Serve runs to EOF once the request
// buffer is exhausted), so the whole exchange is synchronous and -race clean.
func runSession(t *testing.T, reqs ...map[string]any) []map[string]json.RawMessage {
	t.Helper()
	h := core.New(provider.NewMock(t))

	var in strings.Builder
	for _, r := range reqs {
		in.WriteString(frame(t, r))
	}

	var out strings.Builder
	if err := mcp.Serve(context.Background(), h, strings.NewReader(in.String()), &out); err != nil {
		t.Fatalf("Serve returned an error: %v", err)
	}
	return parseFrames(t, out.String())
}

// frame renders one request map as a Content-Length-framed JSON message, the
// wire form Serve reads.
func frame(t *testing.T, v map[string]any) string {
	t.Helper()
	v["jsonrpc"] = "2.0"
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(body), body)
}

// parseFrames reads every Content-Length-framed response out of the server's
// output stream and decodes each into a field map (result/error/id kept raw).
func parseFrames(t *testing.T, raw string) []map[string]json.RawMessage {
	t.Helper()
	r := bufio.NewReader(strings.NewReader(raw))
	var out []map[string]json.RawMessage
	for {
		contentLength := -1
		for {
			line, err := r.ReadString('\n')
			if err == io.EOF && strings.TrimSpace(line) == "" {
				return out
			}
			if err != nil && err != io.EOF {
				t.Fatalf("read response header: %v", err)
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				break
			}
			name, value, ok := strings.Cut(trimmed, ":")
			if ok && strings.EqualFold(strings.TrimSpace(name), "content-length") {
				n, convErr := strconv.Atoi(strings.TrimSpace(value))
				if convErr != nil {
					t.Fatalf("bad content-length %q: %v", value, convErr)
				}
				contentLength = n
			}
		}
		if contentLength < 0 {
			t.Fatalf("response frame missing Content-Length")
		}
		body := make([]byte, contentLength)
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("read response body: %v", err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatalf("decode response %q: %v", body, err)
		}
		out = append(out, m)
	}
}

// TestInitialize asserts the handshake returns minimal server capabilities (a
// tools capability) and the negotiated protocol version, with no error.
func TestInitialize(t *testing.T) {
	resps := runSession(t, map[string]any{"id": 1, "method": "initialize"})
	if len(resps) != 1 {
		t.Fatalf("initialize produced %d responses, want 1", len(resps))
	}
	if _, isErr := resps[0]["error"]; isErr {
		t.Fatalf("initialize returned a JSON-RPC error: %s", resps[0]["error"])
	}
	var result struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools *struct{} `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name string `json:"name"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(resps[0]["result"], &result); err != nil {
		t.Fatalf("decode initialize result: %v", err)
	}
	if result.ProtocolVersion == "" {
		t.Fatalf("initialize must advertise a protocolVersion")
	}
	if result.Capabilities.Tools == nil {
		t.Fatalf("initialize must advertise the tools capability, got %s", resps[0]["result"])
	}
	if result.ServerInfo.Name != "pinakes" {
		t.Fatalf("serverInfo.name = %q, want pinakes", result.ServerInfo.Name)
	}
}

// TestToolsList asserts tools/list returns exactly the eight tools whose names
// equal the registry's MCPToolNames — the parity check that the embedded
// gen_tools.json advertises the same verbs the IDL defines.
func TestToolsList(t *testing.T) {
	resps := runSession(t, map[string]any{"id": 2, "method": "tools/list"})
	if len(resps) != 1 {
		t.Fatalf("tools/list produced %d responses, want 1", len(resps))
	}
	if _, isErr := resps[0]["error"]; isErr {
		t.Fatalf("tools/list returned a JSON-RPC error: %s", resps[0]["error"])
	}
	var result struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(resps[0]["result"], &result); err != nil {
		t.Fatalf("decode tools/list result: %v", err)
	}
	if len(result.Tools) != 8 {
		t.Fatalf("tools/list returned %d tools, want 8", len(result.Tools))
	}

	got := make(map[string]bool, len(result.Tools))
	for _, tool := range result.Tools {
		if tool.Description == "" || len(tool.InputSchema) == 0 {
			t.Fatalf("tool %q is missing description or inputSchema", tool.Name)
		}
		got[tool.Name] = true
	}
	for _, spec := range idl.NewRegistry().Verbs() {
		if !got[spec.MCPToolName] {
			t.Fatalf("tools/list is missing registry tool %q; have %v", spec.MCPToolName, got)
		}
	}
}

// TestToolsCallSearch asserts a valid pinakes_search call returns the verb's
// success result — the records the mock connector emits — as JSON tool content,
// with isError unset.
func TestToolsCallSearch(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     3,
		"method": "tools/call",
		"params": map[string]any{
			"name": "pinakes_search",
			"arguments": map[string]any{
				"source_id": "mock",
				"filters": []map[string]any{
					{"field": "name", "operator": "eq", "value": "alpha"},
					{"field": "kind", "operator": "eq", "value": "gene"},
				},
			},
		},
	})
	if len(resps) != 1 {
		t.Fatalf("tools/call produced %d responses, want 1", len(resps))
	}
	if _, isErr := resps[0]["error"]; isErr {
		t.Fatalf("tools/call search returned a JSON-RPC error: %s", resps[0]["error"])
	}
	result := decodeToolResult(t, resps[0]["result"])
	if result.IsError {
		t.Fatalf("valid search must not be an error result, got content %q", result.Content[0].Text)
	}
	if len(result.Content) != 1 || result.Content[0].Type != "text" {
		t.Fatalf("search result must be one text block, got %+v", result.Content)
	}

	// The content is the frozen SearchResponse JSON; assert it carries the mock's
	// fixed two-record set and a manifest, and no embedded error.
	var search idl.SearchResponse
	if err := json.Unmarshal([]byte(result.Content[0].Text), &search); err != nil {
		t.Fatalf("decode search response content: %v", err)
	}
	if search.Error != nil {
		t.Fatalf("search response content carries an error: %+v", search.Error)
	}
	if search.Records == nil || len(search.Records.Records) != 2 {
		t.Fatalf("search must return the mock's two records, got %+v", search.Records)
	}
	if search.Manifest == nil {
		t.Fatalf("search must return a manifest")
	}
}

// TestToolsCallBadEnum asserts a search with a value outside the mock's closed
// "kind" enum renders as an isError tool result carrying the stable BAD_ENUM
// code — the verb error model surfaced verbatim through the MCP envelope.
func TestToolsCallBadEnum(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     4,
		"method": "tools/call",
		"params": map[string]any{
			"name": "pinakes_search",
			"arguments": map[string]any{
				"source_id": "mock",
				"filters": []map[string]any{
					{"field": "kind", "operator": "eq", "value": "mineral"},
				},
			},
		},
	})
	if len(resps) != 1 {
		t.Fatalf("tools/call produced %d responses, want 1", len(resps))
	}
	if _, isErr := resps[0]["error"]; isErr {
		t.Fatalf("a verb refusal must be a tool RESULT, not a JSON-RPC error: %s", resps[0]["error"])
	}
	result := decodeToolResult(t, resps[0]["result"])
	if !result.IsError {
		t.Fatalf("a bad-enum search must be an isError result, got %+v", result)
	}
	if len(result.Content) != 1 {
		t.Fatalf("error result must carry one content block, got %+v", result.Content)
	}
	if !strings.HasPrefix(result.Content[0].Text, string(idl.CodeBadEnum)+":") {
		t.Fatalf("error content = %q, want it to lead with %s", result.Content[0].Text, idl.CodeBadEnum)
	}
}

// TestToolsCallUnknownField asserts a filter on an absent field renders the
// UNKNOWN_FIELD code as an isError result (the other local-validation path).
func TestToolsCallUnknownField(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     5,
		"method": "tools/call",
		"params": map[string]any{
			"name": "pinakes_search",
			"arguments": map[string]any{
				"source_id": "mock",
				"filters": []map[string]any{
					{"field": "nonexistent", "operator": "eq", "value": "x"},
				},
			},
		},
	})
	result := decodeToolResult(t, resps[0]["result"])
	if !result.IsError {
		t.Fatalf("an unknown-field search must be an isError result, got %+v", result)
	}
	if !strings.HasPrefix(result.Content[0].Text, string(idl.CodeUnknownField)+":") {
		t.Fatalf("error content = %q, want it to lead with %s", result.Content[0].Text, idl.CodeUnknownField)
	}
}

// TestToolsCallUnknownTool asserts a tools/call naming a tool that is not in the
// registry is a JSON-RPC protocol error (the client asked for a nonexistent
// tool), distinct from a verb refusal.
func TestToolsCallUnknownTool(t *testing.T) {
	resps := runSession(t, map[string]any{
		"id":     6,
		"method": "tools/call",
		"params": map[string]any{"name": "pinakes_nonexistent", "arguments": map[string]any{}},
	})
	raw, isErr := resps[0]["error"]
	if !isErr {
		t.Fatalf("unknown tool must produce a JSON-RPC error, got result %s", resps[0]["result"])
	}
	var rpcErr struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &rpcErr); err != nil {
		t.Fatalf("decode rpc error: %v", err)
	}
	if rpcErr.Code != -32602 {
		t.Fatalf("unknown tool code = %d, want -32602 (invalid params)", rpcErr.Code)
	}
}

// TestUnknownMethod asserts an unrecognized JSON-RPC method is answered with the
// standard method-not-found error.
func TestUnknownMethod(t *testing.T) {
	resps := runSession(t, map[string]any{"id": 7, "method": "frobnicate"})
	raw, isErr := resps[0]["error"]
	if !isErr {
		t.Fatalf("unknown method must produce a JSON-RPC error, got result %s", resps[0]["result"])
	}
	var rpcErr struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(raw, &rpcErr); err != nil {
		t.Fatalf("decode rpc error: %v", err)
	}
	if rpcErr.Code != -32601 {
		t.Fatalf("unknown method code = %d, want -32601 (method not found)", rpcErr.Code)
	}
}

// TestNotificationNoResponse asserts a request with no id (a notification) is
// dispatched but produces no response frame, per JSON-RPC 2.0.
func TestNotificationNoResponse(t *testing.T) {
	resps := runSession(t, map[string]any{"method": "notifications/initialized"})
	if len(resps) != 0 {
		t.Fatalf("a notification must produce no response, got %d", len(resps))
	}
}

// TestSequencedSession asserts the loop handles a realistic multi-message
// session over one stream: initialize, the initialized notification (no
// response), then tools/list — and the ids are echoed in order.
func TestSequencedSession(t *testing.T) {
	resps := runSession(t,
		map[string]any{"id": 10, "method": "initialize"},
		map[string]any{"method": "notifications/initialized"},
		map[string]any{"id": 11, "method": "tools/list"},
	)
	if len(resps) != 2 {
		t.Fatalf("session produced %d responses, want 2 (the notification is silent)", len(resps))
	}
	if id := string(resps[0]["id"]); id != "10" {
		t.Fatalf("first response id = %s, want 10", id)
	}
	if id := string(resps[1]["id"]); id != "11" {
		t.Fatalf("second response id = %s, want 11", id)
	}
}

// toolResultView mirrors the rendered MCP tool result for decoding in tests.
type toolResultView struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

func decodeToolResult(t *testing.T, raw json.RawMessage) toolResultView {
	t.Helper()
	var v toolResultView
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode tool result %q: %v", raw, err)
	}
	if len(v.Content) == 0 {
		t.Fatalf("tool result has no content: %s", raw)
	}
	return v
}
