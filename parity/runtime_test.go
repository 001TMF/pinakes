package parity_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/api"
	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/mcp"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// TestRuntimeCrossSurfaceParity is the RUNTIME cross-surface conformance harness
// (quality-audit strategic rec #1). conformance_test.go proves the generated
// DESCRIPTORS agree; this proves the RUNNING surfaces agree — it drives REST and MCP
// with byte-identical logical inputs and asserts they render the IDENTICAL stable
// idl.Code. That is the blind spot the static descriptor test structurally cannot
// catch: the unknown-field case below is exactly the divergence the audit flagged
// (MCP rejected unknown fields, REST silently ignored them) and that
// api/handlers.go now closes by setting DisallowUnknownFields like mcp/render.go.
func TestRuntimeCrossSurfaceParity(t *testing.T) {
	cases := []struct {
		name     string
		restPath string
		mcpTool  string
		body     string   // the request JSON: the REST body AND the MCP arguments object, identical
		want     idl.Code // "" means success (no error envelope on either surface)
	}{
		{
			name:     "unknown body field is rejected identically",
			restPath: "/v1/search", mcpTool: "pinakes_search",
			body: `{"source_id":"mock","totally_unknown_field":1}`,
			want: idl.CodeInvalidFilter,
		},
		{
			name:     "unknown source is rejected identically",
			restPath: "/v1/search", mcpTool: "pinakes_search",
			body: `{"source_id":"does-not-exist"}`,
			want: idl.CodeUnknownSource,
		},
		{
			name:     "missing required id is rejected identically",
			restPath: "/v1/get", mcpTool: "pinakes_get",
			body: `{"source_id":"mock"}`,
			want: idl.CodeInvalidFilter,
		},
		{
			name:     "valid get succeeds identically",
			restPath: "/v1/get", mcpTool: "pinakes_get",
			body: `{"source_id":"mock","ids":["A1"]}`,
			want: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rest := restCode(t, tc.restPath, tc.body)
			mc := mcpCode(t, tc.mcpTool, tc.body)
			if rest != mc {
				t.Fatalf("RUNTIME SURFACE DRIFT: REST code %q != MCP code %q for identical input %s", rest, mc, tc.body)
			}
			if rest != tc.want {
				t.Fatalf("code %q, want %q", rest, tc.want)
			}
		})
	}
}

// restCode drives the REST surface (api.NewMux) with body POSTed to path and returns
// the rendered idl.Code, or "" for a success with no {"error":{...}} envelope.
func restCode(t *testing.T, path, body string) idl.Code {
	t.Helper()
	srv := httptest.NewServer(api.NewMux(core.New(provider.NewMock(t))))
	defer srv.Close()
	resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("REST POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var env struct {
		Error *struct {
			Code idl.Code `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("REST response is not JSON: %q", raw)
	}
	if env.Error != nil {
		return env.Error.Code
	}
	return ""
}

// mcpCode drives the MCP surface (mcp.Serve) with a single tools/call for tool with
// arguments=body and returns the rendered idl.Code, or "" when the tool result is not
// an error. MCP renders an error as the text "CODE: message" in the single content
// block with isError:true (mcp/render.go), so the code is the token before ": ".
func mcpCode(t *testing.T, tool, body string) idl.Code {
	t.Helper()
	req := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, tool, body)
	framed := fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(req), req)
	var out bytes.Buffer
	if err := mcp.Serve(context.Background(), core.New(provider.NewMock(t)), strings.NewReader(framed), &out); err != nil {
		t.Fatalf("mcp.Serve: %v", err)
	}
	_, respBody, ok := strings.Cut(out.String(), "\r\n\r\n")
	if !ok {
		t.Fatalf("MCP response is not Content-Length framed: %q", out.String())
	}
	var rpc struct {
		Result *struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(strings.TrimRight(respBody, "\r\n")), &rpc); err != nil {
		t.Fatalf("MCP response is not JSON: %q", respBody)
	}
	if rpc.Result == nil {
		t.Fatalf("MCP response carries no result (transport error?): %q", respBody)
	}
	if !rpc.Result.IsError {
		return ""
	}
	if len(rpc.Result.Content) == 0 {
		t.Fatalf("MCP error result has no content: %q", respBody)
	}
	code, _, _ := strings.Cut(rpc.Result.Content[0].Text, ": ")
	return idl.Code(code)
}
