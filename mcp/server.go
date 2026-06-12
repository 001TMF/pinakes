// Package mcp implements the `pinakes mcp` server — the same engine exposed to
// agents as typed MCP tools (catalog, search, get, resolve, estimate, export,
// jobs, verify). It is a HAND-ROLLED stdio JSON-RPC 2.0 server with ZERO
// MCP-SDK dependency: a Content-Length-framed loop over an io.Reader/io.Writer
// that dispatches the three methods an agent needs to discover and call the
// eight verbs — "initialize", "tools/list", and "tools/call".
//
// The surface is THIN. It owns only the JSON-RPC transport and the
// tool-name -> verb mapping; every verb's logic lives behind core.Handler (the
// one shared five-step handler all three surfaces run against). "tools/call"
// decodes the tool arguments into the verb's frozen idl request struct, calls
// the matching handler method, and renders the idl response (or its translated
// idl.Error) to an MCP tool-result envelope (render.go). It imports ONLY idl,
// surface/core, and the standard library.
//
// The tool catalog itself is the seeded, generated mcp/gen_tools.json embedded
// at build time and returned verbatim by "tools/list", so the advertised tool
// schemas are generated from the same IDL as the CLI and REST surfaces and the
// three stay in parity.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// genTools is the seeded, generated tool catalog ({tools:[...]}) returned
// verbatim by "tools/list". It is embedded so the advertised schemas are the
// same generated artifact the CLI and REST surfaces are built from; the MCP
// surface never re-derives or mutates it.
//
//go:embed gen_tools.json
var genTools []byte

// protocolVersion is the MCP protocol revision this server speaks, echoed in the
// "initialize" result. It is a fixed token (the transport contract, not a verb
// contract) so a client can negotiate against a stable value.
const protocolVersion = "2024-11-05"

// jsonRPCVersion is the frozen JSON-RPC envelope version every request and
// response carries. A request omitting or disagreeing with it is malformed.
const jsonRPCVersion = "2.0"

// maxFrameBytes caps the Content-Length of a single inbound frame body. The
// framing loop reads from untrusted stdin (the package doc bills this as the
// real-world MCP stdio transport), so a peer-supplied Content-Length is rejected
// before any allocation rather than trusted into a make([]byte, N). 16 MiB is far
// larger than the biggest legitimate verb request (a verify manifest or an id
// batch) yet small enough that a hostile frame cannot exhaust memory.
const maxFrameBytes = 1 << 24 // 16 MiB.

// maxHeaderBytes caps the total bytes consumed by one frame's header block. A
// peer that streams a header with no terminating newline (or an absurdly long
// single header line) would otherwise accumulate unboundedly before any
// Content-Length validation runs; the running budget bounds that to a few KiB.
const maxHeaderBytes = 1 << 13 // 8 KiB.

// nullID is the JSON-RPC id emitted when a response's id cannot be determined
// (a parse error, or an invalid request whose id is unusable). JSON-RPC 2.0 §5
// mandates an explicit null id in that case — never an absent id field.
var nullID = json.RawMessage("null")

// nullResult is the explicit JSON null a success response carries when a routed
// method yields no result value (e.g. a notification method mistakenly sent with
// an id). It keeps the response envelope valid — a success MUST carry result —
// rather than relying on the result field's omitempty, which would drop it and
// leave neither result nor error set. It is a non-nil interface so omitempty does
// not elide it.
var nullResult any = json.RawMessage("null")

// JSON-RPC standard error codes (https://www.jsonrpc.org/specification). The
// server returns these in the protocol-level error object — distinct from a
// verb-level refusal, which is rendered as an isError tool RESULT (render.go),
// not a JSON-RPC error.
const (
	codeParseError     = -32700 // invalid JSON was received.
	codeInvalidRequest = -32600 // the JSON is not a valid Request object.
	codeMethodNotFound = -32601 // the method does not exist / is not available.
	codeInvalidParams  = -32602 // invalid method parameter(s).
	codeInternalError  = -32603 // internal JSON-RPC error.
)

// rpcRequest is one decoded JSON-RPC 2.0 request. ID is kept as a raw message so
// the server echoes it back byte-identically (the spec permits a string, number,
// or null id) without imposing a Go type on it. A request with no ID is a
// notification and gets no response.
type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// isNotification reports whether the request is a JSON-RPC notification (no id),
// which by spec receives no response.
func (r *rpcRequest) isNotification() bool { return len(r.ID) == 0 }

// hasValidID reports whether a present id is one of the JSON-RPC 2.0 permitted
// id types: a string, a number, or null. The spec restricts id to those (bool,
// object, and array ids are invalid). A notification (no id) is not this method's
// concern — callers gate on isNotification first. The first non-space byte of the
// raw id distinguishes the JSON kinds: '"' is a string, 'n' is null, and a digit
// or '-' is a number; anything else (t/f for bool, '{'/'[' for object/array) is
// rejected.
func (r *rpcRequest) hasValidID() bool {
	id := bytes.TrimSpace(r.ID)
	if len(id) == 0 {
		return false
	}
	switch c := id[0]; {
	case c == '"', c == 'n': // string or null.
		return true
	case c == '-' || (c >= '0' && c <= '9'): // number.
		return true
	default: // bool (t/f), object ({), array ([) — not a permitted id type.
		return false
	}
}

// rpcResponse is one JSON-RPC 2.0 response. Exactly one of Result or Error is
// set; ID is echoed from the request (explicit null for a request whose id could
// not be determined). ID carries NO omitempty — JSON-RPC 2.0 §5 requires every
// response to carry an id, null when it is unknown — so callers must set ID to a
// concrete raw value (the request's id, or nullID) before marshalling. The
// omitempty on result and error is intentional — a success carries result, a
// failure carries error, never both.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// rpcError is the JSON-RPC protocol-level error object (a malformed request, an
// unknown method, undecodable params). A VERB refusal is NOT one of these: it is
// a successful tools/call whose result has isError:true (render.go).
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// initializeResult is the minimal "initialize" response: the protocol version,
// a tools capability (this server serves tools and nothing else), and server
// identity. The empty tools object advertises the tools capability with no
// optional sub-features (e.g. listChanged), which is all a static catalog needs.
type initializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    serverCapabilities `json:"capabilities"`
	ServerInfo      serverInfo         `json:"serverInfo"`
}

// serverCapabilities advertises exactly one capability — tools — because the
// only thing this surface exposes is the eight verbs as MCP tools.
type serverCapabilities struct {
	Tools struct{} `json:"tools"`
}

// serverInfo is the server's self-identification in the initialize result.
type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// callParams is the shape of a "tools/call" request's params: the tool name
// (pinakes_<verb>) plus the raw arguments object, decoded later into the verb's
// frozen idl request struct. Arguments is kept raw so each verb decodes exactly
// the fields its request struct declares (reflection-free dispatch).
type callParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// Serve runs the hand-rolled stdio JSON-RPC 2.0 loop over in/out against the
// shared handler h, until in reaches EOF or ctx is cancelled. It is the MCP
// surface's single entry point.
//
// Framing is the MCP/LSP standard: each message is a set of "Header: value"
// lines (at minimum "Content-Length: N") terminated by a blank line, followed by
// exactly N bytes of JSON. The loop reads one request, dispatches it, and writes
// the framed response (notifications produce none). A per-message decode/dispatch
// failure becomes a JSON-RPC error response, never a torn-down loop — the server
// stays up for the next message.
//
// Serve never returns a non-nil error for a malformed REQUEST (that is answered
// in-band); it returns only on ctx cancellation or an unrecoverable transport
// error (a write failure, or a header read error that is not a clean EOF).
func Serve(ctx context.Context, h *core.Handler, in io.Reader, out io.Writer) error {
	d := newDispatcher(h)
	r := bufio.NewReader(in)
	for {
		// Honor cancellation between messages; the blocking read below cannot be
		// interrupted by ctx, but a cancelled context stops the loop promptly once
		// the in-flight read completes (stdio servers are driven to EOF in practice).
		if err := ctx.Err(); err != nil {
			return err
		}

		payload, err := readFrame(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		resp, write := d.handle(ctx, payload)
		if !write {
			continue
		}
		if err := writeFrame(out, resp); err != nil {
			return err
		}
	}
}

// readFrame reads one Content-Length-framed message body from r. It consumes the
// header block (CRLF- or LF-terminated "Header: value" lines, ended by a blank
// line), then reads exactly Content-Length bytes. A clean EOF before any header
// is reported as io.EOF so the caller can stop; a malformed header or a short
// body is a hard transport error.
func readFrame(r *bufio.Reader) ([]byte, error) {
	contentLength := -1
	sawHeader := false
	headerBytes := 0
	for {
		line, err := r.ReadString('\n')
		// Bound the header block against an unbounded line read (a peer that never
		// sends a newline): the running budget is checked on what was read so far,
		// so a single oversized line or a missing terminator errors out instead of
		// accumulating without limit. Checked before the EOF branch so a truncated
		// oversized header is reported as the budget violation, not a torn frame.
		headerBytes += len(line)
		if headerBytes > maxHeaderBytes {
			return nil, fmt.Errorf("mcp: frame header exceeds max %d bytes", maxHeaderBytes)
		}
		if err != nil {
			// A clean EOF at a message boundary (no partial header read) ends the
			// stream; an EOF mid-header is a truncated frame and is surfaced as such.
			if errors.Is(err, io.EOF) && !sawHeader && strings.TrimSpace(line) == "" {
				return nil, io.EOF
			}
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("mcp: truncated frame header: %w", err)
			}
			return nil, fmt.Errorf("mcp: read frame header: %w", err)
		}
		sawHeader = true
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			// Blank line: end of the header block.
			break
		}
		name, value, ok := strings.Cut(trimmed, ":")
		if !ok {
			return nil, fmt.Errorf("mcp: malformed frame header line %q", trimmed)
		}
		if strings.EqualFold(strings.TrimSpace(name), "content-length") {
			n, convErr := strconv.Atoi(strings.TrimSpace(value))
			if convErr != nil || n < 0 {
				return nil, fmt.Errorf("mcp: invalid Content-Length %q", value)
			}
			contentLength = n
		}
	}
	if contentLength < 0 {
		return nil, fmt.Errorf("mcp: frame missing Content-Length header")
	}
	// Reject an oversized declared body BEFORE allocating: contentLength is
	// peer-supplied, so a make([]byte, contentLength) on an unbounded value is an
	// allocation-DoS. The bound is checked here so io.ReadFull never runs against a
	// hostile length.
	if contentLength > maxFrameBytes {
		return nil, fmt.Errorf("mcp: frame body %d exceeds max %d bytes", contentLength, maxFrameBytes)
	}
	body := make([]byte, contentLength)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, fmt.Errorf("mcp: read frame body: %w", err)
	}
	return body, nil
}

// writeFrame serializes v to JSON and writes it to out with a Content-Length
// header, the MCP/LSP framing a client reads back. A marshal failure is an
// internal bug (the response shapes are fixed Go structs), surfaced as a
// transport error.
func writeFrame(out io.Writer, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("mcp: marshal response: %w", err)
	}
	if _, err := fmt.Fprintf(out, "Content-Length: %d\r\n\r\n", len(body)); err != nil {
		return fmt.Errorf("mcp: write frame header: %w", err)
	}
	if _, err := out.Write(body); err != nil {
		return fmt.Errorf("mcp: write frame body: %w", err)
	}
	return nil
}

// dispatcher routes one decoded request to the right method handler. It holds the
// shared core.Handler and the tool-name -> verb-invoker table, both built once in
// newDispatcher so per-message dispatch is allocation-light and reflection-free.
type dispatcher struct {
	h *core.Handler

	// invokers maps an MCP tool name (pinakes_<verb>) to the closure that decodes
	// the verb's arguments and calls the matching handler method. Built from the
	// frozen idl registry so the tool names are exactly the registry's MCPToolNames.
	invokers map[string]verbInvoker
}

// verbInvoker decodes a tools/call arguments object into the verb's frozen idl
// request struct and runs the matching handler method, returning the rendered
// MCP tool result (success content or an isError refusal). A decode failure is a
// local INVALID_FILTER-class refusal rendered as an isError result, NOT a
// JSON-RPC error, so a malformed argument is reported in the verb's own error
// model identically to the other surfaces.
type verbInvoker func(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error)

// newDispatcher builds the dispatcher and its tool-name -> verb table from the
// frozen idl registry, so the set of callable tools is exactly the registry's
// eight MCPToolNames and a renamed/added verb is reflected here automatically.
func newDispatcher(h *core.Handler) *dispatcher {
	return &dispatcher{h: h, invokers: buildInvokers()}
}

// handle dispatches one raw request body. It returns the response to write and a
// flag reporting whether a response should be written at all (false for a
// notification). A request that fails to decode or names an unknown method is
// answered with a JSON-RPC protocol error (unless it is a notification, which is
// silently dropped per spec).
func (d *dispatcher) handle(ctx context.Context, payload []byte) (rpcResponse, bool) {
	var req rpcRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		// A parse error has no id to echo; reply with an explicit null-id error
		// object (JSON-RPC 2.0 §5: id MUST be null when it cannot be determined).
		return errorResponse(nil, codeParseError, "parse error: "+err.Error()), true
	}
	if req.JSONRPC != jsonRPCVersion || req.Method == "" {
		if req.isNotification() {
			return rpcResponse{}, false
		}
		return errorResponse(req.ID, codeInvalidRequest, "invalid request: missing jsonrpc 2.0 or method"), true
	}
	// A present id must be a string, number, or null (JSON-RPC 2.0 §4). A bool,
	// object, or array id is an invalid request; its id is unusable, so the error
	// echoes an explicit null rather than the offending value.
	if !req.isNotification() && !req.hasValidID() {
		return errorResponse(nil, codeInvalidRequest, "invalid request: id must be a string, number, or null"), true
	}

	result, rerr := d.route(ctx, &req)

	// Notifications receive no response, even on error (JSON-RPC 2.0).
	if req.isNotification() {
		return rpcResponse{}, false
	}
	if rerr != nil {
		return errorResponse(req.ID, rerr.Code, rerr.Message), true
	}
	// A non-notification routed to a nil result (e.g. a misdirected
	// notifications/initialized carrying an id) must still emit a structurally
	// valid envelope: result is rendered as explicit JSON null, never an omitted
	// field that would leave a response with neither result nor error.
	if result == nil {
		result = nullResult
	}
	return rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Result: result}, true
}

// route runs the named method and returns either a result or a JSON-RPC protocol
// error. A verb-level refusal is NOT a protocol error: tools/call returns a
// successful result whose isError flag is set (render.go).
func (d *dispatcher) route(ctx context.Context, req *rpcRequest) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		return initializeResult{
			ProtocolVersion: protocolVersion,
			Capabilities:    serverCapabilities{},
			ServerInfo:      serverInfo{Name: "pinakes", Version: idl.Version},
		}, nil

	case "notifications/initialized":
		// The client's post-initialize ack. It is a notification (no id) carrying no
		// result; routing it to a nil result keeps the switch total without special
		// casing the no-response path, which handle() already owns.
		return nil, nil

	case "tools/list":
		return d.toolsList()

	case "tools/call":
		return d.toolsCall(ctx, req.Params)

	default:
		return nil, &rpcError{Code: codeMethodNotFound, Message: "method not found: " + req.Method}
	}
}

// toolsList returns the seeded tool catalog verbatim. The embedded JSON is the
// generated {tools:[...]} document; it is decoded into a json.RawMessage-backed
// passthrough so the bytes a client sees are byte-identical to the generated
// artifact (no re-marshalling reorders keys or rewrites the schemas).
func (d *dispatcher) toolsList() (any, *rpcError) {
	var raw json.RawMessage = genTools
	return raw, nil
}

// toolsCall maps params.Name to its verb invoker, decodes the arguments into the
// verb's frozen idl request struct, runs the handler, and renders the result. An
// unknown tool name is a JSON-RPC invalid-params protocol error (the client
// asked for a tool that does not exist); a per-verb refusal is rendered as an
// isError tool result, not a protocol error.
func (d *dispatcher) toolsCall(ctx context.Context, params json.RawMessage) (any, *rpcError) {
	var p callParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &rpcError{Code: codeInvalidParams, Message: "invalid tools/call params: " + err.Error()}
	}
	invoke, ok := d.invokers[p.Name]
	if !ok {
		return nil, &rpcError{Code: codeInvalidParams, Message: "unknown tool: " + p.Name}
	}
	result, err := invoke(ctx, d.h, p.Arguments)
	if err != nil {
		// A transport-level handler error (none of the verb methods currently return
		// one on the happy path) is an internal protocol error, distinct from a verb
		// refusal which is carried in the rendered result.
		return nil, &rpcError{Code: codeInternalError, Message: err.Error()}
	}
	return result, nil
}

// errorResponse builds a JSON-RPC error response echoing id, substituting an
// explicit JSON null when id is absent or unparseable so the response always
// carries an id field (JSON-RPC 2.0 §5), never an omitted one.
func errorResponse(id json.RawMessage, code int, message string) rpcResponse {
	if len(id) == 0 {
		id = nullID
	}
	return rpcResponse{
		JSONRPC: jsonRPCVersion,
		ID:      id,
		Error:   &rpcError{Code: code, Message: message},
	}
}
