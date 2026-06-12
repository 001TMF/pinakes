package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// This file owns the MCP tool-result envelope and the verb-invoker table: the
// step-5 RENDER half of the surface. It maps each frozen idl response (or its
// translated idl.Error) into the MCP { content, isError } tool result, and it
// builds the tool-name -> verb closures tools/call dispatches through.
//
// THE RENDER CONTRACT (idl/responses.go): every response carries an optional
// *idl.Error. On the happy path Error is nil and the result fields are
// populated; on a refusal Error is set with a stable Code. This file renders the
// nil-Error response JSON as the tool's text content, and a non-nil Error as an
// isError:true result whose text is "CODE: message" — the same stable Code an
// agent would see on the CLI or REST surface, never a surface-invented one.

// textContent is one MCP tool-result content block. The MCP content model is a
// tagged union; this surface emits only text blocks (the verb result rendered as
// JSON, or the error code+message), which is all a typed-tool agent needs.
type textContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// toolResult is the MCP "tools/call" result envelope. Content is the (single)
// rendered text block; IsError flags a verb-level refusal so the agent treats
// the content as an error string rather than a result payload. IsError is
// rendered with omitempty so a successful result omits the field entirely (MCP
// treats absent as false), matching the protocol's convention.
type toolResult struct {
	Content []textContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

// successResult renders a verb's happy-path response as a single text block
// carrying the response JSON. The payload is the frozen idl response struct
// (records + manifest, estimates, the verify boolean, etc.) marshalled as-is, so
// the agent receives exactly the contract shape the other surfaces render.
func successResult(payload any) (toolResult, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return toolResult{}, fmt.Errorf("mcp: marshal tool result: %w", err)
	}
	return toolResult{Content: []textContent{{Type: "text", Text: string(body)}}}, nil
}

// errorResult renders a translated idl.Error as an isError tool result. The text
// is "CODE: message" so the stable IDL Code (idl/errors.go) is front and center
// and identical to what the CLI and REST surfaces report for the same condition.
func errorResult(e *idl.Error) toolResult {
	return toolResult{
		Content: []textContent{{Type: "text", Text: string(e.Code) + ": " + e.Message}},
		IsError: true,
	}
}

// decodeError renders a tools/call argument-decode failure as a local
// INVALID_FILTER-class isError result. A malformed arguments object never
// reaches the engine; it is refused in the verb's own error model exactly as the
// CLI/REST surfaces refuse a malformed input, so the Code an agent sees is stable
// across all three.
func decodeError(err error) toolResult {
	return errorResult(&idl.Error{
		Code:    idl.CodeInvalidFilter,
		Message: "decode tool arguments: " + err.Error(),
	})
}

// render turns a verb response's *idl.Error (nil on success) plus the response
// payload into a tool result: the rendered response JSON on success, or the
// isError envelope on a refusal. It is the single point every verb invoker
// routes through, so the success/refusal rendering cannot drift between verbs.
func render(respErr *idl.Error, payload any) (toolResult, error) {
	if respErr != nil {
		return errorResult(respErr), nil
	}
	return successResult(payload)
}

// buildInvokers constructs the tool-name -> verb-invoker table, keyed by the
// frozen idl registry's MCPToolName for each verb, so the callable tool set is
// exactly the eight names tools/list advertises. Each invoker decodes the raw
// arguments into that verb's hand-written idl request struct (reflection-free:
// one explicit closure per verb) and calls the matching core.Handler method.
//
// The map is keyed by the registry's MCPToolName rather than a hand-typed
// literal so a verb rename in the IDL flows here without a parallel edit, and a
// mismatch between the embedded gen_tools.json and the registry would surface as
// a tools/list vs invokers divergence the tests pin.
func buildInvokers() map[string]verbInvoker {
	reg := idl.NewRegistry().Verbs()
	name := func(v idl.Verb) string { return reg[v].MCPToolName }

	return map[string]verbInvoker{
		name(idl.VerbCatalog):  invokeCatalog,
		name(idl.VerbSearch):   invokeSearch,
		name(idl.VerbGet):      invokeGet,
		name(idl.VerbResolve):  invokeResolve,
		name(idl.VerbEstimate): invokeEstimate,
		name(idl.VerbExport):   invokeExport,
		name(idl.VerbJobs):     invokeJobs,
		name(idl.VerbVerify):   invokeVerify,
	}
}

// decodeArgs unmarshals a tools/call arguments object into the verb's request
// struct, rejecting unknown fields so a typo'd argument is refused locally rather
// than silently dropped. An absent arguments object (nil) decodes to the zero
// request, which the handler then validates (e.g. a missing required source id).
func decodeArgs(args json.RawMessage, dst any) error {
	if len(args) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

// The verb invokers below each follow the identical shape: decode the arguments
// into the verb's frozen idl request, call the handler, render the response. A
// decode failure short-circuits to a local isError result; a handler refusal is
// carried on resp.Error and rendered by render().

func invokeCatalog(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.CatalogRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Catalog(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeSearch(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.SearchRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Search(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeGet(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.GetRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Get(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeResolve(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.ResolveRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Resolve(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeEstimate(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.EstimateRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Estimate(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeExport(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.ExportRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Export(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeJobs(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.JobsRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	// job_id is a required request field (idl.JobsRequest / gen_tools.json mark it
	// required), but the Foundation control-plane stub does not yet validate it.
	// Refuse a blank job_id locally with a stable IDL code so a missing required
	// field is reported in the verb's own error model — the same isError result the
	// other surfaces render for a missing required field — rather than succeeding
	// silently with an empty job id.
	if req.JobID == "" {
		return errorResult(&idl.Error{
			Code:    idl.CodeInvalidFilter,
			Message: "jobs requires a job_id",
		}), nil
	}
	resp, err := h.Jobs(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}

func invokeVerify(ctx context.Context, h *core.Handler, args json.RawMessage) (toolResult, error) {
	var req idl.VerifyRequest
	if err := decodeArgs(args, &req); err != nil {
		return decodeError(err), nil
	}
	resp, err := h.Verify(ctx, &req)
	if err != nil {
		return toolResult{}, err
	}
	return render(resp.Error, resp)
}
