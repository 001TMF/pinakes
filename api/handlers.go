package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// This file owns the REST surface's PARSE + dispatch half of the five-step pattern
// (idl/seam.go steps 1 and 4): one http.HandlerFunc per verb that decodes the
// surface-native input into the verb's hand-written idl.<Verb>Request, calls the
// matching core.Handler method, and hands the response to render.go.
//
// PARSE rule, by REST method (frozen in the registry, spec.go):
//
//   - POST verbs (search/get/resolve/estimate/export/verify) carry a JSON body that
//     is the idl request struct verbatim; decodeBody unmarshals it.
//   - GET verbs (catalog/jobs) are read-only and carry their (small, scalar) input
//     as query parameters; each has a dedicated decoder below.
//
// There is ONE handler per verb (not a reflective dispatcher) so request handling is
// reflection-free and each verb's parse is auditable as plain Go, mirroring the
// hand-written request structs in idl/requests.go. A decode failure is a local
// INVALID_FILTER-class refusal (step 1: "parse failures are local errors, never
// engine calls"), rendered with the 400 the code maps to.

// catalogHandler decodes the GET /v1/catalog query (?source_id=...) and dispatches.
// An empty source_id lists every source; a set one returns that source's schema.
func catalogHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req := &idl.CatalogRequest{
			SourceID: r.URL.Query().Get("source_id"),
		}
		resp, _ := h.Catalog(r.Context(), req)
		writeJSON(w, resp, resp.Error)
	}
}

// jobsHandler decodes the GET /v1/jobs query (?job_id=...&cancel=...) and
// dispatches. cancel is parsed leniently: any value strconv.ParseBool accepts is
// honored, anything else (including absent) is false — a malformed cancel flag must
// not 500 a control-plane status read.
func jobsHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		cancel, _ := strconv.ParseBool(q.Get("cancel"))
		req := &idl.JobsRequest{
			JobID:  q.Get("job_id"),
			Cancel: cancel,
		}
		resp, _ := h.Jobs(r.Context(), req)
		writeJSON(w, resp, resp.Error)
	}
}

// searchHandler decodes the POST /v1/search JSON body into a SearchRequest and
// dispatches. A body that does not parse is a local INVALID_FILTER refusal.
func searchHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.SearchRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Search(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// getHandler decodes the POST /v1/get JSON body into a GetRequest and dispatches.
func getHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.GetRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Get(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// resolveHandler decodes the POST /v1/resolve JSON body into a ResolveRequest and
// dispatches.
func resolveHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.ResolveRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Resolve(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// estimateHandler decodes the POST /v1/estimate JSON body into an EstimateRequest
// and dispatches.
func estimateHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.EstimateRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Estimate(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// exportHandler decodes the POST /v1/export JSON body into an ExportRequest and
// dispatches.
func exportHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.ExportRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Export(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// verifyHandler decodes the POST /v1/verify JSON body into a VerifyRequest and
// dispatches. The VerifyRequest.Manifest field is []byte: per encoding/json it is
// base64 on the wire, so a client sends the manifest JSON base64-encoded under
// "manifest" — the handler hands the raw bytes to core.Verify, which unmarshals
// them to a *contract.Manifest (a bad manifest is the verb's own local refusal).
func verifyHandler(h *core.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req idl.VerifyRequest
		if err := decodeBody(r, &req); err != nil {
			writeError(w, idl.CodeInvalidFilter, err.Error())
			return
		}
		resp, _ := h.Verify(r.Context(), &req)
		writeJSON(w, resp, resp.Error)
	}
}

// maxBodyBytes caps a request body at 8 MiB so a runaway POST cannot exhaust memory
// on the local serve. A query/manifest that large is pathological for the in-process
// surface; the cap turns it into a bounded decode error rather than an OOM.
const maxBodyBytes = 8 << 20

// decodeBody unmarshals a POST verb's JSON request body into dst. It rejects a body
// over maxBodyBytes, a body with trailing garbage after the JSON value, and an
// UNKNOWN field: DisallowUnknownFields is set so a typo'd or stale field is refused
// locally as INVALID_FILTER (400), not silently dropped. This deliberately MATCHES
// the MCP surface (mcp/render.go decodeArgs), so the same unknown-field input yields
// the same CodeInvalidFilter on REST and MCP — runtime cross-surface parity, proven
// by parity/runtime_test.go. (The frozen request contract is the source of truth;
// agents that send a field it does not define get a precise, actionable rejection
// rather than a quietly-ignored typo.) An empty body decodes to the zero request,
// which each verb validates per its own required-field rules.
func decodeBody(r *http.Request, dst any) error {
	limited := http.MaxBytesReader(nil, r.Body, maxBodyBytes)
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		// EOF means an empty body: treat as the zero request (the verb enforces its
		// own required fields and returns the right local refusal).
		if err == io.EOF {
			return nil
		}
		return err
	}
	// Reject trailing content after the first JSON value so a malformed multi-value
	// body is a clean parse error, not a silently-ignored tail.
	if dec.More() {
		return errTrailingContent
	}
	return nil
}

// errTrailingContent is the decode error for a body that carries more than one
// JSON value.
var errTrailingContent = trailingContentError{}

// trailingContentError is a tiny named error so decodeBody's trailing-garbage
// rejection has a stable, message-bearing value (avoiding errors.New at a hot path
// and keeping the message frozen for the parse-failure body).
type trailingContentError struct{}

func (trailingContentError) Error() string { return "unexpected trailing content after JSON body" }
