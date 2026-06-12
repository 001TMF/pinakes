package api

import (
	"encoding/json"
	"net/http"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// This file owns the REST surface's RENDER half of the five-step pattern
// (idl/seam.go step 5): given a populated idl.<Verb>Response, write it to the HTTP
// envelope. The REST surface is the one surface that maps the stable idl.Code to a
// numeric status, and it does so through the Foundation-owned core.StatusFor so it
// cannot drift from a hand-maintained copy (surface/core/status.go).
//
// The envelope is the response struct's own JSON: a success carries the result
// fields with a nil "error", a refusal carries nil results with a populated "error"
// object. There is NO REST-specific wrapper — the body is exactly the frozen idl
// response, so the three surfaces render byte-identical payloads and only the
// transport (HTTP status) differs.

// writeJSON renders a verb response as the HTTP envelope: status
// core.StatusFor(respErr.Code) on a refusal, 200 on success. The caller passes the
// response's own *idl.Error field (nil on the happy path) directly, so request
// handling stays reflection-free — each handler reads resp.Error off its concrete
// struct and hands it here.
//
// On SUCCESS (respErr == nil) the body is the response struct itself: the result
// fields with a nil, omitempty "error".
//
// On a REFUSAL the body is NOT the raw struct. idl.Error is Foundation-frozen and
// carries no json tags, so encoding it verbatim would (a) emit uppercase "Code"/
// "Message" keys — diverging from the openapi descriptor's lowercase "code"/
// "message" — and (b) LEAK the Cause field, which has no `json:"-"` tag and whose
// idl contract says it is "NOT part of the wire rendering" (idl/errors.go). A
// non-nil Cause also serializes its wrapped error's exported fields, which is a
// byte-stability hazard (a Cause carrying a Go map renders in random order). So a
// refusal is rendered through writeError, which emits the Cause-stripped, lowercase
// wireError envelope — making verb-level and transport-level error bodies
// byte-identical. Per the RENDER CONTRACT (responses.go) the result fields are nil
// on a refusal, so nothing is lost by not encoding the raw struct.
//
// The status is derived BEFORE any write, so a populated Error always pairs its
// body with its mapped status (a second WriteHeader is forbidden by net/http once
// the body stream begins).
func writeJSON(w http.ResponseWriter, body any, respErr *idl.Error) {
	if respErr != nil {
		writeError(w, respErr.Code, respErr.Message)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	// A success response built from the frozen idl/contract structs always encodes;
	// an encode error would be a contract programmer error, not a caller fault, so it
	// surfaces as a truncated body rather than a second (forbidden) WriteHeader.
	_ = enc.Encode(body)
}

// writeError renders a refusal as the REST envelope: a minimal, idl-shaped error
// body at the mapped status. It is the SINGLE error-rendering path on the surface —
// used both for a verb-level refusal (the response's *idl.Error, via writeJSON) and
// for a locally-constructed refusal (a JSON decode failure, or a method/route
// mismatch that never reached a verb handler). Routing both through here makes the
// two indistinguishable on the wire.
//
// The body is {"error": wireError}: lowercase "code"/"message" (matching the seeded
// openapi.json descriptor), and never the idl.Error.Cause.
func writeError(w http.ResponseWriter, code idl.Code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(core.StatusFor(code))
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(struct {
		Error wireError `json:"error"`
	}{Error: wireError{Code: code, Message: message}})
}

// wireError is the Cause-stripped, json-tagged on-the-wire rendering of an
// idl.Error. idl.Error is Foundation-frozen and carries no json tags (and no
// `json:"-"` on Cause), so it cannot be serialized directly without leaking Cause
// and emitting uppercase keys; wireError is the api package's faithful view of it.
// The lowercase "code"/"message" tags match the seeded openapi.json default-error
// schema, and the Cause is omitted entirely (idl/errors.go: the wire-rendered form
// carries only Code and Message). Both the verb-level and transport-level refusal
// paths render through this one type, so every error body on the surface is
// byte-identical for a given (code, message).
type wireError struct {
	Code    idl.Code `json:"code"`
	Message string   `json:"message"`
}
