// Package api implements the REST /v1 surface: an in-process, stdlib-only
// (net/http, ZERO router dependency) HTTP front end over the ONE shared
// surface/core.Handler, for the local `pinakes serve` only — it has no auth and
// binds localhost.
//
// It is a THIN client over core, exactly per the five-step seam (idl/seam.go): it
// PARSEs each verb's native REST input into the frozen idl.<Verb>Request (a JSON
// body for POST verbs, query parameters for the read-only GET verbs catalog/jobs),
// calls the matching core.Handler method, and RENDERs the frozen idl response as the
// JSON envelope — with the HTTP status mapped from the response's idl error Code by
// the Foundation-owned core.StatusFor (200 on success). The surface owns no per-verb
// logic and no error model of its own; the route table is derived from the single
// idl verb registry, so REST cannot drift from the contract.
//
// The three files split the seam halves: router.go binds each verb's RESTMethod+
// RESTPath and runs the localhost server (NewMux, Serve); handlers.go decodes and
// dispatches each verb (PARSE + step 4); render.go writes the JSON envelope and
// status (step 5).
package api
