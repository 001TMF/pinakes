package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/pinakes/pinakes/idl"
)

// This file is the RENDER half of step 5 (idl/seam.go) for the CLI surface. core
// owns translate; the CLI owns only the envelope: a successful response is printed
// as indented JSON to stdout (exit 0), and a response carrying resp.Error is
// rendered as "<CODE>: <message>" to stderr with a nonzero exit. The Code is the
// stable idl.Code core produced, so the CLI never invents an error vocabulary — it
// prints exactly what MCP and REST would key on.

// Exit codes. Nonzero codes are split so a script can distinguish a malformed
// invocation (usage) from an engine/validation refusal (a response error), while
// both remain "nonzero" as the surface contract requires.
const (
	exitOK    = 0 // success: response printed as JSON to stdout.
	exitError = 1 // the response carried resp.Error, or a transport error occurred.
	exitUsage = 2 // unknown verb, parse error, or a missing required flag.
)

// stdout and stderr are the CLI's output sinks, package-level so tests can redirect
// them to buffers and assert the rendered bytes without spawning a process. They
// default to the real process streams.
var (
	stdout io.Writer = os.Stdout
	stderr io.Writer = os.Stderr
)

// render is the common tail of every verb dispatch. transportErr is the (non-nil
// only on a bug) error return from the core method; respErr is the *idl.Error
// extracted from the typed response (nil on success). resp is the typed response
// value to marshal on success.
//
// Precedence: a transport error is an internal failure (it should not happen — core
// returns its refusals via resp.Error, not the error return), rendered as INTERNAL.
// Otherwise a non-nil respErr is the refusal. Otherwise the response is printed as
// indented JSON.
func render(resp any, respErr *idl.Error, transportErr error) int {
	if transportErr != nil {
		return renderError(&idl.Error{Code: idl.CodeInternal, Message: transportErr.Error()})
	}
	if respErr != nil {
		return renderError(respErr)
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(resp); err != nil {
		// Encoding the frozen response structs cannot fail in practice; if it does it
		// is an internal fault, reported on the error channel.
		return renderError(&idl.Error{Code: idl.CodeInternal, Message: fmt.Sprintf("render response: %v", err)})
	}
	return exitOK
}

// renderError writes "<CODE>: <message>" to stderr and returns the error exit code.
// The format is the stable, surface-neutral rendering of an idl.Error (errors.go
// Error()): the Code first so a script can grep it, the message after.
func renderError(e *idl.Error) int {
	if e.Message != "" {
		fmt.Fprintf(stderr, "%s: %s\n", e.Code, e.Message)
	} else {
		fmt.Fprintf(stderr, "%s\n", e.Code)
	}
	return exitError
}

// fail renders a local CLI error (unknown verb, parse/usage failure) to stderr and
// returns the usage exit code. These never reach core, so they are not idl.Errors;
// they are the surface's own argument-handling refusals.
func fail(err error) int {
	fmt.Fprintf(stderr, "%v\n", err)
	return exitUsage
}
