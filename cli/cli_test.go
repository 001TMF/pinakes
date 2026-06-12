package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
	"github.com/pinakes/pinakes/surface/provider"
)

// newHandler builds the shared core handler over a network-free in-memory engine
// (provider.NewMock — a single "mock" L2/host-serve source backed by the
// deterministic MockConnector with the {name,kind} filter schema). The CLI drives
// the real five-step core through Run; nothing touches the network.
func newHandler(t *testing.T) *core.Handler {
	t.Helper()
	return core.New(provider.NewMock(t))
}

// runCLI invokes Run with stdout/stderr redirected to buffers and returns the exit
// code plus the captured streams. It restores the package output sinks afterward so
// tests do not leak writers into one another.
func runCLI(t *testing.T, h *core.Handler, args ...string) (code int, out, errOut string) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	prevOut, prevErr := stdout, stderr
	stdout, stderr = &outBuf, &errBuf
	defer func() { stdout, stderr = prevOut, prevErr }()
	code = Run(context.Background(), h, args)
	return code, outBuf.String(), errBuf.String()
}

// TestRunCatalogList drives the `catalog` verb (the control-plane happy path): a
// successful list prints indented JSON of the CatalogResponse to stdout, exits 0,
// and writes nothing to stderr.
func TestRunCatalogList(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h, "catalog")
	if code != exitOK {
		t.Fatalf("catalog exit = %d, want %d (stderr: %q)", code, exitOK, errOut)
	}
	if errOut != "" {
		t.Fatalf("catalog wrote to stderr on success: %q", errOut)
	}
	var resp idl.CatalogResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("catalog stdout is not the CatalogResponse JSON: %v\n%s", err, out)
	}
	if resp.Error != nil {
		t.Fatalf("catalog success JSON carried an error: %+v", resp.Error)
	}
	if len(resp.Sources) != 1 || resp.Sources[0].SourceID != "mock" {
		t.Fatalf("catalog sources = %+v, want one entry id=mock", resp.Sources)
	}
}

// TestRunSearchHappy drives a valid filter-driven `search`: the {name,kind} filters
// pass validate-vs-catalog, the mock resolves its fixed two-record set, and the CLI
// prints the SearchResponse (records + manifest) as JSON with exit 0.
func TestRunSearchHappy(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h,
		"search",
		"--source-id", "mock",
		"--filters", "name:eq:alpha",
		"--filters", "kind:eq:gene",
	)
	if code != exitOK {
		t.Fatalf("search exit = %d, want %d (stderr: %q)", code, exitOK, errOut)
	}
	if errOut != "" {
		t.Fatalf("search wrote to stderr on success: %q", errOut)
	}
	var resp idl.SearchResponse
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("search stdout is not the SearchResponse JSON: %v\n%s", err, out)
	}
	if resp.Error != nil {
		t.Fatalf("search success JSON carried an error: %+v", resp.Error)
	}
	if resp.Records == nil || resp.Manifest == nil {
		t.Fatalf("search happy path must populate records and manifest, got records=%v manifest=%v", resp.Records, resp.Manifest)
	}
	if got := len(resp.Records.Records); got != 2 {
		t.Fatalf("search returned %d records, want 2 (the mock's fixed set)", got)
	}
}

// TestRunSearchBadEnum drives a `search` whose "kind" filter value is outside the
// closed {gene,protein} enum. core raises BAD_ENUM locally; the CLI renders
// "BAD_ENUM: ..." to stderr, nothing to stdout, and a nonzero exit.
func TestRunSearchBadEnum(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h,
		"search",
		"--source-id", "mock",
		"--filters", "kind:eq:mineral",
	)
	if code == exitOK {
		t.Fatalf("search with a bad enum must exit nonzero, got %d", code)
	}
	if out != "" {
		t.Fatalf("a refused search must print nothing to stdout, got %q", out)
	}
	if !strings.HasPrefix(errOut, string(idl.CodeBadEnum)+": ") {
		t.Fatalf("search stderr = %q, want it to start with %q", errOut, string(idl.CodeBadEnum)+": ")
	}
}

// TestRunSearchUnknownField drives a `search` on a field absent from the mock's
// schema; the CLI renders "UNKNOWN_FIELD: ..." to stderr with a nonzero exit,
// proving the local validation path surfaces the stable code on stderr.
func TestRunSearchUnknownField(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h,
		"search",
		"--source-id", "mock",
		"--filters", "nonexistent:eq:x",
	)
	if code != exitError {
		t.Fatalf("search on an unknown field exit = %d, want %d", code, exitError)
	}
	if out != "" {
		t.Fatalf("a refused search must print nothing to stdout, got %q", out)
	}
	if !strings.HasPrefix(errOut, string(idl.CodeUnknownField)+": ") {
		t.Fatalf("search stderr = %q, want it to start with %q", errOut, string(idl.CodeUnknownField)+": ")
	}
}

// TestRunUnknownVerb asserts an unregistered verb is a usage failure: nonzero exit,
// nothing on stdout, an explanatory line on stderr — caught before core.
func TestRunUnknownVerb(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h, "frobnicate")
	if code != exitUsage {
		t.Fatalf("unknown verb exit = %d, want %d", code, exitUsage)
	}
	if out != "" {
		t.Fatalf("unknown verb must print nothing to stdout, got %q", out)
	}
	if !strings.Contains(errOut, "unknown verb") {
		t.Fatalf("unknown verb stderr = %q, want it to mention 'unknown verb'", errOut)
	}
}

// TestRunMissingRequiredFlag asserts a verb invoked without a required flag
// (search needs --source-id) is a usage failure, caught locally before any engine
// call, naming the missing flag.
func TestRunMissingRequiredFlag(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h, "search", "--filters", "name:eq:alpha")
	if code != exitUsage {
		t.Fatalf("missing required flag exit = %d, want %d", code, exitUsage)
	}
	if out != "" {
		t.Fatalf("a usage failure must print nothing to stdout, got %q", out)
	}
	if !strings.Contains(errOut, "source-id") {
		t.Fatalf("missing-flag stderr = %q, want it to name --source-id", errOut)
	}
}

// TestRunUnexpectedPositionalArg asserts a trailing positional token after the flag
// tail (e.g. `search --source-id mock junk`) is a usage failure caught locally before
// any engine call, naming the stray token — a typo is refused, never silently dropped.
func TestRunUnexpectedPositionalArg(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h, "search", "--source-id", "mock", "junk")
	if code != exitUsage {
		t.Fatalf("unexpected positional arg exit = %d, want %d", code, exitUsage)
	}
	if out != "" {
		t.Fatalf("a usage failure must print nothing to stdout, got %q", out)
	}
	if !strings.Contains(errOut, "junk") || !strings.Contains(errOut, "positional") {
		t.Fatalf("stray-arg stderr = %q, want it to name the stray token and 'positional'", errOut)
	}
}

// TestRunVerifyManifestDirectory asserts the verify verb's `--manifest @path` form
// refuses a directory path locally with a precise message (exitUsage), rather than
// surfacing a generic read error or attempting an unbounded read.
func TestRunVerifyManifestDirectory(t *testing.T) {
	h := newHandler(t)
	dir := t.TempDir()
	code, out, errOut := runCLI(t, h, "verify", "--manifest", "@"+dir)
	if code != exitUsage {
		t.Fatalf("verify on a directory manifest exit = %d, want %d", code, exitUsage)
	}
	if out != "" {
		t.Fatalf("a usage failure must print nothing to stdout, got %q", out)
	}
	if !strings.Contains(errOut, "directory") {
		t.Fatalf("directory-manifest stderr = %q, want it to mention 'directory'", errOut)
	}
}

// TestRunNoArgs asserts an empty argument list is a usage failure with the verb list
// on stderr.
func TestRunNoArgs(t *testing.T) {
	h := newHandler(t)
	code, out, errOut := runCLI(t, h)
	if code != exitUsage {
		t.Fatalf("no-args exit = %d, want %d", code, exitUsage)
	}
	if out != "" {
		t.Fatalf("no-args must print nothing to stdout, got %q", out)
	}
	if !strings.Contains(errOut, "usage:") {
		t.Fatalf("no-args stderr = %q, want a usage line", errOut)
	}
}
