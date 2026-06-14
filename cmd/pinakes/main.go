// Command pinakes is the single static binary that fronts all three surfaces over
// ONE in-process engine. It builds exactly one provider.NewEngine (the only place
// the provider — and therefore every connector package — is imported) and one
// shared core.Handler, then dispatches os.Args[1] to a surface:
//
//	pinakes mcp                 # stdio MCP server (the north star) — JSON-RPC over stdin/stdout
//	pinakes serve [-addr ADDR]  # local REST surface on a loopback addr (default 127.0.0.1:8080)
//	pinakes <verb> [flags]      # one CLI verb (a CLIName from the frozen idl registry)
//
// Any other first argument prints usage to stderr and exits 2. The single engine,
// the single handler, and the frozen idl registry are what keep the three surfaces
// in parity (parity/conformance_test.go proves their generated descriptors agree).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"pinakes.sh/pinakes/api"
	"pinakes.sh/pinakes/cli"
	"pinakes.sh/pinakes/idl"
	"pinakes.sh/pinakes/mcp"
	"pinakes.sh/pinakes/surface/core"
	"pinakes.sh/pinakes/surface/provider"
)

// defaultServeAddr is the loopback bind for `pinakes serve`. The REST surface is
// unauthenticated (api.requireLoopback enforces this), so the default stays on the
// local host.
const defaultServeAddr = "127.0.0.1:8080"

// Build-stamped version metadata. A release build overrides these via the linker
// (`-X main.version=…`, wired in .goreleaser.yaml and the Makefile); a plain
// `go build` leaves the dev defaults. Printed by `pinakes version`.
var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

// buildVersion resolves the version triple printed by `pinakes version`. A release
// build sets these via -ldflags (goreleaser/Makefile) and those win. A binary built
// with `go install pinakes.sh/pinakes/cmd/pinakes@vX` carries no ldflags, so fall
// back to the module version and VCS stamp the Go toolchain embeds in the build info
// — that way an installed binary still self-identifies instead of reporting "dev".
func buildVersion() (v, c, d string) {
	v, c, d = version, commit, date
	if v != "dev" {
		return v, c, d // ldflags-stamped release build
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return v, c, d
	}
	if mv := info.Main.Version; mv != "" && mv != "(devel)" {
		v = mv
	}
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			if s.Value != "" {
				c = s.Value
			}
		case "vcs.time":
			if s.Value != "" {
				d = s.Value
			}
		}
	}
	return v, c, d
}

func main() {
	// The frozen idl registry is the single source of truth for the verb set; it is
	// an immutable, read-only construction. Build it once and thread it to the usage
	// and verb-dispatch helpers.
	reg := idl.NewRegistry()

	// Argument validation and usage/help run BEFORE the engine is built: an empty or
	// unknown command, or a subcommand's own -h, must reach the usage/help exit path
	// (exit 2 / flag's help exit) regardless of engine health — a bad config must not
	// mask the help path behind an engine-init failure (exit 1).
	if len(os.Args) < 2 {
		usage(reg)
		os.Exit(2)
	}
	cmd := os.Args[1]
	// `pinakes version` (plus the conventional --version/-v aliases) prints the
	// build-stamped metadata and exits 0 — it needs no engine, so it runs before
	// the engine-build path below.
	if cmd == "version" || cmd == "--version" || cmd == "-v" {
		v, c, d := buildVersion()
		fmt.Printf("pinakes %s (commit %s, built %s)\n", v, c, d)
		return
	}
	// `pinakes config ...` manages the optional upstream api keys. It is CLI-ONLY
	// (never an idl verb / MCP tool / REST route) and needs no engine, snapshot
	// store, or network — so it runs here, before the engine-build path, and never
	// touches the model/MCP surface.
	if cmd == "config" {
		os.Exit(runConfig(os.Args[2:]))
	}
	if cmd != "mcp" && cmd != "serve" && !isVerb(reg, cmd) {
		fmt.Fprintf(os.Stderr, "pinakes: unknown command %q\n\n", cmd)
		usage(reg)
		os.Exit(2)
	}

	// Graceful shutdown: a SIGINT or SIGTERM (the signal container runtimes, systemd,
	// and `docker stop` send) cancels ctx, which stops the MCP read loop and drains
	// the REST server (api.Serve) cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Build the ONE engine and the ONE shared handler the chosen surface runs against.
	// This runs only for a real command (mcp/serve/verb), so a construction failure
	// (bad spec, unwritable state root) never masks the usage/help path above. The
	// failure is fatal — no surface can run without the engine.
	//
	// PINAKES_STATE_ROOT overrides the snapshot store location so the binary can run
	// against a pinned, committed snapshot (e.g. the offline reproducibility demo)
	// instead of the default <UserCacheDir>/pinakes. Empty leaves the default.
	cfg := provider.DefaultConfig()
	if root := os.Getenv("PINAKES_STATE_ROOT"); root != "" {
		cfg.StateRoot = root
	}
	prov, err := provider.NewEngine(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes:", err)
		os.Exit(1)
	}
	h := core.New(prov)

	switch cmd {
	case "mcp":
		// The stdio MCP server: JSON-RPC framed over stdin/stdout. This is the north
		// star — the same engine an agent drives as typed MCP tools. A ctx-driven stop
		// (SIGINT/SIGTERM) surfaces as context.Canceled; that is a clean shutdown, not
		// a fatal error, so it exits 0.
		if err := mcp.Serve(ctx, h, os.Stdin, os.Stdout); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stderr, "pinakes mcp:", err)
			os.Exit(1)
		}
	case "serve":
		// The local REST surface. -addr is the only flag; it defaults to loopback.
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", defaultServeAddr, "loopback address to bind the REST surface (host must be loopback)")
		// os.Args[2:] are serve's flags (os.Args[1] is the "serve" subcommand).
		_ = fs.Parse(os.Args[2:])
		if err := api.Serve(ctx, h, *addr); err != nil {
			fmt.Fprintln(os.Stderr, "pinakes serve:", err)
			os.Exit(1)
		}
	default:
		// A known CLI verb (validated above) dispatches to the CLI surface; cli.Run
		// takes the verb at args[0] and returns the process exit code.
		os.Exit(cli.Run(ctx, h, os.Args[1:]))
	}
}

// isVerb reports whether name is a registered CLI verb (a CLIName in the frozen idl
// registry reg). The registry is the single source of truth for the verb set, so a
// verb added there is dispatchable here without editing this file.
func isVerb(reg *idl.Registry, name string) bool {
	for _, s := range reg.Verbs() {
		if s.CLIName == name {
			return true
		}
	}
	return false
}

// usage prints the command set to stderr: the CLI verbs (in the registry's verb
// order) plus the two surface subcommands. It is the response to an empty or
// unknown first argument.
func usage(reg *idl.Registry) {
	fmt.Fprintln(os.Stderr, "pinakes — deterministic data layer for agents")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "usage: pinakes <command> [flags]")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "surfaces:")
	fmt.Fprintln(os.Stderr, "  mcp                  run the stdio MCP server (JSON-RPC over stdin/stdout)")
	fmt.Fprintf(os.Stderr, "  serve [-addr ADDR]   run the local REST surface (default %s)\n", defaultServeAddr)
	fmt.Fprintln(os.Stderr, "  config <subcommand>  manage optional upstream api keys (rate-limit only)")
	fmt.Fprintln(os.Stderr, "  version              print version, commit, and build date")
	fmt.Fprintln(os.Stderr)
	fmt.Fprintln(os.Stderr, "verbs:")
	for _, v := range verbOrder() {
		if s := reg.Spec(v); s != nil {
			fmt.Fprintf(os.Stderr, "  %-20s %s\n", s.CLIName, s.Doc)
		}
	}
}

// verbOrder is the registry's stable verb order for usage output (the registry map
// itself iterates randomly). It mirrors the declaration order in idl/spec.go.
func verbOrder() []idl.Verb {
	return []idl.Verb{
		idl.VerbCatalog, idl.VerbSearch, idl.VerbGet, idl.VerbResolve,
		idl.VerbEstimate, idl.VerbExport, idl.VerbJobs, idl.VerbVerify,
	}
}
