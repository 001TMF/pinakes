// Command pinakes-gen is the deterministic surface-descriptor generator driver. It
// reads the frozen idl.Registry and writes the three SEEDED surface artifacts in
// place — mcp/gen_tools.json, api/openapi.json, cli/gen_flags.go — and refreshes the
// idl/gen/testdata goldens from the SAME emitters, so the seeded artifacts and the
// goldens can never disagree.
//
// It is idempotent: re-running it on an unchanged registry rewrites byte-identical
// files (the emitters are byte-deterministic). It is Foundation-owned; the surface
// worktrees treat the seeded artifacts as read-only input and never regenerate them.
//
// Usage:
//
//	go run ./cmd/pinakes-gen            # write artifacts + refresh goldens
//	go run ./cmd/pinakes-gen -check     # verify artifacts/goldens are up to date (no writes)
//
// The module root is located by walking up from the working directory to the
// directory containing go.mod, so the driver writes to the right tree regardless of
// where `go run` is invoked from.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/idl/gen"
)

// artifact is one generated file the driver maintains: a path relative to the
// module root and the emitter that produces its bytes. The seeded surface artifacts
// and the idl/gen goldens are the same emitter outputs written to two places, which
// is exactly what keeps them in lockstep.
type artifact struct {
	relPath string
	gen     func(*idl.Registry) ([]byte, error)
}

// artifacts is the full set the driver writes: the three seeded surface artifacts
// (consumed by the surface packages) and the three idl/gen goldens (the byte
// authority the golden tests assert against). Each pair shares an emitter.
func artifacts() []artifact {
	return []artifact{
		// Seeded surface artifacts (read-only input to the surface worktrees).
		{filepath.Join("mcp", "gen_tools.json"), gen.MCP},
		{filepath.Join("api", "openapi.json"), gen.OpenAPI},
		{filepath.Join("cli", "gen_flags.go"), gen.CLIFlags},
		// idl/gen goldens (the golden-test authority).
		{filepath.Join("idl", "gen", "testdata", "gen_tools.json"), gen.MCP},
		{filepath.Join("idl", "gen", "testdata", "openapi.json"), gen.OpenAPI},
		{filepath.Join("idl", "gen", "testdata", "gen_flags.go"), gen.CLIFlags},
	}
}

func main() {
	check := flag.Bool("check", false, "verify artifacts are up to date without writing (nonzero exit on drift)")
	flag.Parse()

	root, err := moduleRoot()
	if err != nil {
		fatal(err)
	}
	reg := idl.NewRegistry()

	var drift []string
	for _, a := range artifacts() {
		got, err := a.gen(reg)
		if err != nil {
			fatal(fmt.Errorf("generate %s: %w", a.relPath, err))
		}
		abs := filepath.Join(root, a.relPath)

		if *check {
			want, err := os.ReadFile(abs)
			if err != nil || !bytes.Equal(got, want) {
				drift = append(drift, a.relPath)
			}
			continue
		}

		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			fatal(fmt.Errorf("mkdir %s: %w", filepath.Dir(a.relPath), err))
		}
		if err := os.WriteFile(abs, got, 0o644); err != nil {
			fatal(fmt.Errorf("write %s: %w", a.relPath, err))
		}
		fmt.Printf("wrote %s (%d bytes)\n", a.relPath, len(got))
	}

	if *check {
		if len(drift) > 0 {
			for _, d := range drift {
				fmt.Fprintf(os.Stderr, "stale: %s\n", d)
			}
			fmt.Fprintln(os.Stderr, "artifacts are stale; run: go run ./cmd/pinakes-gen")
			os.Exit(1)
		}
		fmt.Println("all artifacts up to date")
	}
}

// moduleRoot walks up from the working directory to the first directory containing
// a go.mod, returning its absolute path. This makes the driver insensitive to the
// `go run` invocation directory.
func moduleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("pinakes-gen: go.mod not found above working directory")
		}
		dir = parent
	}
}

// fatal prints err and exits nonzero.
func fatal(err error) {
	fmt.Fprintln(os.Stderr, "pinakes-gen:", err)
	os.Exit(1)
}
