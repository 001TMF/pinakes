package gen

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pinakes/pinakes/idl"
)

// regenEnv, when set to "1", makes the golden tests REWRITE their checked-in golden
// from the live emitter instead of asserting against it. This is the deliberate,
// explicit regeneration path — the SAME convention idl/parity_test.go uses — so a
// contract change updates the goldens under review and an accidental drift fails the
// build. A single `PINAKES_REGEN_GOLDEN=1 go test ./idl/...` regenerates the idl
// parity golden AND all three artifact goldens atomically, so a contributor cannot
// regenerate one and not the others.
const regenEnv = "PINAKES_REGEN_GOLDEN"

// goldenDir is the checked-in artifact-golden directory.
const goldenDir = "testdata"

// emitter is one named surface descriptor generator under test: its golden filename
// and the function that produces its bytes from the registry.
type emitter struct {
	name   string
	golden string
	gen    func(*idl.Registry) ([]byte, error)
}

// emitters is the set of generators the golden + determinism tests cover. The
// goldens are the byte-identical authority for the seeded surface artifacts
// (mcp/gen_tools.json, api/openapi.json, cli/gen_flags.go) that cmd/pinakes-gen
// writes.
func emitters() []emitter {
	return []emitter{
		{"mcp", "gen_tools.json", MCP},
		{"openapi", "openapi.json", OpenAPI},
		{"cli", "gen_flags.go", CLIFlags},
	}
}

// regen reports whether the regeneration env flag is set.
func regen() bool { return os.Getenv(regenEnv) == "1" }

// assertGolden asserts the emitter's output equals its checked-in golden, or
// rewrites the golden when PINAKES_REGEN_GOLDEN=1.
func assertGolden(t *testing.T, e emitter) {
	t.Helper()
	reg := idl.NewRegistry()
	got, err := e.gen(reg)
	if err != nil {
		t.Fatalf("%s: generate: %v", e.name, err)
	}
	path := filepath.Join(goldenDir, e.golden)

	if regen() {
		if err := os.MkdirAll(goldenDir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", goldenDir, err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden %s: %v", path, err)
		}
		t.Logf("regenerated golden %s (%d bytes)", path, len(got))
		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s: %v (regenerate with %s=1)", path, err, regenEnv)
	}
	if string(got) != string(want) {
		t.Errorf("%s drifted from golden %s.\n"+
			"If this change is intentional, regenerate with:\n"+
			"    %s=1 go test ./idl/...\n"+
			"and review the diff.\n\n--- got ---\n%s\n--- want ---\n%s",
			e.name, path, regenEnv, string(got), string(want))
	}
}

// TestGenMCPGolden asserts the MCP tool descriptors are byte-identical to the
// checked-in golden.
func TestGenMCPGolden(t *testing.T) { assertGolden(t, emitters()[0]) }

// TestGenOpenAPIGolden asserts the OpenAPI 3.1 document is byte-identical to the
// checked-in golden.
func TestGenOpenAPIGolden(t *testing.T) { assertGolden(t, emitters()[1]) }

// TestGenCLIGolden asserts the CLI flag table Go source is byte-identical to the
// checked-in golden.
func TestGenCLIGolden(t *testing.T) { assertGolden(t, emitters()[2]) }

// TestGenDeterministic runs each emitter 16 times and asserts byte-stable output
// (mirrors idl.TestCanonicalJSONDeterministic). A nondeterministic generator — a
// ranged Go map, a clock, a host path — would make the goldens useless and is
// caught here independently of the goldens themselves.
func TestGenDeterministic(t *testing.T) {
	for _, e := range emitters() {
		e := e
		t.Run(e.name, func(t *testing.T) {
			reg := idl.NewRegistry()
			first, err := e.gen(reg)
			if err != nil {
				t.Fatalf("%s: generate #1: %v", e.name, err)
			}
			for i := 0; i < 16; i++ {
				next, err := e.gen(reg)
				if err != nil {
					t.Fatalf("%s: generate #%d: %v", e.name, i+2, err)
				}
				if string(next) != string(first) {
					t.Fatalf("%s: not deterministic at iteration %d", e.name, i+2)
				}
			}
			// A fresh registry must also emit identically.
			other, err := e.gen(idl.NewRegistry())
			if err != nil {
				t.Fatalf("%s: generate fresh: %v", e.name, err)
			}
			if string(other) != string(first) {
				t.Fatalf("%s: differs between registry instances", e.name)
			}
		})
	}
}
