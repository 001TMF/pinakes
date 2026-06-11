package idl

import (
	"os"
	"path/filepath"
	"testing"
)

// goldenPath is the checked-in canonical registry snapshot — the parity anchor.
const goldenPath = "testdata/registry.golden.json"

// regenEnv, when set to "1", makes TestRegistryGoldenParity REWRITE the golden
// from the live registry instead of asserting against it. This is the deliberate,
// explicit regeneration path: a contract change is intended to update the golden,
// and the reviewer sees exactly what changed in the diff. A normal test run
// (without the flag) only ASSERTS, so accidental drift fails the build.
const regenEnv = "PINAKES_REGEN_GOLDEN"

// TestRegistryGoldenParity is the parity anchor test: it asserts the registry
// serializes byte-identically to the checked-in golden. This is drift detection
// from day one — any change to the verb set, a request/response field name, a
// per-surface name, or an error code changes CanonicalJSON and fails here until
// the golden is regenerated deliberately (PINAKES_REGEN_GOLDEN=1).
func TestRegistryGoldenParity(t *testing.T) {
	reg := NewRegistry()

	got, err := reg.CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON: %v", err)
	}

	if os.Getenv(regenEnv) == "1" {
		if err := os.MkdirAll(filepath.Dir(goldenPath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(goldenPath, got, 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		t.Logf("regenerated golden %s (%d bytes)", goldenPath, len(got))
		return
	}

	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden %s: %v (regenerate with %s=1)", goldenPath, err, regenEnv)
	}

	ok, _, err := reg.canonicalJSONEqual(want)
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if !ok {
		t.Errorf("registry drifted from golden %s.\n"+
			"If this change is intentional, regenerate with:\n"+
			"    %s=1 go test ./idl/... -run TestRegistryGoldenParity\n"+
			"and review the diff.\n\n--- got ---\n%s\n--- want ---\n%s",
			goldenPath, regenEnv, string(got), string(want))
	}
}

// TestCanonicalJSONDeterministic asserts CanonicalJSON is stable across repeated
// calls (the registry's map iteration is sorted away, so the bytes never change).
// A nondeterministic anchor would make the golden useless.
func TestCanonicalJSONDeterministic(t *testing.T) {
	reg := NewRegistry()
	first, err := reg.CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON #1: %v", err)
	}
	for i := 0; i < 16; i++ {
		next, err := reg.CanonicalJSON()
		if err != nil {
			t.Fatalf("CanonicalJSON #%d: %v", i+2, err)
		}
		if string(next) != string(first) {
			t.Fatalf("CanonicalJSON not deterministic at iteration %d", i+2)
		}
	}
	// A fresh registry must also serialize identically to the first.
	other, err := NewRegistry().CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON fresh: %v", err)
	}
	if string(other) != string(first) {
		t.Fatal("CanonicalJSON differs between registry instances")
	}
}
