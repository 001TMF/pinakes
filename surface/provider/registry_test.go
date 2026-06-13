package provider

import (
	"strings"
	"testing"
)

// TestRegistrySpecVersionKeyPrefix guards the hand-typed, otherwise-unguarded
// ConnectorSpecVersion strings against drift: for every registry entry the pinned
// specVersion MUST be of the form "<key>/<semver>", i.e. its segment before the
// first "/" MUST equal the map key (e.g. key "ncbi-protein" -> "ncbi-protein/1.0.0",
// key "openfda" -> "openfda/1.0.0").
//
// ConnectorSpecVersion is pinned into every manifest and re-checked at Verify
// (resolver.ErrSpecDrift), so a typo'd prefix that no longer matches the source id
// is a silent provenance hazard; this test catches it at build time. It is
// non-vacuous: it iterates real entries and fails on any prefix != key (verified
// by TestRegistrySpecVersionKeyPrefix_DetectsDrift below).
func TestRegistrySpecVersionKeyPrefix(t *testing.T) {
	if len(registry) == 0 {
		t.Fatal("registry is empty: nothing to guard")
	}
	for key, e := range registry {
		assertSpecPrefixMatchesKey(t, key, e.specVersion)
	}
}

// assertSpecPrefixMatchesKey checks that specVersion is "<key>/<rest>". Shared by
// the real-registry test and the drift-detection self-test so the guard logic is
// proven to actually reject a mismatch.
func assertSpecPrefixMatchesKey(t *testing.T, key, specVersion string) bool {
	t.Helper()
	prefix, _, found := strings.Cut(specVersion, "/")
	if !found {
		t.Errorf("registry[%q]: specVersion %q has no %q separator (must be %q/<version>)", key, specVersion, "/", key)
		return false
	}
	if prefix != key {
		t.Errorf("registry[%q]: specVersion prefix %q != key %q (ConnectorSpecVersion must be keyed on the source id)", key, prefix, key)
		return false
	}
	return true
}

// TestRegistrySpecVersionKeyPrefix_DetectsDrift proves the guard above is
// non-vacuous: a deliberately drifted entry MUST be rejected, and a correct one
// MUST pass. (Uses a sub-test with its own *testing.T so the intentional failure
// does not fail this test.)
func TestRegistrySpecVersionKeyPrefix_DetectsDrift(t *testing.T) {
	cases := []struct {
		name        string
		key         string
		specVersion string
		wantOK      bool
	}{
		{"matching prefix", "openfda", "openfda/1.0.0", true},
		{"hyphenated matching prefix", "ncbi-protein", "ncbi-protein/1.0.0", true},
		{"drifted prefix", "openfda", "open-fda/1.0.0", false},
		{"wrong source prefix", "pdb", "uniprot/1.0.0", false},
		{"no separator", "pdb", "pdb-1.0.0", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var sub testing.T
			ok := assertSpecPrefixMatchesKey(&sub, tc.key, tc.specVersion)
			if ok != tc.wantOK {
				t.Fatalf("assertSpecPrefixMatchesKey(%q, %q) = %v, want %v (failed=%v)",
					tc.key, tc.specVersion, ok, tc.wantOK, sub.Failed())
			}
			if sub.Failed() == tc.wantOK {
				t.Fatalf("sub-test Failed()=%v but wantOK=%v (the guard's pass/fail must be inverse of OK)", sub.Failed(), tc.wantOK)
			}
		})
	}
}
