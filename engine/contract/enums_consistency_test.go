package contract

import "testing"

// TestEnumConsistency is the drift guard for the hand-written enum String/Valid/Parse
// switches (issue #14, resolved as "guard, don't generate" — the switches are stable,
// wire-critical, and idiomatic, so rather than codegen them we assert they stay in
// lockstep). For every enum, iterating the underlying uint8 space contiguously from 0:
//
//   - the Valid set is contiguous from 0 (matches the iota declaration), and every
//     Valid value has a REAL, distinct String() — never the "unknown"/"L?" default
//     sentinel. This is the load-bearing check: add a new const without adding its
//     String case and the test fails (Valid says true while String() returns the
//     sentinel), so the three switches can never silently drift apart.
//   - every value past the bound is NOT Valid and String()s to the default sentinel.
//   - where the enum has a Parse, Parse(String(v)) round-trips to v for every valid v,
//     and Parse rejects the default sentinel and junk.
//
// A failure here means a String / Valid / Parse switch was edited without the others.
func TestEnumConsistency(t *testing.T) {
	cases := []struct {
		name       string
		defaultStr string
		str        func(uint8) string
		valid      func(uint8) bool
		parse      func(string) (uint8, bool) // nil if the enum has no Parse
	}{
		{
			name: "MaturityLevel", defaultStr: "L?",
			str:   func(i uint8) string { return MaturityLevel(i).String() },
			valid: func(i uint8) bool { return MaturityLevel(i).Valid() },
			parse: func(s string) (uint8, bool) { m, ok := ParseMaturityLevel(s); return uint8(m), ok },
		},
		{
			name: "LicensePosture", defaultStr: "unknown",
			str:   func(i uint8) string { return LicensePosture(i).String() },
			valid: func(i uint8) bool { return LicensePosture(i).Valid() },
		},
		{
			name: "ServedFromKind", defaultStr: "unknown",
			str:   func(i uint8) string { return ServedFromKind(i).String() },
			valid: func(i uint8) bool { return ServedFromKind(i).Valid() },
		},
		{
			name: "CompletenessState", defaultStr: "unknown",
			str:   func(i uint8) string { return CompletenessState(i).String() },
			valid: func(i uint8) bool { return CompletenessState(i).Valid() },
		},
		{
			name: "PaginationStyle", defaultStr: "unknown",
			str:   func(i uint8) string { return PaginationStyle(i).String() },
			valid: func(i uint8) bool { return PaginationStyle(i).Valid() },
			parse: func(s string) (uint8, bool) { p, ok := ParsePaginationStyle(s); return uint8(p), ok },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string]uint8{}
			bound := -1 // highest contiguous Valid index seen so far
			for i := 0; i <= 255; i++ {
				v := uint8(i)
				s := tc.str(v)
				if tc.valid(v) {
					if i != bound+1 {
						t.Fatalf("%s: Valid is non-contiguous at %d (must be contiguous from 0, matching iota)", tc.name, i)
					}
					bound = i
					if s == tc.defaultStr {
						t.Errorf("%s(%d) is Valid but String()=%q (the default sentinel) — a const was added without its String case (drift)", tc.name, i, s)
					}
					if prev, dup := seen[s]; dup {
						t.Errorf("%s: String %q produced by both value %d and %d", tc.name, s, prev, i)
					}
					seen[s] = v
					if tc.parse != nil {
						if got, ok := tc.parse(s); !ok || got != v {
							t.Errorf("%s: Parse(%q) = (%d, %v), want (%d, true) — Parse and String are out of sync", tc.name, s, got, ok, v)
						}
					}
				} else if s != tc.defaultStr {
					t.Errorf("%s(%d) is NOT Valid but String()=%q, want the default %q", tc.name, i, s, tc.defaultStr)
				}
			}
			if bound < 0 {
				t.Fatalf("%s: found no valid values", tc.name)
			}
			if tc.parse != nil {
				if _, ok := tc.parse(tc.defaultStr); ok {
					t.Errorf("%s: Parse(%q) accepted the default sentinel", tc.name, tc.defaultStr)
				}
				if _, ok := tc.parse("definitely-not-a-valid-enum-value"); ok {
					t.Errorf("%s: Parse accepted obvious junk", tc.name)
				}
			}
		})
	}
}
