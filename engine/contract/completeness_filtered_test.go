package contract

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFilteredState_StringAndPredicates(t *testing.T) {
	if FilteredState.String() != "filtered" {
		t.Fatalf("FilteredState token = %q, want filtered", FilteredState.String())
	}
	if !FilteredState.Valid() {
		t.Fatal("FilteredState must be Valid")
	}
	c := NewFiltered(2, 1, "scanned 6, matched 2, returned 1")
	if c.State != FilteredState {
		t.Fatalf("state = %s, want filtered", c.State)
	}
	if c.AuthoritativeCount != 2 || c.ReconciledCount != 1 {
		t.Fatalf("want authoritative=2 reconciled=1, got %d/%d", c.AuthoritativeCount, c.ReconciledCount)
	}
	if !c.IsExact() {
		t.Fatal("a Filtered result reports an exact count => IsExact() must be true")
	}
	if c.IsComplete() {
		t.Fatal("Filtered is not Complete")
	}
	if c.Reconciled() {
		t.Fatal("Filtered must not report Reconciled() (its count is not an upstream total)")
	}
}

func TestIsExact_OnlyCompleteAndFiltered(t *testing.T) {
	if !NewComplete(3, 3).IsExact() {
		t.Error("Complete must be exact")
	}
	if !NewFiltered(3, 3, "r").IsExact() {
		t.Error("Filtered must be exact")
	}
	if NewBestEffort(2, "r").IsExact() {
		t.Error("BestEffort must not be exact")
	}
	if NewPartial(2, "r", "cur").IsExact() {
		t.Error("Partial must not be exact")
	}
}

func TestNewFiltered_PanicsOnImpossibleShape(t *testing.T) {
	mustPanic(t, "returned > matched", func() { NewFiltered(1, 2, "r") })
	mustPanic(t, "empty reason", func() { NewFiltered(2, 1, "") })
	mustPanic(t, "negative", func() { NewFiltered(-1, 0, "r") })
}

func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: expected panic, got none", name)
		}
	}()
	fn()
}

func TestCompletenessState_MarshalJSON_Token(t *testing.T) {
	cases := map[CompletenessState]string{
		CompleteState:   `"complete"`,
		BestEffortState: `"best_effort"`,
		PartialState:    `"partial"`,
		FilteredState:   `"filtered"`,
	}
	for st, want := range cases {
		b, err := json.Marshal(st)
		if err != nil {
			t.Fatalf("marshal %s: %v", st, err)
		}
		if string(b) != want {
			t.Fatalf("marshal %s = %s, want %s", st, b, want)
		}
	}
	// An invalid state must not marshal.
	if _, err := json.Marshal(CompletenessState(99)); err == nil {
		t.Fatal("marshaling an invalid state must error")
	}
}

func TestCompletenessState_UnmarshalJSON_TokenAndOrdinal(t *testing.T) {
	var s CompletenessState
	// Token form (the wire format).
	if err := json.Unmarshal([]byte(`"filtered"`), &s); err != nil || s != FilteredState {
		t.Fatalf("unmarshal token: got %s err=%v", s, err)
	}
	// Backward-compatible integer ordinal (manifests written before the token codec).
	if err := json.Unmarshal([]byte(`0`), &s); err != nil || s != CompleteState {
		t.Fatalf("unmarshal ordinal 0: got %s err=%v", s, err)
	}
	if err := json.Unmarshal([]byte(`1`), &s); err != nil || s != BestEffortState {
		t.Fatalf("unmarshal ordinal 1: got %s err=%v", s, err)
	}
	// Unknown token and out-of-range ordinal are rejected.
	if err := json.Unmarshal([]byte(`"nonsense"`), &s); err == nil {
		t.Fatal("unknown token must be rejected")
	}
	if err := json.Unmarshal([]byte(`99`), &s); err == nil {
		t.Fatal("out-of-range ordinal must be rejected")
	}
}

func TestCompleteness_JSONRoundTripFiltered(t *testing.T) {
	in := NewFiltered(266, 1, "scanned 3279; 266 matched [collection_date in window]; returned 1")
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(b), `"state":"filtered"`) {
		t.Fatalf("manifest JSON must carry the token state, got %s", b)
	}
	if !strings.Contains(string(b), `"authoritative_count":266`) {
		t.Fatalf("the exact match count must serialize as authoritative_count, got %s", b)
	}
	var out Completeness
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.State != FilteredState || out.AuthoritativeCount != 266 || out.ReconciledCount != 1 {
		t.Fatalf("round-trip mismatch: %+v", out)
	}
}
