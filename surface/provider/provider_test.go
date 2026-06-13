package provider

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
)

// TestRegistryMatchesLoadedSpecs is the factory-drift guard: the registry's key
// set MUST equal the set of ids in the loaded yaml specs, so there is no source
// without a connector factory and no factory without a source.
func TestRegistryMatchesLoadedSpecs(t *testing.T) {
	specs, err := LoadSpecs()
	if err != nil {
		t.Fatalf("LoadSpecs: %v", err)
	}
	if len(specs) == 0 {
		t.Fatal("LoadSpecs returned no specs")
	}

	specIDs := make([]string, 0, len(specs))
	for _, s := range specs {
		specIDs = append(specIDs, s.ID)
	}
	sort.Strings(specIDs)

	regIDs := make([]string, 0, len(registry))
	for id := range registry {
		regIDs = append(regIDs, id)
	}
	sort.Strings(regIDs)

	if len(specIDs) != len(regIDs) {
		t.Fatalf("count mismatch: %d specs vs %d registry entries\n specs=%v\n registry=%v",
			len(specIDs), len(regIDs), specIDs, regIDs)
	}
	for i := range specIDs {
		if specIDs[i] != regIDs[i] {
			t.Fatalf("id set mismatch at %d: spec %q vs registry %q\n specs=%v\n registry=%v",
				i, specIDs[i], regIDs[i], specIDs, regIDs)
		}
	}
}

// TestLoadSpecsValidatesAndSorts confirms every embedded spec validates and the
// returned slice is sorted by ID.
func TestLoadSpecsValidatesAndSorts(t *testing.T) {
	specs, err := LoadSpecs()
	if err != nil {
		t.Fatalf("LoadSpecs: %v", err)
	}
	// Structural, not a magic number: the registry is the source of truth for
	// how many connectors exist, so assert specs track the registry exactly (the
	// keys==ids guard in TestRegistryMatchesLoadedSpecs proves they're the SAME
	// set) plus a sanity floor. This way a new connector never needs a
	// per-connector count bump here, which would otherwise collide on every
	// parallel-connector merge.
	if len(specs) != len(registry) {
		t.Fatalf("spec/registry count drift: %d specs vs %d registry entries", len(specs), len(registry))
	}
	if len(specs) < 10 {
		t.Fatalf("sanity floor: expected at least 10 specs, got %d", len(specs))
	}
	for i := 1; i < len(specs); i++ {
		if specs[i-1].ID >= specs[i].ID {
			t.Fatalf("specs not sorted by ID at %d: %q >= %q", i, specs[i-1].ID, specs[i].ID)
		}
	}
}

// TestNewEngineBuildsRealResolver builds the full production Engine over a temp
// state root and asserts it exposes a resolver and the full 10-source catalog.
func TestNewEngineBuildsRealResolver(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StateRoot = t.TempDir()
	eng, err := NewEngine(cfg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if eng.GetResolver() == nil {
		t.Fatal("GetResolver returned nil")
	}
	got := eng.Sources()
	// Structural, not a magic number: the built catalog must expose exactly one
	// entry per registered connector (registry is the source of truth), plus a
	// sanity floor. Keeps new connectors from needing a count bump here and
	// avoids per-connector merge churn on this shared file.
	if len(got) != len(registry) {
		t.Fatalf("catalog/registry count drift: %d catalog entries vs %d registry entries", len(got), len(registry))
	}
	if len(got) < 10 {
		t.Fatalf("sanity floor: expected at least 10 catalog entries, got %d", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i-1].SourceID >= got[i].SourceID {
			t.Fatalf("catalog not sorted by SourceID at %d: %q >= %q", i, got[i-1].SourceID, got[i].SourceID)
		}
	}
}

// TestSourcesIsDefensiveCopy proves a caller cannot mutate the Engine's cached
// catalog by mutating the returned slice.
func TestSourcesIsDefensiveCopy(t *testing.T) {
	eng := NewMock(t)
	a := eng.Sources()
	if len(a) == 0 {
		t.Fatal("Sources returned empty")
	}
	orig := a[0].SourceID
	a[0].SourceID = "mutated"
	b := eng.Sources()
	if b[0].SourceID != orig {
		t.Fatalf("Sources is not a defensive copy: mutation leaked (%q != %q)", b[0].SourceID, orig)
	}
}

// TestNewMockSmoke builds the in-memory mock Engine and asserts Sources() returns
// the mock entry with its filter semantics intact.
func TestNewMockSmoke(t *testing.T) {
	eng := NewMock(t)
	if eng.GetResolver() == nil {
		t.Fatal("mock GetResolver returned nil")
	}
	srcs := eng.Sources()
	if len(srcs) != 1 {
		t.Fatalf("expected 1 mock source, got %d", len(srcs))
	}
	e := srcs[0]
	if e.SourceID != "mock" {
		t.Fatalf("expected source id %q, got %q", "mock", e.SourceID)
	}
	if e.Maturity != contract.L2Normalized {
		t.Fatalf("expected default maturity L2Normalized, got %v", e.Maturity)
	}
	// The mock must publish a real, exercisable filter schema: one field with
	// operators and one closed enum.
	var sawOperators, sawEnum bool
	for _, f := range e.Semantics.Fields {
		if len(f.Operators) > 0 {
			sawOperators = true
		}
		if len(f.Enum) > 0 {
			sawEnum = true
		}
	}
	if !sawOperators {
		t.Error("mock semantics has no field with operators")
	}
	if !sawEnum {
		t.Error("mock semantics has no field with a closed enum")
	}
}

// TestNewMockMultipleSources confirms the variadic path builds and sorts multiple
// in-memory sources.
func TestNewMockMultipleSources(t *testing.T) {
	eng := NewMock(t, MockSource{ID: "zeta"}, MockSource{ID: "alpha"})
	srcs := eng.Sources()
	if len(srcs) != 2 {
		t.Fatalf("expected 2 sources, got %d", len(srcs))
	}
	if srcs[0].SourceID != "alpha" || srcs[1].SourceID != "zeta" {
		t.Fatalf("sources not sorted: %q, %q", srcs[0].SourceID, srcs[1].SourceID)
	}
}

// TestMockResolveEndToEnd drives a real Resolve through the mock Engine's resolver,
// proving the full wiring (governor permit, snapshot store, normalize, hash,
// materialize) works against the exported MockConnector and produces a
// reproducible manifest.
func TestMockResolveEndToEnd(t *testing.T) {
	eng := NewMock(t)
	r := eng.GetResolver()
	q := contract.NormalizedQuery{SourceID: "mock", Operation: "search"}
	recs, man, err := r.Resolve(context.Background(), q)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if recs == nil || len(recs.Records) != 2 {
		t.Fatalf("expected 2 normalized records, got %#v", recs)
	}
	if man == nil {
		t.Fatal("nil manifest")
	}
	if !man.Reproducible {
		t.Fatalf("expected reproducible manifest for a complete L2 result, got %#v", man)
	}
}

// TestMockEstimate drives the estimate path through the mock and confirms the
// connector's Plan estimates surface, plus the unknown-source sentinel.
func TestMockEstimate(t *testing.T) {
	eng := NewMock(t)
	r := eng.GetResolver()

	plan, err := r.Estimate(context.Background(), contract.NormalizedQuery{SourceID: "mock", Operation: "estimate"})
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	if plan.EstimatedRecords != 2 {
		t.Fatalf("expected 2 estimated records, got %d", plan.EstimatedRecords)
	}

	_, err = r.Estimate(context.Background(), contract.NormalizedQuery{SourceID: "nope", Operation: "estimate"})
	if !errors.Is(err, resolver.ErrUnknownSource) {
		t.Fatalf("expected ErrUnknownSource for unknown source, got %v", err)
	}
}
