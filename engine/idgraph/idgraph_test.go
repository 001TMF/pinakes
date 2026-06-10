package idgraph

import (
	"errors"
	"math"
	"reflect"
	"testing"
)

// A small, realistic biology fixture: an Ensembl gene that two sources map to
// different UniProt accessions (a real cross-source conflict), plus a dated
// mapping whose validity window matters.
func fixture() ([]Edge, map[Pair]AuthorityPolicy, VersionRegistry) {
	edges := []Edge{
		{FromNamespace: "ensembl_gene", FromID: "ENSG1", ToNamespace: "uniprot", ToID: "P1", Source: "ensembl", SourceVersion: "112", Confidence: 0.90},
		{FromNamespace: "ensembl_gene", FromID: "ENSG1", ToNamespace: "uniprot", ToID: "P2", Source: "refseq", SourceVersion: "r1", Confidence: 0.95},
		// A dated mapping valid only within 2024.
		{FromNamespace: "ensembl_gene", FromID: "ENSG2", ToNamespace: "uniprot", ToID: "P9", Source: "ensembl", SourceVersion: "112", Confidence: 0.80, ValidFrom: "2024-01-01", ValidUntil: "2024-12-31"},
	}
	policies := map[Pair]AuthorityPolicy{
		{From: "ensembl_gene", To: "uniprot"}: {Rank: []string{"ensembl", "refseq"}, AllowConflict: true},
	}
	registry := VersionRegistry{"ensembl@112": "2024-06-15", "refseq@r1": "2024-03-01"}
	return edges, policies, registry
}

func mustBuild(t *testing.T) *Graph {
	t.Helper()
	g, err := Build(fixture())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return g
}

// mustResolve resolves and fails the test on an unexpected error (all fixture
// dates are valid), keeping the call sites terse.
func mustResolve(t *testing.T, g *Graph, fromID, fromNS, toNS, asOf string) Resolution {
	t.Helper()
	r, err := g.Resolve(fromID, fromNS, toNS, asOf)
	if err != nil {
		t.Fatalf("Resolve(%q,%q,%q,%q): %v", fromID, fromNS, toNS, asOf, err)
	}
	return r
}

func TestResolve_AuthorityOrdersWinnerByRankNotConfidence(t *testing.T) {
	g := mustBuild(t)
	r := mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", "")
	if len(r.Candidates) != 2 {
		t.Fatalf("want 2 candidates, got %d", len(r.Candidates))
	}
	// ensembl is ranked first, so it wins despite refseq's higher confidence.
	if r.ResolvedBy != "ensembl" || r.Candidates[0].Value != "P1" {
		t.Fatalf("winner must be ensembl->P1 (rank beats confidence), got %s->%s", r.ResolvedBy, r.Candidates[0].Value)
	}
	if r.Candidates[1].Value != "P2" {
		t.Fatalf("runner-up must be refseq->P2, got %s", r.Candidates[1].Value)
	}
	if !r.Ambiguous {
		t.Fatal("two distinct targets must be flagged Ambiguous")
	}
}

func TestResolve_AllowConflictFalseReturnsOnlyWinner(t *testing.T) {
	edges, _, registry := fixture()
	policies := map[Pair]AuthorityPolicy{
		{From: "ensembl_gene", To: "uniprot"}: {Rank: []string{"ensembl", "refseq"}, AllowConflict: false},
	}
	g, err := Build(edges, policies, registry)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	r := mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", "")
	if len(r.Candidates) != 1 || r.Candidates[0].Value != "P1" {
		t.Fatalf("AllowConflict=false must return only the winner P1, got %+v", r.Candidates)
	}
	if r.Ambiguous {
		t.Fatal("a single returned candidate is not Ambiguous")
	}
}

func TestResolve_AsOfFiltersValidityWindow(t *testing.T) {
	g := mustBuild(t)
	cases := []struct {
		asOf string
		want bool
	}{
		{"2023-12-31", false}, // before the window
		{"2024-01-01", true},  // window start (inclusive)
		{"2024-06-15", true},  // inside
		{"2024-12-31", true},  // window end (inclusive)
		{"2025-01-01", false}, // after the window
	}
	for _, c := range cases {
		r := mustResolve(t, g, "ENSG2", "ensembl_gene", "uniprot", c.asOf)
		got := len(r.Candidates) == 1
		if got != c.want {
			t.Fatalf("as-of %s: dated edge present=%v, want %v", c.asOf, got, c.want)
		}
	}
	// Empty as-of ("latest") ignores the window.
	if r := mustResolve(t, g, "ENSG2", "ensembl_gene", "uniprot", ""); len(r.Candidates) != 1 {
		t.Fatal("empty as-of (latest) must not apply temporal filtering")
	}
}

func TestResolve_RejectsMalformedAsOf(t *testing.T) {
	g := mustBuild(t)
	// A malformed as-of would mis-filter silently under lexicographic comparison;
	// it must error loudly instead.
	for _, bad := range []string{"2024/01/01", "2024-13-01", "2024-02-30", "06-15-2024", "latest"} {
		if _, err := g.Resolve("ENSG2", "ensembl_gene", "uniprot", bad); !errors.Is(err, ErrInvalidDate) {
			t.Fatalf("malformed as-of %q must return ErrInvalidDate, got %v", bad, err)
		}
	}
}

func TestResolve_ConfidenceThenLexicographicTiebreak(t *testing.T) {
	// Same source, same id-pair source, different targets/confidence: rank is
	// equal, so confidence then lexicographic decides.
	edges := []Edge{
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "B", Source: "s", SourceVersion: "1", Confidence: 0.5},
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.9},
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "C", Source: "s", SourceVersion: "1", Confidence: 0.9},
	}
	g, err := Build(edges, nil, nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	r := mustResolve(t, g, "X", "g", "p", "")
	got := []string{r.Candidates[0].Value, r.Candidates[1].Value, r.Candidates[2].Value}
	// 0.9 before 0.5; within 0.9, lexicographic A before C.
	want := []string{"A", "C", "B"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tiebreak order wrong: got %v want %v", got, want)
	}
}

// TestSortByAuthority_TotalOrder exercises every tiebreak level of the comparator
// directly (some are unreachable through Resolve because Build dedups by key, but
// the comparator must still be a total order for robustness).
func TestSortByAuthority_TotalOrder(t *testing.T) {
	e := func(src, ver, to, vf, vu string) Edge {
		return Edge{Source: src, SourceVersion: ver, ToID: to, ValidFrom: vf, ValidUntil: vu, Confidence: 0.9}
	}
	key := func(x Edge) string {
		return x.Source + "|" + x.SourceVersion + "|" + x.ToID + "|" + x.ValidFrom + "|" + x.ValidUntil
	}
	edges := []Edge{
		e("t", "1", "A", "", ""),                     // differ Source (t > s)
		e("s", "2", "A", "", ""),                     // differ SourceVersion
		e("s", "1", "B", "", ""),                     // differ ToID
		e("s", "1", "A", "2024-02-01", ""),           // differ ValidFrom
		e("s", "1", "A", "2024-01-01", "2024-12-01"), // differ ValidUntil (later)
		e("s", "1", "A", "2024-01-01", "2024-06-01"), // differ ValidUntil (earlier)
		e("s", "1", "A", "", ""),                     // the minimum
	}
	sortByAuthority(edges, AuthorityPolicy{}) // empty rank: all equal rank
	got := make([]string, len(edges))
	for i, x := range edges {
		got[i] = key(x)
	}
	want := []string{
		"s|1|A||",
		"s|1|A|2024-01-01|2024-06-01",
		"s|1|A|2024-01-01|2024-12-01",
		"s|1|A|2024-02-01|",
		"s|1|B||",
		"s|2|A||",
		"t|1|A||",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sortByAuthority total order wrong:\n got %v\nwant %v", got, want)
	}
}

func TestResolve_NoMatchIsEmpty(t *testing.T) {
	g := mustBuild(t)
	if r := mustResolve(t, g, "NOPE", "ensembl_gene", "uniprot", ""); len(r.Candidates) != 0 || r.Ambiguous || r.ResolvedBy != "" {
		t.Fatalf("unknown id must yield an empty resolution, got %+v", r)
	}
	if r := mustResolve(t, g, "ENSG1", "ensembl_gene", "pdb", ""); len(r.Candidates) != 0 {
		t.Fatal("unknown target namespace must yield no candidates")
	}
}

func TestResolve_MultipleNamespacePairsApplyPerPairPolicy(t *testing.T) {
	// Two pairs with DIFFERENT rank orders for overlapping sources; each query must
	// use its own pair's policy, not a global one.
	edges := []Edge{
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "PA", Source: "a", SourceVersion: "1", Confidence: 0.5},
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "PB", Source: "b", SourceVersion: "1", Confidence: 0.9},
		{FromNamespace: "p", FromID: "PA", ToNamespace: "d", ToID: "DA", Source: "a", SourceVersion: "1", Confidence: 0.5},
		{FromNamespace: "p", FromID: "PA", ToNamespace: "d", ToID: "DB", Source: "b", SourceVersion: "1", Confidence: 0.9},
	}
	policies := map[Pair]AuthorityPolicy{
		{From: "g", To: "p"}: {Rank: []string{"a", "b"}, AllowConflict: true}, // a wins here
		{From: "p", To: "d"}: {Rank: []string{"b", "a"}, AllowConflict: true}, // b wins here
	}
	g, err := Build(edges, policies, nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if r := mustResolve(t, g, "X", "g", "p", ""); r.ResolvedBy != "a" {
		t.Fatalf("pair g->p ranks a first, got winner %s", r.ResolvedBy)
	}
	if r := mustResolve(t, g, "PA", "p", "d", ""); r.ResolvedBy != "b" {
		t.Fatalf("pair p->d ranks b first, got winner %s", r.ResolvedBy)
	}
}

func TestResolution_WinnerAndToAmbiguity(t *testing.T) {
	g := mustBuild(t)
	r := mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", "")
	if v, ok := r.Winner(); !ok || v != "P1" {
		t.Fatalf("Winner must be (P1, true), got (%q, %v)", v, ok)
	}
	amb := r.ToAmbiguity("uniprot_id")
	if amb.Field != "uniprot_id" || amb.ResolvedBy != "ensembl" || len(amb.Candidates) != 2 {
		t.Fatalf("ToAmbiguity wrong: %+v", amb)
	}
	// Empty resolution has no winner.
	empty := mustResolve(t, g, "NOPE", "ensembl_gene", "uniprot", "")
	if v, ok := empty.Winner(); ok || v != "" {
		t.Fatalf("empty resolution Winner must be (\"\", false), got (%q, %v)", v, ok)
	}
}

func TestResolve_IsDeterministic(t *testing.T) {
	g := mustBuild(t)
	first := mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", "")
	for i := 0; i < 50; i++ {
		if !reflect.DeepEqual(mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", ""), first) {
			t.Fatalf("resolution must be a pure function — run %d differed", i)
		}
	}
}

// goldenVersion pins the exact content hash of the fixture graph. If the canonical
// serialization (field order, NFC, float 'e'-form, sort) ever changes, this fails
// LOUDLY — a silent reproducibility-breaking drift becomes a visible code-review
// event. Recompute deliberately when the serialization is intentionally changed.
const goldenVersion = "idgraph:sha256:82d14e34337d710489237fd44107521fa75a09546a5db5a0ccf2bca7f7363d63"

func TestVersion_GoldenHash(t *testing.T) {
	g := mustBuild(t)
	if g.Version() != goldenVersion {
		t.Fatalf("fixture graph version drifted:\n got %s\nwant %s\n(if the serialization change was intentional, update goldenVersion)", g.Version(), goldenVersion)
	}
}

func TestVersion_StableAcrossInputOrderAndBuilds(t *testing.T) {
	edges, policies, registry := fixture()
	g1, _ := Build(edges, policies, registry)
	// Reverse the input order; the canonical sort must produce the same version.
	rev := make([]Edge, len(edges))
	for i := range edges {
		rev[len(edges)-1-i] = edges[i]
	}
	g2, _ := Build(rev, policies, registry)
	if g1.Version() != g2.Version() {
		t.Fatalf("version must be independent of input edge order: %s != %s", g1.Version(), g2.Version())
	}
	if g1.Version() == "" || g1.Version()[:len(VersionPrefix)] != VersionPrefix {
		t.Fatalf("version must carry the %q prefix, got %q", VersionPrefix, g1.Version())
	}
}

func TestVersion_ChangesWithContent(t *testing.T) {
	edges, policies, registry := fixture()
	base, _ := Build(edges, policies, registry)

	// A 1e-10 confidence change must change the version.
	e2 := append([]Edge(nil), edges...)
	e2[0].Confidence += 1e-10
	g2, _ := Build(e2, policies, registry)
	if g2.Version() == base.Version() {
		t.Fatal("a tiny confidence change must change the version hash")
	}

	// A policy rank reordering must change the version.
	pol3 := map[Pair]AuthorityPolicy{
		{From: "ensembl_gene", To: "uniprot"}: {Rank: []string{"refseq", "ensembl"}, AllowConflict: true},
	}
	g3, _ := Build(edges, pol3, registry)
	if g3.Version() == base.Version() {
		t.Fatal("a policy rank change must change the version hash")
	}

	// A registry date change must change the version.
	reg4 := VersionRegistry{"ensembl@112": "2024-06-16", "refseq@r1": "2024-03-01"}
	g4, _ := Build(edges, policies, reg4)
	if g4.Version() == base.Version() {
		t.Fatal("a registry date change must change the version hash")
	}
}

func TestBuild_RejectsConflictingEdgesButDedupsExact(t *testing.T) {
	// Same key (from,to,source,source-version) but different confidence -> conflict.
	conflict := []Edge{
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.5},
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.9},
	}
	if _, err := Build(conflict, nil, nil); !errors.Is(err, ErrConflictingEdge) {
		t.Fatalf("conflicting edges must be rejected with ErrConflictingEdge, got %v", err)
	}
	// Exact duplicates are deduped to one.
	dup := []Edge{
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.9},
		{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.9},
	}
	g, err := Build(dup, nil, nil)
	if err != nil {
		t.Fatalf("exact duplicates must build, got %v", err)
	}
	if len(g.Edges()) != 1 {
		t.Fatalf("exact duplicates must dedup to 1 edge, got %d", len(g.Edges()))
	}
}

func TestBuild_Validation(t *testing.T) {
	good := Edge{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.5}
	mk := func(mut func(*Edge)) []Edge { e := good; mut(&e); return []Edge{e} }

	if _, err := Build(mk(func(e *Edge) { e.FromID = "" }), nil, nil); !errors.Is(err, ErrInvalidEdge) {
		t.Fatal("empty from_id must be rejected")
	}
	if _, err := Build(mk(func(e *Edge) { e.Confidence = 1.5 }), nil, nil); !errors.Is(err, ErrInvalidEdge) {
		t.Fatal("confidence > 1 must be rejected")
	}
	if _, err := Build(mk(func(e *Edge) { e.ValidFrom = "2024/01/01" }), nil, nil); !errors.Is(err, ErrInvalidDate) {
		t.Fatal("malformed date must be rejected")
	}
	if _, err := Build(mk(func(e *Edge) { e.ValidFrom = "2024-13-01" }), nil, nil); !errors.Is(err, ErrInvalidDate) {
		t.Fatal("month 13 must be rejected")
	}
	if _, err := Build(mk(func(e *Edge) { e.ValidFrom = "2024-06-30"; e.ValidUntil = "2024-01-01" }), nil, nil); !errors.Is(err, ErrInvalidEdge) {
		t.Fatal("valid_from after valid_until must be rejected")
	}
	// AllowConflict=false with empty Rank is an unusable policy.
	pol := map[Pair]AuthorityPolicy{{From: "g", To: "p"}: {AllowConflict: false}}
	if _, err := Build([]Edge{good}, pol, nil); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatal("AllowConflict=false with empty Rank must be rejected")
	}
	// A bad registry date is rejected.
	if _, err := Build([]Edge{good}, nil, VersionRegistry{"s@1": "nope"}); !errors.Is(err, ErrInvalidDate) {
		t.Fatal("malformed registry date must be rejected")
	}
}

func TestBuild_RejectsNonFiniteAndImpossibleDates(t *testing.T) {
	good := Edge{FromNamespace: "g", FromID: "X", ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 0.5}
	mk := func(mut func(*Edge)) []Edge { e := good; mut(&e); return []Edge{e} }

	// NaN and ±Inf confidence must be rejected (they slip past a naive range check).
	for _, c := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := Build(mk(func(e *Edge) { e.Confidence = c }), nil, nil); !errors.Is(err, ErrInvalidEdge) {
			t.Fatalf("non-finite confidence %v must be rejected", c)
		}
	}
	// Impossible calendar dates must be rejected, not just out-of-range ones.
	for _, d := range []string{"2024-02-30", "2023-02-29", "2024-04-31", "2024-06-31", "2024-11-31", "2024-00-10", "2024-01-00"} {
		if _, err := Build(mk(func(e *Edge) { e.ValidFrom = d }), nil, nil); !errors.Is(err, ErrInvalidDate) {
			t.Fatalf("impossible date %q must be rejected", d)
		}
	}
	// And a real leap day IS accepted.
	if _, err := Build(mk(func(e *Edge) { e.ValidFrom = "2024-02-29" }), nil, nil); err != nil {
		t.Fatalf("2024 is a leap year; 2024-02-29 must be accepted, got %v", err)
	}
}

func TestMarshalLoad_RoundTripReproducesVersion(t *testing.T) {
	g := mustBuild(t)
	data := g.Marshal()
	back, err := Load(data, g.Version())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if back.Version() != g.Version() {
		t.Fatalf("round-trip must reproduce the version: %s != %s", back.Version(), g.Version())
	}
	// And resolve identically after a round trip.
	if !reflect.DeepEqual(mustResolve(t, back, "ENSG1", "ensembl_gene", "uniprot", ""), mustResolve(t, g, "ENSG1", "ensembl_gene", "uniprot", "")) {
		t.Fatal("resolution must be identical after a marshal/load round trip")
	}
	// A wrong expected version is caught.
	if _, err := Load(data, "idgraph:sha256:deadbeef"); !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("Load must reject a version mismatch, got %v", err)
	}
}

func TestLoad_ErrorPaths(t *testing.T) {
	// Malformed JSON.
	if _, err := Load([]byte("{not json"), ""); err == nil {
		t.Fatal("malformed JSON must error")
	}
	// A non-numeric confidence string in the persisted form.
	if _, err := Load([]byte(`{"edges":[{"from_namespace":"g","from_id":"X","to_namespace":"p","to_id":"A","source":"s","source_version":"1","confidence":"abc","valid_from":"","valid_until":""}],"policies":[],"registry":[]}`), ""); err == nil {
		t.Fatal("a non-numeric confidence must error")
	}
	// A persisted blob that fails Build validation (empty required field) is rejected.
	if _, err := Load([]byte(`{"edges":[{"from_namespace":"","from_id":"X","to_namespace":"p","to_id":"A","source":"s","source_version":"1","confidence":"5e-1","valid_from":"","valid_until":""}],"policies":[],"registry":[]}`), ""); !errors.Is(err, ErrInvalidEdge) {
		t.Fatalf("Load must re-validate via Build and reject bad edges, got %v", err)
	}
}

func TestResolve_NFCNormalizesQueryAndEdges(t *testing.T) {
	// The edge id uses a combining sequence (e + U+0301 COMBINING ACUTE ACCENT);
	// the query uses the precomposed code point (U+00E9). They are different byte
	// sequences that must resolve identically after NFC normalization. Built from
	// runes so the source has no ambiguous Unicode literal.
	combining := "Prot" + string([]rune{'e', 0x0301}) + "in"
	precomposed := "Prot" + string(rune(0x00e9)) + "in"
	if combining == precomposed {
		t.Fatal("test bug: the two forms must be distinct byte sequences")
	}
	edges := []Edge{{FromNamespace: "g", FromID: combining, ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 1}}
	g, err := Build(edges, nil, nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if r := mustResolve(t, g, precomposed, "g", "p", ""); len(r.Candidates) != 1 {
		t.Fatal("NFC normalization must make the combining and precomposed forms resolve identically")
	}
}
