package idgraph

import (
	"errors"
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

func TestResolve_AuthorityOrdersWinnerByRankNotConfidence(t *testing.T) {
	g := mustBuild(t)
	r := g.Resolve("ENSG1", "ensembl_gene", "uniprot", "")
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
	r := g.Resolve("ENSG1", "ensembl_gene", "uniprot", "")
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
		r := g.Resolve("ENSG2", "ensembl_gene", "uniprot", c.asOf)
		got := len(r.Candidates) == 1
		if got != c.want {
			t.Fatalf("as-of %s: dated edge present=%v, want %v", c.asOf, got, c.want)
		}
	}
	// Empty as-of ("latest") ignores the window.
	if r := g.Resolve("ENSG2", "ensembl_gene", "uniprot", ""); len(r.Candidates) != 1 {
		t.Fatal("empty as-of (latest) must not apply temporal filtering")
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
	r := g.Resolve("X", "g", "p", "")
	got := []string{r.Candidates[0].Value, r.Candidates[1].Value, r.Candidates[2].Value}
	// 0.9 before 0.5; within 0.9, lexicographic A before C.
	want := []string{"A", "C", "B"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tiebreak order wrong: got %v want %v", got, want)
	}
}

func TestResolve_NoMatchIsEmpty(t *testing.T) {
	g := mustBuild(t)
	if r := g.Resolve("NOPE", "ensembl_gene", "uniprot", ""); len(r.Candidates) != 0 || r.Ambiguous || r.ResolvedBy != "" {
		t.Fatalf("unknown id must yield an empty resolution, got %+v", r)
	}
	if r := g.Resolve("ENSG1", "ensembl_gene", "pdb", ""); len(r.Candidates) != 0 {
		t.Fatal("unknown target namespace must yield no candidates")
	}
}

func TestResolve_IsDeterministic(t *testing.T) {
	g := mustBuild(t)
	first := g.Resolve("ENSG1", "ensembl_gene", "uniprot", "")
	for i := 0; i < 50; i++ {
		if !reflect.DeepEqual(g.Resolve("ENSG1", "ensembl_gene", "uniprot", ""), first) {
			t.Fatalf("resolution must be a pure function — run %d differed", i)
		}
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
	if !reflect.DeepEqual(back.Resolve("ENSG1", "ensembl_gene", "uniprot", ""), g.Resolve("ENSG1", "ensembl_gene", "uniprot", "")) {
		t.Fatal("resolution must be identical after a marshal/load round trip")
	}
	// A wrong expected version is caught.
	if _, err := Load(data, "idgraph:sha256:deadbeef"); !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("Load must reject a version mismatch, got %v", err)
	}
}

func TestResolve_NFCNormalizesQueryAndEdges(t *testing.T) {
	// The edge id uses a combining sequence (e + U+0301 COMBINING ACUTE ACCENT);
	// the query uses the precomposed code point (U+00E9 'é'). They are different
	// byte sequences that must resolve identically after NFC normalization.
	combining := "Protéin"  // e + combining acute
	precomposed := "Protéin"      // precomposed é
	if combining == precomposed {
		t.Fatal("test bug: the two forms must be distinct byte sequences")
	}
	edges := []Edge{{FromNamespace: "g", FromID: combining, ToNamespace: "p", ToID: "A", Source: "s", SourceVersion: "1", Confidence: 1}}
	g, err := Build(edges, nil, nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if r := g.Resolve(precomposed, "g", "p", ""); len(r.Candidates) != 1 {
		t.Fatal("NFC normalization must make the combining and precomposed forms resolve identically")
	}
}
