package canon

import (
	"bytes"
	"errors"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/provenir-bio/provenir/engine/contract"
)

// ============================================================================
// ADVERSARIAL SUITE
//
// These tests are written by an INDEPENDENT verifier whose goal is to BREAK the
// determinism guarantee: find a way the SAME logical record produces two
// different hashes, or two DIFFERENT logical records collide, or the output
// depends on environment / map-iteration order / run order / concurrency.
//
// Each test states the attack it mounts. A failing test is a determinism bug.
//
// All Unicode test strings are built from explicit code points so the on-disk
// bytes are unambiguous regardless of editor normalization:
//   precomposed é  = U+00E9
//   decomposed  é  = "e" + U+0301 (combining acute)
//   precomposed Å  = U+00C5
//   decomposed  Å  = "A" + U+030A (combining ring above)
// ============================================================================

const (
	eAcuteNFC = "é"      // é precomposed
	eAcuteNFD = "é"     // é decomposed
	aRingNFC  = "Å"      // Å precomposed
	aRingNFD  = "Å"     // Å decomposed
)

// ----------------------------------------------------------------------------
// ATTACK 1: NFC-colliding object keys + UNSTABLE sort.
//
// appendObject / appendStringMap normalize each key with nfc() and then sort
// the *normalized* keys. If two BYTE-DISTINCT original keys normalize to the
// SAME NFC string (precomposed é vs decomposed é), then after normalization the
// sort sees two EQUAL keys. The original implementation used sort.Slice (NOT
// stable) keyed only on the normalized key, so the relative order of the two
// colliding entries was decided by an unstable sort over a slice built from the
// (randomized) Go map-iteration order. That made the SAME logical map serialize
// two different ways across runs -> non-deterministic hash, AND emitted a
// DUPLICATE JSON key (two logically distinct fields collapsed into one).
//
// FIX: such a collision is now a hard, deterministic error (ErrDuplicateKey) on
// every run — complete-or-fail-loudly, never an order-dependent silent pick.
// ----------------------------------------------------------------------------

func TestAdversarial_NFCCollidingKeys_FieldsMap(t *testing.T) {
	nfcKey := "caf" + eAcuteNFC
	nfdKey := "caf" + eAcuteNFD
	if nfcKey == nfdKey {
		t.Fatal("setup wrong: byte-distinct keys expected")
	}
	if nfc(nfcKey) != nfc(nfdKey) {
		t.Fatal("setup wrong: keys must be NFC-equal")
	}

	build := func() contract.NormalizedRecords {
		return set(rec("L:1", "A", map[string]any{
			nfcKey: int64(1),
			nfdKey: int64(2),
			// a few extra keys to perturb map layout / iteration order
			"zzz": int64(3),
			"aaa": int64(4),
			"mmm": int64(5),
		}))
	}

	for i := 0; i < 4000; i++ {
		if _, err := Marshal(build()); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("iter %d: NFC-colliding field keys must error ErrDuplicateKey "+
				"(else map-order picks the winner non-deterministically), got %v", i, err)
		}
	}
}

func TestAdversarial_NFCCollidingKeys_UnitsMap(t *testing.T) {
	build := func() contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID:       "L:1",
			SourceAccession: "A",
			Units: map[string]string{
				eAcuteNFC: "Da",
				eAcuteNFD: "ppm",
				"z":       "x",
				"a":       "y",
			},
			Fields: map[string]any{"v": int64(1)},
		})
	}
	for i := 0; i < 4000; i++ {
		if _, err := Marshal(build()); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("iter %d: NFC-colliding units keys must error ErrDuplicateKey, got %v", i, err)
		}
	}
}

func TestAdversarial_NestedNFCCollidingKeys(t *testing.T) {
	build := func() contract.NormalizedRecords {
		return set(rec("L:1", "A", map[string]any{
			"outer": map[string]any{
				"deep": map[string]any{
					aRingNFC: int64(1),
					aRingNFD: int64(2),
					"pad1":   int64(3),
					"pad2":   int64(4),
				},
			},
		}))
	}
	for i := 0; i < 4000; i++ {
		if _, err := Marshal(build()); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("iter %d: nested NFC-colliding keys must error ErrDuplicateKey, got %v", i, err)
		}
	}
}

// A non-colliding map with a genuine NFD key (no twin) must still normalize and
// hash deterministically — the fix must not reject legitimate single keys.
func TestAdversarial_LoneNFDKeyStillCanonicalizes(t *testing.T) {
	nfd := set(rec("L:1", "A", map[string]any{"caf" + eAcuteNFD: int64(1)}))
	nfcEquivalent := set(rec("L:1", "A", map[string]any{"caf" + eAcuteNFC: int64(1)}))
	hNFD, err := Hash(nfd)
	if err != nil {
		t.Fatalf("lone NFD key errored: %v", err)
	}
	hNFC, err := Hash(nfcEquivalent)
	if err != nil {
		t.Fatalf("NFC key errored: %v", err)
	}
	if hNFD != hNFC {
		t.Fatalf("lone NFD key did not normalize to its NFC twin: %s vs %s", hNFD, hNFC)
	}
}

// ----------------------------------------------------------------------------
// ATTACK 2: Ambiguity candidate sort TIE on the full (value, source,
// source_version) tuple, but differing on a NON-key field (confidence /
// valid_from / valid_until). The spec sorts candidates by that tuple;
// sort.SliceStable preserves the *input* (discovery) order on ties. So two
// semantically identical candidate SETS that were merely DISCOVERED in
// different order serialized differently -> different hash for what is meant to
// be discovery-order-independent content.
//
// FIX: the candidate comparison is extended to a TOTAL order (confidence,
// valid_from, valid_until as deterministic tie-breakers), so discovery order
// can no longer leak.
// ----------------------------------------------------------------------------

func TestAdversarial_CandidateTieDiscoveryOrderLeaks_Confidence(t *testing.T) {
	mk := func(cands []contract.AmbiguityCandidate) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID:       "L:1",
			SourceAccession: "A",
			Ambiguities:     []contract.Ambiguity{{Field: "xref", Candidates: cands}},
			Fields:          map[string]any{"v": int64(1)},
		})
	}
	a := contract.AmbiguityCandidate{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.1}
	b := contract.AmbiguityCandidate{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.9}

	hAB := mustHash(t, mk([]contract.AmbiguityCandidate{a, b}))
	hBA := mustHash(t, mk([]contract.AmbiguityCandidate{b, a}))
	if hAB != hBA {
		t.Fatalf("candidate discovery order leaked through a sort-key TIE (confidence): %s vs %s", hAB, hBA)
	}
}

func TestAdversarial_CandidateTieDiscoveryOrderLeaks_ValidWindow(t *testing.T) {
	mk := func(cands []contract.AmbiguityCandidate) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID:       "L:1",
			SourceAccession: "A",
			Ambiguities:     []contract.Ambiguity{{Field: "xref", Candidates: cands}},
			Fields:          map[string]any{"v": int64(1)},
		})
	}
	// Same (value, source, source_version, confidence) but different validity
	// windows — must still be discovery-order independent.
	a := contract.AmbiguityCandidate{Value: "X", Source: "s", Confidence: 0.5, ValidFrom: "2020", ValidUntil: "2021"}
	b := contract.AmbiguityCandidate{Value: "X", Source: "s", Confidence: 0.5, ValidFrom: "2022", ValidUntil: "2023"}

	hAB := mustHash(t, mk([]contract.AmbiguityCandidate{a, b}))
	hBA := mustHash(t, mk([]contract.AmbiguityCandidate{b, a}))
	if hAB != hBA {
		t.Fatalf("candidate discovery order leaked through a validity-window tie: %s vs %s", hAB, hBA)
	}
}

// Many candidates with heavy ties, permuted many times, must be stable. This
// exercises the total-order tie-break under random discovery orders.
func TestAdversarial_CandidateOrderInvariant_Property(t *testing.T) {
	cands := []contract.AmbiguityCandidate{
		{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.1},
		{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.9},
		{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.5, ValidFrom: "2020"},
		{Value: "X", Source: "s", SourceVersion: "1", Confidence: 0.5, ValidFrom: "2021"},
		{Value: "Y", Source: "s", Confidence: 0.5},
		{Value: "X", Source: "t", Confidence: 0.5},
	}
	mk := func(c []contract.AmbiguityCandidate) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID: "L:1", SourceAccession: "A",
			Ambiguities: []contract.Ambiguity{{Field: "f", Candidates: c}},
			Fields:      map[string]any{"v": int64(1)},
		})
	}
	want := mustHash(t, mk(cands))
	// reverse
	rev := make([]contract.AmbiguityCandidate, len(cands))
	for i := range cands {
		rev[i] = cands[len(cands)-1-i]
	}
	if got := mustHash(t, mk(rev)); got != want {
		t.Fatalf("reversed candidate order changed hash: %s vs %s", got, want)
	}
	// rotate
	rot := append(append([]contract.AmbiguityCandidate{}, cands[3:]...), cands[:3]...)
	if got := mustHash(t, mk(rot)); got != want {
		t.Fatalf("rotated candidate order changed hash: %s vs %s", got, want)
	}
}

// ----------------------------------------------------------------------------
// ATTACK 3: invalid UTF-8 in a string value / key. NFC normalization of invalid
// UTF-8 and byte-wise emission must be DETERMINISTIC (same bytes in -> same
// bytes out, every run). We don't require "correctness", only stability.
// ----------------------------------------------------------------------------

func TestAdversarial_InvalidUTF8Deterministic(t *testing.T) {
	bad := string([]byte{0xff, 0xfe, 0x41, 0x80, 0xc3, 0x28}) // invalid sequences
	build := func() contract.NormalizedRecords {
		return set(rec("L:1", "A", map[string]any{
			"k":  bad,
			bad:  "v",
			"k2": "ok",
		}))
	}
	want := mustHash(t, build())
	for i := 0; i < 2000; i++ {
		if got := mustHash(t, build()); got != want {
			t.Fatalf("iter %d: invalid-UTF-8 string hashed non-deterministically: got %s want %s", i, got, want)
		}
	}
}

// ----------------------------------------------------------------------------
// ATTACK 4: two records with NFC-equal (logical_id, accession) but different
// fields must be a hard error rather than an order-dependent silent pick.
// ----------------------------------------------------------------------------

func TestAdversarial_DuplicateCanonicalPairIsHardError(t *testing.T) {
	r := set(
		rec("id"+eAcuteNFC, "acc", map[string]any{"v": int64(1)}),
		rec("id"+eAcuteNFD, "acc", map[string]any{"v": int64(2)}),
	)
	if _, err := Marshal(r); !errors.Is(err, ErrDuplicateRecord) {
		t.Fatalf("NFC-equal (logical_id, accession) with different fields must be ErrDuplicateRecord, got %v", err)
	}
}

// ----------------------------------------------------------------------------
// ATTACK 5: concurrency. Marshal/Hash must not mutate shared state and must be
// deterministic when called from many goroutines on the SAME input value
// (shared maps/slices). If the encoder sorts an input slice in place, callers
// race and corrupt each other.
// ----------------------------------------------------------------------------

func TestAdversarial_ConcurrentHashingDeterministic(t *testing.T) {
	shared := set(contract.NormalizedRecord{
		LogicalID:       "L:1",
		SourceAccession: "A",
		Units:           map[string]string{"mass": "Da", "abundance": "ppm", "length": "bp"},
		Ambiguities: []contract.Ambiguity{{
			Field: "xref",
			Candidates: []contract.AmbiguityCandidate{
				{Value: "C", Source: "z", Confidence: 0.5},
				{Value: "A", Source: "y", Confidence: 0.9},
				{Value: "B", Source: "x", Confidence: 0.1},
				{Value: "A", Source: "y", Confidence: 0.1}, // tie on (value,source)
			},
		}},
		Fields: map[string]any{
			"nested":  map[string]any{"z": int64(1), "a": int64(2), "m": int64(3)},
			"list":    []any{int64(3), int64(1), int64(2)},
			"symbol":  "BRCA2",
			"score":   0.4138,
			"records": []any{map[string]any{"q": int64(1), "b": int64(2)}},
		},
	})

	want := mustHash(t, shared)

	const goroutines = 64
	const iters = 200
	var wg sync.WaitGroup
	errCh := make(chan string, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				got, err := Hash(shared)
				if err != nil {
					errCh <- "error: " + err.Error()
					return
				}
				if got != want {
					errCh <- "hash drift under concurrency: got " + got + " want " + want
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	if msg, ok := <-errCh; ok {
		t.Fatalf("concurrency attack succeeded: %s", msg)
	}
	runtime.GC()
}

// ----------------------------------------------------------------------------
// ATTACK 6: input slices must not be MUTATED by Marshal. If candidate or record
// ordering is sorted in place, the caller's slice changes and a second call
// sees a different order.
// ----------------------------------------------------------------------------

func TestAdversarial_InputNotMutated(t *testing.T) {
	cands := []contract.AmbiguityCandidate{
		{Value: "C", Source: "z", Confidence: 0.5},
		{Value: "A", Source: "y", Confidence: 0.9},
		{Value: "B", Source: "x", Confidence: 0.1},
		{Value: "A", Source: "y", Confidence: 0.1},
	}
	candsCopy := make([]contract.AmbiguityCandidate, len(cands))
	copy(candsCopy, cands)

	records := []contract.NormalizedRecord{
		rec("id:3", "C", map[string]any{"v": int64(3)}),
		rec("id:1", "A", map[string]any{"v": int64(1)}),
		rec("id:2", "B", map[string]any{"v": int64(2)}),
	}
	records[0].Ambiguities = []contract.Ambiguity{{Field: "f", Candidates: cands}}
	recordsCopy := make([]contract.NormalizedRecord, len(records))
	copy(recordsCopy, records)

	recs := contract.NormalizedRecords{SourceID: "t", SchemaVersion: "1.0.0", Records: records}
	if _, err := Marshal(recs); err != nil {
		t.Fatalf("Marshal error: %v", err)
	}

	for i := range cands {
		if cands[i] != candsCopy[i] {
			t.Fatalf("Marshal mutated the caller's candidate slice at %d: %+v != %+v",
				i, cands[i], candsCopy[i])
		}
	}
	for i := range records {
		if records[i].LogicalID != recordsCopy[i].LogicalID ||
			records[i].SourceAccession != recordsCopy[i].SourceAccession {
			t.Fatalf("Marshal mutated the caller's records slice order at %d", i)
		}
	}
}

// ----------------------------------------------------------------------------
// ATTACK 9: many distinct float magnitudes to flush out any exponent-
// normalization edge producing a non-canonical or non-round-tripping string,
// across the full Marshal path (not just appendFloat).
// ----------------------------------------------------------------------------

func TestAdversarial_FloatExponentEdgesDeterministic(t *testing.T) {
	vals := []float64{
		1e0, 1e1, 1e-1, 1e9, 1e10, 1e-9, 1e-10, 1e100, 1e-100,
		9.999999999999999e22, 1.7976931348623157e308, 2.2250738585072014e-308,
		1234567890123456.0, 0.000123456789,
	}
	for _, v := range vals {
		r := set(rec("L:1", "A", map[string]any{"x": v}))
		want := mustHash(t, r)
		wantB := mustMarshal(t, r)
		for i := 0; i < 200; i++ {
			if mustHash(t, set(rec("L:1", "A", map[string]any{"x": v}))) != want {
				t.Fatalf("float %v hashed non-deterministically", v)
			}
		}
		line := string(wantB)
		idx := strings.Index(line, `"x":`)
		if idx < 0 {
			t.Fatalf("x missing in %q", line)
		}
		assertCanonicalExponent(t, line[idx+4:strings.IndexByte(line[idx:], '}')+idx])
	}
}

// ----------------------------------------------------------------------------
// ATTACK 10: a record set with many true ties on logical_id (so the accession
// tiebreak is exercised). Confirm permutation-invariance over many shuffles and
// the exact emitted canonical order.
// ----------------------------------------------------------------------------

func TestAdversarial_RecordSetTieBreakStable(t *testing.T) {
	base := []contract.NormalizedRecord{
		rec("g:1", "acc:b", map[string]any{"v": int64(1)}),
		rec("g:1", "acc:a", map[string]any{"v": int64(2)}),
		rec("g:1", "acc:c", map[string]any{"v": int64(3)}),
		rec("g:2", "acc:a", map[string]any{"v": int64(4)}),
		rec("g:0", "acc:z", map[string]any{"v": int64(5)}),
	}
	want := mustHash(t, set(base...))
	perms := [][]int{
		{4, 3, 2, 1, 0},
		{2, 0, 4, 1, 3},
		{1, 2, 3, 4, 0},
		{3, 1, 4, 0, 2},
	}
	for pi, p := range perms {
		permuted := make([]contract.NormalizedRecord, len(base))
		for i, idx := range p {
			permuted[i] = base[idx]
		}
		if got := mustHash(t, set(permuted...)); got != want {
			t.Fatalf("perm %d changed hash: got %s want %s", pi, got, want)
		}
	}
	b := string(mustMarshal(t, set(base...)))
	lines := strings.Split(strings.TrimRight(b, "\n"), "\n")
	wantAcc := []string{"acc:z", "acc:a", "acc:b", "acc:c", "acc:a"}
	wantID := []string{"g:0", "g:1", "g:1", "g:1", "g:2"}
	for i := range lines {
		if !strings.Contains(lines[i], `"logical_id":"`+wantID[i]+`"`) ||
			!strings.Contains(lines[i], `"source_accession":"`+wantAcc[i]+`"`) {
			t.Fatalf("line %d out of canonical order: %q", i, lines[i])
		}
	}
}

// helper to keep strconv imported even if attacks are trimmed.
var _ = strconv.Itoa
var _ = bytes.Equal
