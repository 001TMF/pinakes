package canon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"testing/quick"

	"github.com/provenir-bio/provenir/engine/contract"
)

// ----------------------------------------------------------------------------
// Helpers
// ----------------------------------------------------------------------------

func mustMarshal(t *testing.T, recs contract.NormalizedRecords) []byte {
	t.Helper()
	b, err := Marshal(recs)
	if err != nil {
		t.Fatalf("Marshal returned error: %v", err)
	}
	return b
}

func mustHash(t *testing.T, recs contract.NormalizedRecords) string {
	t.Helper()
	h, err := Hash(recs)
	if err != nil {
		t.Fatalf("Hash returned error: %v", err)
	}
	return h
}

func rec(logicalID, accession string, fields map[string]any) contract.NormalizedRecord {
	return contract.NormalizedRecord{
		LogicalID:       logicalID,
		SourceAccession: accession,
		Fields:          fields,
	}
}

func set(records ...contract.NormalizedRecord) contract.NormalizedRecords {
	return contract.NormalizedRecords{
		SourceID:      "test",
		Records:       records,
		SchemaVersion: "1.0.0",
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: a logical record always hashes identically (idempotence).
// The same logical content -> the same hash, every time, across many runs.
// ----------------------------------------------------------------------------

func TestInvariant_SameRecordHashesIdentically_1000Runs(t *testing.T) {
	r := set(
		rec("ensembl_gene:ENSG00000139618", "ENSG00000139618", map[string]any{
			"symbol":     "BRCA2",
			"chromosome": "13",
			"start":      int64(32315474),
			"length":     float64(84193),
			"flagged":    true,
			"aliases":    []any{"FANCD1", "BRCC2"},
		}),
	)
	want := mustHash(t, r)
	wantBytes := mustMarshal(t, r)
	for i := 0; i < 1000; i++ {
		got := mustHash(t, r)
		if got != want {
			t.Fatalf("run %d: hash drifted: got %s want %s", i, got, want)
		}
		gotBytes := mustMarshal(t, r)
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("run %d: canonical bytes drifted:\n got %q\nwant %q", i, gotBytes, wantBytes)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: object key insertion/iteration order does not change the hash.
// Go map iteration order is randomized; the canonical key sort must defeat it.
// ----------------------------------------------------------------------------

func TestInvariant_FieldKeyOrderDoesNotChangeHash(t *testing.T) {
	// Build the same logical record many times; Go randomizes map order across
	// program runs and (for range) is intentionally non-deterministic, so simply
	// re-hashing many freshly-built maps exercises different iteration orders.
	base := func() contract.NormalizedRecords {
		return set(rec("L:1", "A", map[string]any{
			"zeta":  int64(1),
			"alpha": int64(2),
			"mu":    int64(3),
			"beta":  int64(4),
			"gamma": int64(5),
			"delta": int64(6),
		}))
	}
	want := mustHash(t, base())
	for i := 0; i < 500; i++ {
		if got := mustHash(t, base()); got != want {
			t.Fatalf("iter %d: key order changed hash: got %s want %s", i, got, want)
		}
	}
	// Also verify the emitted bytes have keys in ascending byte order.
	b := mustMarshal(t, base())
	line := string(b)
	for _, pair := range [][2]string{
		{`"alpha"`, `"beta"`}, {`"beta"`, `"delta"`}, {`"delta"`, `"gamma"`},
		{`"gamma"`, `"mu"`}, {`"mu"`, `"zeta"`},
	} {
		if strings.Index(line, pair[0]) > strings.Index(line, pair[1]) {
			t.Fatalf("keys not in ascending order: %s should precede %s in %q", pair[0], pair[1], line)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: nested-object key order does not change the hash either.
// ----------------------------------------------------------------------------

func TestInvariant_NestedObjectKeyOrderStable(t *testing.T) {
	build := func() contract.NormalizedRecords {
		return set(rec("L:1", "A", map[string]any{
			"meta": map[string]any{
				"omega": int64(1),
				"alpha": int64(2),
				"nested": map[string]any{
					"z": "last",
					"a": "first",
					"m": "mid",
				},
			},
		}))
	}
	want := mustHash(t, build())
	for i := 0; i < 300; i++ {
		if got := mustHash(t, build()); got != want {
			t.Fatalf("iter %d: nested key order changed hash", i)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: canonically reordering the record set yields the same hash.
// Record-set order (source/retrieval order) must not affect the digest (B.8).
// ----------------------------------------------------------------------------

func TestInvariant_RecordSetOrderIndependent(t *testing.T) {
	a := rec("gene:3", "C", map[string]any{"v": int64(3)})
	b := rec("gene:1", "A", map[string]any{"v": int64(1)})
	c := rec("gene:2", "B", map[string]any{"v": int64(2)})
	d := rec("gene:1", "B", map[string]any{"v": int64(9)}) // same logical_id, diff accession

	forward := mustHash(t, set(a, b, c, d))
	reversed := mustHash(t, set(d, c, b, a))
	shuffled := mustHash(t, set(c, a, d, b))
	if forward != reversed || forward != shuffled {
		t.Fatalf("record-set order changed hash: forward=%s reversed=%s shuffled=%s",
			forward, reversed, shuffled)
	}

	// The emitted bytes must be in sorted (logical_id, source_accession) order:
	// gene:1/A, gene:1/B, gene:2/B, gene:3/C.
	lines := strings.Split(strings.TrimRight(string(mustMarshal(t, set(a, b, c, d))), "\n"), "\n")
	wantOrder := []string{"gene:1", "gene:1", "gene:2", "gene:3"}
	for i, l := range lines {
		if !strings.Contains(l, `"logical_id":"`+wantOrder[i]+`"`) {
			t.Fatalf("line %d not in sorted order: %q", i, l)
		}
	}
	// Tie on logical_id broken by accession: gene:1/A before gene:1/B.
	if !strings.Contains(lines[0], `"source_accession":"A"`) ||
		!strings.Contains(lines[1], `"source_accession":"B"`) {
		t.Fatalf("tie not broken by source_accession: %q / %q", lines[0], lines[1])
	}
}

// Property-style: a random permutation of any record set hashes the same.
func TestInvariant_RecordSetOrderIndependent_Property(t *testing.T) {
	rng := rand.New(rand.NewSource(0xC0FFEE))
	for trial := 0; trial < 200; trial++ {
		n := 1 + rng.Intn(20)
		base := make([]contract.NormalizedRecord, n)
		for i := 0; i < n; i++ {
			// Unique (logical_id, source_accession) pairs to avoid the dup error.
			base[i] = rec(
				"id:"+strconv.Itoa(i),
				"acc:"+strconv.Itoa(i),
				map[string]any{"i": int64(i), "tag": "v" + strconv.Itoa(i)},
			)
		}
		want := mustHash(t, set(base...))
		// Permute.
		perm := make([]contract.NormalizedRecord, n)
		copy(perm, base)
		rng.Shuffle(n, func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		if got := mustHash(t, set(perm...)); got != want {
			t.Fatalf("trial %d (n=%d): permutation changed hash: got %s want %s", trial, n, got, want)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: Unicode NFC and NFD inputs are equivalent (B.4).
// A string composed differently but canonically equal must hash identically;
// and the emitted bytes must be the NFC form, raw UTF-8 (no \u escaping).
// ----------------------------------------------------------------------------

func TestInvariant_UnicodeNFCEquivalence(t *testing.T) {
	// "é" as precomposed (U+00E9) vs decomposed (e + U+0301 combining acute).
	nfcStr := "caf\u00e9"  // café, precomposed é (NFC, U+00E9)
	nfdStr := "cafe\u0301" // café, e + combining acute (NFD)
	if nfcStr == nfdStr {
		t.Fatal("test setup wrong: NFC and NFD byte strings are equal")
	}

	// As a string VALUE.
	rNFC := set(rec("L:1", "A", map[string]any{"name": nfcStr}))
	rNFD := set(rec("L:1", "A", map[string]any{"name": nfdStr}))
	if h1, h2 := mustHash(t, rNFC), mustHash(t, rNFD); h1 != h2 {
		t.Fatalf("NFC/NFD value not equivalent: %s vs %s", h1, h2)
	}

	// As an object KEY (in fields).
	kNFC := set(rec("L:1", "A", map[string]any{nfcStr: int64(1)}))
	kNFD := set(rec("L:1", "A", map[string]any{nfdStr: int64(1)}))
	if h1, h2 := mustHash(t, kNFC), mustHash(t, kNFD); h1 != h2 {
		t.Fatalf("NFC/NFD key not equivalent: %s vs %s", h1, h2)
	}

	// As a logical_id (record-set sort key).
	idNFC := set(rec("gene:"+nfcStr, "A", map[string]any{"v": int64(1)}))
	idNFD := set(rec("gene:"+nfdStr, "A", map[string]any{"v": int64(1)}))
	if h1, h2 := mustHash(t, idNFC), mustHash(t, idNFD); h1 != h2 {
		t.Fatalf("NFC/NFD logical_id not equivalent: %s vs %s", h1, h2)
	}

	// The output must contain the NFC bytes (precomposed é = 0xC3 0xA9), and
	// must NOT \u-escape the non-ASCII character.
	b := mustMarshal(t, rNFC)
	if !bytes.Contains(b, []byte(nfcStr)) {
		t.Fatalf("output does not contain NFC bytes: %q", b)
	}
	if bytes.Contains(b, []byte("\\u00")) || bytes.Contains(b, []byte("\\u03")) {
		t.Fatalf("non-ASCII was escaped, must be raw UTF-8: %q", b)
	}
}

// INVARIANT: NFC normalization is idempotent — re-feeding canonical output is
// a fixed point. nfc(nfc(s)) == nfc(s) for all sampled strings.
func TestInvariant_NFCIdempotent(t *testing.T) {
	samples := []string{
		"café", "café", "Å", "Å", "한국어", "Ω", "ẛ̣",
		"ascii-only", "", "x̣́y",
	}
	for _, s := range samples {
		once := nfc(s)
		twice := nfc(once)
		if once != twice {
			t.Fatalf("nfc not idempotent for %q: once=%q twice=%q", s, once, twice)
		}
	}
}

// Property: hashing is invariant under NFC normalization of every string in a
// record (apply NFD->NFC at the source must not move the hash).
func TestInvariant_NFCFormDoesNotChangeHash_Property(t *testing.T) {
	pairs := [][2]string{
		{"café", "café"},
		{"Ångström", "Ångström"},
		{"ẛ̣", "ẛ̣"},
	}
	for i, p := range pairs {
		nfcRec := set(rec("id:"+p[0], "acc", map[string]any{p[0]: p[0]}))
		nfdRec := set(rec("id:"+p[1], "acc", map[string]any{p[1]: p[1]}))
		if mustHash(t, nfcRec) != mustHash(t, nfdRec) {
			t.Fatalf("pair %d: NFC vs NFD changed hash", i)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: float formatting is canonical, total, and round-tripping (B.5.1).
// ----------------------------------------------------------------------------

func TestInvariant_FloatFormatting_Canonical(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0.0, "0e0"},
		{math.Copysign(0, -1), "0e0"}, // negative zero -> positive zero
		{1.0, "1e0"},
		{1.5, "1.5e0"},
		{150.0, "1.5e2"},
		{0.1, "1e-1"},
		{1e-7, "1e-7"},
		{1e308, "1e308"},
		{5e-324, "5e-324"}, // smallest subnormal
		{-2.5, "-2.5e0"},
		{6.022e23, "6.022e23"},
		{123456789.0, "1.23456789e8"},
		{-0.0009765625, "-9.765625e-4"},
	}
	for _, c := range cases {
		got, err := appendFloat(nil, c.in)
		if err != nil {
			t.Fatalf("appendFloat(%v) error: %v", c.in, err)
		}
		if string(got) != c.want {
			t.Fatalf("appendFloat(%v) = %q, want %q", c.in, string(got), c.want)
		}
		// Round-trip: parsing the canonical string must recover the exact bits.
		rt, perr := strconv.ParseFloat(string(got), 64)
		if perr != nil {
			t.Fatalf("canonical float %q does not parse: %v", string(got), perr)
		}
		if c.in == 0 {
			continue // +0/-0 both parse to +0; bit-equality not meaningful here
		}
		if math.Float64bits(rt) != math.Float64bits(c.in) {
			t.Fatalf("float %q did not round-trip: in bits=%x out bits=%x",
				string(got), math.Float64bits(c.in), math.Float64bits(rt))
		}
	}
}

// INVARIANT: negative zero == positive zero in the digest.
func TestInvariant_NegativeZeroEqualsZero(t *testing.T) {
	pos := set(rec("L:1", "A", map[string]any{"x": 0.0}))
	neg := set(rec("L:1", "A", map[string]any{"x": math.Copysign(0, -1)}))
	if h1, h2 := mustHash(t, pos), mustHash(t, neg); h1 != h2 {
		t.Fatalf("-0.0 and 0.0 hashed differently: %s vs %s", h1, h2)
	}
}

// INVARIANT: every finite float64 round-trips through the canonical form
// (shortest round-tripping mantissa). Property test over random bit patterns.
func TestInvariant_FloatRoundTrip_Property(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 50000; i++ {
		bits := rng.Uint64()
		f := math.Float64frombits(bits)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			// Forbidden inputs must error, not round-trip.
			if _, err := appendFloat(nil, f); !errors.Is(err, ErrNonFiniteFloat) {
				t.Fatalf("non-finite %v did not error with ErrNonFiniteFloat: %v", f, err)
			}
			continue
		}
		got, err := appendFloat(nil, f)
		if err != nil {
			t.Fatalf("appendFloat(%v) error: %v", f, err)
		}
		rt, perr := strconv.ParseFloat(string(got), 64)
		if perr != nil {
			t.Fatalf("canonical %q failed to parse: %v", string(got), perr)
		}
		if f == 0 {
			if string(got) != "0e0" {
				t.Fatalf("zero produced %q, want 0e0", string(got))
			}
			continue
		}
		if math.Float64bits(rt) != math.Float64bits(f) {
			t.Fatalf("float %x canonical=%q did not round-trip (got bits %x)",
				bits, string(got), math.Float64bits(rt))
		}
		// The exponent must have no leading zeros and an explicit sign only when
		// negative.
		assertCanonicalExponent(t, string(got))
	}
}

func assertCanonicalExponent(t *testing.T, s string) {
	t.Helper()
	ei := strings.IndexByte(s, 'e')
	if ei < 0 {
		t.Fatalf("canonical float %q has no exponent", s)
	}
	exp := s[ei+1:]
	if strings.HasPrefix(exp, "+") {
		t.Fatalf("canonical float %q has '+' in exponent", s)
	}
	digits := strings.TrimPrefix(exp, "-")
	if len(digits) == 0 {
		t.Fatalf("canonical float %q has empty exponent", s)
	}
	if len(digits) > 1 && digits[0] == '0' {
		t.Fatalf("canonical float %q has leading zero in exponent", s)
	}
}

// INVARIANT: NaN and Inf are forbidden — the serializer errors loudly.
func TestInvariant_NaNInfForbidden(t *testing.T) {
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := appendFloat(nil, f); !errors.Is(err, ErrNonFiniteFloat) {
			t.Fatalf("appendFloat(%v) should error ErrNonFiniteFloat, got %v", f, err)
		}
		r := set(rec("L:1", "A", map[string]any{"x": f}))
		if _, err := Marshal(r); !errors.Is(err, ErrNonFiniteFloat) {
			t.Fatalf("Marshal with %v should error ErrNonFiniteFloat, got %v", f, err)
		}
		if _, err := Hash(r); !errors.Is(err, ErrNonFiniteFloat) {
			t.Fatalf("Hash with %v should error ErrNonFiniteFloat, got %v", f, err)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: integer vs float are DISTINCT encodings (B.5.1).
// An integer 5 encodes "5"; a float 5.0 encodes "5e0"; they must differ.
// ----------------------------------------------------------------------------

func TestInvariant_IntegerVsFloatDistinct(t *testing.T) {
	asInt := set(rec("L:1", "A", map[string]any{"x": int64(5)}))
	asFloat := set(rec("L:1", "A", map[string]any{"x": float64(5)}))
	if mustHash(t, asInt) == mustHash(t, asFloat) {
		t.Fatal("integer 5 and float 5.0 produced the same hash; types must be distinct")
	}
	bi := mustMarshal(t, asInt)
	bf := mustMarshal(t, asFloat)
	if !bytes.Contains(bi, []byte(`"x":5`)) || bytes.Contains(bi, []byte(`"x":5e0`)) {
		t.Fatalf("integer not encoded as bare 5: %q", bi)
	}
	if !bytes.Contains(bf, []byte(`"x":5e0`)) {
		t.Fatalf("float not encoded as 5e0: %q", bf)
	}
}

// INVARIANT: every integer Go type encodes as a base-10 integer with no
// decimal point or exponent, and matches int64/uint64 for the same value.
func TestInvariant_IntegerTypesCanonical(t *testing.T) {
	cases := []struct {
		v    any
		want string
	}{
		{int(0), "0"},
		{int(-0), "0"},
		{int8(-128), "-128"},
		{int16(32767), "32767"},
		{int32(-2147483648), "-2147483648"},
		{int64(9223372036854775807), "9223372036854775807"},
		{int64(-9223372036854775808), "-9223372036854775808"},
		{uint(0), "0"},
		{uint8(255), "255"},
		{uint16(65535), "65535"},
		{uint32(4294967295), "4294967295"},
		{uint64(18446744073709551615), "18446744073709551615"},
	}
	for _, c := range cases {
		got, err := appendValue(nil, c.v)
		if err != nil {
			t.Fatalf("appendValue(%v) error: %v", c.v, err)
		}
		if string(got) != c.want {
			t.Fatalf("appendValue(%T %v) = %q, want %q", c.v, c.v, string(got), c.want)
		}
	}
}

// INVARIANT: integer 0 is a PRESENT value, not missing (B.6).
func TestInvariant_IntegerZeroIsPresent(t *testing.T) {
	withZero := set(rec("L:1", "A", map[string]any{"count": int64(0)}))
	withoutKey := set(rec("L:1", "A", map[string]any{}))
	if mustHash(t, withZero) == mustHash(t, withoutKey) {
		t.Fatal("integer 0 collapsed to missing; 0 must be a present value")
	}
	if !bytes.Contains(mustMarshal(t, withZero), []byte(`"count":0`)) {
		t.Fatalf("integer 0 not emitted: %q", mustMarshal(t, withZero))
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: string and integer are distinct present values.
// ----------------------------------------------------------------------------

func TestInvariant_StringVsIntDistinct(t *testing.T) {
	asStr := set(rec("L:1", "A", map[string]any{"x": "5"}))
	asInt := set(rec("L:1", "A", map[string]any{"x": int64(5)}))
	if mustHash(t, asStr) == mustHash(t, asInt) {
		t.Fatal(`string "5" and int 5 must hash differently`)
	}
	if !bytes.Contains(mustMarshal(t, asStr), []byte(`"x":"5"`)) {
		t.Fatalf("string not quoted: %q", mustMarshal(t, asStr))
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: the four-way missing / null / empty / zero distinction (B.6).
// All four produce DIFFERENT hashes; none collapses into another.
// ----------------------------------------------------------------------------

func TestInvariant_MissingNullEmptyZeroDistinct(t *testing.T) {
	missing := set(rec("L:1", "A", map[string]any{}))                       // key absent
	null := set(rec("L:1", "A", map[string]any{"x": nil}))                  // explicit null
	emptyStr := set(rec("L:1", "A", map[string]any{"x": ""}))               // empty string
	emptyArr := set(rec("L:1", "A", map[string]any{"x": []any{}}))          // empty array
	emptyObj := set(rec("L:1", "A", map[string]any{"x": map[string]any{}})) // empty object
	zeroInt := set(rec("L:1", "A", map[string]any{"x": int64(0)}))          // integer zero

	hashes := map[string]string{
		"missing":  mustHash(t, missing),
		"null":     mustHash(t, null),
		"emptyStr": mustHash(t, emptyStr),
		"emptyArr": mustHash(t, emptyArr),
		"emptyObj": mustHash(t, emptyObj),
		"zeroInt":  mustHash(t, zeroInt),
	}
	seen := map[string]string{}
	for name, h := range hashes {
		if prev, ok := seen[h]; ok {
			t.Fatalf("distinct logical states collapsed to same hash: %s and %s both = %s",
				prev, name, h)
		}
		seen[h] = name
	}

	// Verify exact byte encodings.
	checks := []struct {
		recs    contract.NormalizedRecords
		mustHas string
	}{
		{null, `"x":null`},
		{emptyStr, `"x":""`},
		{emptyArr, `"x":[]`},
		{emptyObj, `"x":{}`},
		{zeroInt, `"x":0`},
	}
	for _, c := range checks {
		if !bytes.Contains(mustMarshal(t, c.recs), []byte(c.mustHas)) {
			t.Fatalf("expected %s in %q", c.mustHas, mustMarshal(t, c.recs))
		}
	}
	// Missing must NOT contain the key at all.
	if bytes.Contains(mustMarshal(t, missing), []byte(`"x"`)) {
		t.Fatalf("missing field appeared in output: %q", mustMarshal(t, missing))
	}
}

// INVARIANT: a top-level absent assembly/ontology_version/units/ambiguities is
// omitted, but a nested empty collection that is a real field value is kept.
func TestInvariant_TopLevelOmissionVsNestedEmpty(t *testing.T) {
	// No assembly/ontology/units/ambiguities set; fields holds a nested empty.
	r := contract.NormalizedRecord{
		LogicalID:       "L:1",
		SourceAccession: "A",
		Fields:          map[string]any{"tags": []any{}, "meta": map[string]any{}},
	}
	b := mustMarshal(t, set(r))
	line := string(b)
	for _, omitted := range []string{`"assembly"`, `"ontology_version"`, `"units"`, `"ambiguities"`} {
		if strings.Contains(line, omitted) {
			t.Fatalf("absent top-level key %s should be omitted, got %q", omitted, line)
		}
	}
	// But the nested empty collections are present values.
	if !strings.Contains(line, `"tags":[]`) || !strings.Contains(line, `"meta":{}`) {
		t.Fatalf("nested empty collections were dropped: %q", line)
	}
	// fields itself is always present even when... it has content here; check an
	// empty fields map too.
	bEmpty := mustMarshal(t, set(rec("L:1", "A", map[string]any{})))
	if !strings.Contains(string(bEmpty), `"fields":{}`) {
		t.Fatalf("empty fields should serialize as {}: %q", bEmpty)
	}
}

// INVARIANT: an empty units / ambiguities map at top level is omitted, but a
// populated one appears.
func TestInvariant_UnitsAmbiguitiesOmission(t *testing.T) {
	// Empty maps/slices -> omitted.
	empty := contract.NormalizedRecord{
		LogicalID:       "L:1",
		SourceAccession: "A",
		Units:           map[string]string{},
		Ambiguities:     []contract.Ambiguity{},
		Fields:          map[string]any{"v": int64(1)},
	}
	if h1 := mustHash(t, set(empty)); h1 != mustHash(t, set(rec("L:1", "A", map[string]any{"v": int64(1)}))) {
		t.Fatal("empty units/ambiguities must hash same as omitted")
	}
	// Populated units appear with sorted keys.
	withUnits := contract.NormalizedRecord{
		LogicalID:       "L:1",
		SourceAccession: "A",
		Units:           map[string]string{"mass": "Da", "abundance": "ppm"},
		Fields:          map[string]any{"v": int64(1)},
	}
	b := string(mustMarshal(t, set(withUnits)))
	if !strings.Contains(b, `"units":{"abundance":"ppm","mass":"Da"}`) {
		t.Fatalf("units not emitted with sorted keys: %q", b)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: top-level 7 keys are in the FROZEN order, not sorted (B.2).
// ----------------------------------------------------------------------------

func TestInvariant_TopLevelKeyOrderFrozen(t *testing.T) {
	r := contract.NormalizedRecord{
		LogicalID:       "L:1",
		SourceAccession: "A",
		Assembly:        "GRCh38",
		OntologyVersion: "111",
		Units:           map[string]string{"mass": "Da"},
		Ambiguities: []contract.Ambiguity{{
			Field:      "gene",
			Candidates: []contract.AmbiguityCandidate{{Value: "X", Source: "s", Confidence: 1}},
		}},
		Fields: map[string]any{"v": int64(1)},
	}
	line := string(mustMarshal(t, set(r)))
	order := []string{
		`"logical_id"`, `"source_accession"`, `"assembly"`, `"ontology_version"`,
		`"units"`, `"ambiguities"`, `"fields"`,
	}
	last := -1
	for _, k := range order {
		idx := strings.Index(line, k)
		if idx < 0 {
			t.Fatalf("key %s missing from %q", k, line)
		}
		if idx < last {
			t.Fatalf("top-level key %s out of frozen order in %q", k, line)
		}
		last = idx
	}
	// Sanity: the alphabetical order would put assembly first; confirm it does
	// NOT (logical_id is first), proving the top-level keys are not sorted.
	if strings.Index(line, `"assembly"`) < strings.Index(line, `"logical_id"`) {
		t.Fatal("top-level keys appear sorted; they must use the frozen order")
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: ambiguity candidates are sorted into canonical order (B.7), so
// discovery order does not change the hash; ambiguities array order preserved.
// ----------------------------------------------------------------------------

func TestInvariant_AmbiguityCandidatesCanonicalOrder(t *testing.T) {
	mk := func(cands []contract.AmbiguityCandidate) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID:       "L:1",
			SourceAccession: "A",
			Ambiguities: []contract.Ambiguity{{
				Field:      "xref",
				Candidates: cands,
				ResolvedBy: "ensembl",
			}},
			Fields: map[string]any{"v": int64(1)},
		})
	}
	c1 := contract.AmbiguityCandidate{Value: "B", Source: "z", Confidence: 0.5}
	c2 := contract.AmbiguityCandidate{Value: "A", Source: "y", Confidence: 0.9}
	c3 := contract.AmbiguityCandidate{Value: "A", Source: "x", Confidence: 0.1}

	forward := mustHash(t, mk([]contract.AmbiguityCandidate{c1, c2, c3}))
	reversed := mustHash(t, mk([]contract.AmbiguityCandidate{c3, c2, c1}))
	if forward != reversed {
		t.Fatalf("candidate discovery order changed hash: %s vs %s", forward, reversed)
	}
	// Canonical order is by (value, source, source_version): (A,x),(A,y),(B,z).
	b := string(mustMarshal(t, mk([]contract.AmbiguityCandidate{c1, c2, c3})))
	iAx := strings.Index(b, `"value":"A","source":"x"`)
	iAy := strings.Index(b, `"value":"A","source":"y"`)
	iBz := strings.Index(b, `"value":"B","source":"z"`)
	if !(iAx < iAy && iAy < iBz) {
		t.Fatalf("candidates not in canonical (value,source) order: %q", b)
	}
	// resolved_by present.
	if !strings.Contains(b, `"resolved_by":"ensembl"`) {
		t.Fatalf("resolved_by missing: %q", b)
	}
}

// INVARIANT: ambiguities ARRAY order is meaningful and preserved (B.3); only
// candidates within each ambiguity are sorted.
func TestInvariant_AmbiguitiesArrayOrderPreserved(t *testing.T) {
	mk := func(ambs []contract.Ambiguity) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID: "L:1", SourceAccession: "A",
			Ambiguities: ambs,
			Fields:      map[string]any{"v": int64(1)},
		})
	}
	a1 := contract.Ambiguity{Field: "zebra", Candidates: []contract.AmbiguityCandidate{{Value: "v", Source: "s", Confidence: 1}}}
	a2 := contract.Ambiguity{Field: "apple", Candidates: []contract.AmbiguityCandidate{{Value: "v", Source: "s", Confidence: 1}}}
	// Different array order -> different hash (array order is data).
	h1 := mustHash(t, mk([]contract.Ambiguity{a1, a2}))
	h2 := mustHash(t, mk([]contract.Ambiguity{a2, a1}))
	if h1 == h2 {
		t.Fatal("ambiguities array order must be preserved (meaningful), but reordering didn't change hash")
	}
}

// INVARIANT: a candidate's omittable fields (source_version, valid_from,
// valid_until) are omitted when empty; confidence is always present.
func TestInvariant_CandidateFieldOmission(t *testing.T) {
	full := contract.AmbiguityCandidate{
		Value: "v", Source: "s", SourceVersion: "111",
		Confidence: 0.75, ValidFrom: "2020", ValidUntil: "2024",
	}
	bare := contract.AmbiguityCandidate{Value: "v", Source: "s", Confidence: 0}

	mk := func(c contract.AmbiguityCandidate) contract.NormalizedRecords {
		return set(contract.NormalizedRecord{
			LogicalID: "L:1", SourceAccession: "A",
			Ambiguities: []contract.Ambiguity{{Field: "f", Candidates: []contract.AmbiguityCandidate{c}}},
			Fields:      map[string]any{"v": int64(1)},
		})
	}
	bFull := string(mustMarshal(t, mk(full)))
	if !strings.Contains(bFull, `"source_version":"111"`) ||
		!strings.Contains(bFull, `"valid_from":"2020"`) ||
		!strings.Contains(bFull, `"valid_until":"2024"`) ||
		!strings.Contains(bFull, `"confidence":7.5e-1`) {
		t.Fatalf("full candidate missing fields: %q", bFull)
	}
	bBare := string(mustMarshal(t, mk(bare)))
	for _, omitted := range []string{`"source_version"`, `"valid_from"`, `"valid_until"`} {
		if strings.Contains(bBare, omitted) {
			t.Fatalf("bare candidate should omit %s: %q", omitted, bBare)
		}
	}
	// confidence 0 is present as 0e0.
	if !strings.Contains(bBare, `"confidence":0e0`) {
		t.Fatalf("bare candidate confidence should be 0e0: %q", bBare)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: a duplicate (logical_id, source_accession) is a hard error (B.8).
// ----------------------------------------------------------------------------

func TestInvariant_DuplicateRecordErrors(t *testing.T) {
	dup := set(
		rec("gene:1", "A", map[string]any{"v": int64(1)}),
		rec("gene:1", "A", map[string]any{"v": int64(2)}),
	)
	if _, err := Marshal(dup); !errors.Is(err, ErrDuplicateRecord) {
		t.Fatalf("expected ErrDuplicateRecord, got %v", err)
	}
	if _, err := Hash(dup); !errors.Is(err, ErrDuplicateRecord) {
		t.Fatalf("expected ErrDuplicateRecord from Hash, got %v", err)
	}
	// Same logical_id but different accession is NOT a duplicate.
	ok := set(
		rec("gene:1", "A", map[string]any{"v": int64(1)}),
		rec("gene:1", "B", map[string]any{"v": int64(2)}),
	)
	if _, err := Marshal(ok); err != nil {
		t.Fatalf("distinct accession should not be a duplicate: %v", err)
	}
	// Duplicate detected even when only NFC-equal (not byte-equal) — NFC vs NFD
	// of the same id is a true duplicate.
	dupNFC := set(
		rec("gene:café", "A", map[string]any{"v": int64(1)}),
		rec("gene:café", "A", map[string]any{"v": int64(2)}),
	)
	if _, err := Marshal(dupNFC); !errors.Is(err, ErrDuplicateRecord) {
		t.Fatalf("NFC-equal ids should be a duplicate, got %v", err)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: unsupported field value types error loudly, never silently drop.
// ----------------------------------------------------------------------------

func TestInvariant_UnsupportedTypeErrors(t *testing.T) {
	type custom struct{ X int }
	bad := set(rec("L:1", "A", map[string]any{"x": custom{X: 1}}))
	if _, err := Marshal(bad); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("expected ErrUnsupportedType, got %v", err)
	}
	// A pointer is unsupported too.
	x := 5
	badPtr := set(rec("L:1", "A", map[string]any{"x": &x}))
	if _, err := Marshal(badPtr); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("expected ErrUnsupportedType for pointer, got %v", err)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: nested structures (objects, arrays, mixed) canonicalize
// deterministically and recursively.
// ----------------------------------------------------------------------------

func TestInvariant_NestedStructures(t *testing.T) {
	r := set(rec("L:1", "A", map[string]any{
		"transcripts": []any{
			map[string]any{"id": "T2", "exons": int64(7), "ratio": 0.5},
			map[string]any{"id": "T1", "exons": int64(3), "ratio": 1.5},
		},
		"xrefs": map[string]any{
			"refseq": []any{"NM_2", "NM_1"}, // array order preserved
			"hgnc":   "HGNC:1100",
		},
		"nested": map[string]any{
			"deep": map[string]any{
				"deeper": map[string]any{"x": int64(1), "a": int64(2)},
			},
		},
	}))
	// Determinism across many builds (map order randomization).
	want := mustHash(t, r)
	for i := 0; i < 200; i++ {
		build := set(rec("L:1", "A", map[string]any{
			"transcripts": []any{
				map[string]any{"id": "T2", "exons": int64(7), "ratio": 0.5},
				map[string]any{"id": "T1", "exons": int64(3), "ratio": 1.5},
			},
			"xrefs": map[string]any{
				"refseq": []any{"NM_2", "NM_1"},
				"hgnc":   "HGNC:1100",
			},
			"nested": map[string]any{
				"deep": map[string]any{
					"deeper": map[string]any{"x": int64(1), "a": int64(2)},
				},
			},
		}))
		if got := mustHash(t, build); got != want {
			t.Fatalf("iter %d: nested structure hash drifted", i)
		}
	}
	// Array order in xrefs.refseq must be preserved (not sorted).
	b := string(mustMarshal(t, r))
	if !strings.Contains(b, `"refseq":["NM_2","NM_1"]`) {
		t.Fatalf("array order not preserved: %q", b)
	}
	// Deepest object keys are sorted (a before x).
	if !strings.Contains(b, `"deeper":{"a":2,"x":1}`) {
		t.Fatalf("deep object keys not sorted: %q", b)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: empty record set hashes the empty-stream SHA-256 (stable value).
// ----------------------------------------------------------------------------

func TestInvariant_EmptyRecordSet(t *testing.T) {
	empty := contract.NormalizedRecords{SourceID: "test", Records: nil, SchemaVersion: "1.0.0"}
	b := mustMarshal(t, empty)
	if len(b) != 0 {
		t.Fatalf("empty record set should produce 0 bytes, got %d: %q", len(b), b)
	}
	h := mustHash(t, empty)
	// SHA-256 of the empty byte string.
	sum := sha256.Sum256(nil)
	want := DigestPrefix + hex.EncodeToString(sum[:])
	if h != want {
		t.Fatalf("empty set hash = %s, want %s", h, want)
	}
	// nil Records and empty (non-nil) Records hash the same.
	emptyNonNil := contract.NormalizedRecords{SourceID: "test", Records: []contract.NormalizedRecord{}, SchemaVersion: "1.0.0"}
	if mustHash(t, emptyNonNil) != want {
		t.Fatal("nil and empty Records should hash identically")
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: large record sets hash deterministically and are order-invariant.
// ----------------------------------------------------------------------------

func TestInvariant_LargeRecordSet(t *testing.T) {
	const n = 5000
	build := func(seed int64) contract.NormalizedRecords {
		rng := rand.New(rand.NewSource(seed))
		records := make([]contract.NormalizedRecord, n)
		for i := 0; i < n; i++ {
			records[i] = rec(
				"gene:"+strconv.Itoa(i),
				"ACC"+strconv.Itoa(i),
				map[string]any{
					"index":  int64(i),
					"score":  float64(i) / 3.0,
					"symbol": "SYM" + strconv.Itoa(i),
					"flags":  []any{i%2 == 0, "f" + strconv.Itoa(i%7)},
				},
			)
		}
		// Shuffle so input order differs per seed.
		rng.Shuffle(n, func(i, j int) { records[i], records[j] = records[j], records[i] })
		return set(records...)
	}
	h1 := mustHash(t, build(1))
	h2 := mustHash(t, build(2))
	h3 := mustHash(t, build(999))
	if h1 != h2 || h1 != h3 {
		t.Fatalf("large set hash not order-invariant: %s / %s / %s", h1, h2, h3)
	}
	// And it has exactly n lines, each newline-terminated.
	b := mustMarshal(t, build(7))
	if c := bytes.Count(b, []byte("\n")); c != n {
		t.Fatalf("expected %d newlines, got %d", n, c)
	}
	if b[len(b)-1] != '\n' {
		t.Fatal("stream must end with newline")
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: NDJSON framing — one object per line, single \n after each
// (including the last), no surrounding array, no \r (B.8).
// ----------------------------------------------------------------------------

func TestInvariant_NDJSONFraming(t *testing.T) {
	b := mustMarshal(t, set(
		rec("g:1", "A", map[string]any{"v": int64(1)}),
		rec("g:2", "B", map[string]any{"v": int64(2)}),
	))
	if bytes.Contains(b, []byte("\r")) {
		t.Fatalf("output contains carriage return: %q", b)
	}
	if b[0] == '[' {
		t.Fatalf("output must not be a JSON array: %q", b)
	}
	if b[len(b)-1] != '\n' {
		t.Fatalf("output must end with \\n: %q", b)
	}
	lines := bytes.Split(b, []byte("\n"))
	// Trailing element after final newline must be empty.
	if len(lines[len(lines)-1]) != 0 {
		t.Fatalf("content after final newline: %q", lines[len(lines)-1])
	}
	// Each non-empty line must be a complete object.
	for _, l := range lines[:len(lines)-1] {
		if len(l) == 0 || l[0] != '{' || l[len(l)-1] != '}' {
			t.Fatalf("line is not a single JSON object: %q", l)
		}
	}
	// No insignificant whitespace: no ", " or ": " sequences.
	if bytes.Contains(b, []byte(", ")) || bytes.Contains(b, []byte(": ")) {
		t.Fatalf("output contains insignificant whitespace: %q", b)
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: string escaping is exactly the JSON-required set (B.5).
// '/' and non-ASCII are NOT escaped; control chars use short/\u00xx escapes.
// ----------------------------------------------------------------------------

func TestInvariant_StringEscaping(t *testing.T) {
	cases := []struct {
		in   string
		want string // including surrounding quotes
	}{
		{`a/b`, `"a/b"`},            // slash NOT escaped
		{`a"b`, `"a\"b"`},           // quote
		{`a\b`, `"a\\b"`},           // backslash
		{"a\tb", `"a\tb"`},          // tab short escape
		{"a\nb", `"a\nb"`},          // newline short escape
		{"a\rb", `"a\rb"`},          // CR short escape
		{"a\bb", `"a\bb"`},          // backspace
		{"a\fb", `"a\fb"`},          // form feed
		{"a\x00b", "\"a\\u0000b\""}, // NUL -> lowercase \u0000
		{"a\x1fb", "\"a\\u001fb\""}, // unit separator -> \u001f
		{"a\x01b", "\"a\\u0001b\""}, // SOH -> \u0001
		{"héllo", "\"héllo\""},      // non-ASCII raw (NFC), not \u-escaped
		{"日本語", `"日本語"`},            // CJK raw, not escaped
	}
	for _, c := range cases {
		got := appendString(nil, c.in)
		if string(got) != c.want {
			t.Fatalf("appendString(%q) = %q, want %q", c.in, string(got), c.want)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: json.Number preserves integer-vs-float distinction.
// ----------------------------------------------------------------------------

func TestInvariant_JSONNumber(t *testing.T) {
	asIntNum := set(rec("L:1", "A", map[string]any{"x": json.Number("5")}))
	asFloatNum := set(rec("L:1", "A", map[string]any{"x": json.Number("5.0")}))
	// Integer json.Number encodes as int "5".
	if !bytes.Contains(mustMarshal(t, asIntNum), []byte(`"x":5`)) ||
		bytes.Contains(mustMarshal(t, asIntNum), []byte(`"x":5e0`)) {
		t.Fatalf("integer json.Number not encoded as integer: %q", mustMarshal(t, asIntNum))
	}
	// Float-looking json.Number encodes under float policy.
	if !bytes.Contains(mustMarshal(t, asFloatNum), []byte(`"x":5e0`)) {
		t.Fatalf("float json.Number not encoded as float: %q", mustMarshal(t, asFloatNum))
	}
	// Integer json.Number("5") and int64(5) must produce identical hash.
	if mustHash(t, asIntNum) != mustHash(t, set(rec("L:1", "A", map[string]any{"x": int64(5)}))) {
		t.Fatal("json.Number integer should match int64 encoding")
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: float32 widens correctly and matches its shortest-float64 decimal.
// ----------------------------------------------------------------------------

func TestInvariant_Float32(t *testing.T) {
	// float32 is widened via its OWN shortest decimal (documented in appendValue),
	// so float32(0.1) -> "0.1" -> float64 -> canonical "1e-1". This proves the
	// widening uses the float32's value, not the noisy exact float64(float32(0.1)).
	r := set(rec("L:1", "A", map[string]any{"x": float32(0.1)}))
	b := string(mustMarshal(t, r))
	if !strings.Contains(b, `"x":1e-1`) {
		t.Fatalf("float32(0.1) should canonicalize to 1e-1, got %q", b)
	}
	// Deterministic across many builds.
	want := mustHash(t, r)
	for i := 0; i < 100; i++ {
		if mustHash(t, set(rec("L:1", "A", map[string]any{"x": float32(0.1)}))) != want {
			t.Fatal("float32 hashing not deterministic")
		}
	}
	// A few more float32 values with exact expected canonical encodings.
	for _, c := range []struct {
		in   float32
		want string
	}{
		{1.5, `"x":1.5e0`},
		{0, `"x":0e0`},
		{float32(math.Copysign(0, -1)), `"x":0e0`}, // -0.0 -> 0e0
		{1000, `"x":1e3`},
		{-2.25, `"x":-2.25e0`},
	} {
		got := string(mustMarshal(t, set(rec("L:1", "A", map[string]any{"x": c.in}))))
		if !strings.Contains(got, c.want) {
			t.Fatalf("float32(%v) should contain %s, got %q", c.in, c.want, got)
		}
	}
}

// ----------------------------------------------------------------------------
// GOLDEN VECTOR: a fixed input maps to a fixed, checked-in hash and byte stream.
// If this test fails after a code change, the serializer output changed and
// SerializerVersion MUST be bumped (CONTRACTS.md B.10). This is the
// golden-vector stability gate.
// ----------------------------------------------------------------------------

func TestGoldenVector_StableHashAndBytes(t *testing.T) {
	r := contract.NormalizedRecords{
		SourceID:      "ensembl",
		SchemaVersion: "1.0.0",
		Records: []contract.NormalizedRecord{
			{
				LogicalID:       "ensembl_gene:ENSG00000139618",
				SourceAccession: "ENSG00000139618",
				Assembly:        "GRCh38",
				OntologyVersion: "111",
				Units:           map[string]string{"length": "bp"},
				Ambiguities: []contract.Ambiguity{
					{
						Field: "hgnc",
						Candidates: []contract.AmbiguityCandidate{
							{Value: "HGNC:1101", Source: "ncbi", Confidence: 0.9},
							{Value: "HGNC:1100", Source: "ensembl", SourceVersion: "111", Confidence: 0.99},
						},
						ResolvedBy: "ensembl",
					},
				},
				Fields: map[string]any{
					"symbol":     "BRCA2",
					"chromosome": "13",
					"start":      int64(32315474),
					"end":        int64(32400266),
					"strand":     int64(1),
					"gc_content": 0.4138,
					"biotype":    "protein_coding",
					"aliases":    []any{"FANCD1", "BRCC2"},
					"note":       "",  // empty string present value
					"deprecated": nil, // explicit null
				},
				SourceNative: []byte(`{"this":"is excluded from the digest"}`),
			},
			{
				LogicalID:       "ensembl_gene:ENSG00000141510",
				SourceAccession: "ENSG00000141510",
				Assembly:        "GRCh38",
				Fields: map[string]any{
					"symbol": "TP53",
					"start":  int64(7668421),
				},
			},
		},
	}

	const wantNDJSON = `{"logical_id":"ensembl_gene:ENSG00000139618","source_accession":"ENSG00000139618","assembly":"GRCh38","ontology_version":"111","units":{"length":"bp"},"ambiguities":[{"field":"hgnc","candidates":[{"value":"HGNC:1100","source":"ensembl","source_version":"111","confidence":9.9e-1},{"value":"HGNC:1101","source":"ncbi","confidence":9e-1}],"resolved_by":"ensembl"}],"fields":{"aliases":["FANCD1","BRCC2"],"biotype":"protein_coding","chromosome":"13","deprecated":null,"end":32400266,"gc_content":4.138e-1,"note":"","start":32315474,"strand":1,"symbol":"BRCA2"}}
{"logical_id":"ensembl_gene:ENSG00000141510","source_accession":"ENSG00000141510","assembly":"GRCh38","fields":{"start":7668421,"symbol":"TP53"}}
`

	gotBytes := mustMarshal(t, r)
	if string(gotBytes) != wantNDJSON {
		t.Fatalf("golden NDJSON mismatch.\n--- got ---\n%s\n--- want ---\n%s", gotBytes, wantNDJSON)
	}

	// Golden hash, computed over the canonical bytes above.
	sum := sha256.Sum256([]byte(wantNDJSON))
	wantHash := DigestPrefix + hex.EncodeToString(sum[:])
	gotHash := mustHash(t, r)
	if gotHash != wantHash {
		t.Fatalf("golden hash mismatch: got %s want %s", gotHash, wantHash)
	}

	// Lock the literal hash string independently of the byte comparison above, so
	// an accidental change to the serializer is caught loudly even if a refactor
	// somehow also moved the wantNDJSON literal. If this fails after a DELIBERATE
	// spec change, that is the signal to bump SerializerVersion (CONTRACTS.md
	// B.10) and update this constant in the same review.
	const frozenHash = "sha256:23b5ad3c26f2c30201413b3cc8896ff53b8cc735b7a9561f134606b2a3c0126e"
	if gotHash != frozenHash {
		t.Fatalf("frozen golden hash changed: got %s want %s (bump SerializerVersion if intentional)", gotHash, frozenHash)
	}

	// SourceNative must NOT appear in the digest input.
	if bytes.Contains(gotBytes, []byte("excluded from the digest")) {
		t.Fatal("SourceNative leaked into the canonical digest input")
	}
}

// ----------------------------------------------------------------------------
// PROPERTY (testing/quick): re-serializing a record set N times is stable, and
// permuting it is hash-invariant, over randomly generated inputs.
// ----------------------------------------------------------------------------

func TestProperty_StableAndOrderInvariant_Quick(t *testing.T) {
	f := func(seed int64, count uint8) bool {
		n := int(count%30) + 1
		rng := rand.New(rand.NewSource(seed))
		records := make([]contract.NormalizedRecord, n)
		for i := 0; i < n; i++ {
			records[i] = randomRecord(rng, i)
		}
		h1, err := Hash(set(records...))
		if err != nil {
			t.Logf("unexpected error: %v", err)
			return false
		}
		// Re-hash unchanged: must be identical.
		h2, _ := Hash(set(records...))
		if h1 != h2 {
			return false
		}
		// Permute: must be identical.
		perm := make([]contract.NormalizedRecord, n)
		copy(perm, records)
		rng.Shuffle(n, func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		h3, _ := Hash(set(perm...))
		return h1 == h3
	}
	if err := quick.Check(f, &quick.Config{MaxCount: 500}); err != nil {
		t.Fatalf("property failed: %v", err)
	}
}

// randomRecord builds a record with a unique (logical_id, source_accession)
// using index i, and a randomly-shaped fields map drawn from the supported
// value types.
func randomRecord(rng *rand.Rand, i int) contract.NormalizedRecord {
	fields := map[string]any{}
	nKeys := rng.Intn(6)
	for k := 0; k < nKeys; k++ {
		key := "k" + strconv.Itoa(rng.Intn(100))
		fields[key] = randomValue(rng, 0)
	}
	return contract.NormalizedRecord{
		LogicalID:       "id:" + strconv.Itoa(i),
		SourceAccession: "acc:" + strconv.Itoa(i),
		Fields:          fields,
	}
}

func randomValue(rng *rand.Rand, depth int) any {
	kind := rng.Intn(7)
	if depth >= 3 {
		kind = rng.Intn(4) // avoid runaway nesting: scalars only
	}
	switch kind {
	case 0:
		return "s" + strconv.Itoa(rng.Intn(1000))
	case 1:
		return int64(rng.Intn(1_000_000) - 500_000)
	case 2:
		// A finite float (guard against NaN/Inf, which are forbidden inputs).
		f := rng.NormFloat64() * 1e6
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = 0
		}
		return f
	case 3:
		return rng.Intn(2) == 0
	case 4:
		m := map[string]any{}
		for j := 0; j < rng.Intn(4); j++ {
			m["n"+strconv.Itoa(rng.Intn(50))] = randomValue(rng, depth+1)
		}
		return m
	case 5:
		a := make([]any, rng.Intn(4))
		for j := range a {
			a[j] = randomValue(rng, depth+1)
		}
		return a
	default:
		return nil // explicit null
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: changing ANY logical content changes the hash (sensitivity).
// The digest must be a faithful fingerprint: distinct logical records differ.
// ----------------------------------------------------------------------------

func TestInvariant_HashSensitivity(t *testing.T) {
	base := set(rec("L:1", "A", map[string]any{"v": int64(1), "s": "x"}))
	baseH := mustHash(t, base)

	variants := map[string]contract.NormalizedRecords{
		"changed int value":    set(rec("L:1", "A", map[string]any{"v": int64(2), "s": "x"})),
		"changed string value": set(rec("L:1", "A", map[string]any{"v": int64(1), "s": "y"})),
		"added field":          set(rec("L:1", "A", map[string]any{"v": int64(1), "s": "x", "extra": int64(0)})),
		"removed field":        set(rec("L:1", "A", map[string]any{"v": int64(1)})),
		"changed logical_id":   set(rec("L:2", "A", map[string]any{"v": int64(1), "s": "x"})),
		"changed accession":    set(rec("L:1", "B", map[string]any{"v": int64(1), "s": "x"})),
		"added assembly":       {SourceID: "test", SchemaVersion: "1.0.0", Records: []contract.NormalizedRecord{{LogicalID: "L:1", SourceAccession: "A", Assembly: "GRCh38", Fields: map[string]any{"v": int64(1), "s": "x"}}}},
		"int vs float":         set(rec("L:1", "A", map[string]any{"v": float64(1), "s": "x"})),
	}
	for name, v := range variants {
		if mustHash(t, v) == baseH {
			t.Fatalf("variant %q did not change the hash; digest is not sensitive to it", name)
		}
	}
}

// ----------------------------------------------------------------------------
// INVARIANT: SerializerVersion and codec metadata match the contract defaults.
// ----------------------------------------------------------------------------

func TestSerializerCodecMetadata(t *testing.T) {
	c := contract.DefaultSerializerCodec(SerializerVersion)
	if c.DigestAlgorithm != "sha256" {
		t.Fatalf("digest algorithm = %q, want sha256", c.DigestAlgorithm)
	}
	if c.CanonicalForm != "ndjson" {
		t.Fatalf("canonical form = %q, want ndjson", c.CanonicalForm)
	}
	if c.UnicodeNormalization != "NFC" {
		t.Fatalf("unicode normalization = %q, want NFC", c.UnicodeNormalization)
	}
	if c.SerializerVersion != SerializerVersion {
		t.Fatalf("serializer version = %q, want %q", c.SerializerVersion, SerializerVersion)
	}
	// Hash output matches the manifest schema pattern ^sha256:[0-9a-f]{64}$.
	h := mustHash(t, set(rec("L:1", "A", map[string]any{"v": int64(1)})))
	if !strings.HasPrefix(h, "sha256:") || len(h) != len("sha256:")+64 {
		t.Fatalf("hash %q does not match the schema pattern shape", h)
	}
	for _, c := range h[len("sha256:"):] {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Fatalf("hash %q contains non-lowercase-hex char %q", h, c)
		}
	}
}
