package snapshot

import (
	"bytes"
	"math/rand"
	"testing"
)

// deterministicBytes returns n pseudo-random but reproducible bytes from seed,
// so chunking tests are stable across runs (the chunker must be deterministic and
// the input must be too).
func deterministicBytes(seed int64, n int) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	r.Read(b)
	return b
}

func TestChunk_TilesExactly(t *testing.T) {
	cfg := DefaultChunkerConfig()
	data := deterministicBytes(1, 1<<20) // 1 MiB
	spans, err := Chunk(data, cfg)
	if err != nil {
		t.Fatalf("Chunk: %v", err)
	}
	if len(spans) == 0 {
		t.Fatal("expected at least one span")
	}
	// Contiguous, in order, covering [0, len).
	if spans[0].Start != 0 {
		t.Fatalf("first span starts at %d, want 0", spans[0].Start)
	}
	if spans[len(spans)-1].End != len(data) {
		t.Fatalf("last span ends at %d, want %d", spans[len(spans)-1].End, len(data))
	}
	var recon []byte
	for i, sp := range spans {
		if sp.Start > sp.End {
			t.Fatalf("span %d inverted: %+v", i, sp)
		}
		if i > 0 && sp.Start != spans[i-1].End {
			t.Fatalf("span %d not contiguous with previous: %+v after %+v", i, sp, spans[i-1])
		}
		recon = append(recon, data[sp.Start:sp.End]...)
	}
	if !bytes.Equal(recon, data) {
		t.Fatal("concatenated spans do not reconstruct input")
	}
}

func TestChunk_Deterministic(t *testing.T) {
	cfg := DefaultChunkerConfig()
	data := deterministicBytes(2, 512*1024)
	a, err := Chunk(data, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Chunk(append([]byte(nil), data...), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("chunk count differs across runs: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("span %d differs across runs: %+v vs %+v", i, a[i], b[i])
		}
	}
}

func TestChunk_RespectsSizeBounds(t *testing.T) {
	cfg := DefaultChunkerConfig()
	data := deterministicBytes(3, 2<<20)
	spans, err := Chunk(data, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i, sp := range spans {
		l := sp.Len()
		// Every chunk except possibly the last must be >= MinSize and <= MaxSize.
		if i < len(spans)-1 {
			if l < cfg.MinSize {
				t.Fatalf("non-final chunk %d below MinSize: %d < %d", i, l, cfg.MinSize)
			}
		}
		if l > cfg.MaxSize {
			t.Fatalf("chunk %d above MaxSize: %d > %d", i, l, cfg.MaxSize)
		}
	}
}

func TestChunk_Empty(t *testing.T) {
	spans, err := Chunk(nil, DefaultChunkerConfig())
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != 1 || spans[0] != (Span{0, 0}) {
		t.Fatalf("empty input must yield one zero-length span, got %+v", spans)
	}
}

func TestChunk_InvalidConfig(t *testing.T) {
	bad := []ChunkerConfig{
		{MinSize: 0, AvgSize: 16, MaxSize: 64},
		{MinSize: 16, AvgSize: 8, MaxSize: 64}, // not increasing
		{MinSize: 16, AvgSize: 64, MaxSize: 32},
		{MinSize: -1, AvgSize: 16, MaxSize: 64},
	}
	for i, cfg := range bad {
		if _, err := Chunk([]byte("x"), cfg); err == nil {
			t.Fatalf("config %d should be rejected: %+v", i, cfg)
		}
	}
}

// TestChunk_LocalEditShiftsLocalBoundaries is the property that makes CDC worth
// it: inserting a small run of bytes in the middle of a large payload changes the
// chunk set only locally. The vast majority of chunk hashes before and after the
// edit must be identical, so dedup across versions is high.
func TestChunk_LocalEditShiftsLocalBoundaries(t *testing.T) {
	cfg := DefaultChunkerConfig()
	base := deterministicBytes(4, 1<<20) // 1 MiB

	// Insert 100 bytes near the middle.
	mid := len(base) / 2
	edited := make([]byte, 0, len(base)+100)
	edited = append(edited, base[:mid]...)
	edited = append(edited, deterministicBytes(99, 100)...)
	edited = append(edited, base[mid:]...)

	baseChunks := chunkHashSet(t, base, cfg)
	editChunks := chunkHashSet(t, edited, cfg)

	shared := 0
	for h := range editChunks {
		if _, ok := baseChunks[h]; ok {
			shared++
		}
	}
	// We expect the great majority of the edited version's chunks to be shared
	// with the base (a fixed-size insertion only disturbs chunks near the edit).
	// Use the smaller of the two chunk counts as the denominator.
	denom := len(editChunks)
	if len(baseChunks) < denom {
		denom = len(baseChunks)
	}
	ratio := float64(shared) / float64(denom)
	if ratio < 0.80 {
		t.Fatalf("local edit shared too few chunks: shared=%d denom=%d ratio=%.2f (want >=0.80)",
			shared, denom, ratio)
	}
}

// chunkHashSet returns the set of chunk content keys for data under cfg.
func chunkHashSet(t *testing.T, data []byte, cfg ChunkerConfig) map[string]struct{} {
	t.Helper()
	spans, err := Chunk(data, cfg)
	if err != nil {
		t.Fatal(err)
	}
	set := make(map[string]struct{}, len(spans))
	for _, sp := range spans {
		set[hashKey(data[sp.Start:sp.End])] = struct{}{}
	}
	return set
}

func TestChunk_AppendOnlyPreservesPrefixChunks(t *testing.T) {
	// Appending bytes to the END must leave EVERY prior chunk untouched except
	// possibly the final one, which is the strongest CDC guarantee.
	cfg := DefaultChunkerConfig()
	base := deterministicBytes(5, 700*1024)
	extended := append(append([]byte(nil), base...), deterministicBytes(6, 50*1024)...)

	baseSet := chunkHashSet(t, base, cfg)
	extSet := chunkHashSet(t, extended, cfg)

	// All but at most one base chunk (the last, which the append may have merged
	// into) should survive in the extended version.
	missing := 0
	for h := range baseSet {
		if _, ok := extSet[h]; !ok {
			missing++
		}
	}
	if missing > 1 {
		t.Fatalf("append changed %d prefix chunks, want <=1", missing)
	}
}
