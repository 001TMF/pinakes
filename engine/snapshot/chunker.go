package snapshot

// chunker.go implements content-defined chunking (CDC) — the mechanism that lets
// frequently-updating sources share chunks across versions instead of writing a
// fresh full snapshot every re-crawl (PRD section 7.6).
//
// The algorithm is a Gear-hash content-defined chunker in the FastCDC family. A
// 64-entry-free rolling "Gear" hash is updated one byte at a time; a chunk
// boundary is cut wherever the top bits of the rolling hash are zero against a
// mask whose population scales the *average* chunk size. Because the boundary
// decision depends only on a small trailing window of bytes (the Gear hash is a
// rolling sum where old bytes decay out via the left shift), inserting or
// deleting bytes only perturbs the boundaries local to the edit — every chunk
// before and after the edited region keeps its exact byte content and therefore
// its content hash, and dedups against the prior version.
//
// FastCDC's two refinements over plain Gear-CDC are implemented because they
// matter for dedup quality and determinism:
//
//   - A hard MinSize floor: no boundary is cut before MinSize bytes, so we never
//     emit a flood of tiny chunks (which would explode the per-object op cost,
//     PRD section 7.6). The floor also makes the cut points more stable.
//   - Normalized chunking (a stricter mask below the target average and a looser
//     mask above it), which pulls the chunk-size distribution tight around the
//     average and improves dedup vs a single mask.
//
// The chunker is PURE and DETERMINISTIC: the same bytes and the same ChunkerConfig
// always produce the same boundaries on every platform, which is required because
// chunk identity feeds the content-addressed store and ultimately reproducibility
// (CONTRACTS.md A.3). It does no I/O and allocates only the returned boundary
// offsets.

import (
	"errors"
	"fmt"
)

// Chunk-size defaults (bytes). These are deliberately object-store-friendly: a
// ~16 KiB average keeps dedup granularity fine enough to catch small edits while
// keeping the chunk *count* (and thus per-op cost) bounded. MinSize/MaxSize
// bracket the average ~4x either way, the FastCDC-recommended spread.
const (
	// DefaultMinSize is the hard floor below which no boundary is cut.
	DefaultMinSize = 2 * 1024 // 2 KiB
	// DefaultAvgSize is the target average chunk size; it sets the cut masks.
	DefaultAvgSize = 16 * 1024 // 16 KiB
	// DefaultMaxSize is the hard ceiling at which a boundary is forced.
	DefaultMaxSize = 64 * 1024 // 64 KiB
)

// ErrInvalidChunkerConfig is returned by ChunkerConfig.validate when the size
// bounds are not a sane, strictly increasing min < avg < max triple. A bad
// config is a programming error, surfaced loudly rather than silently degrading
// dedup or determinism.
var ErrInvalidChunkerConfig = errors.New("snapshot: invalid chunker config")

// ChunkerConfig pins the content-defined chunking parameters. It is part of a
// snapshot's identity contract: a snapshot written under one config must be
// re-chunked under the SAME config to reproduce the same chunk set, so the config
// is recorded in the SnapshotManifest (see manifest.go). Changing these values is
// a chunking-policy change.
type ChunkerConfig struct {
	// MinSize is the minimum chunk size in bytes; no boundary is cut before it.
	MinSize int
	// AvgSize is the target average chunk size in bytes; it derives the cut masks.
	AvgSize int
	// MaxSize is the maximum chunk size in bytes; a boundary is forced at it.
	MaxSize int
}

// DefaultChunkerConfig returns the frozen default chunking parameters
// (2 KiB / 16 KiB / 64 KiB). Snapshots written without an explicit config use it.
func DefaultChunkerConfig() ChunkerConfig {
	return ChunkerConfig{MinSize: DefaultMinSize, AvgSize: DefaultAvgSize, MaxSize: DefaultMaxSize}
}

// validate checks the size triple is sane and strictly increasing. It returns a
// wrapped ErrInvalidChunkerConfig so callers can errors.Is it.
func (c ChunkerConfig) validate() error {
	if c.MinSize <= 0 || c.AvgSize <= 0 || c.MaxSize <= 0 {
		return fmt.Errorf("%w: sizes must be positive (min=%d avg=%d max=%d)",
			ErrInvalidChunkerConfig, c.MinSize, c.AvgSize, c.MaxSize)
	}
	if !(c.MinSize < c.AvgSize && c.AvgSize < c.MaxSize) {
		return fmt.Errorf("%w: require min < avg < max (min=%d avg=%d max=%d)",
			ErrInvalidChunkerConfig, c.MinSize, c.AvgSize, c.MaxSize)
	}
	return nil
}

// normalizedMasks derives the two FastCDC cut masks from the target average.
// The base number of mask bits is the floor of log2(avg). Normalized chunking
// then cuts with a STRICTER mask (more bits → cuts less often) while the running
// chunk is below the average, and a LOOSER mask (fewer bits → cuts more often)
// once it is above, which concentrates the size distribution around the average.
// The +/- of two bits is the value from the FastCDC paper.
func (c ChunkerConfig) normalizedMasks() (maskStrict, maskLoose uint64) {
	bits := log2floor(uint64(c.AvgSize))
	// Clamp so the shifts stay well-defined for any pathological avg.
	strictBits := bits + 2
	looseBits := bits - 2
	if looseBits < 1 {
		looseBits = 1
	}
	if strictBits > 63 {
		strictBits = 63
	}
	return maskOf(strictBits), maskOf(looseBits)
}

// maskOf returns a mask with the top n bits (of the high end of the 64-bit Gear
// hash) set. The boundary test is (hash & mask)==0, so more set bits = rarer cut.
// The bits are placed at the TOP of the word because the Gear hash mixes the most
// entropy into its high bits.
func maskOf(n int) uint64 {
	if n <= 0 {
		return 0
	}
	if n >= 64 {
		return ^uint64(0)
	}
	// n ones in the high bits: take n low ones then shift up to the top.
	return ((uint64(1) << uint(n)) - 1) << uint(64-n)
}

// log2floor returns floor(log2(v)) for v>=1, and 0 for v==0.
func log2floor(v uint64) int {
	r := 0
	for v > 1 {
		v >>= 1
		r++
	}
	return r
}

// Chunk splits data into a slice of [start,end) byte offsets at content-defined
// boundaries under cfg. The returned spans tile data exactly: they are
// contiguous, non-overlapping, in order, the first starts at 0 and the last ends
// at len(data); concatenating data[span] in order reconstructs data byte-for-byte.
// Empty input yields a single zero-length span [0,0) so an empty payload still
// round-trips through one (empty) chunk rather than vanishing.
//
// Chunk is deterministic and side-effect free. It validates cfg up front so a bad
// config fails loudly instead of producing a degenerate chunking.
func Chunk(data []byte, cfg ChunkerConfig) ([]Span, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return []Span{{Start: 0, End: 0}}, nil
	}

	maskStrict, maskLoose := cfg.normalizedMasks()
	var spans []Span
	start := 0
	n := len(data)
	for start < n {
		end := nextCut(data, start, cfg, maskStrict, maskLoose)
		spans = append(spans, Span{Start: start, End: end})
		start = end
	}
	return spans, nil
}

// Span is a half-open [Start,End) byte range within a payload — one content-
// defined chunk's location. It is intentionally just offsets: the bytes live in
// the caller's buffer and are sliced out only when the chunk is hashed/stored, so
// chunking a multi-megabyte payload does not copy it.
type Span struct {
	Start int
	End   int
}

// Len returns the chunk length in bytes.
func (s Span) Len() int { return s.End - s.Start }

// nextCut returns the end offset of the chunk that starts at off, applying the
// FastCDC rules: skip the MinSize floor with no cut test, then test the strict
// mask up to AvgSize, then the loose mask up to MaxSize, forcing a cut at MaxSize
// or at end-of-data. The Gear hash is rolled across exactly the bytes that are
// eligible to be a boundary.
func nextCut(data []byte, off int, cfg ChunkerConfig, maskStrict, maskLoose uint64) int {
	n := len(data)
	remaining := n - off
	if remaining <= cfg.MinSize {
		return n // last short chunk: nothing left to test against.
	}

	// Hard ceiling for this chunk.
	maxEnd := off + cfg.MaxSize
	if maxEnd > n {
		maxEnd = n
	}
	// Average boundary within this chunk's window; the strict mask applies before
	// it, the loose mask after.
	avgEnd := off + cfg.AvgSize
	if avgEnd > maxEnd {
		avgEnd = maxEnd
	}

	var h uint64
	i := off
	// MinSize floor: roll the hash over the skipped bytes so the boundary window
	// still depends on real preceding content, but cut no boundary here.
	minEnd := off + cfg.MinSize
	for ; i < minEnd; i++ {
		h = (h << 1) + gearTable[data[i]]
	}
	// Strict region [MinSize, AvgSize).
	for ; i < avgEnd; i++ {
		h = (h << 1) + gearTable[data[i]]
		if h&maskStrict == 0 {
			return i + 1
		}
	}
	// Loose region [AvgSize, MaxSize).
	for ; i < maxEnd; i++ {
		h = (h << 1) + gearTable[data[i]]
		if h&maskLoose == 0 {
			return i + 1
		}
	}
	return maxEnd
}
