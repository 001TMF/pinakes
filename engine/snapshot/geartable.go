package snapshot

// geartable.go holds the 256-entry Gear hash table the content-defined chunker
// uses (see chunker.go). Each input byte maps to a fixed 64-bit value; the
// rolling hash is h = (h<<1) + gearTable[b]. The table must be FIXED and
// identical on every platform and build, because the chunk boundaries — and
// therefore chunk identity and dedup — depend on it. It is generated once here by
// a tiny deterministic PRNG (splitmix64) over a frozen seed, NOT at runtime and
// NOT from any external source, so the values are part of the frozen chunking
// contract.

// gearTable is the fixed Gear hash table, derived deterministically from
// gearSeed by splitmix64. It is computed in init (cheap: 256 iterations) rather
// than checked in as 256 literals, but the seed makes it fully reproducible.
var gearTable [256]uint64

// gearSeed is the frozen seed for the Gear table PRNG. Changing it re-chunks
// every source from scratch (a chunking-policy change); it is therefore part of
// the chunking contract and must not be changed casually.
const gearSeed uint64 = 0x9E3779B97F4A7C15 // golden-ratio constant, conventional

func init() {
	x := gearSeed
	for i := 0; i < 256; i++ {
		x, gearTable[i] = splitmix64(x)
	}
}

// splitmix64 advances the state and returns (newState, output). It is the
// standard SplitMix64 finalizer: fast, deterministic, and platform-independent
// (pure 64-bit integer ops), which is exactly what a frozen lookup table needs.
func splitmix64(state uint64) (uint64, uint64) {
	state += 0x9E3779B97F4A7C15
	z := state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	z = z ^ (z >> 31)
	return state, z
}
