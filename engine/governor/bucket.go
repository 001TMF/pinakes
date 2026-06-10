package governor

import "time"

// tokenBucket is a continuous (fractional-token) token bucket with a runtime-
// adjustable refill rate. It is the static per-source rate budget primitive
// (PRD sections 8.4, 9.5): tokens accrue at `rate` per second up to `capacity`,
// and spending `n` tokens is permitted only once at least `n` have accrued.
//
// CONCURRENCY: a tokenBucket is NOT internally synchronized. It is owned and
// mutated by exactly one goroutine — its source's dispatcher (see sourceBudget)
// — so it needs no lock and is -race clean by construction. All times come from
// the injected clock so virtual time works in tests.
type tokenBucket struct {
	clk clock

	rate     float64   // tokens per second (adjusted at runtime by the adaptive controller)
	capacity float64   // max tokens (burst)
	tokens   float64   // current tokens
	last     time.Time // last refill timestamp
}

// newTokenBucket creates a bucket starting full (a fresh source may burst).
func newTokenBucket(clk clock, rate float64, capacity float64) *tokenBucket {
	return &tokenBucket{
		clk:      clk,
		rate:     rate,
		capacity: capacity,
		tokens:   capacity,
		last:     clk.Now(),
	}
}

// refill advances the bucket to now, accruing tokens at the current rate. It is
// idempotent and monotonic: a non-advancing or backwards clock adds nothing.
func (b *tokenBucket) refill(now time.Time) {
	elapsed := now.Sub(b.last)
	if elapsed <= 0 {
		return
	}
	b.last = now
	b.tokens += elapsed.Seconds() * b.rate
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
}

// tryTake refills to now and, if at least n tokens are available, spends them
// and returns true. Otherwise it spends nothing and returns false.
func (b *tokenBucket) tryTake(now time.Time, n float64) bool {
	b.refill(now)
	if b.tokens >= n {
		b.tokens -= n
		return true
	}
	return false
}

// wait returns how long from now until n tokens will be available, given the
// current rate (after refilling to now). It returns 0 if n tokens are already
// available. With a non-positive rate it returns a large but finite "never soon"
// duration so the dispatcher re-evaluates after the next rate change rather than
// blocking forever.
func (b *tokenBucket) wait(now time.Time, n float64) time.Duration {
	b.refill(now)
	if b.tokens >= n {
		return 0
	}
	deficit := n - b.tokens
	if b.rate <= 0 {
		return time.Second // re-evaluate soon; rate will have been raised by then
	}
	secs := deficit / b.rate
	d := time.Duration(secs * float64(time.Second))
	if d <= 0 {
		d = time.Microsecond // guarantee forward progress against rounding
	}
	return d
}

// setRate changes the refill rate, first crediting tokens accrued under the old
// rate up to now so a rate change neither loses nor fabricates already-earned
// capacity.
func (b *tokenBucket) setRate(now time.Time, rate float64) {
	b.refill(now)
	if rate < 0 {
		rate = 0
	}
	b.rate = rate
}
