package governor

import (
	"testing"
	"time"
)

// The token bucket is the static per-source rate primitive. These are pure,
// single-goroutine tests driven by explicit timestamps (the bucket's methods take
// `now`), so they exercise the rate math exactly with no concurrency.

func TestTokenBucket_StartsFullAndSpends(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 10, 5) // 10 rps, burst 5

	if !b.tryTake(base, 5) {
		t.Fatal("a fresh bucket must start full (5 tokens) and allow a full-burst take")
	}
	if b.tryTake(base, 0.001) {
		t.Fatal("an emptied bucket must not grant even a fractional token at the same instant")
	}
}

func TestTokenBucket_RefillAccruesAtRateAndClamps(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 10, 5)
	if !b.tryTake(base, 5) { // empty it
		t.Fatal("setup take failed")
	}
	// After 0.25s at 10rps -> +2.5 tokens.
	b.refill(base.Add(250 * time.Millisecond))
	if got := b.tokens; got < 2.49 || got > 2.51 {
		t.Fatalf("after 0.25s at 10rps want ~2.5 tokens, got %g", got)
	}
	// After a long gap the bucket clamps at capacity, never above.
	b.refill(base.Add(100 * time.Second))
	if got := b.tokens; got != 5 {
		t.Fatalf("refill must clamp at capacity 5, got %g", got)
	}
}

func TestTokenBucket_RefillIgnoresNonAdvancingClock(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 10, 100)
	if !b.tryTake(base, 100) {
		t.Fatal("setup take failed")
	}
	b.refill(base.Add(time.Second)) // +10
	before := b.tokens
	b.refill(base) // backwards/non-advancing: no change, and must not move `last`
	if b.tokens != before {
		t.Fatalf("a backwards clock must accrue nothing: before=%g after=%g", before, b.tokens)
	}
	// `last` must still be at base+1s, so a later refill measures from there.
	b.refill(base.Add(2 * time.Second)) // +10 more -> 20
	if got := b.tokens; got < 19.99 || got > 20.01 {
		t.Fatalf("want ~20 tokens (last anchored at +1s), got %g", got)
	}
}

func TestTokenBucket_WaitComputesDeficitTime(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 10, 5)
	if !b.tryTake(base, 5) {
		t.Fatal("setup take failed")
	}
	// Empty bucket, need 1 token at 10rps -> exactly 100ms.
	if d := b.wait(base, 1); d != 100*time.Millisecond {
		t.Fatalf("wait for 1 token at 10rps: want 100ms, got %v", d)
	}
	// Already-available tokens -> zero wait.
	b.refill(base.Add(time.Second)) // full again
	if d := b.wait(base.Add(time.Second), 5); d != 0 {
		t.Fatalf("wait when tokens available: want 0, got %v", d)
	}
}

func TestTokenBucket_WaitWithNonPositiveRateReevaluatesSoon(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 0, 5) // rate 0
	if !b.tryTake(base, 5) {
		t.Fatal("setup take failed")
	}
	// With rate 0 the bucket will never refill on its own; wait returns a finite
	// "re-evaluate soon" duration (not zero, not forever) so the dispatcher loops
	// back after the rate is raised by the adaptive controller.
	if d := b.wait(base, 1); d != time.Second {
		t.Fatalf("wait with rate 0: want 1s re-evaluation, got %v", d)
	}
}

func TestTokenBucket_SetRateCreditsThenChanges(t *testing.T) {
	clk := newVirtualClock()
	base := clk.Now()
	b := newTokenBucket(clk, 10, 100)
	if !b.tryTake(base, 100) {
		t.Fatal("setup take failed")
	}
	// One second later, lower the rate to 5. setRate must first credit the 10
	// tokens earned under the OLD rate, then switch.
	b.setRate(base.Add(time.Second), 5)
	if got := b.tokens; got < 9.99 || got > 10.01 {
		t.Fatalf("setRate must credit accrued tokens first: want ~10, got %g", got)
	}
	if b.rate != 5 {
		t.Fatalf("setRate must update the rate: want 5, got %g", b.rate)
	}
	// A negative rate is clamped to 0 (never negative refill).
	b.setRate(base.Add(2*time.Second), -3)
	if b.rate != 0 {
		t.Fatalf("a negative rate must clamp to 0, got %g", b.rate)
	}
}
