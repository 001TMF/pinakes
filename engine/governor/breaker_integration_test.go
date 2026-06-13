package governor

import (
	"context"
	"errors"
	"testing"
	"time"
)

// End-to-end circuit-breaker behavior through the real dispatcher. Driven by
// explicit single Acquire calls and manual clock advances (full control, no pump),
// so the outage -> open -> serve-cache-stale -> half-open -> recover sequence is
// fully deterministic.

func TestGovernor_OutageTripsBreakerThenRecovers(t *testing.T) {
	bubbleTest(t, testGovernorOutageTripsBreakerThenRecovers)
}

func testGovernorOutageTripsBreakerThenRecovers(t *testing.T) {
	ctx := context.Background()
	g, clk := newTestGov(t, SourceConfig{
		SourceID: "s", RPS: 10, Burst: 5,
		Breaker: BreakerConfig{FailureThreshold: 3, OpenFor: 5 * time.Second, HalfOpenProbes: 1},
	})
	mock := newMockUpstream(clk, 100000, 0)
	// A 2-second hard outage starting now: every call hard-fails (5xx/connection).
	mock.programOutage(clk.Now(), 2*time.Second)

	// Three consecutive hard failures must trip the breaker.
	for i := 0; i < 3; i++ {
		p, err := g.Acquire(ctx, "s", 1, defOpt)
		if err != nil {
			t.Fatalf("failure %d: breaker should still be closed, got %v", i+1, err)
		}
		o, _ := mock.Call()
		if o != Failed {
			t.Fatalf("failure %d: expected a hard failure during the outage, got %s", i+1, o)
		}
		p.Failed()
	}
	// Completion reports are applied asynchronously on the dispatcher; wait for the
	// breaker to actually trip (no virtual time elapses while we poll).
	awaitBreaker(t, g, "s", "open")

	// While open, Acquire fails fast with ErrCircuitOpen so the resolver serves
	// cache(stale) instead of failing fresh.
	if _, err := g.Acquire(ctx, "s", 1, defOpt); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("an open breaker must fail fast with ErrCircuitOpen, got %v", err)
	}

	// Advance past OpenFor (and past the 2s outage). The breaker half-opens, admits
	// one probe; the upstream has recovered, so the probe succeeds and closes it.
	clk.Advance(5 * time.Second)
	p, err := g.Acquire(ctx, "s", 1, defOpt)
	if err != nil {
		t.Fatalf("after OpenFor the breaker must half-open and admit a probe, got %v", err)
	}
	o, _ := mock.Call()
	if o != Success {
		t.Fatalf("the outage is over; the probe call should succeed, got %s", o)
	}
	p.Success()
	awaitBreaker(t, g, "s", "closed")

	// Fully recovered: normal traffic flows again.
	p2, err := g.Acquire(ctx, "s", 1, defOpt)
	if err != nil {
		t.Fatalf("a closed breaker must admit normally, got %v", err)
	}
	p2.Success()
}

// A failed half-open probe must re-open the breaker (the upstream is still down).
func TestGovernor_HalfOpenProbeFailureReopens(t *testing.T) {
	bubbleTest(t, testGovernorHalfOpenProbeFailureReopens)
}

func testGovernorHalfOpenProbeFailureReopens(t *testing.T) {
	ctx := context.Background()
	g, clk := newTestGov(t, SourceConfig{
		SourceID: "s", RPS: 10, Burst: 5,
		Breaker: BreakerConfig{FailureThreshold: 2, OpenFor: 3 * time.Second, HalfOpenProbes: 1},
	})
	mock := newMockUpstream(clk, 100000, 0)
	// A long outage that outlasts the first probe window.
	mock.programOutage(clk.Now(), 10*time.Second)

	for i := 0; i < 2; i++ {
		p, err := g.Acquire(ctx, "s", 1, defOpt)
		if err != nil {
			t.Fatalf("failure %d unexpected error: %v", i+1, err)
		}
		mock.Call()
		p.Failed()
	}
	awaitBreaker(t, g, "s", "open")

	// Half-open after OpenFor; the probe still fails (outage ongoing) -> reopen.
	clk.Advance(3 * time.Second)
	p, err := g.Acquire(ctx, "s", 1, defOpt)
	if err != nil {
		t.Fatalf("expected a half-open probe admission, got %v", err)
	}
	o, _ := mock.Call()
	if o != Failed {
		t.Fatalf("the outage is ongoing; the probe must fail, got %s", o)
	}
	p.Failed()
	awaitBreaker(t, g, "s", "open")

	// Still open within the fresh OpenFor window.
	if _, err := g.Acquire(ctx, "s", 1, defOpt); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("a re-opened breaker must again fail fast, got %v", err)
	}
}
