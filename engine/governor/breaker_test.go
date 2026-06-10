package governor

import (
	"testing"
	"time"
)

// The circuit breaker distinguishes outage-class hard failures (which trip it)
// from 429 throttling (handled by the adaptive controller, NOT the breaker). Pure
// single-goroutine state-machine tests.

func newTestBreaker(t *testing.T) (*circuitBreaker, *virtualClock) {
	t.Helper()
	clk := newVirtualClock()
	cfg := BreakerConfig{FailureThreshold: 5, OpenFor: 5 * time.Second, HalfOpenProbes: 1}
	return newCircuitBreaker(clk, cfg), clk
}

func TestBreaker_TripsAfterThresholdConsecutiveFailures(t *testing.T) {
	cb, clk := newTestBreaker(t)
	now := clk.Now()
	for i := 0; i < 4; i++ {
		cb.recordFailure(now)
		if !cb.allow(now) {
			t.Fatalf("breaker must stay closed before the threshold (%d failures)", i+1)
		}
	}
	cb.recordFailure(now) // 5th consecutive -> trip
	if !cb.isOpen() {
		t.Fatal("breaker must trip open at FailureThreshold consecutive failures")
	}
	if cb.allow(now) {
		t.Fatal("an open breaker must deny admission (fail fast -> serve cache stale)")
	}
}

func TestBreaker_SuccessResetsConsecutiveCount(t *testing.T) {
	cb, clk := newTestBreaker(t)
	now := clk.Now()
	for i := 0; i < 4; i++ {
		cb.recordFailure(now)
	}
	cb.recordSuccess() // resets the streak
	for i := 0; i < 4; i++ {
		cb.recordFailure(now)
	}
	if cb.isOpen() {
		t.Fatal("a success must reset the consecutive-failure count; 4+4 non-consecutive must not trip")
	}
}

func TestBreaker_HalfOpensAfterOpenForThenClosesOnProbeSuccess(t *testing.T) {
	cb, clk := newTestBreaker(t)
	now := clk.Now()
	for i := 0; i < 5; i++ {
		cb.recordFailure(now)
	}
	// Still open before OpenFor elapses.
	if cb.allow(now.Add(4 * time.Second)) {
		t.Fatal("breaker must remain open until OpenFor elapses")
	}
	// At OpenFor it half-opens and admits exactly one probe.
	probeAt := now.Add(5 * time.Second)
	if !cb.allow(probeAt) {
		t.Fatal("breaker must half-open and admit a probe after OpenFor")
	}
	if cb.allow(probeAt) {
		t.Fatal("half-open must admit only HalfOpenProbes(1) concurrent probes")
	}
	cb.recordSuccess() // probe succeeded
	if cb.isOpen() {
		t.Fatal("a successful probe must close the breaker")
	}
	if !cb.allow(probeAt) {
		t.Fatal("a closed breaker must admit normally")
	}
}

func TestBreaker_HalfOpenFailureReopens(t *testing.T) {
	cb, clk := newTestBreaker(t)
	now := clk.Now()
	for i := 0; i < 5; i++ {
		cb.recordFailure(now)
	}
	probeAt := now.Add(5 * time.Second)
	if !cb.allow(probeAt) {
		t.Fatal("expected a half-open probe slot")
	}
	cb.recordFailure(probeAt) // probe failed -> reopen immediately
	if !cb.isOpen() {
		t.Fatal("a failed half-open probe must re-open the breaker")
	}
	// And it must stay open for a fresh OpenFor window measured from the reopen.
	if cb.allow(probeAt.Add(4 * time.Second)) {
		t.Fatal("reopen must restart the OpenFor window")
	}
	if !cb.allow(probeAt.Add(5 * time.Second)) {
		t.Fatal("breaker must half-open again after the fresh OpenFor")
	}
}

func TestBreaker_ReleaseProbeReturnsHalfOpenSlot(t *testing.T) {
	cb, clk := newTestBreaker(t)
	now := clk.Now()
	for i := 0; i < 5; i++ {
		cb.recordFailure(now)
	}
	probeAt := now.Add(5 * time.Second)
	if !cb.allow(probeAt) { // reserves the single probe slot
		t.Fatal("expected a half-open probe slot")
	}
	if cb.allow(probeAt) {
		t.Fatal("probe slot should be exhausted")
	}
	cb.releaseProbe() // the would-be probe never dispatched (no tokens) -> give it back
	if !cb.allow(probeAt) {
		t.Fatal("releaseProbe must return the half-open slot so a later attempt can probe")
	}
}
