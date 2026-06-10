package governor

import (
	"testing"
	"time"
)

// The adaptive controller is the AIMD governor on a source's effective rate. Pure
// single-goroutine tests driven by explicit timestamps. The contract it upholds is
// completeness: it only ever SLOWS the rate, never drops work, and never goes
// below MinRPS.

func newPublishedAdaptive(t *testing.T, rps float64) (*adaptiveController, *virtualClock) {
	t.Helper()
	clk := newVirtualClock()
	cfg := SourceConfig{SourceID: "s", RPS: rps}.withDefaults()
	return newAdaptiveController(clk, cfg), clk
}

func TestAdaptive_StartsAtPublishedRate(t *testing.T) {
	a, _ := newPublishedAdaptive(t, 10)
	if got := a.rate(); got != 10 {
		t.Fatalf("published source must start at its published rate 10, got %g", got)
	}
}

func TestAdaptive_ThrottleMultiplicativelyDecreasesAndFloors(t *testing.T) {
	a, clk := newPublishedAdaptive(t, 10)
	now := clk.Now()
	// Default BackoffFactor 0.5: 10 -> 5 -> 2.5 ...
	if got := a.onThrottle(now, time.Second); got != 5 {
		t.Fatalf("first throttle: want 5, got %g", got)
	}
	if got := a.onThrottle(now, time.Second); got != 2.5 {
		t.Fatalf("second throttle: want 2.5, got %g", got)
	}
	// Drive it down hard; it must floor at MinRPS (default 0.5) and never below.
	for i := 0; i < 50; i++ {
		a.onThrottle(now, time.Second)
	}
	if got := a.rate(); got != 0.5 {
		t.Fatalf("sustained throttle must floor at MinRPS 0.5 (completeness: progress never stops), got %g", got)
	}
}

func TestAdaptive_ThrottleSetsRetryAfterCooldown(t *testing.T) {
	a, clk := newPublishedAdaptive(t, 10)
	now := clk.Now()
	a.onThrottle(now, 2*time.Second)
	if cooling, rem := a.coolingDown(now); !cooling || rem != 2*time.Second {
		t.Fatalf("cooldown right after throttle: want cooling for 2s, got cooling=%v rem=%v", cooling, rem)
	}
	if cooling, _ := a.coolingDown(now.Add(2 * time.Second)); cooling {
		t.Fatal("cooldown must be over exactly at retry-after")
	}
	// A larger Retry-After extends, a smaller one does not shrink the cooldown.
	a.onThrottle(now, 5*time.Second)
	a.onThrottle(now, time.Second)
	if _, rem := a.coolingDown(now); rem != 5*time.Second {
		t.Fatalf("cooldown must be the max retry-after seen, want 5s, got %v", rem)
	}
}

func TestAdaptive_AbsentRetryAfterUsesDefault(t *testing.T) {
	a, clk := newPublishedAdaptive(t, 10)
	now := clk.Now()
	a.onThrottle(now, 0) // no Retry-After header
	if _, rem := a.coolingDown(now); rem != DefaultAdaptiveConfig.DefaultRetryAfter {
		t.Fatalf("absent Retry-After must fall back to default %v, got %v", DefaultAdaptiveConfig.DefaultRetryAfter, rem)
	}
}

func TestAdaptive_RecoversAdditivelyAfterQuietPeriodUpToCeiling(t *testing.T) {
	a, clk := newPublishedAdaptive(t, 10)
	now := clk.Now()
	a.onThrottle(now, time.Second) // 10 -> 5, lastThrottle=now
	// Too soon after a throttle: no recovery (must wait RecoverAfter=2s).
	if got := a.onSuccess(now.Add(time.Second)); got != 5 {
		t.Fatalf("recovery must not happen within RecoverAfter of a throttle, got %g", got)
	}
	// At +2s: eligible, +RecoveryStep(1) -> 6.
	if got := a.onSuccess(now.Add(2 * time.Second)); got != 6 {
		t.Fatalf("first recovery: want 6, got %g", got)
	}
	// Within RecoverAfter of the last recovery: no further bump.
	if got := a.onSuccess(now.Add(3 * time.Second)); got != 6 {
		t.Fatalf("recovery is rate-limited to once per RecoverAfter, got %g", got)
	}
	// Keep recovering; it caps exactly at the published ceiling 10, never above.
	tNow := now.Add(2 * time.Second)
	for i := 0; i < 20; i++ {
		tNow = tNow.Add(2 * time.Second)
		a.onSuccess(tNow)
	}
	if got := a.rate(); got != 10 {
		t.Fatalf("recovery must cap at the published ceiling 10, got %g", got)
	}
}

func TestAdaptive_UnpublishedSeedsAndCeilings(t *testing.T) {
	clk := newVirtualClock()
	cfg := SourceConfig{SourceID: "uniprot", RPS: 0}.withDefaults() // no published limit
	a := newAdaptiveController(clk, cfg)
	if got := a.rate(); got != DefaultAdaptiveConfig.UnpublishedSeedRPS {
		t.Fatalf("unpublished source must start at the optimistic seed %g, got %g", DefaultAdaptiveConfig.UnpublishedSeedRPS, got)
	}
	// Recovery may climb only up to MaxUnpublishedRPS, never unbounded.
	now := clk.Now()
	tNow := now
	for i := 0; i < 1000; i++ {
		tNow = tNow.Add(2 * time.Second)
		a.onSuccess(tNow)
	}
	if got := a.rate(); got != DefaultAdaptiveConfig.MaxUnpublishedRPS {
		t.Fatalf("unpublished recovery must cap at MaxUnpublishedRPS %g, got %g", DefaultAdaptiveConfig.MaxUnpublishedRPS, got)
	}
}
