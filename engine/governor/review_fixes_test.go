package governor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"pinakes.sh/pinakes/engine/contract"
)

// Tests for the fixes applied after the independent adversarial review. Each one
// pins a specific confirmed finding so the regression can never silently return.

// Finding: a request whose weight exceeds the burst could never be granted and
// would block forever. It must fail loudly as a terminal error.
func TestGovernor_WeightExceedsBurstFailsLoudly(t *testing.T) {
	ctx := context.Background()
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	if _, err := g.Acquire(ctx, "s", 6, defOpt); !errors.Is(err, ErrWeightExceedsBurst) {
		t.Fatalf("weight 6 > burst 5 must fail with ErrWeightExceedsBurst, got %v", err)
	}
	// weight == burst is the boundary and must still be grantable.
	p, err := g.Acquire(ctx, "s", 5, defOpt)
	if err != nil {
		t.Fatalf("weight == burst must be grantable, got %v", err)
	}
	p.Success()
}

// Finding: On429:"fail" was validated + documented but never enforced. A "fail"
// source must surface ErrRateLimited during the Retry-After cooldown instead of
// silently queueing through it.
func TestGovernor_On429FailSurfacesRateLimited(t *testing.T) {
	bubbleTest(t, testGovernorOn429FailSurfacesRateLimited)
}

func testGovernorOn429FailSurfacesRateLimited(t *testing.T) {
	ctx := context.Background()
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5, On429: "fail"})
	mock := newMockUpstream(clk, 100000, time.Second)
	mock.programStorm(clk.Now(), 5*time.Second)

	// First call is admitted (full bucket, not yet cooling) and observes a 429.
	p, err := g.Acquire(ctx, "s", 1, defOpt)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	o, ra := mock.Call()
	if o != Throttled {
		t.Fatalf("expected a 429 during the storm, got %s", o)
	}
	p.Throttled(ra) // sets the Retry-After cooldown asynchronously
	awaitCooling(t, g, "s")

	// Under On429:"fail", a subsequent acquire fails fast rather than queueing.
	if _, err := g.Acquire(ctx, "s", 1, defOpt); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("On429:fail must surface ErrRateLimited during cooldown, got %v", err)
	}
}

// Finding (CRITICAL): connectors using the frozen contract seam could not report
// outcomes, so Bind auto-reported Success and the adaptive controller never saw a
// 429. The Stage-0B AcquireWithOutcome path must drive adaptive backoff THROUGH
// the seam.
func TestGovernor_SeamDrivesAdaptiveBackoff(t *testing.T) {
	bubbleTest(t, testGovernorSeamDrivesAdaptiveBackoff)
}

func testGovernorSeamDrivesAdaptiveBackoff(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 100, Burst: 10})
	cg := g.Bind("tenantA", Paid, Interactive)

	if st, _ := g.Stats("s"); st.EffectiveRPS != 100 {
		t.Fatalf("effective rate should start at the published 100, got %g", st.EffectiveRPS)
	}
	// Acquire through the SEAM and report a 429 through the returned ReportFunc.
	report, err := cg.AcquireWithOutcome("s", 1)
	if err != nil {
		t.Fatalf("AcquireWithOutcome through the seam: %v", err)
	}
	report(contract.OutcomeThrottled, 0)

	// The adaptive controller must have backed the rate off (100 -> 50), proving
	// the seam carries 429 feedback. (Was impossible before the fix.)
	awaitStat(t, g, "s", func(st SourceStats) bool { return st.EffectiveRPS < 100 }, "effective rate backed off after a seam-reported 429")
}

// Finding (CRITICAL): the circuit breaker could never trip via Bind because
// failures were never reported. AcquireWithOutcome must drive the breaker.
func TestGovernor_SeamDrivesCircuitBreaker(t *testing.T) {
	bubbleTest(t, testGovernorSeamDrivesCircuitBreaker)
}

func testGovernorSeamDrivesCircuitBreaker(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{
		SourceID: "s", RPS: 100, Burst: 10,
		Breaker: BreakerConfig{FailureThreshold: 3, OpenFor: 5 * time.Second, HalfOpenProbes: 1},
	})
	cg := g.Bind("tenantA", Paid, Interactive)

	for i := 0; i < 3; i++ {
		report, err := cg.AcquireWithOutcome("s", 1)
		if err != nil {
			t.Fatalf("seam acquire %d: %v", i+1, err)
		}
		report(contract.OutcomeFailed, 0) // hard failure through the seam
	}
	awaitBreaker(t, g, "s", "open")

	// Once open, the seam fails fast with ErrCircuitOpen (serve cache stale).
	if _, err := cg.AcquireWithOutcome("s", 1); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("an open breaker must surface ErrCircuitOpen through the seam, got %v", err)
	}
}

// Finding (HIGH): the first-report guard was a non-atomic bool, so concurrent
// reports on one permit could double-count in-flight accounting. The guard is now
// an atomic CAS — concurrent reports must net exactly one completion. Run under
// -race, this also asserts the read/write race is gone.
func TestPermit_ConcurrentReportIsIdempotent(t *testing.T) {
	bubbleTest(t, testPermitConcurrentReportIsIdempotent)
}

func testPermitConcurrentReportIsIdempotent(t *testing.T) {
	ctx := context.Background()
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 1000, Burst: 100})
	p, err := g.Acquire(ctx, "s", 1, defOpt)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Report(Success, 0)
		}()
	}
	wg.Wait()
	// Exactly one completion was acted on: in-flight returns to 0 (not negative,
	// not stuck at 1). If the guard double-counted, the accounting would corrupt.
	awaitStat(t, g, "s", func(st SourceStats) bool { return st.TotalInflight == 0 }, "in-flight released exactly once")
}

// Finding (test-gap): in-flight weight release was never asserted. Acquire adds
// the weight; Report releases it.
func TestGovernor_InflightReleasedOnReport(t *testing.T) {
	bubbleTest(t, testGovernorInflightReleasedOnReport)
}

func testGovernorInflightReleasedOnReport(t *testing.T) {
	ctx := context.Background()
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 100, Burst: 10})
	p, err := g.Acquire(ctx, "s", 2, defOpt) // weight 2
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	// dispatch() accounts in-flight before replying, so it is visible immediately.
	if st, _ := g.Stats("s"); st.TotalInflight != 2 {
		t.Fatalf("in-flight must reflect the granted weight 2, got %g", st.TotalInflight)
	}
	p.Success()
	awaitStat(t, g, "s", func(st SourceStats) bool { return st.TotalInflight == 0 }, "in-flight released on report")
}

// Finding (test-gap): only context cancellation was tested, not deadline expiry.
// A queued request whose context DEADLINE elapses must unblock with ErrContextDone
// wrapping context.DeadlineExceeded. Contexts are real-time, so this uses a small
// real timeout (the one legitimate bounded real wait in the suite).
func TestGovernor_ContextDeadlineWhileQueued(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 1, Burst: 1})
	// Drain the single burst token so the next request must queue.
	first, err := g.Acquire(context.Background(), "s", 1, defOpt)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	_ = first

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = g.Acquire(ctx, "s", 1, defOpt)
	if !errors.Is(err, ErrContextDone) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a queued request whose deadline expires must return ErrContextDone wrapping context.DeadlineExceeded, got %v", err)
	}
}

// Finding (low): validate() did not reject a negative RPS (silently treated as
// "no published limit").
func TestSourceConfig_RejectsNegativeRPS(t *testing.T) {
	if err := (SourceConfig{SourceID: "s", RPS: -1}).validate(); err == nil {
		t.Fatal("a negative RPS must be rejected")
	}
	if _, err := New([]SourceConfig{{SourceID: "s", RPS: -5}}); err == nil {
		t.Fatal("New must reject a config with negative RPS")
	}
	// RPS == 0 (no published limit) remains valid.
	if err := (SourceConfig{SourceID: "s", RPS: 0}).validate(); err != nil {
		t.Fatalf("RPS 0 (unpublished) must remain valid, got %v", err)
	}
}
