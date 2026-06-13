package governor

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These are the MOAT tests: they prove, end-to-end through the real dispatcher and
// adaptive controller under a bounded virtual-clock pump, that the Governor
//   (1) never exceeds a source's rate budget,
//   (2) turns a 429 storm into a DELAY, never a dropped record (completeness), and
//   (3) discovers and respects a no-published-limit source's hidden ceiling.

// runFleet launches n workers that each drive one retrieval to completion via
// runWorker, collecting their outcomes. done() fires when all have finished.
func runFleet(g *Governor, mock *mockUpstream, src string, opt AcquireOptions, n, attemptCap int) ([]workerOutcome, *int64, func() bool) {
	outcomes := make([]workerOutcome, n)
	var finished int64
	for i := 0; i < n; i++ {
		idx := i
		go func() {
			outcomes[idx] = runWorker(context.Background(), g, mock, src, opt, attemptCap)
			atomic.AddInt64(&finished, 1)
		}()
	}
	done := func() bool { return atomic.LoadInt64(&finished) == int64(n) }
	return outcomes, &finished, done
}

func assertAllSucceeded(t *testing.T, outcomes []workerOutcome) {
	t.Helper()
	for i, o := range outcomes {
		if o.served != servedSuccess {
			t.Fatalf("worker %d did not complete: served=%s err=%v attempts=%d — completeness violated (a record was dropped)", i, o.served, o.err, o.attempts)
		}
	}
}

func TestGovernor_NeverExceedsRateBudget(t *testing.T) {
	bubbleTest(t, testGovernorNeverExceedsRateBudget)
}

func testGovernorNeverExceedsRateBudget(t *testing.T) {
	const n, rps, burst = 200, 10, 5
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: rps, Burst: burst})
	mock := newMockUpstream(clk, 100000, 0) // ceiling far above budget: never throttles
	grants := make([]time.Time, n)
	var finished int64
	for i := 0; i < n; i++ {
		idx := i
		go func() {
			p, err := g.Acquire(context.Background(), "s", 1, defOpt)
			if err == nil {
				grants[idx] = p.grantedAt // dispatcher-stamped, skew-free
				o, ra := mock.Call()
				p.Report(o, ra)
			}
			atomic.AddInt64(&finished, 1)
		}()
	}
	pump(t, clk, func() bool { return atomic.LoadInt64(&finished) == int64(n) }, 120*time.Second, 200000)

	// Completeness: every request was granted.
	for i, gt := range grants {
		if gt.IsZero() {
			t.Fatalf("worker %d was never granted — completeness violated", i)
		}
	}
	// THE invariant: the most permits the Governor grants in any 1s virtual window
	// (= the rate the upstream sees in production) never exceeds burst+rps. This is
	// a hard property of the token bucket (tokens <= capacity, refill <= rate*Δt),
	// so the bound holds deterministically — no flake.
	peak := peakPerWindow(grants, time.Second)
	if peak > burst+rps {
		t.Fatalf("rate budget exceeded: %d grants in a 1s window > burst+rps (%d)", peak, burst+rps)
	}
	if peak < rps-2 {
		t.Fatalf("throughput crippled: peak only %d grants/s, expected the Governor to drive near budget", peak)
	}
	if _, _, throttles, _, _ := mock.counts(); throttles != 0 {
		t.Fatalf("with a huge ceiling the Governor must never trip a throttle, got %d", throttles)
	}
}

func TestGovernor_429StormCompletesAllWork(t *testing.T) {
	bubbleTest(t, testGovernor429StormCompletesAllWork)
}

func testGovernor429StormCompletesAllWork(t *testing.T) {
	const n = 30
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	mock := newMockUpstream(clk, 100000, 500*time.Millisecond) // huge real ceiling; advertises Retry-After 0.5s on 429
	// A 2-second 429 storm starting now: EVERY call in the window is throttled.
	mock.programStorm(clk.Now(), 2*time.Second)

	outcomes, _, done := runFleet(g, mock, "s", defOpt, n, 1000)
	pump(t, clk, done, 60*time.Second, 200000)

	// THE moat invariant: a 429 storm delays work but never drops it. Every worker
	// eventually succeeds.
	assertAllSucceeded(t, outcomes)
	_, successes, throttles, _, _ := mock.counts()
	if throttles == 0 {
		t.Fatal("the storm must actually have thrown 429s")
	}
	if int(successes) != n {
		t.Fatalf("every retrieval must finally succeed after the storm: %d/%d", successes, n)
	}
	// A 429 is NOT an outage: the circuit breaker must never have tripped.
	if st, _ := g.Stats("s"); st.BreakerState != "closed" {
		t.Fatalf("throttles must not trip the breaker (a rate limit is not an outage), breaker=%s", st.BreakerState)
	}
}

func TestGovernor_DiscoversNoPublishedLimitCeiling(t *testing.T) {
	bubbleTest(t, testGovernorDiscoversNoPublishedLimitCeiling)
}

func testGovernorDiscoversNoPublishedLimitCeiling(t *testing.T) {
	const n = 30
	// No published limit: the controller seeds optimistically (20 rps) and must
	// discover the hidden true ceiling (8 rps) from 429 feedback, backing off so
	// the source is respected while still completing all work.
	g, clk := newTestGov(t, SourceConfig{SourceID: "uniprot", RPS: 0, Burst: 5})
	mock := newMockUpstream(clk, 8, 250*time.Millisecond) // hidden real ceiling 8 rps
	outcomes, _, done := runFleet(g, mock, "uniprot", defOpt, n, 1000)
	pump(t, clk, done, 60*time.Second, 300000)

	assertAllSucceeded(t, outcomes) // completeness despite an unknown ceiling
	_, successes, throttles, _, peak := mock.counts()
	if throttles == 0 {
		t.Fatal("the controller must probe above the hidden ceiling at least once to discover it")
	}
	if int(successes) != n {
		t.Fatalf("every retrieval must complete: %d/%d", successes, n)
	}
	// Successful throughput is bounded by the hidden true ceiling (8) + 1 boundary:
	// the controller learned not to exceed it.
	if peak > 8+1 {
		t.Fatalf("the controller failed to respect the discovered ceiling: peak %d > 8", peak)
	}
}

// Sanity: concurrent workers reporting outcomes never race the dispatcher's
// single-writer state (this whole file runs under -race; this test just adds
// concurrent Stats reads to widen the race surface).
func TestGovernor_ConcurrentStatsAndAcquireRaceClean(t *testing.T) {
	bubbleTest(t, testGovernorConcurrentStatsAndAcquireRaceClean)
}

func testGovernorConcurrentStatsAndAcquireRaceClean(t *testing.T) {
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 50, Burst: 10})
	mock := newMockUpstream(clk, 100000, 0)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			g.Stats("s")
		}
	}()
	outcomes, _, done := runFleet(g, mock, "s", defOpt, 100, 5)
	pump(t, clk, done, 120*time.Second, 200000)
	wg.Wait()
	assertAllSucceeded(t, outcomes)
}
