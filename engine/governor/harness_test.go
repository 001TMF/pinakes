package governor

import (
	"context"
	"errors"
	"sort"
	"testing"
	"testing/synctest"
	"time"
)

// peakPerWindow returns the maximum number of timestamps that fall within any
// trailing window of the given width — the faithful peak rate. It is computed
// from dispatcher-stamped GRANT times (Permit.grantedAt), which equal the rate
// the upstream actually sees in production (the connector calls immediately after
// acquiring). Measuring grants rather than the virtual-clock test's mock CALL
// times avoids the pump-skew artifact where calls granted across a >1s span bunch
// into a sub-1s observed window. Input need not be sorted.
func peakPerWindow(times []time.Time, window time.Duration) int {
	s := append([]time.Time(nil), times...)
	sort.Slice(s, func(i, j int) bool { return s[i].Before(s[j]) })
	peak, lo := 0, 0
	for hi := range s {
		for s[hi].Sub(s[lo]) >= window {
			lo++
		}
		if n := hi - lo + 1; n > peak {
			peak = n
		}
	}
	return peak
}

// This file is the shared deterministic test harness for the Governor. The whole
// suite runs on a virtualClock so there are NO real wall-clock sleeps anywhere —
// virtual time is advanced explicitly by pump(). A prior build STALLED on a
// Governor stress test; the rule learned and enforced here is:
//
//	A test that does not complete quickly is a BUG IN THE TEST. The pump is
//	bounded on BOTH axes (a virtual-time ceiling AND a max step count) and fails
//	the test loudly the instant it exceeds either, rather than hanging. Always run
//	`go test ./engine/governor/... -race -timeout 60s`.
//
// DETERMINISM (Go 1.26 testing/synctest). The harness runs each concurrent test
// inside a synctest BUBBLE (see bubbleTest). The Governor's dispatcher goroutine,
// the per-source timers, and every worker goroutine are started inside the bubble,
// so they are all bubble members. The previous harness "let the goroutines run" by
// spinning runtime.Gosched() busy-loops before advancing the virtualClock or
// reading a condition; under -race CPU contention that coordination was
// scheduling-dependent, so the clock could advance (or a measurement be taken) at a
// moment a worker had not yet made its mock call — a flaky measured outcome, never a
// real data race. The bubble replaces every such busy-loop with synctest.Wait(),
// which blocks until ALL OTHER bubble goroutines are DURABLY BLOCKED — a precise,
// scheduling-independent quiescence barrier. pump now advances virtual time ONLY at
// that barrier, so the grant -> mock-call -> report cycle has fully settled at the
// current virtual instant before the clock moves on. The injected-clock production
// seam is untouched; the virtualClock remains the time source for both the
// dispatcher and the mock, so the buckets/adaptive/breaker still elapse in the same
// virtual time — only the test-side coordination became deterministic.

// bubbleTest runs fn inside a synctest bubble. Every test that drives the dispatcher
// concurrently (via pump or an await* barrier) MUST run inside a bubble so its
// goroutines, timers, and channels are bubble members and synctest.Wait() is a valid
// quiescence signal. The bubble also asserts no goroutine leaks: t.Cleanup(g.Close)
// joins the dispatcher, and each test joins its workers, so the bubble drains
// cleanly.
func bubbleTest(t *testing.T, fn func(t *testing.T)) {
	t.Helper()
	synctest.Test(t, fn)
}

// nextDeadline returns the earliest pending virtual-timer deadline, if any. It is
// test-only scheduling introspection that lets pump advance virtual time straight
// to the next scheduled dispatcher wakeup instead of crawling in fixed steps.
func (c *virtualClock) nextDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.timers.Len() == 0 {
		return time.Time{}, false
	}
	return c.timers[0].deadline, true
}

// pump drives virtual time forward until done() reports true. It MUST run inside a
// synctest bubble (see bubbleTest). Each iteration it first calls synctest.Wait(),
// which blocks until every OTHER bubble goroutine — the source dispatchers and the
// worker goroutines — is DURABLY BLOCKED, i.e. the workload has fully settled at the
// current virtual instant (every grant made, every mock call made, every report
// applied, the dispatcher back in its select). Only THEN, at that quiescent barrier,
// does it advance the virtualClock to the next armed timer deadline so the
// dispatchers' retry timers, token-bucket refills, adaptive cooldowns, and breaker
// windows elapse. This removes ALL goroutine-scheduling dependence: the prior
// runtime.Gosched() busy-loop could let the clock advance before a worker had made
// its call, skewing a measured peak/window/ratio; the Wait() barrier cannot.
//
// It is BOUNDED on two independent axes — a virtual-time ceiling and a hard step
// cap — and calls t.Fatalf the moment either is exceeded. Because rate limiting in
// the Governor is purely a function of ELAPSED virtual time (the token bucket
// refills elapsed*rate regardless of step granularity), jumping between deadlines
// yields the same admission decisions as crawling in tiny steps, only far faster.
func pump(t *testing.T, clk *virtualClock, done func() bool, maxVirtual time.Duration, maxSteps int) {
	t.Helper()
	start := clk.Now()
	for step := 0; step < maxSteps; step++ {
		// Barrier: block until every other bubble goroutine is durably blocked, so the
		// workload has fully quiesced at the current virtual instant before we read
		// done() or advance the clock. This is the deterministic replacement for the
		// old Gosched() busy-loop.
		synctest.Wait()
		if done() {
			return
		}
		if clk.Now().Sub(start) > maxVirtual {
			t.Fatalf("pump: exceeded virtual-time ceiling %v at step %d without completing — this is a stall bug, not a slow test", maxVirtual, step)
		}
		dl, ok := clk.nextDeadline()
		if !ok {
			// Everything is durably blocked AND no timer is armed, yet done() is false:
			// no event can ever fire, so the workload can never complete. That is a real
			// stall (a deadlock or a dropped reply), surfaced loudly instead of hanging.
			t.Fatalf("pump: all goroutines durably blocked with no armed timer at step %d, but done() is false — deadlock/stall, not a slow test", step)
		}
		// A dispatcher is waiting on a future deadline: jump straight to it.
		adv := dl.Sub(clk.Now())
		if adv <= 0 {
			adv = time.Microsecond
		}
		clk.Advance(adv)
	}
	t.Fatalf("pump: exceeded %d steps without completing — this is a stall bug, not a slow test", maxSteps)
}

// newTestGov constructs a Governor wired to a fresh virtual clock and registers a
// cleanup that Closes it. Close does NOT depend on the clock advancing (the
// dispatcher select has a quit case), so cleanup can never hang.
func newTestGov(t *testing.T, cfgs ...SourceConfig) (*Governor, *virtualClock) {
	t.Helper()
	clk := newVirtualClock()
	g, err := New(cfgs, withClock(clk))
	if err != nil {
		t.Fatalf("New(%d configs): %v", len(cfgs), err)
	}
	t.Cleanup(g.Close)
	return g, clk
}

// drainBurst spends the source's initial burst tokens so the bucket is left
// EMPTY. Because the virtual clock has not advanced, no tokens refill afterward,
// so a subsequently-launched fleet of workers all QUEUE rather than racing for the
// initial burst — the precondition for deterministic ordering assertions.
func drainBurst(t *testing.T, g *Governor, src string, burst int) {
	t.Helper()
	for i := 0; i < burst; i++ {
		p, err := g.Acquire(context.Background(), src, 1, AcquireOptions{Tenant: "drain", Tier: Enterprise, Priority: Interactive})
		if err != nil {
			t.Fatalf("drainBurst: acquire %d/%d failed: %v", i+1, burst, err)
		}
		p.Success()
	}
}

// awaitQueued blocks (at a synctest quiescence barrier — it NEVER advances virtual
// time) until the source's queue depth reaches want, so all workers are enqueued
// before any grant can happen. synctest.Wait returns once every other bubble
// goroutine is durably blocked: the workers that are going to queue have queued (and
// are blocked on their reply channels) and the dispatcher is back in its select, so
// the queue depth has settled. Fails loudly if it has not reached want. Must run
// inside a bubble.
func awaitQueued(t *testing.T, g *Governor, src string, want int) {
	t.Helper()
	synctest.Wait()
	if st, ok := g.Stats(src); !ok || st.QueuedRequests < want {
		t.Fatalf("awaitQueued: only %d/%d requests enqueued at quiescence — workers are not queueing", st.QueuedRequests, want)
	}
}

// awaitBreaker blocks at a synctest quiescence barrier (NEVER advancing virtual
// time) until the source's breaker reaches want, synchronizing on the
// asynchronously-applied completion reports that drive the breaker: once the
// reporting goroutines are durably blocked the dispatcher has drained doneCh and the
// breaker state has settled. Fails loudly otherwise. Must run inside a bubble.
func awaitBreaker(t *testing.T, g *Governor, src, want string) {
	t.Helper()
	synctest.Wait()
	if st, ok := g.Stats(src); !ok || st.BreakerState != want {
		t.Fatalf("awaitBreaker: breaker for %q is %q at quiescence, want %q", src, st.BreakerState, want)
	}
}

// awaitStat blocks at a synctest quiescence barrier (never advancing virtual time)
// until pred holds over the source's settled stats, synchronizing on the
// asynchronously-applied completion reports. Fails loudly with the observed stats.
// Must run inside a bubble.
func awaitStat(t *testing.T, g *Governor, src string, pred func(SourceStats) bool, what string) {
	t.Helper()
	synctest.Wait()
	if st, ok := g.Stats(src); !ok || !pred(st) {
		t.Fatalf("awaitStat(%s): %q does not hold at quiescence; got=%+v", src, what, st)
	}
}

// awaitCooling blocks at a synctest quiescence barrier (never advancing virtual
// time) until the source registers an active Retry-After cooldown, synchronizing on
// the asynchronously-applied Throttled completion. Fails loudly otherwise. Must run
// inside a bubble.
func awaitCooling(t *testing.T, g *Governor, src string) {
	t.Helper()
	synctest.Wait()
	if st, ok := g.Stats(src); !ok || !st.CoolingDown {
		t.Fatalf("awaitCooling: source %q is not cooling down at quiescence", src)
	}
}

// served classifies how a modeled connector call ultimately resolved.
type served int

const (
	servedSuccess    served = iota // the upstream call succeeded
	servedCacheStale               // breaker open -> connector serves cache(stale)
	servedError                    // a terminal Governor error
	servedGaveUp                   // hit the attempt cap without succeeding (a bug signal)
)

func (s served) String() string {
	switch s {
	case servedSuccess:
		return "success"
	case servedCacheStale:
		return "cache_stale"
	case servedError:
		return "error"
	case servedGaveUp:
		return "gave_up"
	default:
		return "unknown"
	}
}

// workerOutcome records how one modeled connector worker finished.
type workerOutcome struct {
	served   served
	err      error
	attempts int
}

// runWorker models a connector that drives one logical retrieval to completion:
// it acquires a permit, makes the (mock) upstream call, reports the real outcome
// back through the permit (so the Governor can adapt), and RETRIES on a throttle
// until the call succeeds — this is exactly the "complete-or-keep-trying"
// discipline that makes a 429 storm a delay, never a dropped record. It honors the
// Governor's hard signals: a terminal error stops it; an open circuit means "serve
// cache(stale)" and stop (a connector must not hammer an open breaker). attemptCap
// is a defensive bound so a bug surfaces as servedGaveUp instead of an infinite
// loop.
func runWorker(ctx context.Context, g *Governor, mock *mockUpstream, src string, opt AcquireOptions, attemptCap int) workerOutcome {
	for attempt := 1; ; attempt++ {
		p, err := g.Acquire(ctx, src, 1, opt)
		if err != nil {
			if errors.Is(err, ErrCircuitOpen) {
				return workerOutcome{served: servedCacheStale, attempts: attempt}
			}
			return workerOutcome{served: servedError, err: err, attempts: attempt}
		}
		o, ra := mock.Call()
		p.Report(o, ra)
		if o == Success {
			return workerOutcome{served: servedSuccess, attempts: attempt}
		}
		if attempt >= attemptCap {
			return workerOutcome{served: servedGaveUp, attempts: attempt}
		}
		// Loop and retry: the next g.Acquire durably blocks on the dispatcher's reply
		// (or on the Retry-After cooldown elapsing in virtual time), which is the real
		// quiescence point — no yield needed inside the bubble.
	}
}
