package governor

import (
	"context"
	"errors"
	"runtime"
	"sort"
	"testing"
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

// pump drives virtual time forward until done() reports true. Each iteration it
// first yields generously so every runnable goroutine (the per-source dispatchers
// and the worker goroutines) makes all the progress it can at the current virtual
// instant, then advances the clock to the next armed timer deadline so the
// dispatchers' retry timers, token-bucket refills, adaptive cooldowns, and breaker
// windows elapse. When no timer is armed yet (a dispatcher is momentarily between
// drain and arm) it nudges time forward a touch and re-checks.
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
		// Let every goroutine that can run at the current virtual time do so.
		for y := 0; y < 64; y++ {
			runtime.Gosched()
		}
		if done() {
			return
		}
		if clk.Now().Sub(start) > maxVirtual {
			t.Fatalf("pump: exceeded virtual-time ceiling %v at step %d without completing — this is a stall bug, not a slow test", maxVirtual, step)
		}
		if dl, ok := clk.nextDeadline(); ok {
			// A dispatcher is waiting on a future deadline: jump straight to it.
			adv := dl.Sub(clk.Now())
			if adv <= 0 {
				adv = time.Microsecond
			}
			clk.Advance(adv)
		}
		// No armed timer: do NOT advance virtual time — there is nothing to fire, so
		// advancing would only inflate virtual time toward the ceiling while we wait
		// (under load) for in-flight workers to report. Just loop and yield again; a
		// dispatcher with pending work always arms a timer, so a real deadline
		// reappears, while a genuine stall is still caught by the step cap below.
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

// awaitQueued spins (yielding only — it NEVER advances virtual time) until the
// source's queue depth reaches want, so all workers are enqueued before any grant
// can happen. It is bounded and fails loudly rather than spinning forever.
func awaitQueued(t *testing.T, g *Governor, src string, want int) {
	t.Helper()
	for i := 0; i < 200000; i++ {
		if st, ok := g.Stats(src); ok && st.QueuedRequests >= want {
			return
		}
		runtime.Gosched()
	}
	st, _ := g.Stats(src)
	t.Fatalf("awaitQueued: only %d/%d requests enqueued after the bound — workers are not queueing", st.QueuedRequests, want)
}

// awaitBreaker polls the source's breaker state (yielding only, NEVER advancing
// virtual time) until it reaches want, so a test can synchronize on the
// asynchronously-applied completion reports that drive the breaker. Bounded; fails
// loudly rather than spinning forever.
func awaitBreaker(t *testing.T, g *Governor, src, want string) {
	t.Helper()
	for i := 0; i < 200000; i++ {
		if st, ok := g.Stats(src); ok && st.BreakerState == want {
			return
		}
		runtime.Gosched()
	}
	st, _ := g.Stats(src)
	t.Fatalf("awaitBreaker: breaker for %q never reached %q (stuck at %q)", src, want, st.BreakerState)
}

// awaitStat polls a source's stats (yielding only, never advancing virtual time)
// until pred holds, so a test can synchronize on asynchronously-applied
// completion reports. Bounded; fails loudly with the last observed stats.
func awaitStat(t *testing.T, g *Governor, src string, pred func(SourceStats) bool, what string) {
	t.Helper()
	for i := 0; i < 200000; i++ {
		if st, ok := g.Stats(src); ok && pred(st) {
			return
		}
		runtime.Gosched()
	}
	st, _ := g.Stats(src)
	t.Fatalf("awaitStat(%s): %q never held; last=%+v", src, what, st)
}

// awaitCooling polls (yielding only, never advancing virtual time) until the
// source registers an active Retry-After cooldown, so a test can synchronize on
// the asynchronously-applied Throttled completion. Bounded; fails loudly.
func awaitCooling(t *testing.T, g *Governor, src string) {
	t.Helper()
	for i := 0; i < 200000; i++ {
		if st, ok := g.Stats(src); ok && st.CoolingDown {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("awaitCooling: source %q never entered a Retry-After cooldown", src)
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
		runtime.Gosched()
	}
}
