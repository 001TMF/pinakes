package governor

import (
	"sync/atomic"
	"time"
)

// Outcome is what a connector reports back to the Governor after making the
// upstream call a Permit authorized. It is how the adaptive controller and the
// circuit breaker learn whether the upstream is healthy, throttling, or down —
// the Governor cannot observe the upstream itself, so the connector must tell it.
type Outcome uint8

const (
	// Success: the upstream call succeeded. Feeds adaptive recovery and resets
	// the breaker's failure count.
	Success Outcome = iota

	// Throttled: the upstream returned 429/Retry-After. Feeds the adaptive
	// controller (multiplicative decrease + Retry-After cooldown). It is NOT a
	// breaker failure — a rate limit is not an outage. The Governor will continue
	// to grant permits (slower) so the work still completes.
	Throttled

	// Failed: an outage-class hard failure (connection refused, 5xx, timeout).
	// Feeds the circuit breaker; enough consecutive failures trip it open and the
	// resolver should serve cache(stale).
	Failed
)

// String renders the outcome token.
func (o Outcome) String() string {
	switch o {
	case Success:
		return "success"
	case Throttled:
		return "throttled"
	case Failed:
		return "failed"
	default:
		return "unknown"
	}
}

// Permit is a granted authorization to make `weight` upstream call(s) to a
// source on behalf of a tenant. The connector MUST call exactly one of Success /
// Throttled / Failed after the call so the Governor can adapt. Reporting is
// idempotent AND concurrency-safe: the first-report guard is an atomic
// compare-and-swap, so exactly one report is acted on even if Report is called
// from multiple goroutines (a deferred Report racing an explicit one, say) — the
// in-flight accounting can never be double-counted.
type Permit struct {
	budget    *sourceBudget
	tenant    string
	weight    float64
	grantedAt time.Time   // virtual time the dispatcher granted this permit (skew-free)
	done      atomic.Bool // first-report guard (atomic: safe under concurrent Report)
}

// Success reports a successful upstream call.
func (p *Permit) Success() {
	p.report(Success, 0)
}

// Throttled reports a 429; retryAfter is the parsed Retry-After (0 if absent).
func (p *Permit) Throttled(retryAfter time.Duration) {
	p.report(Throttled, retryAfter)
}

// Failed reports an outage-class hard failure.
func (p *Permit) Failed() {
	p.report(Failed, 0)
}

// Report records an arbitrary Outcome with an optional Retry-After.
func (p *Permit) Report(o Outcome, retryAfter time.Duration) {
	p.report(o, retryAfter)
}

func (p *Permit) report(o Outcome, retryAfter time.Duration) {
	if p == nil || p.budget == nil {
		return
	}
	// Atomically claim the single report. A losing racer (or any later call)
	// returns without touching the dispatcher, so complete() runs exactly once.
	if !p.done.CompareAndSwap(false, true) {
		return
	}
	p.budget.complete(p.tenant, p.weight, o, retryAfter)
}
