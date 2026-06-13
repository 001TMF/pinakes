package contract

import "time"

// Governor is the upstream-rate seam — Pinakes's #1 moat (DECISIONS F7). It caps
// the aggregate call rate to each upstream source with per-tenant weighted-fair-
// queuing and a reserved slice for paid tiers, so a free user crawling NCBI cannot
// stall paying customers; on 429/outage it queues or serves cache stamped
// cache(stale), never silently as fresh.
//
// This type is the CONTRACT SEAM connectors depend on (it is passed to Retrieve).
// The real adaptive implementation lives in engine/governor and is installed
// through this seam by governor.Bind (→ NewReportingGovernor); the split keeps
// connectors depending only on contract, never on the governor implementation.
//
// Two acquire paths, both LIVE: AcquireWithOutcome is the feedback-complete path
// every connector uses — it returns a ReportFunc the connector calls with the real
// upstream outcome, driving the adaptive 429 backoff and the circuit breaker. The
// simpler Acquire (error-only) is the test/fallback path; on a reporting Governor
// it auto-reports success. The struct shape is frozen (CONTRACTS.md A.2).
type Governor struct {
	// TenantID identifies the tenant whose weighted-fair share applies. The
	// engine sets it; connectors only read it.
	TenantID string

	// acquire is the permit-acquisition hook the engine installs. It is
	// unexported so connectors must call Acquire and cannot fabricate a Governor
	// that bypasses the budget. A nil acquire (zero-value Governor, used in
	// tests) grants permits immediately.
	acquire func(sourceID string, weight int) error

	// acquireReporting is the outcome-report hook the production engine installs
	// (governor.Bind → NewReportingGovernor). It blocks for a permit and returns a
	// ReportFunc the connector calls once with the real upstream outcome, so
	// adaptive backoff and the breaker engage through this seam. nil for the simple
	// test/mock Governor built with NewGovernor.
	acquireReporting func(sourceID string, weight int) (ReportFunc, error)
}

// Outcome is the result of an upstream call made under a Governor permit, fed
// back so the Governor can adapt its per-source rate and circuit breaker. The
// zero value is OutcomeSuccess.
type Outcome int

const (
	// OutcomeSuccess: the upstream call succeeded.
	OutcomeSuccess Outcome = iota
	// OutcomeThrottled: the upstream returned 429/Retry-After. Drives adaptive
	// multiplicative backoff; it is NOT a breaker failure (a rate limit is not an
	// outage).
	OutcomeThrottled
	// OutcomeFailed: an outage-class hard failure (5xx/timeout/connection). Drives
	// the circuit breaker toward open.
	OutcomeFailed
)

// ReportFunc is returned by AcquireWithOutcome. The connector MUST call it exactly
// once after the upstream call, with the observed outcome and (for OutcomeThrottled)
// the parsed Retry-After (0 if absent). It is idempotent and safe to call from a
// defer.
type ReportFunc func(outcome Outcome, retryAfter time.Duration)

// NewGovernor constructs a simple (error-only) Governor for tenant. Tests and the
// mock provider call this; production binds the real adaptive impl via
// NewReportingGovernor instead. A nil acquire makes every Acquire succeed
// immediately, which is what unit tests want.
func NewGovernor(tenantID string, acquire func(sourceID string, weight int) error) *Governor {
	return &Governor{TenantID: tenantID, acquire: acquire}
}

// NewReportingGovernor constructs a Governor whose permits carry an outcome-report
// path. This is the PRODUCTION constructor: engine/governor.Bind installs the real
// adaptive impl through it. A Governor built this way satisfies the simple Acquire
// (which auto-reports success) and the feedback-complete AcquireWithOutcome that
// every connector uses.
func NewReportingGovernor(tenantID string, acquireReporting func(sourceID string, weight int) (ReportFunc, error)) *Governor {
	return &Governor{TenantID: tenantID, acquireReporting: acquireReporting}
}

// Acquire blocks until the tenant may make weight upstream call(s) to sourceID
// under the global per-source budget and the tenant's fair share, or returns an
// error if the budget cannot be satisfied (e.g. a hard outage with no cache
// fallback). Connectors MUST call Acquire before every upstream call in
// Retrieve. A zero-value/nil-hook Governor grants immediately.
//
// This is the simple path: it carries no outcome back, so on a reporting Governor
// it optimistically reports success. Connectors that need adaptive 429 / breaker
// feedback use AcquireWithOutcome instead.
func (g *Governor) Acquire(sourceID string, weight int) error {
	if g == nil {
		return nil
	}
	if g.acquire != nil {
		return g.acquire(sourceID, weight)
	}
	if g.acquireReporting != nil {
		report, err := g.acquireReporting(sourceID, weight)
		if err != nil {
			return err
		}
		report(OutcomeSuccess, 0)
		return nil
	}
	return nil
}

// AcquireWithOutcome blocks until the tenant may make weight upstream call(s) to
// sourceID, then returns a ReportFunc the connector MUST call once with the real
// outcome so the Governor can adapt (429 backoff, circuit breaker). This is the
// feedback-complete path connectors should use when they can observe the upstream
// result. If this Governor has no reporting hook (built via NewGovernor, or the
// zero value), it falls back to the simple acquire path and returns a no-op
// ReportFunc, so callers can use this method uniformly.
func (g *Governor) AcquireWithOutcome(sourceID string, weight int) (ReportFunc, error) {
	noop := func(Outcome, time.Duration) {}
	if g == nil {
		return noop, nil
	}
	if g.acquireReporting != nil {
		return g.acquireReporting(sourceID, weight)
	}
	if err := g.Acquire(sourceID, weight); err != nil {
		return nil, err
	}
	return noop, nil
}
