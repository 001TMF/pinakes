package contract

import "time"

// Governor is the upstream rate Governor — Pinakes's #1 moat (PRD sections 8.1,
// 9.5; DECISIONS F7). It caps the aggregate call rate to each upstream source
// with per-tenant weighted-fair-queuing and a reserved slice for paid tiers, so
// a free user crawling NCBI cannot stall paying customers. On 429/outage it
// queues or serves cache stamped cache(stale) — never silently as fresh.
//
// This is a MINIMAL PLACEHOLDER so the Connector interface compiles and freezes
// now (it is passed to Retrieve). The full implementation — static budgets plus
// adaptive 429/Retry-After mode plus per-tenant fair-queuing — is authored in
// Stage 0B (DECISIONS F7; BUILD_ROADMAP Stage 0). The placeholder fixes only the
// shape the contract depends on: connectors acquire upstream call permits
// through it. Stage 0B may ADD methods/fields; the existing shape is frozen.
//
// Stage 0B ADDITION (additive, the existing shape unchanged): an outcome-report
// path. The original Acquire returns only an error and so cannot carry the call's
// outcome back to the Governor — which means a connector using only that method
// can never drive the adaptive 429 backoff or trip the circuit breaker. The added
// AcquireWithOutcome returns a ReportFunc the connector calls with the real
// outcome, making this seam feedback-complete without breaking any existing call.
type Governor struct {
	// TenantID identifies the tenant whose weighted-fair share applies. The
	// engine sets it; connectors only read it.
	TenantID string

	// acquire is the permit-acquisition hook the engine installs. It is
	// unexported so connectors must call Acquire and cannot fabricate a Governor
	// that bypasses the budget. A nil acquire (zero-value Governor, used in
	// tests) grants permits immediately.
	acquire func(sourceID string, weight int) error

	// acquireReporting is the Stage-0B richer hook (ADDITIVE): it blocks for a
	// permit and returns a ReportFunc the connector calls once with the real
	// upstream outcome, so adaptive backoff and the breaker engage through this
	// seam. The engine installs it via NewReportingGovernor; nil for a Governor
	// built with the original NewGovernor (which keeps its simple behavior).
	acquireReporting func(sourceID string, weight int) (ReportFunc, error)
}

// Outcome is the result of an upstream call made under a Governor permit, fed
// back so the Governor can adapt its per-source rate and circuit breaker (Stage
// 0B addition). The zero value is OutcomeSuccess.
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

// NewGovernor constructs a Governor for tenant with the given permit-acquisition
// hook. The engine (Stage 0B) calls this; connectors never do. A nil acquire
// makes every Acquire succeed immediately, which is what unit tests want.
func NewGovernor(tenantID string, acquire func(sourceID string, weight int) error) *Governor {
	return &Governor{TenantID: tenantID, acquire: acquire}
}

// NewReportingGovernor constructs a Governor whose permits carry an outcome-report
// path (Stage 0B addition). The engine (governor.Bind) installs the hook; connectors
// never call this. It is ADDITIVE to NewGovernor: a Governor built this way still
// satisfies the simple Acquire (which auto-reports success), and additionally
// supports AcquireWithOutcome for connectors that need adaptive feedback.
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
