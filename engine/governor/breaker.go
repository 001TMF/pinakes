package governor

import "time"

// breakerState is the circuit-breaker state machine state.
type breakerState uint8

const (
	// closed: traffic flows normally.
	closed breakerState = iota
	// open: the source is in an outage; Acquire fails fast with ErrCircuitOpen so
	// the resolver can serve cache(stale) rather than fail-fresh (PRD section 9.5).
	open
	// halfOpen: a probe window after OpenFor elapsed; a limited number of probes
	// are admitted and, if they succeed, the breaker closes.
	halfOpen
)

func (s breakerState) String() string {
	switch s {
	case closed:
		return "closed"
	case open:
		return "open"
	case halfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// circuitBreaker is a per-source circuit breaker that distinguishes outage-class
// hard failures (which trip it) from 429 throttling (which is handled by the
// adaptive controller, NOT the breaker — a rate limit is not an outage). It
// trips after FailureThreshold consecutive hard failures, stays open for
// OpenFor, then half-opens to probe recovery (PRD section 9.5).
//
// CONCURRENCY: mutated only by the owning source's dispatcher goroutine; no lock.
type circuitBreaker struct {
	clk clock
	cfg BreakerConfig

	state          breakerState
	consecFails    int
	openedAt       time.Time
	probesInFlight int
	probeSuccesses int
}

func newCircuitBreaker(clk clock, cfg BreakerConfig) *circuitBreaker {
	return &circuitBreaker{clk: clk, cfg: cfg, state: closed}
}

// allow reports whether a call may proceed under the current breaker state,
// transitioning open->half-open when OpenFor has elapsed. When it returns true in
// the half-open state it has reserved a probe slot (released by recordSuccess or
// recordFailure). It must be called by the dispatcher before granting a permit.
func (cb *circuitBreaker) allow(now time.Time) bool {
	switch cb.state {
	case closed:
		return true
	case open:
		if now.Sub(cb.openedAt) >= cb.cfg.OpenFor {
			cb.state = halfOpen
			cb.probesInFlight = 0
			cb.probeSuccesses = 0
			// fallthrough into half-open admission below.
		} else {
			return false
		}
		fallthrough
	case halfOpen:
		if cb.probesInFlight < cb.cfg.HalfOpenProbes {
			cb.probesInFlight++
			return true
		}
		return false
	default:
		return false
	}
}

// recordSuccess records a successful upstream call, resetting the failure count
// and closing the breaker if enough half-open probes have now succeeded.
func (cb *circuitBreaker) recordSuccess() {
	cb.consecFails = 0
	switch cb.state {
	case halfOpen:
		if cb.probesInFlight > 0 {
			cb.probesInFlight--
		}
		cb.probeSuccesses++
		if cb.probeSuccesses >= cb.cfg.HalfOpenProbes {
			cb.state = closed
			cb.probeSuccesses = 0
			cb.probesInFlight = 0
		}
	}
}

// recordFailure records an outage-class hard failure (NOT a 429). It trips the
// breaker open once FailureThreshold consecutive failures accumulate, or re-opens
// immediately if a half-open probe failed.
func (cb *circuitBreaker) recordFailure(now time.Time) {
	switch cb.state {
	case halfOpen:
		if cb.probesInFlight > 0 {
			cb.probesInFlight--
		}
		cb.trip(now)
	default:
		cb.consecFails++
		if cb.consecFails >= cb.cfg.FailureThreshold {
			cb.trip(now)
		}
	}
}

func (cb *circuitBreaker) trip(now time.Time) {
	cb.state = open
	cb.openedAt = now
	cb.probesInFlight = 0
	cb.probeSuccesses = 0
}

// releaseProbe returns a half-open probe slot reserved by allow() that did NOT
// end up dispatching a call (e.g. the token bucket had no capacity for it). It is
// the inverse of the reservation allow() makes in the half-open state, so a probe
// slot is not leaked when a would-be probe is not actually issued.
func (cb *circuitBreaker) releaseProbe() {
	if cb.state == halfOpen && cb.probesInFlight > 0 {
		cb.probesInFlight--
	}
}

// isOpen reports whether the breaker is currently fully open (used only for
// stats/inspection; admission decisions go through allow).
func (cb *circuitBreaker) isOpen() bool { return cb.state == open }
