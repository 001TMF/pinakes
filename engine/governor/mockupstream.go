package governor

import (
	"sync"
	"time"
)

// mockUpstream is a programmable fake upstream source used by the stress and unit
// tests. It models the two things the Governor must cope with that a real
// biological database exhibits:
//
//   - a real, hidden requests-per-second ceiling (trueRPS) that, if the caller
//     exceeds it, causes the upstream to respond 429 with a Retry-After — exactly
//     the UniProt "no published limit but a real server limit" case;
//   - a programmable, time-windowed 429 STORM during which EVERY call is
//     throttled regardless of rate, to model a source under load shedding.
//
// The Governor cannot see the upstream directly; the connector reports the
// outcome of each call back via the Permit. mockUpstream.Call models making one
// upstream call against virtual time and returns the Outcome the connector would
// observe, so a test can faithfully feed that Outcome into the Permit.
//
// mockUpstream is internally synchronized (it is shared across many goroutines)
// and reads time from the same injected clock the Governor uses, so its rate
// window is measured in the same virtual time.
type mockUpstream struct {
	clk clock

	mu sync.Mutex

	// trueRPS is the upstream's real hidden ceiling. Calls within this rate over a
	// sliding 1s window succeed; calls above it get a 429. A trueRPS <= 0 means
	// "never rate-limit by rate" (only the programmed storm throttles).
	trueRPS float64
	window  []time.Time // timestamps of recent successful calls (sliding 1s)

	// retryAfter is the Retry-After the upstream advertises on a 429.
	retryAfter time.Duration

	// storm window [stormFrom, stormUntil): every call is throttled.
	stormFrom  time.Time
	stormUntil time.Time

	// outage window [outageFrom, outageUntil): every call hard-fails (Failed),
	// modeling a 5xx/connection outage that should trip the circuit breaker.
	outageFrom  time.Time
	outageUntil time.Time

	// Counters (atomic under mu) for assertions.
	calls     int64
	successes int64
	throttles int64
	failures  int64
	// maxObservedRate is the peak instantaneous rate (calls in the trailing 1s)
	// the upstream ever saw, for the "respected the budget" assertion.
	maxObservedRate int
}

// newMockUpstream creates a mock with a hidden trueRPS ceiling and the Retry-After
// it advertises on a 429.
func newMockUpstream(clk clock, trueRPS float64, retryAfter time.Duration) *mockUpstream {
	return &mockUpstream{clk: clk, trueRPS: trueRPS, retryAfter: retryAfter}
}

// programStorm schedules a 429 storm over [from, from+dur): every Call in that
// window is throttled with Retry-After, regardless of rate.
func (m *mockUpstream) programStorm(from time.Time, dur time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stormFrom = from
	m.stormUntil = from.Add(dur)
}

// programOutage schedules a hard outage over [from, from+dur): every Call in that
// window hard-fails, which should trip the circuit breaker.
func (m *mockUpstream) programOutage(from time.Time, dur time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outageFrom = from
	m.outageUntil = from.Add(dur)
}

// Call models one upstream call at the current (virtual) time and returns the
// Outcome the connector observes plus, for a 429, the Retry-After to honor. It is
// the single source of truth a test feeds into the Permit.
func (m *mockUpstream) Call() (Outcome, time.Duration) {
	now := m.clk.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++

	// Outage window: hard failure.
	if !m.outageUntil.IsZero() && !now.Before(m.outageFrom) && now.Before(m.outageUntil) {
		m.failures++
		return Failed, 0
	}

	// Storm window: unconditional 429.
	if !m.stormUntil.IsZero() && !now.Before(m.stormFrom) && now.Before(m.stormUntil) {
		m.throttles++
		return Throttled, m.retryAfter
	}

	// Sliding-window rate check against the hidden true ceiling.
	if m.trueRPS > 0 {
		cutoff := now.Add(-time.Second)
		kept := m.window[:0]
		for _, t := range m.window {
			if t.After(cutoff) {
				kept = append(kept, t)
			}
		}
		m.window = kept
		// Would this call push the trailing-1s count above the ceiling?
		if float64(len(m.window))+1 > m.trueRPS {
			m.throttles++
			return Throttled, m.retryAfter
		}
		m.window = append(m.window, now)
		if len(m.window) > m.maxObservedRate {
			m.maxObservedRate = len(m.window)
		}
	}

	m.successes++
	return Success, 0
}

// counts returns a consistent snapshot of the mock's counters.
func (m *mockUpstream) counts() (calls, successes, throttles, failures int64, peakRate int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls, m.successes, m.throttles, m.failures, m.maxObservedRate
}
