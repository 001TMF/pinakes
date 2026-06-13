package governor

import "time"

// clock is the time source the Governor depends on. It is injected so the stress
// and unit tests can drive virtual time deterministically (no real sleeps in the
// test suite) while production uses the real wall clock. Every time-dependent
// component (token bucket, adaptive controller, circuit breaker, dispatcher
// timers) reads time and waits through this one interface.
//
// Single production impl (realClock/realTimer) + the virtual test impls: this seam
// is kept deliberately — it is the only way to test the time-dependent rate logic
// deterministically, which is its whole justification (issue #13).
type clock interface {
	// Now returns the current time.
	Now() time.Time
	// NewTimer returns a timer that fires after d. It mirrors time.NewTimer but is
	// satisfiable by a virtual clock.
	NewTimer(d time.Duration) timer
}

// timer abstracts *time.Timer so a virtual clock can supply its own.
type timer interface {
	// C returns the channel the timer fires on.
	C() <-chan time.Time
	// Stop stops the timer; it reports whether it prevented the timer from firing.
	Stop() bool
}

// realClock is the production clock backed by the standard library.
type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) timer { return &realTimer{t: time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r *realTimer) C() <-chan time.Time { return r.t.C }
func (r *realTimer) Stop() bool          { return r.t.Stop() }
