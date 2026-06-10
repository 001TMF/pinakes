package governor

import (
	"errors"
	"fmt"
)

// Sentinel errors the Governor returns. They are classified so a connector / the
// resolver can decide whether to retry, downgrade to cache(stale), or fail
// (PRD sections 6.3, 9.6). Use errors.Is against these.
var (
	// ErrUnknownSource is returned when Acquire targets a source that was not
	// registered with the Governor. It is a TERMINAL programming error, not a
	// retryable condition.
	ErrUnknownSource = errors.New("governor: unknown source (not registered)")

	// ErrWeightExceedsBurst is returned when an Acquire requests more permits in
	// one call than the source's burst capacity, which the token bucket could
	// never satisfy. It is a TERMINAL configuration error (fail loudly rather than
	// block forever), not retryable.
	ErrWeightExceedsBurst = errors.New("governor: request weight exceeds source burst capacity")

	// ErrCircuitOpen is returned when the source's circuit breaker is open: the
	// upstream is in an outage. It signals the resolver to serve cache(stale)
	// rather than fail-fresh (PRD section 9.5; contract.ServedCacheStale). It is
	// RETRYABLE once the breaker probes closed.
	ErrCircuitOpen = errors.New("governor: source circuit breaker open (serve cache stale)")

	// ErrRateLimited is returned only when a source is configured On429:"fail"
	// and the upstream returned a 429. With the default On429:"backoff"/"queue"
	// the Governor instead absorbs the 429, backs off, and retries to completion,
	// so this error never surfaces. RETRYABLE.
	ErrRateLimited = errors.New("governor: upstream rate limited (429)")

	// ErrShuttingDown is returned by Acquire after Close has been called. TERMINAL.
	ErrShuttingDown = errors.New("governor: shutting down")

	// ErrContextDone wraps a context cancellation/deadline that aborted an
	// Acquire while it was queued for a permit. The wrapped context error is
	// retained (errors.Is(err, context.Canceled) etc. work).
	ErrContextDone = errors.New("governor: context done while waiting for permit")
)

// wrapCtx wraps a context error (Canceled/DeadlineExceeded) so callers can match
// both errors.Is(err, ErrContextDone) AND errors.Is(err, context.Canceled). It
// returns nil for a nil input.
func wrapCtx(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrContextDone, err)
}
