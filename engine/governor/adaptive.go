package governor

import "time"

// adaptiveController is the AIMD (additive-increase / multiplicative-decrease)
// governor on a source's EFFECTIVE rate, layered on top of the static token
// bucket (PRD section 9.5; DECISIONS F7). It exists because static per-source
// budgets are not enough: some sources (UniProt) publish no hard rps, and even a
// source with a published limit can transiently push back with 429/Retry-After.
//
// The contract it upholds is completeness: a 429 storm must NEVER cause an
// incomplete retrieval. The controller therefore never *drops* work; it only
// slows the rate at which permits are granted. Work is delayed and then finishes.
//
//   - On a 429: multiplicatively decrease the effective rate (BackoffFactor) and
//     impose a cooldown until at least Retry-After has elapsed, during which no
//     permit is granted (honoring the upstream's explicit instruction). The rate
//     never drops below MinRPS, so forward progress is guaranteed.
//   - On sustained success (no 429 for RecoverAfter): additively increase the
//     effective rate by RecoveryStep, capped at the ceiling (the published rps,
//     or MaxUnpublishedRPS for a no-published-limit source).
//
// CONCURRENCY: mutated only by the owning source's dispatcher goroutine; no lock.
type adaptiveController struct {
	clk clock
	cfg AdaptiveConfig

	ceiling      float64 // max effective rate (published rps, or MaxUnpublishedRPS)
	hasPublished bool    // whether the source declared a hard ceiling

	effective     float64   // current effective rate (rps)
	cooldownUntil time.Time // no permit may be granted before this instant (Retry-After honoring)
	lastThrottle  time.Time // when the last 429 was observed
	lastRecover   time.Time // when recovery last added a step
}

func newAdaptiveController(clk clock, cfg SourceConfig) *adaptiveController {
	ceiling := cfg.RPS
	if !cfg.HasPublishedLimit() {
		ceiling = cfg.Adaptive.MaxUnpublishedRPS
	}
	start := cfg.provisionalRPS()
	if start > ceiling {
		start = ceiling
	}
	now := clk.Now()
	return &adaptiveController{
		clk:          clk,
		cfg:          cfg.Adaptive,
		ceiling:      ceiling,
		hasPublished: cfg.HasPublishedLimit(),
		effective:    start,
		lastRecover:  now,
		lastThrottle: now,
	}
}

// rate returns the current effective rate.
func (a *adaptiveController) rate() float64 { return a.effective }

// onThrottle records a 429. retryAfter is the upstream's Retry-After (0 if the
// header was absent, in which case DefaultRetryAfter is used). It returns the new
// effective rate so the caller can push it into the token bucket.
func (a *adaptiveController) onThrottle(now time.Time, retryAfter time.Duration) float64 {
	a.lastThrottle = now
	a.effective *= a.cfg.BackoffFactor
	if a.effective < a.cfg.MinRPS {
		a.effective = a.cfg.MinRPS
	}
	if retryAfter <= 0 {
		retryAfter = a.cfg.DefaultRetryAfter
	}
	cd := now.Add(retryAfter)
	if cd.After(a.cooldownUntil) {
		a.cooldownUntil = cd
	}
	return a.effective
}

// onSuccess records a successful upstream call and recovers the rate additively
// if the source has been quiet (no 429) for at least RecoverAfter. It returns the
// (possibly unchanged) effective rate.
func (a *adaptiveController) onSuccess(now time.Time) float64 {
	if a.effective >= a.ceiling {
		a.lastRecover = now
		return a.effective
	}
	if now.Sub(a.lastThrottle) < a.cfg.RecoverAfter {
		return a.effective // too soon after a throttle to recover
	}
	if now.Sub(a.lastRecover) < a.cfg.RecoverAfter {
		return a.effective // recover at most once per RecoverAfter
	}
	a.lastRecover = now
	a.effective += a.cfg.RecoveryStep
	if a.effective > a.ceiling {
		a.effective = a.ceiling
	}
	return a.effective
}

// coolingDown reports whether now is still within a Retry-After cooldown, and if
// so how long remains. While cooling down the dispatcher grants no permits — the
// explicit upstream instruction wins over the token bucket.
func (a *adaptiveController) coolingDown(now time.Time) (bool, time.Duration) {
	if now.Before(a.cooldownUntil) {
		return true, a.cooldownUntil.Sub(now)
	}
	return false, 0
}
