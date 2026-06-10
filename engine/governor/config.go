package governor

import (
	"fmt"
	"time"

	"github.com/pinakes/pinakes/connectors"
)

// Priority classifies a unit of work as interactive or batch. Interactive work
// (a user waiting on a CLI/MCP call) is dispatched ahead of batch work (a large
// async export crawl) within a tenant's fair share (PRD section 9.5).
type Priority uint8

const (
	// Batch is bulk/async work (exports, crawls). It yields to interactive work.
	Batch Priority = iota
	// Interactive is latency-sensitive work a caller is actively waiting on.
	Interactive
)

// String renders the priority token.
func (p Priority) String() string {
	if p == Interactive {
		return "interactive"
	}
	return "batch"
}

// Tier is a tenant's billing tier. It selects the tenant's weight in the
// weighted-fair-queuing scheme and whether it draws from the reserved paid slice
// of each source budget (PRD section 9.5: "a reserved slice for paid tiers").
type Tier uint8

const (
	// Free tenants share the unreserved portion of every source budget and have
	// the lowest weight. A free crawl can use spare capacity but can never starve
	// a paid tenant of its reserved share.
	Free Tier = iota
	// Paid tenants have a higher weight and a claim on the reserved slice.
	Paid
	// Enterprise tenants have the highest weight and the first claim on reserve.
	Enterprise
)

// String renders the tier token.
func (t Tier) String() string {
	switch t {
	case Free:
		return "free"
	case Paid:
		return "paid"
	case Enterprise:
		return "enterprise"
	default:
		return "unknown"
	}
}

// Weight is the relative weighted-fair-queuing weight of the tier. Higher weight
// means a larger fair share of contended capacity. The values are relative only.
func (t Tier) Weight() int {
	switch t {
	case Enterprise:
		return 8
	case Paid:
		return 4
	default: // Free
		return 1
	}
}

// drawsReserve reports whether a tier may draw from a source's reserved slice.
// Free tenants never touch the reserve; it exists precisely to protect paid
// tenants from a free crawl (PRD section 9.5).
func (t Tier) drawsReserve() bool { return t >= Paid }

// SourceConfig is the per-source rate budget the Governor enforces (PRD sections
// 7.1, 8.4, 9.5). It is derived from a connector's UpstreamLimit spec via
// FromSpec, or constructed directly for sources/tests.
type SourceConfig struct {
	// SourceID is the connector id this budget governs (e.g. "ncbi", "ensembl").
	SourceID string

	// RPS is the sustained requests-per-second budget across ALL tenants for this
	// source — the global ceiling the provider grants us. A value <= 0 means the
	// source publishes no hard rps (e.g. UniProt); see HasPublishedLimit. In that
	// case the Governor seeds an optimistic provisional rate and relies entirely
	// on the adaptive 429/Retry-After controller to discover the real ceiling.
	RPS float64

	// Burst is the token-bucket depth: the most permits that may be spent in an
	// instantaneous burst above the steady RPS. For a published-limit source it
	// must be >= 1; it is clamped up to 1 if unset.
	Burst int

	// ReserveFraction is the fraction of the budget reserved for paid tiers
	// (PRD section 9.5). 0.0 disables the reserve; 0.25 reserves a quarter of
	// capacity for Paid/Enterprise. Free tenants are admitted only from the
	// unreserved remainder, so a free crawl cannot consume the reserved share.
	ReserveFraction float64

	// On429 is the configured behavior on a 429/Retry-After (mirrors the
	// connector spec's upstream_limit.on_429): "backoff", "queue", or "fail".
	// "backoff" and "queue" both honor Retry-After and adapt the rate so work
	// completes; "fail" surfaces the 429 to the caller. DECISIONS F7 mandates
	// adaptive honoring, so "backoff" is the default and recommended value.
	On429 string

	// Adaptive tunes the adaptive 429/Retry-After controller. The zero value is
	// replaced by DefaultAdaptiveConfig.
	Adaptive AdaptiveConfig

	// Breaker tunes the per-source circuit breaker. The zero value is replaced by
	// DefaultBreakerConfig.
	Breaker BreakerConfig
}

// HasPublishedLimit reports whether the source declares a hard rps ceiling. When
// false (RPS <= 0) the Governor leans entirely on the adaptive controller — this
// is the UniProt case the PRD calls out (PRD section 9.5: "UniProt about 200 rps"
// is a soft, unenforced figure; some sources publish nothing at all).
func (c SourceConfig) HasPublishedLimit() bool { return c.RPS > 0 }

// provisionalRPS is the steady rate the dispatcher starts from. For a published
// limit it is the published RPS; for a no-published-limit source it is an
// optimistic seed the adaptive controller then tightens or loosens based on 429s.
func (c SourceConfig) provisionalRPS() float64 {
	if c.HasPublishedLimit() {
		return c.RPS
	}
	if c.Adaptive.UnpublishedSeedRPS > 0 {
		return c.Adaptive.UnpublishedSeedRPS
	}
	return DefaultAdaptiveConfig.UnpublishedSeedRPS
}

// withDefaults returns a copy of c with zero-value sub-configs and burst filled
// in from package defaults, so a caller can specify only the fields they care
// about.
func (c SourceConfig) withDefaults() SourceConfig {
	if c.Burst < 1 {
		c.Burst = 1
	}
	if c.On429 == "" {
		c.On429 = "backoff"
	}
	c.Adaptive = c.Adaptive.withDefaults()
	c.Breaker = c.Breaker.withDefaults()
	return c
}

// validate checks a SourceConfig for internal consistency.
func (c SourceConfig) validate() error {
	if c.SourceID == "" {
		return fmt.Errorf("governor: SourceConfig.SourceID is required")
	}
	if c.ReserveFraction < 0 || c.ReserveFraction >= 1 {
		return fmt.Errorf("governor: SourceConfig[%s].ReserveFraction must be in [0,1) (got %g)", c.SourceID, c.ReserveFraction)
	}
	// RPS <= 0 is the legitimate "no published limit" case (the adaptive seed
	// drives it). A NEGATIVE RPS is meaningless and must be rejected rather than
	// silently treated as unpublished.
	if c.RPS < 0 {
		return fmt.Errorf("governor: SourceConfig[%s].RPS must be >= 0 (got %g; use 0 for no published limit)", c.SourceID, c.RPS)
	}
	switch c.On429 {
	case "backoff", "queue", "fail", "":
	default:
		return fmt.Errorf("governor: SourceConfig[%s].On429 %q invalid (want backoff/queue/fail)", c.SourceID, c.On429)
	}
	return nil
}

// FromSpec derives a SourceConfig from a connector's declarative spec
// (connectors.Spec). It bridges the frozen connector-spec shape to the
// Governor's runtime config without either package editing the other: the
// per-source RPS/Burst/On429 come straight from the spec's UpstreamLimit (PRD
// section 7.1). reserveFraction is a deployment policy, not a spec field, so it
// is passed in by the engine.
func FromSpec(s connectors.Spec, reserveFraction float64) SourceConfig {
	return SourceConfig{
		SourceID:        s.ID,
		RPS:             float64(s.UpstreamLimit.RPS),
		Burst:           s.UpstreamLimit.Burst,
		ReserveFraction: reserveFraction,
		On429:           s.UpstreamLimit.On429,
	}
}

// AdaptiveConfig tunes the adaptive 429/Retry-After controller (PRD section 9.5;
// DECISIONS F7). The controller is an AIMD-style governor on the effective rate:
// on a 429 it multiplicatively decreases the rate (and honors Retry-After as a
// floor on the next-attempt delay); on a clean run of successes it additively
// recovers toward the configured/seed ceiling.
type AdaptiveConfig struct {
	// BackoffFactor is the multiplicative decrease applied to the effective rate
	// on a 429 (e.g. 0.5 halves the rate). Must be in (0,1).
	BackoffFactor float64

	// RecoveryStep is the additive rps added back per RecoverAfter once the
	// source is behaving. Recovery is capped at the published ceiling (or, for an
	// unpublished source, at MaxUnpublishedRPS).
	RecoveryStep float64

	// RecoverAfter is how long a source must go without a 429 before the
	// controller adds RecoveryStep back to the effective rate.
	RecoverAfter time.Duration

	// MinRPS is the floor the effective rate is never reduced below, so the
	// system always makes forward progress (slowly) even under a sustained storm
	// — this is what guarantees completeness: work is delayed, never abandoned.
	MinRPS float64

	// UnpublishedSeedRPS is the optimistic starting rate for a source with no
	// published limit (RPS <= 0). The controller discovers the true ceiling from
	// 429 feedback.
	UnpublishedSeedRPS float64

	// MaxUnpublishedRPS caps how high the controller may push the effective rate
	// for an unpublished-limit source during recovery, so a quiet period does not
	// ramp into an unbounded hammering of the upstream.
	MaxUnpublishedRPS float64

	// DefaultRetryAfter is the backoff used when a 429 omits a Retry-After header.
	DefaultRetryAfter time.Duration
}

// DefaultAdaptiveConfig is the package default adaptive controller tuning.
var DefaultAdaptiveConfig = AdaptiveConfig{
	BackoffFactor:      0.5,
	RecoveryStep:       1.0,
	RecoverAfter:       2 * time.Second,
	MinRPS:             0.5,
	UnpublishedSeedRPS: 20,
	MaxUnpublishedRPS:  200,
	DefaultRetryAfter:  time.Second,
}

func (a AdaptiveConfig) withDefaults() AdaptiveConfig {
	d := DefaultAdaptiveConfig
	if a.BackoffFactor <= 0 || a.BackoffFactor >= 1 {
		a.BackoffFactor = d.BackoffFactor
	}
	if a.RecoveryStep <= 0 {
		a.RecoveryStep = d.RecoveryStep
	}
	if a.RecoverAfter <= 0 {
		a.RecoverAfter = d.RecoverAfter
	}
	if a.MinRPS <= 0 {
		a.MinRPS = d.MinRPS
	}
	if a.UnpublishedSeedRPS <= 0 {
		a.UnpublishedSeedRPS = d.UnpublishedSeedRPS
	}
	if a.MaxUnpublishedRPS <= 0 {
		a.MaxUnpublishedRPS = d.MaxUnpublishedRPS
	}
	if a.DefaultRetryAfter <= 0 {
		a.DefaultRetryAfter = d.DefaultRetryAfter
	}
	return a
}

// BreakerConfig tunes the per-source circuit breaker (PRD section 9.5: on
// outage, signal serve-cache-stale rather than fail-fresh).
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive hard failures (outage-class,
	// not 429 — a 429 is handled by the adaptive controller, not the breaker)
	// that trips the breaker open.
	FailureThreshold int

	// OpenFor is how long the breaker stays open before transitioning to
	// half-open and admitting a single probe.
	OpenFor time.Duration

	// HalfOpenProbes is the number of successful probes required in half-open
	// before the breaker closes again.
	HalfOpenProbes int
}

// DefaultBreakerConfig is the package default circuit-breaker tuning.
var DefaultBreakerConfig = BreakerConfig{
	FailureThreshold: 5,
	OpenFor:          5 * time.Second,
	HalfOpenProbes:   1,
}

func (b BreakerConfig) withDefaults() BreakerConfig {
	d := DefaultBreakerConfig
	if b.FailureThreshold <= 0 {
		b.FailureThreshold = d.FailureThreshold
	}
	if b.OpenFor <= 0 {
		b.OpenFor = d.OpenFor
	}
	if b.HalfOpenProbes <= 0 {
		b.HalfOpenProbes = d.HalfOpenProbes
	}
	return b
}
