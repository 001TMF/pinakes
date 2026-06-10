package governor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/contract"
)

// Governor is Pinakes's upstream rate governor (PRD sections 8.1, 8.4, 9.5;
// DECISIONS F7). It is the REAL implementation that the frozen, placeholder
// contract.Governor adapts to. It owns one per-source scheduler (sourceBudget),
// each driven by a single dispatcher goroutine, and exposes:
//
//   - static per-source token-bucket budgets (NCBI ~3/10 rps, Ensembl ~15 rps);
//   - an adaptive 429/Retry-After controller layered on top, so a no-published-
//     limit source (UniProt) and any transient 429 storm are absorbed by backing
//     off rather than by dropping work — completeness is preserved;
//   - per-tenant weighted-fair-queuing within each source's budget, with a
//     reserved slice for paid tiers so a free crawl cannot starve paying tenants;
//   - interactive-over-batch prioritization within a tenant's fair share;
//   - a per-source circuit breaker that, on outage, signals serve-cache-stale
//     (ErrCircuitOpen) rather than fail-fresh.
//
// CONCURRENCY: every method is safe for concurrent use by many goroutines and is
// -race clean. The only shared, locked state on Governor itself is the immutable-
// after-construction source map (guarded by a RWMutex used read-mostly); all
// mutable scheduling state lives behind a single dispatcher goroutine per source.
type Governor struct {
	clk clock

	mu      sync.RWMutex
	sources map[string]*sourceBudget
	closed  bool

	seq atomicSeq // monotonic submission sequence for FIFO tiebreak
}

// Option configures a Governor at construction.
type Option func(*Governor)

// withClock injects a clock (used by tests to drive virtual time). Production
// code uses the default real clock.
func withClock(clk clock) Option {
	return func(g *Governor) { g.clk = clk }
}

// New constructs a Governor with the given per-source configs. Each config spins
// up one dispatcher goroutine. A config that fails validation is rejected.
func New(configs []SourceConfig, opts ...Option) (*Governor, error) {
	g := &Governor{
		clk:     realClock{},
		sources: make(map[string]*sourceBudget),
	}
	for _, o := range opts {
		o(g)
	}
	for _, c := range configs {
		if err := c.validate(); err != nil {
			g.Close()
			return nil, err
		}
		if _, dup := g.sources[c.SourceID]; dup {
			g.Close()
			return nil, fmt.Errorf("governor: duplicate source %q", c.SourceID)
		}
		g.sources[c.SourceID] = newSourceBudget(g.clk, c)
	}
	return g, nil
}

// NewFromSpecs is a convenience constructor that derives SourceConfigs from a set
// of connector specs (the declarative upstream_limit block), applying a single
// deployment-wide reserveFraction for the paid-tier reserve (PRD 9.5).
func NewFromSpecs(specs []connectors.Spec, reserveFraction float64, opts ...Option) (*Governor, error) {
	cfgs := make([]SourceConfig, 0, len(specs))
	for _, s := range specs {
		cfgs = append(cfgs, FromSpec(s, reserveFraction))
	}
	return New(cfgs, opts...)
}

// Register adds a new source budget after construction (e.g. a connector loaded
// at runtime). It errors on a duplicate or invalid config, or after Close.
func (g *Governor) Register(c SourceConfig) error {
	if err := c.validate(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ErrShuttingDown
	}
	if _, dup := g.sources[c.SourceID]; dup {
		return fmt.Errorf("governor: duplicate source %q", c.SourceID)
	}
	g.sources[c.SourceID] = newSourceBudget(g.clk, c)
	return nil
}

// AcquireOptions parameterize a single Acquire call beyond the (source, weight)
// that the frozen contract seam carries. The engine supplies the tenant, tier,
// and priority; connectors never construct these directly (they go through the
// bound *contract.Governor, which fixes tenant/tier/priority via Bind).
type AcquireOptions struct {
	Tenant   string
	Tier     Tier
	Priority Priority
}

// Acquire blocks until the tenant may make `weight` upstream calls to sourceID
// under the source's global budget and the tenant's weighted-fair share, then
// returns a *Permit the caller MUST report an Outcome on (Success/Throttled/
// Failed). It returns:
//
//   - ErrUnknownSource if sourceID was never registered (terminal);
//   - ErrCircuitOpen if the source breaker is open — the resolver should serve
//     cache(stale) (retryable);
//   - ErrRateLimited only if the source is configured On429:"fail" and is being
//     throttled (retryable);
//   - a wrapped context error if ctx is cancelled/expires while queued;
//   - ErrShuttingDown after Close.
//
// With the default On429:"backoff", a 429 storm never surfaces as an error here:
// the Governor backs the rate off and keeps granting (slower) permits so the
// retrieval still completes (DECISIONS F7).
func (g *Governor) Acquire(ctx context.Context, sourceID string, weight int, opt AcquireOptions) (*Permit, error) {
	if weight < 1 {
		weight = 1
	}
	g.mu.RLock()
	sb := g.sources[sourceID]
	closed := g.closed
	g.mu.RUnlock()
	if closed {
		return nil, ErrShuttingDown
	}
	if sb == nil {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSource, sourceID)
	}
	// A request whose weight exceeds the source's burst capacity could never be
	// satisfied by the token bucket (which clamps at capacity), so it would wait
	// forever. Fail it loudly as a terminal configuration error instead — a silent
	// indefinite block is the one thing the completeness doctrine forbids.
	if weight > sb.cfg.Burst {
		return nil, fmt.Errorf("%w: weight %d exceeds burst %d for source %q", ErrWeightExceedsBurst, weight, sb.cfg.Burst, sourceID)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r := &admitReq{
		tenant:   opt.Tenant,
		tier:     opt.Tier,
		priority: opt.Priority,
		weight:   float64(weight),
		ctx:      ctx,
		reply:    make(chan admitReply, 1),
		enqueued: g.clk.Now(),
		seq:      g.seq.next(),
	}
	return sb.submit(r)
}

// Bind adapts this Governor to the contract seam. It returns a *contract.Governor
// that routes into this Governor for the given tenant/tier/priority. Connectors
// only ever see the *contract.Governor; they cannot bypass the budget
// (CONTRACTS.md A.2; doc.go "Composition").
//
// The returned seam is FEEDBACK-COMPLETE: it installs the Stage-0B reporting hook
// (contract.NewReportingGovernor), so a connector that calls
// AcquireWithOutcome(sourceID, weight) gets back a ReportFunc and, by reporting
// the real outcome, drives the adaptive 429 backoff and the circuit breaker
// through the seam. A connector that uses the simple Acquire (no feedback) still
// works — it is admitted to the budget and the permit is auto-closed as success.
// ctx defaults to Background for the seam.
func (g *Governor) Bind(tenant string, tier Tier, priority Priority) *contract.Governor {
	return g.BindContext(context.Background(), tenant, tier, priority)
}

// BindContext is Bind with a caller-supplied context governing every Acquire made
// through the returned *contract.Governor (so an interactive request's deadline
// propagates into the budget wait).
func (g *Governor) BindContext(ctx context.Context, tenant string, tier Tier, priority Priority) *contract.Governor {
	opt := AcquireOptions{Tenant: tenant, Tier: tier, Priority: priority}
	acquireReporting := func(sourceID string, weight int) (contract.ReportFunc, error) {
		p, err := g.Acquire(ctx, sourceID, weight, opt)
		if err != nil {
			return nil, err
		}
		// The connector reports the real upstream outcome through this closure,
		// which feeds the adaptive controller and circuit breaker — the seam now
		// carries the feedback the moat depends on. Reporting is idempotent.
		return func(o contract.Outcome, retryAfter time.Duration) {
			p.Report(fromContractOutcome(o), retryAfter)
		}, nil
	}
	return contract.NewReportingGovernor(tenant, acquireReporting)
}

// fromContractOutcome maps the contract seam's outcome vocabulary onto the
// Governor's internal Outcome.
func fromContractOutcome(o contract.Outcome) Outcome {
	switch o {
	case contract.OutcomeThrottled:
		return Throttled
	case contract.OutcomeFailed:
		return Failed
	default:
		return Success
	}
}

// Close stops every source dispatcher and drains pending waiters with
// ErrShuttingDown. It is idempotent and safe to call concurrently.
func (g *Governor) Close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	srcs := make([]*sourceBudget, 0, len(g.sources))
	for _, sb := range g.sources {
		srcs = append(srcs, sb)
	}
	g.mu.Unlock()
	for _, sb := range srcs {
		sb.close()
	}
}

// SourceStats is an inspection snapshot of one source's runtime state, used by
// the stress test and by operational telemetry. It is computed by the source's
// own dispatcher goroutine so it is consistent and -race clean.
type SourceStats struct {
	SourceID      string
	EffectiveRPS  float64
	BucketTokens  float64
	BreakerOpen   bool
	BreakerState  string
	CoolingDown   bool
	CooldownLeft  time.Duration
	QueuedTenants int
	// QueuedRequests is the total number of admission requests waiting across all
	// tenants for this source (queue depth). It is operational telemetry for
	// backpressure and also lets tests await a settled queue deterministically.
	QueuedRequests int
	TotalInflight  float64
}

// Stats returns a snapshot for sourceID, or ok=false if unknown.
func (g *Governor) Stats(sourceID string) (SourceStats, bool) {
	g.mu.RLock()
	sb := g.sources[sourceID]
	g.mu.RUnlock()
	if sb == nil {
		return SourceStats{}, false
	}
	return sb.stats(), true
}
