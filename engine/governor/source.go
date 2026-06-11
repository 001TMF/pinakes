package governor

import (
	"context"
	"sort"
	"time"
)

// sourceBudget is the per-source scheduler: ONE dispatcher goroutine that owns
// the source's token bucket, adaptive controller, and circuit breaker, plus the
// per-tenant waiter queues and in-flight accounting. Every scheduling decision
// for a source is made by that single goroutine, so the rate budget, adaptive
// state, breaker state, and fairness accounting need no internal locking and are
// -race clean by construction (doc.go, "Concurrency model").
//
// Callers (the Governor.Acquire path) never touch sourceBudget fields directly.
// They submit an admission request over reqCh and block on a per-request reply
// channel; they report outcomes over doneCh. The dispatcher is the only writer.
type sourceBudget struct {
	cfg SourceConfig
	clk clock

	bucket  *tokenBucket
	adapt   *adaptiveController
	breaker *circuitBreaker

	// freeCap rate-limits the AGGREGATE free (non-reserve-drawing) class to
	// (1-ReserveFraction) of the effective rate, reserving the rest for paid tiers
	// — but ONLY while a paid tenant is actually contending, so it is
	// WORK-CONSERVING (a free-only workload uses the full rate). nil when
	// ReserveFraction == 0. This is what protects a paying customer from being
	// starved by a HORDE of free tenants, which per-tenant WFQ alone cannot do
	// (with N free tenants and one paid, per-tenant WFQ gives paid only 4/(4+N)).
	freeCap *tokenBucket

	// reqCh carries new admission requests into the dispatcher.
	reqCh chan *admitReq
	// doneCh carries completion reports (Success/Throttled/Failed) into the
	// dispatcher so it can drive adaptive recovery, breaker state, and release
	// per-tenant in-flight accounting.
	doneCh chan completion
	// statsCh carries a stats request into the dispatcher so the snapshot is
	// computed by the single owner goroutine (no shared-state read race).
	statsCh chan chan SourceStats
	// quit asks the dispatcher to stop; closed by Close.
	quit chan struct{}
	// stopped is closed by the dispatcher when it has fully drained and exited.
	stopped chan struct{}

	// The following are owned exclusively by the dispatcher goroutine.
	queues        map[string]*tenantQueue // tenant -> its FIFO-by-priority waiter queue
	tenants       []string                // sorted tenant ids with non-empty queues (rebuilt on change)
	inflight      map[string]float64      // tenant -> in-flight weight (for fairness)
	deficits      map[string]float64      // tenant -> WFQ deficit counter
	totalInflight float64
}

// admitReq is one tenant's request for `weight` permits to the source. The
// dispatcher replies on reply exactly once: a *Permit on success, or an error.
type admitReq struct {
	tenant   string
	tier     Tier
	priority Priority
	weight   float64
	ctx      context.Context
	reply    chan admitReply
	// enqueued is the virtual/real time the request entered the queue, used as a
	// FIFO tiebreak within a (tenant, priority) class.
	enqueued time.Time
	seq      uint64 // global monotonic submission order, total FIFO tiebreak
}

type admitReply struct {
	permit *Permit
	err    error
}

// completion is a permit outcome flowing back to the dispatcher.
type completion struct {
	tenant     string
	weight     float64
	outcome    Outcome
	retryAfter time.Duration
}

// tenantQueue holds one tenant's pending requests, split by priority so
// interactive work is always dispatched ahead of batch work for that tenant
// (PRD section 9.5). Within a priority, requests are FIFO by submission seq.
type tenantQueue struct {
	interactive []*admitReq
	batch       []*admitReq
}

func (q *tenantQueue) empty() bool { return len(q.interactive) == 0 && len(q.batch) == 0 }

// head returns the next request this tenant would dispatch (interactive first),
// without removing it.
func (q *tenantQueue) head() *admitReq {
	if len(q.interactive) > 0 {
		return q.interactive[0]
	}
	if len(q.batch) > 0 {
		return q.batch[0]
	}
	return nil
}

// popHead removes and returns the head request.
func (q *tenantQueue) popHead() *admitReq {
	if len(q.interactive) > 0 {
		r := q.interactive[0]
		q.interactive = q.interactive[1:]
		return r
	}
	if len(q.batch) > 0 {
		r := q.batch[0]
		q.batch = q.batch[1:]
		return r
	}
	return nil
}

// removeReq removes a specific request from a tenant's queues (used when a
// queued request's context is cancelled before it is dispatched). Returns true
// if it was present.
func (q *tenantQueue) removeReq(r *admitReq) bool {
	for i, x := range q.interactive {
		if x == r {
			q.interactive = append(q.interactive[:i], q.interactive[i+1:]...)
			return true
		}
	}
	for i, x := range q.batch {
		if x == r {
			q.batch = append(q.batch[:i], q.batch[i+1:]...)
			return true
		}
	}
	return false
}

func newSourceBudget(clk clock, cfg SourceConfig) *sourceBudget {
	cfg = cfg.withDefaults()
	sb := &sourceBudget{
		cfg:      cfg,
		clk:      clk,
		bucket:   newTokenBucket(clk, cfg.provisionalRPS(), float64(cfg.Burst)),
		adapt:    newAdaptiveController(clk, cfg),
		breaker:  newCircuitBreaker(clk, cfg.Breaker),
		reqCh:    make(chan *admitReq),
		doneCh:   make(chan completion, 256),
		statsCh:  make(chan chan SourceStats),
		quit:     make(chan struct{}),
		stopped:  make(chan struct{}),
		queues:   make(map[string]*tenantQueue),
		inflight: make(map[string]float64),
		deficits: make(map[string]float64),
	}
	// The bucket starts at the provisional rate; keep it in lock-step with the
	// adaptive controller's effective rate from the outset.
	now := clk.Now()
	sb.bucket.setRate(now, sb.adapt.rate())
	// The free-class cap, when a reserve is configured: it tracks (1-f) of the
	// effective rate. Capacity is floored at 1 so a weight-1 free request is never
	// frozen by capacity alone; the RATE is what enforces the reserve over time.
	if cfg.ReserveFraction > 0 {
		freeFrac := 1 - cfg.ReserveFraction
		capTokens := freeFrac * float64(cfg.Burst)
		if capTokens < 1 {
			capTokens = 1
		}
		sb.freeCap = newTokenBucket(clk, freeFrac*sb.adapt.rate(), capTokens)
		// Start EMPTY (not full): the reserve must protect paid from the very first
		// instant, so the free class earns its allowance by refill rather than
		// getting an initial burst that would briefly defeat the reserve.
		sb.freeCap.tokens = 0
	}
	go sb.run()
	return sb
}

// run is the single dispatcher goroutine. It is the sole writer of all per-source
// scheduling state. It services admission requests, completion reports, and a
// retry timer that re-evaluates the queues when the bucket/cooldown next allows
// progress.
func (sb *sourceBudget) run() {
	defer close(sb.stopped)

	var retry timer
	var retryC <-chan time.Time

	armRetry := func(d time.Duration) {
		if retry != nil {
			retry.Stop()
		}
		if d <= 0 {
			d = time.Microsecond
		}
		retry = sb.clk.NewTimer(d)
		retryC = retry.C()
	}

	for {
		// Try to dispatch as much as the budget currently allows.
		sb.drain()

		// If there is pending work but the budget/cooldown/breaker currently
		// blocks it, arm a timer so we re-evaluate when progress becomes possible.
		if wait, pending := sb.nextWait(); pending {
			armRetry(wait)
		} else {
			if retry != nil {
				retry.Stop()
			}
			retryC = nil
		}

		select {
		case r := <-sb.reqCh:
			sb.enqueue(r)
		case c := <-sb.doneCh:
			sb.onComplete(c)
		case reply := <-sb.statsCh:
			reply <- sb.snapshot()
		case <-retryC:
			retryC = nil // consumed; drain() at loop top re-evaluates
		case <-sb.quit:
			sb.shutdown()
			return
		}
	}
}

// enqueue adds a new request, first checking whether its context is already done
// so a cancelled request never lingers in the queue.
func (sb *sourceBudget) enqueue(r *admitReq) {
	if err := r.ctx.Err(); err != nil {
		r.reply <- admitReply{err: wrapCtx(err)}
		return
	}
	q := sb.queues[r.tenant]
	if q == nil {
		q = &tenantQueue{}
		sb.queues[r.tenant] = q
		if _, ok := sb.deficits[r.tenant]; !ok {
			sb.deficits[r.tenant] = 0
		}
	}
	// The per-request tier (r.tier) is authoritative for fairness, captured here on
	// the request itself — pickNext/nextWait read head.tier, so a tenant changing
	// tier between requests never retroactively re-weights an already-queued one.
	if r.priority == Interactive {
		q.interactive = append(q.interactive, r)
	} else {
		q.batch = append(q.batch, r)
	}
	sb.rebuildTenants()
}

// drain dispatches as many queued requests as the current budget, cooldown, and
// breaker allow, honoring weighted-fair-queuing across tenants and the reserved
// paid slice. It loops until no further request can be granted right now.
func (sb *sourceBudget) drain() {
	for {
		now := sb.clk.Now()

		// Honor an active Retry-After cooldown: no permit may be granted while the
		// upstream has explicitly told us to wait (completeness via delay, never
		// drop — adaptive.go). Under the default On429:"backoff"/"queue" the queued
		// requests simply wait out the cooldown and complete later. Under the opt-in
		// On429:"fail" the Governor instead SURFACES the rate limit: queued requests
		// fail fast with ErrRateLimited (config.go On429; errors.go) rather than
		// queueing through the cooldown.
		if cooling, _ := sb.adapt.coolingDown(now); cooling {
			if sb.cfg.On429 == "fail" {
				sb.failRateLimited()
			}
			return
		}

		// Drop any requests whose context expired while queued, so they do not
		// hold a fair-share slot.
		sb.reapCancelled()

		r := sb.pickNext(now)
		if r == nil {
			return
		}

		// Circuit breaker: an open breaker means the source is in an outage; fail
		// fast with ErrCircuitOpen so the resolver serves cache(stale) rather than
		// fail-fresh (breaker.go; PRD 9.5). allow() reserves a half-open probe slot
		// when it returns true in half-open.
		if !sb.breaker.allow(now) {
			sb.failOpenBreaker()
			return
		}

		// Token bucket: spend the request's weight if available. If not, the
		// breaker probe slot we may have reserved must be released, since we are
		// not dispatching this request now.
		if !sb.bucket.tryTake(now, r.weight) {
			sb.breaker.releaseProbe()
			return
		}
		// A free grant also draws from the free-class cap so the aggregate free
		// rate is tracked against (1-f)R. When no paid is waiting this may underflow
		// (work-conserving — free is allowed past the cap), which we permit.
		if sb.freeCap != nil && !r.tier.drawsReserve() {
			sb.freeCap.tryTake(now, r.weight)
		}

		// Grant: remove from queue, account in-flight, hand back a Permit.
		sb.dispatch(r, now)
	}
}

// pickNext selects the next request to dispatch under weighted-fair-queuing with
// a work-conserving free-class reserve and interactive-over-batch priority. It
// returns nil if no eligible request exists right now.
//
// Fairness model — true weighted-fair-queuing (not strict precedence): each
// eligible tenant accrues a "deficit" equal to its NORMALIZED weighted share
// (tier weight ÷ the total eligible weight this pick), and the most under-served
// tenant with a pending head is chosen and charged the granted weight. Because
// the per-pick credit sums to exactly 1 and each grant charges the granted
// weight, the long-run grant ratio converges to the tier-weight ratio (e.g.
// Paid:Free → 4:1) rather than starving Free under sustained Paid load.
//
// The reserve is a SEPARATE, work-conserving protection: while a paid tenant is
// contending, free heads are eligible only when the free-class cap bucket has
// their weight, which bounds the AGGREGATE free rate to (1-f)R and guarantees
// paid f·R even against a HORDE of free tenants (per-tenant WFQ alone gives one
// paid 4/(4+N) against N free). When no paid is waiting, free is ungated and uses
// the full rate — so the reserve never wastes idle capacity (PRD 9.5).
//
// The tier used everywhere is the HEAD REQUEST's own tier (admitReq.tier),
// captured at submission — never a later "latest binding" — so a tenant changing
// tier between requests cannot retroactively re-weight an already-queued one.
func (sb *sourceBudget) pickNext(now time.Time) *admitReq {
	if len(sb.tenants) == 0 {
		return nil
	}
	sb.bucket.refill(now)
	if sb.freeCap != nil {
		sb.freeCap.refill(now)
	}

	// Is any paid (reserve-drawing) tenant contending? The free-class cap is
	// enforced ONLY while paid is waiting (work-conserving).
	paidWaiting := false
	for _, t := range sb.tenants {
		if h := sb.queues[t].head(); h != nil && h.tier.drawsReserve() {
			paidWaiting = true
			break
		}
	}
	freeEligible := func(h *admitReq) bool {
		if sb.freeCap == nil || !paidWaiting {
			return true
		}
		return sb.freeCap.tokens >= h.weight
	}

	// First pass: total eligible weight, to normalize the per-pick credit to sum 1
	// (the property that yields proportional sharing rather than strict precedence).
	var totalWeight float64
	for _, t := range sb.tenants {
		head := sb.queues[t].head()
		if head == nil {
			continue
		}
		if !head.tier.drawsReserve() && !freeEligible(head) {
			continue
		}
		totalWeight += float64(head.tier.Weight())
	}
	if totalWeight == 0 {
		return nil
	}

	// Second pass: credit each eligible tenant its normalized weighted share, then
	// pick the most under-served (largest deficit), FIFO-tiebroken by submission seq.
	var best *admitReq
	var bestTenant string
	var bestDeficit float64
	found := false
	for _, t := range sb.tenants {
		q := sb.queues[t]
		head := q.head()
		if head == nil {
			continue
		}
		if !head.tier.drawsReserve() && !freeEligible(head) {
			continue
		}
		sb.deficits[t] += float64(head.tier.Weight()) / totalWeight
		d := sb.deficits[t]
		if !found || d > bestDeficit ||
			(d == bestDeficit && head.seq < best.seq) {
			found = true
			best = head
			bestTenant = t
			bestDeficit = d
		}
	}
	if !found {
		return nil
	}
	// Charge the chosen tenant's deficit by the granted weight so it does not
	// monopolize subsequent picks.
	sb.deficits[bestTenant] -= best.weight
	return best
}

// dispatch finalizes a grant: removes the request from its tenant queue, records
// in-flight weight, replies with a Permit stamped with the grant time, and prunes
// empty queues. now is the dispatcher's current virtual time — the authoritative,
// skew-free instant the permit was granted (the connector makes its upstream call
// immediately after, so this is the rate the upstream actually sees).
func (sb *sourceBudget) dispatch(r *admitReq, now time.Time) {
	q := sb.queues[r.tenant]
	q.popHead()
	sb.inflight[r.tenant] += r.weight
	sb.totalInflight += r.weight
	p := &Permit{budget: sb, tenant: r.tenant, weight: r.weight, grantedAt: now}
	r.reply <- admitReply{permit: p}
	if q.empty() {
		// Keep the tenant's deficit (so a returning tenant is not unfairly reset),
		// but drop it from the active rotation.
		delete(sb.queues, r.tenant)
	}
	sb.rebuildTenants()
}

// onComplete applies a permit outcome to the adaptive controller and circuit
// breaker and releases the tenant's in-flight weight. This is where a 429 backs
// the rate off (so subsequent permits are slower but never dropped) and where an
// outage trips the breaker.
func (sb *sourceBudget) onComplete(c completion) {
	now := sb.clk.Now()
	if f := sb.inflight[c.tenant]; f > 0 {
		sb.inflight[c.tenant] = f - c.weight
		if sb.inflight[c.tenant] <= 0 {
			delete(sb.inflight, c.tenant)
		}
	}
	sb.totalInflight -= c.weight
	if sb.totalInflight < 0 {
		sb.totalInflight = 0
	}

	switch c.outcome {
	case Throttled:
		sb.applyRate(now, sb.adapt.onThrottle(now, c.retryAfter))
		// A 429 is NOT a breaker failure; it is absorbed by the adaptive
		// controller so the work still completes (breaker.go, errors.go).
	case Failed:
		sb.breaker.recordFailure(now)
	case Success:
		sb.breaker.recordSuccess()
		sb.applyRate(now, sb.adapt.onSuccess(now))
	}
}

// applyRate pushes a new effective rate into the main bucket and keeps the
// free-class cap at (1-f) of it, so the reserve tracks the adaptive rate as it
// backs off and recovers.
func (sb *sourceBudget) applyRate(now time.Time, rate float64) {
	sb.bucket.setRate(now, rate)
	if sb.freeCap != nil {
		sb.freeCap.setRate(now, (1-sb.cfg.ReserveFraction)*rate)
	}
}

// reapCancelled removes queued requests whose context has expired, replying with
// the wrapped context error so the caller unblocks promptly and the slot frees.
func (sb *sourceBudget) reapCancelled() {
	changed := false
	for t, q := range sb.queues {
		q.interactive, changed = reapSlice(q.interactive, changed)
		q.batch, changed = reapSlice(q.batch, changed)
		if q.empty() {
			delete(sb.queues, t)
		}
	}
	if changed {
		sb.rebuildTenants()
	}
}

func reapSlice(reqs []*admitReq, changed bool) ([]*admitReq, bool) {
	out := reqs[:0]
	for _, r := range reqs {
		if err := r.ctx.Err(); err != nil {
			r.reply <- admitReply{err: wrapCtx(err)}
			changed = true
			continue
		}
		out = append(out, r)
	}
	return out, changed
}

// failOpenBreaker replies ErrCircuitOpen to every currently-queued request: when
// the source is in an outage the right move is to fail fast so the resolver can
// serve cache(stale), not to hold the request hoping the outage clears
// (PRD 9.5).
func (sb *sourceBudget) failOpenBreaker() {
	for t, q := range sb.queues {
		for _, r := range q.interactive {
			r.reply <- admitReply{err: ErrCircuitOpen}
		}
		for _, r := range q.batch {
			r.reply <- admitReply{err: ErrCircuitOpen}
		}
		delete(sb.queues, t)
	}
	sb.rebuildTenants()
}

// failRateLimited replies ErrRateLimited to every currently-queued request. It is
// used ONLY for sources configured On429:"fail": instead of absorbing a 429 and
// queueing through the Retry-After cooldown (the default adaptive behavior), the
// Governor surfaces the rate limit to the caller while the cooldown is active
// (config.go On429; errors.go ErrRateLimited; governor.go Acquire docs).
func (sb *sourceBudget) failRateLimited() {
	for t, q := range sb.queues {
		for _, r := range q.interactive {
			r.reply <- admitReply{err: ErrRateLimited}
		}
		for _, r := range q.batch {
			r.reply <- admitReply{err: ErrRateLimited}
		}
		delete(sb.queues, t)
	}
	sb.rebuildTenants()
}

// nextWait reports how long until the dispatcher should re-evaluate the queues,
// and whether any work is pending. It is the soonest of: the bucket having
// enough tokens for the smallest pending head, and the active cooldown elapsing.
func (sb *sourceBudget) nextWait() (time.Duration, bool) {
	if len(sb.tenants) == 0 {
		return 0, false
	}
	now := sb.clk.Now()
	if cooling, rem := sb.adapt.coolingDown(now); cooling {
		return rem, true
	}
	if sb.breaker.isOpen() {
		// Re-evaluate when the open window may transition to half-open.
		return sb.cfg.Breaker.OpenFor, true
	}
	// Soonest the dispatcher can make SOME pending head dispatchable. This must
	// mirror pickNext's admission rule, not just the main-bucket weight: while a
	// paid tenant is contending, a free head also needs a free-class-cap token, so
	// waking only on the main bucket would busy-spin (pickNext would refuse the
	// grant and we'd re-arm a ~0 timer). For each head we compute the later of the
	// main-bucket wait and (for a gated free head) the free-cap wait, then take the
	// earliest across heads.
	paidWaiting := false
	for _, t := range sb.tenants {
		if h := sb.queues[t].head(); h != nil && h.tier.drawsReserve() {
			paidWaiting = true
			break
		}
	}
	var soonest time.Duration
	have := false
	for _, t := range sb.tenants {
		h := sb.queues[t].head()
		if h == nil {
			continue
		}
		w := sb.bucket.wait(now, h.weight)
		if sb.freeCap != nil && paidWaiting && !h.tier.drawsReserve() {
			if fw := sb.freeCap.wait(now, h.weight); fw > w {
				w = fw
			}
		}
		if !have || w < soonest {
			soonest = w
			have = true
		}
	}
	if !have {
		return 0, false
	}
	return soonest, true
}

// rebuildTenants refreshes the sorted active-tenant slice. Sorting makes the
// pick deterministic for equal deficits and keeps iteration order independent of
// Go map ordering.
func (sb *sourceBudget) rebuildTenants() {
	sb.tenants = sb.tenants[:0]
	for t, q := range sb.queues {
		if !q.empty() {
			sb.tenants = append(sb.tenants, t)
		}
	}
	sort.Strings(sb.tenants)
}

// shutdown drains the queues on Close, replying ErrShuttingDown to every waiter.
func (sb *sourceBudget) shutdown() {
	for _, q := range sb.queues {
		for _, r := range q.interactive {
			r.reply <- admitReply{err: ErrShuttingDown}
		}
		for _, r := range q.batch {
			r.reply <- admitReply{err: ErrShuttingDown}
		}
	}
	sb.queues = nil
	sb.tenants = nil
}

// submit hands a new admission request to the dispatcher and blocks until it
// replies (a Permit or an error), respecting the request's context.
func (sb *sourceBudget) submit(r *admitReq) (*Permit, error) {
	select {
	case sb.reqCh <- r:
	case <-r.ctx.Done():
		return nil, wrapCtx(r.ctx.Err())
	case <-sb.quit:
		return nil, ErrShuttingDown
	}
	select {
	case rep := <-r.reply:
		return rep.permit, rep.err
	case <-r.ctx.Done():
		// The dispatcher may still reply; it will be ignored because reply is
		// buffered with capacity 1. Return the context error to the caller.
		return nil, wrapCtx(r.ctx.Err())
	case <-sb.stopped:
		return nil, ErrShuttingDown
	}
}

// complete is called by a Permit's report path. It is non-blocking on the buffered
// doneCh; if the dispatcher has already stopped the report is dropped.
func (sb *sourceBudget) complete(tenant string, weight float64, o Outcome, retryAfter time.Duration) {
	select {
	case sb.doneCh <- completion{tenant: tenant, weight: weight, outcome: o, retryAfter: retryAfter}:
	case <-sb.stopped:
	}
}

// snapshot computes a SourceStats from the dispatcher-owned state. It runs ONLY
// on the dispatcher goroutine (invoked from the select loop), so it reads the
// single-writer state without a race.
func (sb *sourceBudget) snapshot() SourceStats {
	now := sb.clk.Now()
	cooling, rem := sb.adapt.coolingDown(now)
	sb.bucket.refill(now)
	if sb.freeCap != nil {
		// Keep both buckets refilled symmetrically so any future freeCap telemetry
		// reads a current value, not a stale one.
		sb.freeCap.refill(now)
	}
	queued := 0
	for _, q := range sb.queues {
		queued += len(q.interactive) + len(q.batch)
	}
	return SourceStats{
		SourceID:       sb.cfg.SourceID,
		EffectiveRPS:   sb.adapt.rate(),
		BucketTokens:   sb.bucket.tokens,
		BreakerOpen:    sb.breaker.isOpen(),
		BreakerState:   sb.breaker.state.String(),
		CoolingDown:    cooling,
		CooldownLeft:   rem,
		QueuedTenants:  len(sb.tenants),
		QueuedRequests: queued,
		TotalInflight:  sb.totalInflight,
	}
}

// stats asks the dispatcher for a snapshot, blocking briefly until it replies.
// After Close it returns a zero snapshot with the source id filled in.
func (sb *sourceBudget) stats() SourceStats {
	reply := make(chan SourceStats, 1)
	select {
	case sb.statsCh <- reply:
		return <-reply
	case <-sb.stopped:
		return SourceStats{SourceID: sb.cfg.SourceID}
	}
}

// close signals the dispatcher to stop and waits for it to drain.
func (sb *sourceBudget) close() {
	select {
	case <-sb.quit:
		// already closing
	default:
		close(sb.quit)
	}
	<-sb.stopped
}
