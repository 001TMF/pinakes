package governor

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Fairness + prioritization. The pure ordering primitive (tenantQueue) is tested
// directly and deterministically; the cross-tenant behavior is tested through the
// real dispatcher under a bounded pump. pickNext implements TRUE weighted-fair-
// queuing (normalized deficit credit), so these assert:
//
//   - the long-run grant ratio matches the tier-weight ratio (Paid:Free ≈ 4:1),
//   - a Free tenant is NOT starved even under a sustained, much larger Paid load
//     (it keeps making proportional progress), and
//   - interactive beats batch within a tenant, with everything completing.

// --- pure ordering primitive ---

func TestTenantQueue_PriorityThenFIFO(t *testing.T) {
	q := &tenantQueue{}
	r := func(seq uint64, p Priority) *admitReq { return &admitReq{seq: seq, priority: p} }
	b1, b2 := r(1, Batch), r(2, Batch)
	i3, i4 := r(3, Interactive), r(4, Interactive)
	q.batch = append(q.batch, b1, b2)
	q.interactive = append(q.interactive, i3, i4)

	// Interactive drains first, FIFO within priority; then batch, FIFO.
	want := []*admitReq{i3, i4, b1, b2}
	for i, w := range want {
		got := q.popHead()
		if got != w {
			t.Fatalf("pop %d: want seq %d, got %v", i, w.seq, got)
		}
	}
	if !q.empty() {
		t.Fatal("queue must be empty after draining all")
	}
}

func TestTenantQueue_RemoveReq(t *testing.T) {
	q := &tenantQueue{}
	a := &admitReq{seq: 1, priority: Batch}
	b := &admitReq{seq: 2, priority: Interactive}
	q.batch = append(q.batch, a)
	q.interactive = append(q.interactive, b)
	if !q.removeReq(b) || len(q.interactive) != 0 {
		t.Fatal("removeReq must remove the interactive request")
	}
	if !q.removeReq(a) || len(q.batch) != 0 {
		t.Fatal("removeReq must remove the batch request")
	}
	if q.removeReq(a) {
		t.Fatal("removeReq must report false for an absent request")
	}
}

// --- cross-tenant behavior through the real dispatcher ---

// grantLog records, in grant order, a label per granted permit.
type grantLog struct {
	mu    sync.Mutex
	order []string
}

func (l *grantLog) record(label string) {
	l.mu.Lock()
	l.order = append(l.order, label)
	l.mu.Unlock()
}
func (l *grantLog) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.order)
}
func (l *grantLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.order))
	copy(out, l.order)
	return out
}

// launchFleet starts n workers that each acquire one permit (label recorded on
// grant), make a never-throttled mock call, and report Success.
func launchFleet(g *Governor, mock *mockUpstream, src, label string, opt AcquireOptions, n int, log *grantLog, wg *sync.WaitGroup) {
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := g.Acquire(context.Background(), src, 1, opt)
			if err != nil {
				return // recorded as a shortfall: done() never reaches total -> loud pump failure
			}
			log.record(label)
			o, ra := mock.Call()
			p.Report(o, ra)
		}()
	}
}

func countLabels(order []string, label string) int {
	n := 0
	for _, l := range order {
		if l == label {
			n++
		}
	}
	return n
}

func TestGovernor_WeightedFairShareIsProportional(t *testing.T) {
	bubbleTest(t, testGovernorWeightedFairShareIsProportional)
}

func testGovernorWeightedFairShareIsProportional(t *testing.T) {
	// Both fleets stay saturated for the whole measurement window (200 each), so
	// the grant ratio over the first 100 grants must reflect the 4:1 tier-weight
	// ratio (Paid weight 4, Free weight 1), NOT strict precedence (~100/0) and NOT
	// equal sharing (~50/50). ReserveFraction 0 isolates pure WFQ.
	const nPaid, nFree, window = 200, 200, 100
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 20, Burst: 1, ReserveFraction: 0})
	mock := newMockUpstream(clk, 0, 0) // never throttles; the Governor alone paces
	log := &grantLog{}
	var wg sync.WaitGroup
	// Drain the burst so the bucket is empty, then enqueue all workers with no
	// virtual time elapsed — every request is queued before any grant, so the
	// scheduler (not goroutine timing) determines the grant ratio.
	drainBurst(t, g, "s", 1)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch}, nFree, log, &wg)
	awaitQueued(t, g, "s", nPaid+nFree)

	pump(t, clk, func() bool { return log.len() == nPaid+nFree }, 120*time.Second, 300000)
	wg.Wait()

	order := log.snapshot()
	// Completeness.
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != nFree {
		t.Fatalf("all requests must complete: paid=%d free=%d", countLabels(order, "paid"), countLabels(order, "free"))
	}
	// Proportional sharing over the saturated window: expect ~80 paid / ~20 free
	// (4:1). A generous band still excludes strict precedence and equal sharing.
	paidEarly := countLabels(order[:window], "paid")
	freeEarly := window - paidEarly
	if paidEarly < 70 || paidEarly > 88 {
		t.Fatalf("weighted-fair share broken: %d/%d paid in the first %d grants (want ~80, i.e. a 4:1 ratio)", paidEarly, window, window)
	}
	if freeEarly == 0 {
		t.Fatal("free was starved in the saturated window — that is strict precedence, not weighted-fair queuing")
	}
}

func TestGovernor_FreeNotStarvedUnderSustainedPaid(t *testing.T) {
	bubbleTest(t, testGovernorFreeNotStarvedUnderSustainedPaid)
}

func testGovernorFreeNotStarvedUnderSustainedPaid(t *testing.T) {
	// The property true WFQ adds over strict precedence: a small Free workload
	// behind a MUCH larger sustained Paid load still finishes promptly (it keeps
	// getting its ~1/5 share) — it does NOT wait for the entire Paid backlog to
	// drain. Under the old strict-precedence scheme Free would finish LAST.
	const nPaid, nFree = 300, 30
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 25, Burst: 1, ReserveFraction: 0})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	drainBurst(t, g, "s", 1)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch}, nFree, log, &wg)
	awaitQueued(t, g, "s", nPaid+nFree)

	pump(t, clk, func() bool { return log.len() == nPaid+nFree }, 120*time.Second, 300000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != nFree {
		t.Fatal("all requests must complete")
	}
	lastFree, lastPaid := -1, -1
	for i, l := range order {
		if l == "free" {
			lastFree = i
		} else {
			lastPaid = i
		}
	}
	// Free finishes well before Paid: its ~1/5 share means its 30 requests are done
	// around grant ~150, long before Paid's 300 finish at ~330. Strict precedence
	// would put lastFree AFTER lastPaid.
	if lastFree >= lastPaid {
		t.Fatalf("free was starved: its last grant (rank %d) came at/after paid's last (rank %d) — WFQ must interleave free", lastFree, lastPaid)
	}
	if lastFree > (nPaid+nFree)*2/3 {
		t.Fatalf("free finished too late (rank %d of %d) — not getting its proportional share", lastFree, nPaid+nFree)
	}
}

func TestGovernor_ReserveProtectsPaidFromFreeHorde(t *testing.T) {
	bubbleTest(t, testGovernorReserveProtectsPaidFromFreeHorde)
}

func testGovernorReserveProtectsPaidFromFreeHorde(t *testing.T) {
	// THE reserve's job: per-tenant WFQ alone cannot stop a HORDE of free tenants
	// from drowning out one paying customer — with N free (weight 1) vs one paid
	// (weight 4), bare WFQ gives paid only 4/(4+N). Here N=16, so bare WFQ → paid
	// 4/20 = 20%. With ReserveFraction 0.25 the free CLASS is capped at (1-f)=75%
	// of the rate while paid is contending, lifting paid to ~25%. We assert paid's
	// share clears its bare-WFQ ceiling (proving the reserve binds) AND that the
	// reserve is work-conserving / free still drains (everything completes).
	const nFreeTenants, perFree, nPaid, window = 16, 40, 240, 240
	cfg := SourceConfig{SourceID: "s", RPS: 40, Burst: 40, ReserveFraction: 0.25}
	g, clk := newTestGov(t, cfg)
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	drainBurst(t, g, "s", 40)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	totalFree := nFreeTenants * perFree
	for i := 0; i < nFreeTenants; i++ {
		tenant := "free-" + string(rune('a'+i))
		launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: tenant, Tier: Free, Priority: Batch}, perFree, log, &wg)
	}
	awaitQueued(t, g, "s", nPaid+totalFree)

	pump(t, clk, func() bool { return log.len() == nPaid+totalFree }, 180*time.Second, 600000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != totalFree {
		t.Fatalf("all must complete: paid=%d free=%d", countLabels(order, "paid"), countLabels(order, "free"))
	}
	paidEarly := countLabels(order[:window], "paid")
	if testing.Verbose() {
		t.Logf("16 free tenants vs 1 paid, reserve=0.25: paid got %d/%d (%.0f%%) early; bare WFQ ceiling = 20%%", paidEarly, window, 100*float64(paidEarly)/float64(window))
	}
	// Paid must reach ~its f=25% reserve (60/240), decisively clearing the 20%
	// bare-WFQ ceiling (48/240). The implementation deterministically lands ~26%
	// (63/240), so a 24% bar is tight yet has margin.
	if paidEarly < 58 { // 24.2%: well above the 20% WFQ ceiling, near the 25% guarantee
		t.Fatalf("reserve failed to protect paid from a 16-free-tenant horde: paid only %d/%d (%.0f%%), expected ~25%%", paidEarly, window, 100*float64(paidEarly)/float64(window))
	}
}

func TestGovernor_ReserveIsWorkConservingForFreeOnly(t *testing.T) {
	bubbleTest(t, testGovernorReserveIsWorkConservingForFreeOnly)
}

func testGovernorReserveIsWorkConservingForFreeOnly(t *testing.T) {
	// Work-conservation, the property the free-class cap must NOT violate: with NO
	// paid tenant present, a free-only workload must use the FULL rate, not (1-f)R.
	// We measure the peak grant rate from dispatcher-stamped grant times: it must
	// reach the full burst+rps budget, not the throttled 0.75·rps the cap would
	// impose if it (wrongly) bound when no paid is contending.
	const n, rps, burst = 200, 10, 5
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: rps, Burst: burst, ReserveFraction: 0.25})
	mock := newMockUpstream(clk, 100000, 0)
	grants := make([]time.Time, n)
	var finished int64
	for i := 0; i < n; i++ {
		idx := i
		go func() {
			p, err := g.Acquire(context.Background(), "s", 1, AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch})
			if err == nil {
				grants[idx] = p.grantedAt
				o, ra := mock.Call()
				p.Report(o, ra)
			}
			atomic.AddInt64(&finished, 1)
		}()
	}
	pump(t, clk, func() bool { return atomic.LoadInt64(&finished) == int64(n) }, 120*time.Second, 200000)
	for i, gt := range grants {
		if gt.IsZero() {
			t.Fatalf("free worker %d never granted", i)
		}
	}
	peak := peakPerWindow(grants, time.Second)
	// Full budget is burst+rps=15. The cap (0.75·rps≈7.5) would hold peak well
	// below 12 if it wrongly bound; work-conservation must let free reach ~15.
	if peak < 12 {
		t.Fatalf("reserve is NOT work-conserving: free-only peak %d/s, expected near full budget %d (the free-class cap must not bind with no paid present)", peak, burst+rps)
	}
}

func TestGovernor_ReserveDoesNotBindForSingleFree(t *testing.T) {
	bubbleTest(t, testGovernorReserveDoesNotBindForSingleFree)
}

func testGovernorReserveDoesNotBindForSingleFree(t *testing.T) {
	// With a reserve set but only ONE free tenant, the free class's natural WFQ
	// share (1/5) is below the (1-f)=0.75 cap, so the cap does not bind: the ratio
	// stays at the plain 4:1, NOT skewed further toward paid. (Contrast with the
	// horde case, where the cap binds.)
	const nPaid, nFree, window = 200, 200, 100
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 20, Burst: 1, ReserveFraction: 0.25})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	drainBurst(t, g, "s", 1)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch}, nFree, log, &wg)
	awaitQueued(t, g, "s", nPaid+nFree)

	pump(t, clk, func() bool { return log.len() == nPaid+nFree }, 120*time.Second, 300000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != nFree {
		t.Fatal("all must complete")
	}
	// ~4:1 (80 paid in 100) — the reserve cap is not binding for a single free tenant.
	paidEarly := countLabels(order[:window], "paid")
	if paidEarly < 70 || paidEarly > 90 {
		t.Fatalf("single-free + reserve should stay ~4:1 (cap not binding): paid=%d/%d (want ~80)", paidEarly, window)
	}
}

func TestGovernor_ReserveWithMultiplePaidTenants(t *testing.T) {
	bubbleTest(t, testGovernorReserveWithMultiplePaidTenants)
}

func testGovernorReserveWithMultiplePaidTenants(t *testing.T) {
	// The reserve protects the paid CLASS, not a single tenant: two paid tenants
	// behind a free horde must TOGETHER clear the bare-WFQ ceiling. With 2 paid
	// (weight 4 each) + 12 free (weight 1), bare WFQ gives the paid class
	// 8/(8+12)=40%... so to exercise the reserve we use enough free that bare WFQ
	// would drop the paid class below f: 2 paid + 40 free → bare WFQ paid class
	// 8/48≈17%; the reserve must lift it toward 25%.
	const nFreeTenants, perFree, perPaid, window = 40, 12, 120, 240
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 40, Burst: 40, ReserveFraction: 0.25})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	drainBurst(t, g, "s", 40)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p1", Tier: Paid, Priority: Batch}, perPaid, log, &wg)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p2", Tier: Paid, Priority: Batch}, perPaid, log, &wg)
	totalFree := nFreeTenants * perFree
	for i := 0; i < nFreeTenants; i++ {
		launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "free-" + string(rune('a'+i)), Tier: Free, Priority: Batch}, perFree, log, &wg)
	}
	awaitQueued(t, g, "s", 2*perPaid+totalFree)

	pump(t, clk, func() bool { return log.len() == 2*perPaid+totalFree }, 180*time.Second, 700000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != 2*perPaid || countLabels(order, "free") != totalFree {
		t.Fatalf("all must complete: paid=%d free=%d", countLabels(order, "paid"), countLabels(order, "free"))
	}
	paidEarly := countLabels(order[:window], "paid")
	if testing.Verbose() {
		t.Logf("2 paid vs 40 free, reserve=0.25: paid class got %d/%d (%.0f%%); bare WFQ ≈ 17%%", paidEarly, window, 100*float64(paidEarly)/float64(window))
	}
	// The paid CLASS clears its ~17% bare-WFQ ceiling toward the 25% reserve.
	if paidEarly < 52 { // ~21.6%, decisively above 17% (≈41/240)
		t.Fatalf("reserve must protect the paid CLASS (2 tenants) from the free horde: paid only %d/%d (%.0f%%)", paidEarly, window, 100*float64(paidEarly)/float64(window))
	}
}

func TestGovernor_ReserveWithBurstOne(t *testing.T) {
	bubbleTest(t, testGovernorReserveWithBurstOne)
}

func testGovernorReserveWithBurstOne(t *testing.T) {
	// Edge: Burst=1 with a reserve makes the free-cap capacity (0.75) fall below 1
	// and hit the floor-to-1, so a weight-1 free request is never frozen by
	// capacity. Verify a free horde + paid all complete (no capacity deadlock).
	const nFreeTenants, perFree, nPaid = 8, 10, 40
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 1, ReserveFraction: 0.25})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	totalFree := nFreeTenants * perFree
	for i := 0; i < nFreeTenants; i++ {
		launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "free-" + string(rune('a'+i)), Tier: Free, Priority: Batch}, perFree, log, &wg)
	}
	pump(t, clk, func() bool { return log.len() == nPaid+totalFree }, 180*time.Second, 400000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != totalFree {
		t.Fatalf("Burst=1 with reserve must not deadlock free: paid=%d free=%d (want %d/%d)", countLabels(order, "paid"), countLabels(order, "free"), nPaid, totalFree)
	}
}

func TestGovernor_InteractiveBeatsBatchWithinTenant(t *testing.T) {
	bubbleTest(t, testGovernorInteractiveBeatsBatchWithinTenant)
}

func testGovernorInteractiveBeatsBatchWithinTenant(t *testing.T) {
	const nInter, nBatch = 30, 30
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 20, Burst: 1})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	// Same tenant, two priorities. Barrier first so both priorities are fully
	// queued before any grant (otherwise late-arriving interactive cannot preempt
	// already-granted batch).
	drainBurst(t, g, "s", 1)
	launchFleet(g, mock, "s", "batch", AcquireOptions{Tenant: "t", Tier: Paid, Priority: Batch}, nBatch, log, &wg)
	launchFleet(g, mock, "s", "inter", AcquireOptions{Tenant: "t", Tier: Paid, Priority: Interactive}, nInter, log, &wg)
	awaitQueued(t, g, "s", nInter+nBatch)

	pump(t, clk, func() bool { return log.len() == nInter+nBatch }, 60*time.Second, 100000)
	wg.Wait()

	order := log.snapshot()
	// With both priorities fully queued before any grant, EVERY interactive grant
	// must precede every batch grant (head() returns interactive first, proven by
	// TestTenantQueue_PriorityThenFIFO): zero batch grants before the last
	// interactive grant.
	lastInter := -1
	for i, l := range order {
		if l == "inter" {
			lastInter = i
		}
	}
	if lastInter < 0 {
		t.Fatal("no interactive grants recorded")
	}
	if batchBefore := countLabels(order[:lastInter], "batch"); batchBefore != 0 {
		t.Fatalf("interactive must fully drain before batch within a tenant: %d batch grants preceded the last interactive grant", batchBefore)
	}
	if countLabels(order, "inter") != nInter || countLabels(order, "batch") != nBatch {
		t.Fatal("all interactive and batch requests must complete")
	}
}

func TestGovernor_ReserveProtectsPaidFromFreeCrawl(t *testing.T) {
	bubbleTest(t, testGovernorReserveProtectsPaidFromFreeCrawl)
}

func testGovernorReserveProtectsPaidFromFreeCrawl(t *testing.T) {
	// The reserved slice is an ADDITIONAL protection on top of WFQ: free heads are
	// held until tokens exceed the reserve, so a deep free crawl cannot bury a paid
	// request. With WFQ already favoring paid 4:1, the reserve pushes paid even
	// earlier. Assert all complete and paid is served overwhelmingly early.
	const nFree, nPaid = 150, 20
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 10, ReserveFraction: 0.25})
	mock := newMockUpstream(clk, 0, 0)
	log := &grantLog{}
	var wg sync.WaitGroup
	drainBurst(t, g, "s", 10)
	launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch}, nFree, log, &wg)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	awaitQueued(t, g, "s", nFree+nPaid)

	pump(t, clk, func() bool { return log.len() == nFree+nPaid }, 120*time.Second, 200000)
	wg.Wait()

	order := log.snapshot()
	if countLabels(order, "paid") != nPaid || countLabels(order, "free") != nFree {
		t.Fatal("all requests must complete under a heavy free crawl + reserved paid slice")
	}
	// Paid (20) is served overwhelmingly within the first stretch despite a
	// 150-deep free crawl: WFQ + reserve keep it from being buried.
	if paidEarly := countLabels(order[:2*nPaid], "paid"); paidEarly < nPaid*9/10 {
		t.Fatalf("reserve + WFQ must keep paid from being buried behind free: only %d/%d paid in the first %d grants", paidEarly, nPaid, 2*nPaid)
	}
}
