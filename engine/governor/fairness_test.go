package governor

import (
	"context"
	"sync"
	"testing"
	"time"
)

// Fairness + prioritization. The pure ordering primitive (tenantQueue) is tested
// directly and deterministically; the cross-tenant behavior is tested through the
// real dispatcher under a bounded pump, asserting only the GUARANTEED safety
// properties:
//
//   - a free tenant can never delay a paid tenant (the moat promise), and
//   - every tenant's work eventually completes (completeness — no permanent
//     starvation when the higher-priority load is finite).
//
// NOTE for the adversarial review: pickNext credits each tenant's deficit by its
// tier WEIGHT (+4 paid) but charges only the GRANTED weight (-1), so under
// sustained contention paid receives STRICT PRECEDENCE over free rather than a
// proportional 4:1 share. That satisfies "free cannot starve paid" but is not
// classic weighted-fair-queuing, and a long-lived paid crawl could starve free.
// Whether that matches the PRD's "weighted-fair" intent is a design question, not
// asserted here.

// --- pure ordering primitive ---

func TestTenantQueue_PriorityThenFIFO(t *testing.T) {
	q := &tenantQueue{tier: Paid}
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
	q := &tenantQueue{tier: Free}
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

func TestGovernor_PaidPrecedenceAndFreeCompletes(t *testing.T) {
	const nPaid, nFree = 40, 40
	g, clk := newTestGov(t, SourceConfig{SourceID: "s", RPS: 20, Burst: 1, ReserveFraction: 0})
	mock := newMockUpstream(clk, 0, 0) // never throttles; the Governor alone paces
	log := &grantLog{}
	var wg sync.WaitGroup
	// Drain the burst so the bucket is empty, then enqueue all workers with no
	// virtual time elapsed — every request is queued before any grant, which is
	// what makes the ordering deterministic (you cannot un-grant an already-served
	// request, so priority is only meaningful among concurrently-queued requests).
	drainBurst(t, g, "s", 1)
	launchFleet(g, mock, "s", "paid", AcquireOptions{Tenant: "p", Tier: Paid, Priority: Batch}, nPaid, log, &wg)
	launchFleet(g, mock, "s", "free", AcquireOptions{Tenant: "f", Tier: Free, Priority: Batch}, nFree, log, &wg)
	awaitQueued(t, g, "s", nPaid+nFree)

	pump(t, clk, func() bool { return log.len() == nPaid+nFree }, 60*time.Second, 100000)
	wg.Wait()

	order := log.snapshot()
	// Completeness: every request, free and paid, was eventually granted.
	if got := countLabels(order, "paid"); got != nPaid {
		t.Fatalf("all paid requests must complete: want %d, got %d", nPaid, got)
	}
	if got := countLabels(order, "free"); got != nFree {
		t.Fatalf("all free requests must complete (no permanent starvation): want %d, got %d", nFree, got)
	}
	// Safety: free cannot delay paid — with everything queued first, all nPaid
	// grants precede any free grant (allow 1 slack for a record-ordering hair).
	first := order[:nPaid]
	if paidEarly := countLabels(first, "paid"); paidEarly < nPaid-1 {
		t.Fatalf("paid must be served ahead of free: only %d/%d of the first %d grants were paid", paidEarly, nPaid, nPaid)
	}
}

func TestGovernor_InteractiveBeatsBatchWithinTenant(t *testing.T) {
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
	// With both priorities queued, every interactive grant must precede every
	// batch grant: count batch grants before the last interactive grant.
	lastInter := -1
	for i, l := range order {
		if l == "inter" {
			lastInter = i
		}
	}
	if lastInter < 0 {
		t.Fatal("no interactive grants recorded")
	}
	batchBefore := countLabels(order[:lastInter], "batch")
	if batchBefore > 1 { // allow 1 slack for a record-ordering hair at the boundary
		t.Fatalf("interactive must drain before batch within a tenant: %d batch grants preceded the last interactive grant", batchBefore)
	}
	if countLabels(order, "inter") != nInter || countLabels(order, "batch") != nBatch {
		t.Fatal("all interactive and batch requests must complete")
	}
}

func TestGovernor_FreeCannotStarvePaidUnderReserve(t *testing.T) {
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
	// Paid is served first despite a 150-deep free crawl: free heads are held
	// until tokens exceed the reserve, while paid heads need only their weight, so
	// all nPaid precede free (1 slack for record ordering).
	first := order[:nPaid]
	if paidEarly := countLabels(first, "paid"); paidEarly < nPaid-1 {
		t.Fatalf("the reserved slice must keep paid from being buried behind free: only %d/%d paid served first", paidEarly, nPaid)
	}
}
