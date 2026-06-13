package governor

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"pinakes.sh/pinakes/connectors"
)

// Integration tests of the public Governor surface. Grants from a fresh full
// bucket are immediate (no timer), and the context-cancel path unblocks the
// caller directly via submit's ctx.Done select, so these need no pump — keeping
// the hang surface minimal.

var defOpt = AcquireOptions{Tenant: "t0", Tier: Paid, Priority: Interactive}

func TestGovernor_AcquireGrantsAndReports(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	p, err := g.Acquire(context.Background(), "s", 1, defOpt)
	if err != nil {
		t.Fatalf("Acquire from a full bucket must grant immediately, got %v", err)
	}
	if p == nil {
		t.Fatal("expected a permit")
	}
	p.Success()
	// Reporting is idempotent: a second report is a no-op (no panic, no double count).
	p.Success()
	p.Failed()
}

func TestGovernor_AcquireWeightDefaultsToOne(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	p, err := g.Acquire(context.Background(), "s", 0, defOpt) // weight<1 -> 1
	if err != nil || p == nil {
		t.Fatalf("weight 0 must be treated as 1 and grant, got p=%v err=%v", p, err)
	}
	p.Success()
}

func TestGovernor_UnknownSource(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	_, err := g.Acquire(context.Background(), "nope", 1, defOpt)
	if !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("unknown source must return ErrUnknownSource, got %v", err)
	}
}

func TestGovernor_NewRejectsDuplicateAndInvalid(t *testing.T) {
	if _, err := New([]SourceConfig{{SourceID: "s", RPS: 1}, {SourceID: "s", RPS: 2}}); err == nil {
		t.Fatal("duplicate SourceID must be rejected by New")
	}
	if _, err := New([]SourceConfig{{SourceID: "", RPS: 1}}); err == nil {
		t.Fatal("invalid config must be rejected by New")
	}
}

func TestGovernor_RegisterAfterConstruction(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	if err := g.Register(SourceConfig{SourceID: "s2", RPS: 5, Burst: 2}); err != nil {
		t.Fatalf("Register a fresh source must succeed, got %v", err)
	}
	if err := g.Register(SourceConfig{SourceID: "s", RPS: 1}); err == nil {
		t.Fatal("Register a duplicate must be rejected")
	}
	if err := g.Register(SourceConfig{SourceID: ""}); err == nil {
		t.Fatal("Register an invalid config must be rejected")
	}
	p, err := g.Acquire(context.Background(), "s2", 1, defOpt)
	if err != nil || p == nil {
		t.Fatalf("the newly registered source must be usable, got p=%v err=%v", p, err)
	}
	p.Success()
}

func TestGovernor_CloseThenAcquireShuttingDown(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	g.Close()
	g.Close() // idempotent
	_, err := g.Acquire(context.Background(), "s", 1, defOpt)
	if !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("Acquire after Close must return ErrShuttingDown, got %v", err)
	}
	if err := g.Register(SourceConfig{SourceID: "x", RPS: 1}); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("Register after Close must return ErrShuttingDown, got %v", err)
	}
}

func TestGovernor_ContextAlreadyCancelled(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := g.Acquire(ctx, "s", 1, defOpt)
	if !errors.Is(err, ErrContextDone) || !errors.Is(err, context.Canceled) {
		t.Fatalf("a pre-cancelled context must yield ErrContextDone wrapping context.Canceled, got %v", err)
	}
}

func TestGovernor_ContextCancelledWhileQueued(t *testing.T) {
	bubbleTest(t, testGovernorContextCancelledWhileQueued)
}

func testGovernorContextCancelledWhileQueued(t *testing.T) {
	// Burst 1, slow refill: the first grant empties the bucket so the second
	// request must QUEUE; cancelling its context unblocks the caller promptly via
	// submit's ctx.Done select. Determinism: the prior version called cancel()
	// without synchronizing on the goroutine actually being queued (it relied on a
	// real-time race plus a 5s wall-clock fallback). Inside the bubble we use
	// synctest.Wait() to confirm the request is DURABLY queued (the goroutine blocked
	// on its reply channel and the dispatcher back in its select) BEFORE cancelling,
	// so the "cancelled WHILE queued" precondition is guaranteed every run — and the
	// unblock is observed at the next quiescence barrier, no wall-clock fallback.
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 1, Burst: 1})
	first, err := g.Acquire(context.Background(), "s", 1, defOpt)
	if err != nil {
		t.Fatalf("first acquire must grant from the full bucket, got %v", err)
	}
	_ = first

	ctx, cancel := context.WithCancel(context.Background())
	type res struct {
		err error
	}
	done := make(chan res, 1)
	go func() {
		_, e := g.Acquire(ctx, "s", 1, defOpt)
		done <- res{err: e}
	}()
	// Barrier: the goroutine is now durably blocked, i.e. the request is genuinely
	// queued and waiting on its reply channel. NOW cancel — this exercises the
	// cancelled-WHILE-queued path deterministically.
	synctest.Wait()
	if st, ok := g.Stats("s"); !ok || st.QueuedRequests != 1 {
		t.Fatalf("the second request must be queued before cancel, got queued=%d", st.QueuedRequests)
	}
	cancel()
	// Barrier: the dispatcher has reaped the cancelled request and replied; the
	// goroutine has sent its result.
	synctest.Wait()
	select {
	case r := <-done:
		if !errors.Is(r.err, ErrContextDone) || !errors.Is(r.err, context.Canceled) {
			t.Fatalf("a context cancelled while queued must yield ErrContextDone wrapping context.Canceled, got %v", r.err)
		}
	default:
		t.Fatal("a cancelled queued Acquire must unblock the caller promptly — it did not (stall)")
	}
}

func TestGovernor_BindRoutesThroughContractSeam(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	cg := g.Bind("tenantA", Paid, Interactive)
	if cg.TenantID != "tenantA" {
		t.Fatalf("bound contract.Governor must carry the tenant id, got %q", cg.TenantID)
	}
	if err := cg.Acquire("s", 1); err != nil {
		t.Fatalf("acquiring through the frozen contract seam must succeed, got %v", err)
	}
	if err := cg.Acquire("nope", 1); !errors.Is(err, ErrUnknownSource) {
		t.Fatalf("the seam must surface ErrUnknownSource, got %v", err)
	}
}

func TestGovernor_StatsReportsKnownAndUnknown(t *testing.T) {
	g, _ := newTestGov(t, SourceConfig{SourceID: "s", RPS: 10, Burst: 5})
	st, ok := g.Stats("s")
	if !ok || st.SourceID != "s" {
		t.Fatalf("Stats for a known source must report ok with its id, got ok=%v st=%+v", ok, st)
	}
	if _, ok := g.Stats("nope"); ok {
		t.Fatal("Stats for an unknown source must report ok=false")
	}
}

func TestGovernor_NewFromSpecs(t *testing.T) {
	specs := []connectors.Spec{
		{ID: "ncbi", UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 1, On429: "backoff"}},
		{ID: "ensembl", UpstreamLimit: connectors.UpstreamLimit{RPS: 15, Burst: 5, On429: "backoff"}},
	}
	g, err := NewFromSpecs(specs, 0.25, withClock(newVirtualClock()))
	if err != nil {
		t.Fatalf("NewFromSpecs must build from connector specs, got %v", err)
	}
	t.Cleanup(g.Close)
	for _, id := range []string{"ncbi", "ensembl"} {
		if _, ok := g.Stats(id); !ok {
			t.Fatalf("source %q must be registered from its spec", id)
		}
	}
}
