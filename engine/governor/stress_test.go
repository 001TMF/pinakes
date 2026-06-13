package governor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestGovernor_Stress is the scenario a PRIOR build stalled on. It is now
// deterministic and BOUNDED: many tenants of mixed tiers and priorities hammer
// several sources of different rate budgets concurrently — including a published
// source under a 429 storm and a no-published-limit source with a hidden ceiling —
// and the whole workload must complete (completeness) while every source's GLOBAL
// rate budget is respected, all in a few hundred milliseconds of wall time under
// -race. The bounded pump fails loudly the instant it stops making progress, so a
// regression surfaces as a clear failure, never a hang.
//
// Rate is measured the FAITHFUL way — from dispatcher-stamped Permit.grantedAt
// times (the rate the upstream sees in production), not the mock's CALL times,
// which the discrete virtual-clock pump skews above the true grant rate under
// load. uniprot is the exception: its mock self-caps successes at its hidden
// trueRPS, so its observed peak is already skew-free.
func TestGovernor_Stress(t *testing.T) {
	bubbleTest(t, func(t *testing.T) {
		testGovernorStress(t)
	})
}

func testGovernorStress(t *testing.T) {
	const perTenant = 20

	type srcCfg struct {
		cfg     SourceConfig
		trueRPS float64
	}
	srcs := map[string]srcCfg{
		"ncbi":    {SourceConfig{SourceID: "ncbi", RPS: 3, Burst: 1}, 100000},
		"ensembl": {SourceConfig{SourceID: "ensembl", RPS: 15, Burst: 5}, 100000},
		"uniprot": {SourceConfig{SourceID: "uniprot", RPS: 0, Burst: 5}, 8}, // unpublished; hidden ceiling 8
	}
	order := []string{"ncbi", "ensembl", "uniprot"}

	cfgs := make([]SourceConfig, 0, len(srcs))
	for _, name := range order {
		cfgs = append(cfgs, srcs[name].cfg)
	}
	g, clk := newTestGov(t, cfgs...)

	mocks := map[string]*mockUpstream{}
	for name, s := range srcs {
		ra := time.Duration(0)
		if s.trueRPS < 1000 {
			ra = 250 * time.Millisecond
		}
		mocks[name] = newMockUpstream(clk, s.trueRPS, ra)
	}
	// Add 429 pressure on a PUBLISHED source too: a 1-second storm on ensembl.
	mocks["ensembl"].programStorm(clk.Now(), time.Second)

	// Per-source faithful grant timestamps (skew-free, dispatcher-stamped).
	var gmu sync.Mutex
	grantTimes := map[string][]time.Time{}
	recordGrant := func(src string, ts time.Time) {
		gmu.Lock()
		grantTimes[src] = append(grantTimes[src], ts)
		gmu.Unlock()
	}
	// worker drives one retrieval to completion, recording EVERY grant (including
	// retries after a 429) so the faithful grant rate can be measured.
	worker := func(src string, m *mockUpstream, opt AcquireOptions) workerOutcome {
		for attempt := 1; ; attempt++ {
			p, err := g.Acquire(context.Background(), src, 1, opt)
			if err != nil {
				return workerOutcome{served: servedError, err: err, attempts: attempt}
			}
			recordGrant(src, p.grantedAt)
			o, ra := m.Call()
			p.Report(o, ra)
			if o == Success {
				return workerOutcome{served: servedSuccess, attempts: attempt}
			}
			if attempt >= 2000 {
				return workerOutcome{served: servedGaveUp, attempts: attempt}
			}
			// Retry: the next g.Acquire durably blocks on the dispatcher reply (or on
			// the Retry-After cooldown elapsing in virtual time), the real quiescence
			// point — no yield needed inside the synctest bubble.
		}
	}

	tenants := []struct {
		id   string
		tier Tier
	}{
		{"free1", Free}, {"free2", Free},
		{"paid1", Paid}, {"paid2", Paid},
		{"ent1", Enterprise}, {"ent2", Enterprise},
	}

	total := len(tenants) * perTenant
	outcomes := make([]workerOutcome, total)
	var finished int64
	idx := 0
	for _, tn := range tenants {
		for j := 0; j < perTenant; j++ {
			src := order[j%len(order)]
			prio := Batch
			if j%2 == 0 {
				prio = Interactive
			}
			opt := AcquireOptions{Tenant: tn.id, Tier: tn.tier, Priority: prio}
			o := idx
			m := mocks[src]
			go func() {
				outcomes[o] = worker(src, m, opt)
				atomic.AddInt64(&finished, 1)
			}()
			idx++
		}
	}

	pump(t, clk, func() bool { return atomic.LoadInt64(&finished) == int64(total) }, 180*time.Second, 500000)

	// Completeness: every single retrieval, across every tenant and source,
	// finished successfully despite contention, a storm, and a hidden ceiling.
	for i, o := range outcomes {
		if o.served != servedSuccess {
			t.Fatalf("worker %d did not complete: served=%s err=%v attempts=%d — completeness violated", i, o.served, o.err, o.attempts)
		}
	}

	// Faithful per-source GLOBAL rate budget (across ALL tenants), measured from
	// grant times: a published source can never grant more than rps+burst in any
	// 1s window — a hard token-bucket invariant, so this is deterministic.
	faithfulBound := map[string]int{"ncbi": 3 + 1, "ensembl": 15 + 5}
	for name, bound := range faithfulBound {
		gmu.Lock()
		times := append([]time.Time(nil), grantTimes[name]...)
		gmu.Unlock()
		if peak := peakPerWindow(times, time.Second); peak > bound {
			t.Fatalf("source %s: GLOBAL grant-rate budget exceeded — %d grants/s > rps+burst (%d)", name, peak, bound)
		}
	}
	// uniprot's mock self-caps successes at its hidden ceiling (8), so its observed
	// peak is already skew-free.
	if _, _, _, _, peak := mocks["uniprot"].counts(); peak > 8+1 {
		t.Fatalf("uniprot: global rate exceeded its hidden ceiling — peak %d > 9", peak)
	}

	for name := range srcs {
		_, successes, _, failures, _ := mocks[name].counts()
		if failures != 0 {
			t.Fatalf("source %s: no outages were programmed, but saw %d hard failures", name, failures)
		}
		if successes == 0 {
			t.Fatalf("source %s: expected successful calls, got 0", name)
		}
	}
	// The storm source and the unpublished source must each have thrown 429s.
	if _, _, thr, _, _ := mocks["ensembl"].counts(); thr == 0 {
		t.Fatal("ensembl storm must have thrown 429s")
	}
	if _, _, thr, _, _ := mocks["uniprot"].counts(); thr == 0 {
		t.Fatal("uniprot (no published limit) must have probed past its hidden ceiling")
	}
	if testing.Verbose() {
		for _, name := range order {
			c, s, thr, f, mpeak := mocks[name].counts()
			gmu.Lock()
			gp := peakPerWindow(grantTimes[name], time.Second)
			gmu.Unlock()
			fmt.Printf("  %-8s calls=%-4d ok=%-4d 429=%-4d fail=%-2d grant-peak=%d mock-peak=%d\n", name, c, s, thr, f, gp, mpeak)
		}
	}
}
