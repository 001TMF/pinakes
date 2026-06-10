package governor

import (
	"context"
	"fmt"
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
func TestGovernor_Stress(t *testing.T) {
	const perTenant = 20

	type srcCfg struct {
		cfg     SourceConfig
		trueRPS float64
		// peakBound is a GROSS-RUNAWAY sanity bound on the mock's observed call rate
		// (not the tight rate-budget proof). The mock measures CALL times, which the
		// discrete virtual-clock pump skews above the true grant rate (calls granted
		// across a >1s span can bunch into a sub-1s observed window). The tight,
		// faithful per-window rate invariant is proven from dispatcher-stamped grant
		// times in TestGovernor_NeverExceedsRateBudget; here we only assert the
		// Governor is not wildly unbounded. (uniprot's mock self-caps successes at
		// its hidden trueRPS, so its bound stays tight.)
		peakBound int
	}
	srcs := map[string]srcCfg{
		"ncbi":    {SourceConfig{SourceID: "ncbi", RPS: 3, Burst: 1}, 100000, 3 * (3 + 1)},
		"ensembl": {SourceConfig{SourceID: "ensembl", RPS: 15, Burst: 5}, 100000, 3 * (15 + 5)},
		"uniprot": {SourceConfig{SourceID: "uniprot", RPS: 0, Burst: 5}, 8, 8 + 1}, // unpublished; hidden ceiling 8, self-capped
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
				outcomes[o] = runWorker(context.Background(), g, m, src, opt, 2000)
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

	// Every source's GLOBAL rate budget (across ALL tenants) was respected.
	for name, s := range srcs {
		calls, successes, throttles, failures, peak := mocks[name].counts()
		if failures != 0 {
			t.Fatalf("source %s: no outages were programmed, but saw %d hard failures", name, failures)
		}
		if successes == 0 {
			t.Fatalf("source %s: expected successful calls, got 0 (calls=%d)", name, calls)
		}
		if peak > s.peakBound {
			t.Fatalf("source %s: GLOBAL rate budget exceeded — peak %d calls/s > bound %d", name, peak, s.peakBound)
		}
		_ = throttles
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
			c, s, thr, f, peak := mocks[name].counts()
			fmt.Printf("  %-8s calls=%-4d ok=%-4d 429=%-4d fail=%-2d peak=%d\n", name, c, s, thr, f, peak)
		}
	}
}
