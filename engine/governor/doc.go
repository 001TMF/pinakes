// Package governor implements Pinakes's upstream rate Governor — the engine's
// #1 moat and its trickiest concurrency component (DECISIONS F7). It caps the
// aggregate call rate to every upstream biological database, fairly shares that
// scarce budget across tenants, adapts to upstream pushback, and — crucially —
// never lets upstream pressure turn a correct, complete retrieval into a
// dropped or truncated one.
//
// # Why this is the moat
//
// The real scaling bottleneck in Pinakes is not compute or storage but the
// shared upstream rate budget: NCBI E-utilities allow ~3 rps (10 with a key),
// Ensembl REST ~15 rps, and some sources (UniProt) publish no hard rps at all.
// A single large "complete pagination" job can monopolize a per-source budget
// and stall every other tenant. The Governor is the one place
// that turns those raw provider ceilings into a fair, adaptive, outage-tolerant
// shared resource, so that:
//
//   - a free user crawling NCBI can never starve a paying customer (per-tenant
//     weighted-fair-queuing with a reserved slice for paid tiers);
//   - a 429 storm from a no-published-limit source backs the whole pool off and
//     lets work *finish*, instead of failing it (adaptive 429/Retry-After);
//   - interactive traffic jumps the queue ahead of batch crawls;
//   - a hard outage trips a circuit breaker and signals "serve cache stale"
//     rather than "fail fresh" (contract.ServedCacheStale).
//
// # Composition with the frozen contract (no edits to engine/contract)
//
// The frozen contract.Governor (engine/contract/governor.go) is the seam connectors
// depend on: a TenantID plus unexported permit-acquisition hooks. Connectors call
// (*contract.Governor).AcquireWithOutcome (the feedback-complete path) or the simple
// Acquire; they cannot fabricate a Governor that bypasses the budget.
//
// This package does NOT modify that frozen seam. The real Governor lives here as
// a distinct type, and (*Governor).Bind(tenant, tier, priority) ADAPTS it to the
// contract by producing a *contract.Governor (via contract.NewReportingGovernor)
// whose reporting closure routes into this Governor's per-source, per-tenant
// machinery and feeds the adaptive controller + breaker. That is the compose/adapt
// pattern the freeze policy mandates: build AGAINST the contract, extend it from
// the outside, never edit it (CONTRACTS.md A.2).
//
// # Concurrency model
//
// Every public method is safe for concurrent use by many goroutines and is
// designed to be -race clean. The design avoids a single global lock:
//
//   - One *sourceBudget per source. A background dispatcher goroutine per source
//     owns all scheduling decisions for that source; admission requests and
//     completions reach it over channels, so the hot path has no shared mutable
//     state requiring a caller-held lock.
//   - The token bucket, adaptive controller, and circuit breaker for a source are
//     mutated only by that source's dispatcher goroutine (single-writer), so they
//     need no internal locking against each other.
//   - Per-tenant accounting (in-flight counts, weighted-fair ordering) likewise
//     lives inside the dispatcher.
//
// The result is a system where correctness (fairness + completeness) is provable
// by reasoning about one goroutine per source, while throughput scales across
// sources and tenants.
package governor
