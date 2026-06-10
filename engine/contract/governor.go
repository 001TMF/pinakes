package contract

// Governor is the upstream rate Governor — Provenir's #1 moat (PRD sections 8.1,
// 9.5; DECISIONS F7). It caps the aggregate call rate to each upstream source
// with per-tenant weighted-fair-queuing and a reserved slice for paid tiers, so
// a free user crawling NCBI cannot stall paying customers. On 429/outage it
// queues or serves cache stamped cache(stale) — never silently as fresh.
//
// This is a MINIMAL PLACEHOLDER so the Connector interface compiles and freezes
// now (it is passed to Retrieve). The full implementation — static budgets plus
// adaptive 429/Retry-After mode plus per-tenant fair-queuing — is authored in
// Stage 0B (DECISIONS F7; BUILD_ROADMAP Stage 0). The placeholder fixes only the
// shape the contract depends on: connectors acquire upstream call permits
// through it. Stage 0B may ADD methods/fields; the existing shape is frozen.
type Governor struct {
	// TenantID identifies the tenant whose weighted-fair share applies. The
	// engine sets it; connectors only read it.
	TenantID string

	// acquire is the permit-acquisition hook the engine installs. It is
	// unexported so connectors must call Acquire and cannot fabricate a Governor
	// that bypasses the budget. A nil acquire (zero-value Governor, used in
	// tests) grants permits immediately.
	acquire func(sourceID string, weight int) error
}

// NewGovernor constructs a Governor for tenant with the given permit-acquisition
// hook. The engine (Stage 0B) calls this; connectors never do. A nil acquire
// makes every Acquire succeed immediately, which is what unit tests want.
func NewGovernor(tenantID string, acquire func(sourceID string, weight int) error) *Governor {
	return &Governor{TenantID: tenantID, acquire: acquire}
}

// Acquire blocks until the tenant may make weight upstream call(s) to sourceID
// under the global per-source budget and the tenant's fair share, or returns an
// error if the budget cannot be satisfied (e.g. a hard outage with no cache
// fallback). Connectors MUST call Acquire before every upstream call in
// Retrieve. A zero-value/nil-hook Governor grants immediately.
func (g *Governor) Acquire(sourceID string, weight int) error {
	if g == nil || g.acquire == nil {
		return nil
	}
	return g.acquire(sourceID, weight)
}
