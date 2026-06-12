package resolver

import (
	"context"
	"fmt"

	"github.com/pinakes/pinakes/engine/contract"
)

// Estimate is the dry-run path for the `estimate` verb (PRD section 9.2): it
// resolves the query's source and returns the connector's Plan — including its
// EstimatedRecords / EstimatedBytes / EstimatedSourceCalls — WITHOUT retrieving,
// normalizing, hashing, or materializing a snapshot. It is purely a planning
// projection: no upstream call beyond what the connector's Plan itself performs,
// and no write to the snapshot store.
//
// Source resolution mirrors Resolve exactly: the query's SourceID is looked up in
// the same registry, and an unknown source surfaces the SAME ErrUnknownSource
// sentinel (wrapped with the offending id) so the estimate path refuses an
// unregistered source identically to the serving path.
//
// The returned Plan's estimates are advisory only and, per the contract, never
// substitute for count reconciliation on an actual Resolve.
func (r *Resolver) Estimate(ctx context.Context, q contract.NormalizedQuery) (contract.Plan, error) {
	if err := ctx.Err(); err != nil {
		return contract.Plan{}, err
	}
	src, ok := r.sources[q.SourceID]
	if !ok {
		return contract.Plan{}, fmt.Errorf("%w: %q", ErrUnknownSource, q.SourceID)
	}
	plan, err := src.Connector.Plan(q)
	if err != nil {
		return contract.Plan{}, fmt.Errorf("resolver: plan %q: %w", q.SourceID, err)
	}
	return plan, nil
}
