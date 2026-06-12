package contract

import (
	"errors"
	"fmt"
)

// Caller-facing query errors. These are categorically different from the
// resolver/verify REFUSAL sentinels (engine/resolver/errors.go): a refusal means
// the engine will not stand behind a result's determinism/completeness, whereas
// these mark a query the CALLER can fix. A connector returns one (wrapped with %w)
// from Plan/Retrieve when the caller's filters pass the generic catalog-schema
// validation but violate a SOURCE-SPECIFIC rule that schema cannot express.
var (
	// ErrUnsatisfiableQuery marks a well-formed query a source cannot satisfy as
	// posed — a missing required co-filter, an out-of-range parameter, or a
	// source-specific constraint (e.g. an Ensembl region search requires species AND
	// region together, with a bounded window). It is CALLER-fixable.
	//
	// Connectors wrap it with %w; idl.Translate maps it to CodeUnsatisfiableQuery
	// (HTTP 422), distinct from BOTH the pre-engine local-validation band
	// (BAD_ENUM/UNKNOWN_FIELD/INVALID_FILTER) and the engine-refusal/drift band. The
	// point is the status code an agent sees: a 4xx "fix your query" drives
	// self-correction, where the previous CodeInternal/500 read as "transient server
	// fault — retry", inviting an infinite retry loop on a permanently-bad query.
	ErrUnsatisfiableQuery = errors.New("query cannot be satisfied as posed")
)

// UnsatisfiableQuery marks a connector's caller-fixable error as an unsatisfiable
// query: it wraps err so it carries ErrUnsatisfiableQuery (→ idl
// CodeUnsatisfiableQuery → HTTP 422) while preserving err's own message and its
// errors.Is chain. Connectors MUST call this at every Plan/Retrieve return whose
// cause is a caller-fixable query problem — a missing required co-filter, a malformed
// id, an out-of-range or empty filter value — that the generic catalog-schema
// validation cannot express. Genuine internal faults (a marshal failure, a transport
// error) must NOT be wrapped: they remain CodeInternal/500.
//
// This is the single classification seam so the rule "every caller-fixable connector
// error is a 422, never a 500" is uniform across the connector fleet rather than a
// per-call-site %w that a new Plan branch can silently forget. Returns nil for nil.
func UnsatisfiableQuery(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w (%w)", err, ErrUnsatisfiableQuery)
}
