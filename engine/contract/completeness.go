package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// Completeness is the result of the complete-or-fail invariant — the single
// most important correctness property in Pinakes (PRD section 6.2; Build
// Handoff invariant 3). An agent cannot eyeball a truncated result, so the
// engine must state, explicitly and honestly, whether the returned record set
// is the WHOLE answer.
//
// The hard rule lives here: the engine NEVER emits CompleteState without having
// reconciled the retrieved count against the source's authoritative total. If
// the counts differ, retrieval fails loudly (it does not return Complete). Where
// no trustworthy authoritative total exists, the result is downgraded to
// BestEffort WITH a reason — never silently presented as complete. A multi-
// source query in which one upstream fails is Partial, with a per-source
// breakdown and a resumable cursor (PRD section 9.6).
//
// Construct values only via NewComplete / NewBestEffort / NewPartial so the
// invariants cannot be bypassed.
type Completeness struct {
	// State is the completeness classification.
	State CompletenessState `json:"state" yaml:"state"`

	// ReconciledCount is the number of records actually retrieved. For
	// CompleteState it MUST equal AuthoritativeCount (that equality is the whole
	// point of reconciliation). For BestEffort/Partial it is the count returned.
	ReconciledCount int64 `json:"reconciled_count" yaml:"reconciled_count"`

	// AuthoritativeCount is the source's authoritative total, as reported by the
	// source (PRD section 6.2). It is meaningful only for CompleteState, where it
	// must equal ReconciledCount. Left zero/unused for BestEffort when no
	// trustworthy total exists.
	//
	// For FilteredState it carries a DIFFERENT, equally-trustworthy total: the exact
	// number of records that matched the query's local predicates, computed by
	// EXHAUSTIVELY scanning a COMPLETE, count-reconciled candidate set (see
	// FilteredState and NewFiltered). It is authoritative because it is derived
	// deterministically from a whole reconciled scan, not sampled — it is the honest
	// answer to "how many match", even though the upstream API cannot report it
	// server-side. ReconciledCount may be below it only when an output Limit
	// truncated the returned records.
	AuthoritativeCount int64 `json:"authoritative_count,omitempty" yaml:"authoritative_count,omitempty"`

	// Reason is the mandatory human-readable explanation for any non-complete
	// result: why no authoritative total exists (BestEffort), or which upstream
	// failed and how to resume (Partial). It MUST be non-empty for BestEffort and
	// Partial and is empty for Complete.
	Reason string `json:"reason,omitempty" yaml:"reason,omitempty"`

	// ResumeCursor is an opaque, resumable cursor for a Partial result so the
	// caller can continue the failed portion (PRD section 9.6). Empty otherwise.
	ResumeCursor string `json:"resume_cursor,omitempty" yaml:"resume_cursor,omitempty"`

	// PerSource is the per-source breakdown for a multi-source query. It is
	// populated for Partial (and may be populated for Complete over multiple
	// sources) so the caller sees exactly which upstreams succeeded.
	PerSource []SourceCompleteness `json:"per_source,omitempty" yaml:"per_source,omitempty"`
}

// SourceCompleteness is the completeness of one upstream within a multi-source
// query.
type SourceCompleteness struct {
	SourceID           string            `json:"source_id" yaml:"source_id"`
	State              CompletenessState `json:"state" yaml:"state"`
	ReconciledCount    int64             `json:"reconciled_count" yaml:"reconciled_count"`
	AuthoritativeCount int64             `json:"authoritative_count,omitempty" yaml:"authoritative_count,omitempty"`
	Reason             string            `json:"reason,omitempty" yaml:"reason,omitempty"`
}

// CompletenessState enumerates the completeness classifications.
type CompletenessState uint8

const (
	// CompleteState means the retrieved count was reconciled against the source's
	// authoritative total and they MATCH. This is the only state that asserts the
	// whole answer was returned, and the engine may emit it only after a
	// successful count reconciliation (PRD section 6.2).
	CompleteState CompletenessState = iota

	// BestEffortState means no trustworthy authoritative total exists for the
	// query, so completeness cannot be proven. The result carries a Reason. It is
	// NOT a failure and NOT a silent truncation — it is an honest downgrade.
	BestEffortState

	// PartialState means at least one upstream in a multi-source query failed.
	// The default join policy is fail-closed; Partial is the first-class state
	// for the survivable case, carrying a per-source breakdown and a resumable
	// cursor (PRD section 9.6).
	PartialState

	// FilteredState means the result is the EXHAUSTIVE, deterministic subset of a
	// COMPLETE, count-reconciled candidate set that matched the query's local
	// predicates — predicates the upstream API cannot evaluate server-side (e.g. a
	// sequence-length bound, an ambiguous-character ceiling, a collection-date
	// range), so the engine retrieves the whole reconciled candidate set and applies
	// them locally.
	//
	// It is strictly stronger than BestEffort: there is no sampling and no
	// truncation of the scan — every candidate was examined, so the match count is
	// EXACT and the selection is REPRODUCIBLE (the same inputs yield the same set).
	// It is distinct from CompleteState because the returned count is not an
	// upstream-reported authoritative total; ReconciledCount is the number of
	// matching records returned and AuthoritativeCount is the exact match count
	// (they differ only when an output Limit truncated the returned records). A
	// non-empty Reason records the candidate scope and the predicates applied.
	//
	// Like a limited result, a FilteredState set is served live and is not (yet)
	// content-addressed as a reproducible snapshot, because the upstream "snapshot
	// => reconciled-complete" invariant the Verify path trusts must stay untouched;
	// the determinism is real but is re-derived by re-running, not by snapshot pin.
	FilteredState
)

// String returns the canonical token for the state.
func (c CompletenessState) String() string {
	switch c {
	case CompleteState:
		return "complete"
	case BestEffortState:
		return "best_effort"
	case PartialState:
		return "partial"
	case FilteredState:
		return "filtered"
	default:
		return "unknown"
	}
}

// Valid reports whether c is a defined completeness state.
func (c CompletenessState) Valid() bool { return c <= FilteredState }

// stateFromToken maps a canonical token back to its state, the inverse of String
// over the defined states. ok is false for an unknown token.
func stateFromToken(s string) (CompletenessState, bool) {
	switch s {
	case "complete":
		return CompleteState, true
	case "best_effort":
		return BestEffortState, true
	case "partial":
		return PartialState, true
	case "filtered":
		return FilteredState, true
	default:
		return 0, false
	}
}

// MarshalJSON emits the state as its canonical string token (e.g. "complete"),
// matching the published manifest JSON schema (schema/manifest.schema.json),
// rather than the raw uint8 ordinal. The manifest is a JSON wire contract and is
// never content-addressed, so the token encoding affects only the wire form, not
// any snapshot hash.
func (c CompletenessState) MarshalJSON() ([]byte, error) {
	if !c.Valid() {
		return nil, fmt.Errorf("contract: cannot marshal invalid completeness state %d", uint8(c))
	}
	return []byte(strconv.Quote(c.String())), nil
}

// UnmarshalJSON accepts the canonical string token AND, for backward
// compatibility with manifests written before the token encoding, a bare integer
// ordinal. An unknown token or out-of-range ordinal is rejected.
func (c *CompletenessState) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		st, ok := stateFromToken(s)
		if !ok {
			return fmt.Errorf("contract: unknown completeness state %q", s)
		}
		*c = st
		return nil
	}
	var n uint8
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return fmt.Errorf("contract: completeness state must be a token string or an integer ordinal: %w", err)
	}
	st := CompletenessState(n)
	if !st.Valid() {
		return fmt.Errorf("contract: completeness state ordinal %d out of range", n)
	}
	*c = st
	return nil
}

// NewComplete constructs a Complete result. It is the caller's responsibility
// (the resolver) to have reconciled count against authoritative BEFORE calling
// this; the function enforces the equality invariant and panics on violation so
// a false complete:true can never be constructed. PerSource is optional.
func NewComplete(count, authoritative int64, perSource ...SourceCompleteness) Completeness {
	if count != authoritative {
		panic("contract: NewComplete called with count != authoritative — complete-or-fail invariant violated")
	}
	return Completeness{
		State:              CompleteState,
		ReconciledCount:    count,
		AuthoritativeCount: authoritative,
		PerSource:          perSource,
	}
}

// NewBestEffort constructs a BestEffort result. reason MUST be non-empty: it
// records why no authoritative total exists (PRD section 6.2).
func NewBestEffort(count int64, reason string) Completeness {
	if reason == "" {
		panic("contract: NewBestEffort requires a non-empty reason")
	}
	return Completeness{State: BestEffortState, ReconciledCount: count, Reason: reason}
}

// NewPartial constructs a Partial result for a multi-source query where at least
// one upstream failed. reason MUST be non-empty; resumeCursor and perSource let
// the caller continue and see the breakdown (PRD section 9.6).
func NewPartial(count int64, reason, resumeCursor string, perSource ...SourceCompleteness) Completeness {
	if reason == "" {
		panic("contract: NewPartial requires a non-empty reason")
	}
	return Completeness{
		State:           PartialState,
		ReconciledCount: count,
		Reason:          reason,
		ResumeCursor:    resumeCursor,
		PerSource:       perSource,
	}
}

// NewFiltered constructs a Filtered result: the exhaustive, deterministic subset
// of a COMPLETE, count-reconciled candidate set that matched the query's local
// predicates (see FilteredState). matched is the EXACT number of records that
// matched (the whole candidate set was scanned, so it is not a sample); returned
// is how many of those are carried in the result (below matched only when an
// output Limit truncated them). reason MUST be non-empty and SHOULD name the
// candidate scope and the predicates applied. It panics on an impossible shape
// (negative counts, returned > matched, or an empty reason) so a Filtered result
// can only describe a real exhaustive scan.
func NewFiltered(matched, returned int64, reason string) Completeness {
	if reason == "" {
		panic("contract: NewFiltered requires a non-empty reason")
	}
	if matched < 0 || returned < 0 {
		panic("contract: NewFiltered counts must be non-negative")
	}
	if returned > matched {
		panic("contract: NewFiltered called with returned > matched — a filtered result cannot return more than it matched")
	}
	return Completeness{
		State:              FilteredState,
		ReconciledCount:    returned,
		AuthoritativeCount: matched,
		Reason:             reason,
	}
}

// IsComplete reports whether the result asserts a reconciled, whole answer.
func (c Completeness) IsComplete() bool { return c.State == CompleteState }

// IsExact reports whether the result carries an exact, trustworthy answer count:
// a reconciled-complete upstream total (CompleteState) or an exhaustive local
// match count over a complete reconciled candidate scan (FilteredState). It is
// false for BestEffort/Partial, where the count is not a proven total. Callers
// that only need a verified count (not a proven whole record set) can trust the
// count when IsExact is true.
func (c Completeness) IsExact() bool {
	return c.State == CompleteState || c.State == FilteredState
}

// Reconciled reports whether the reconciled count equals the authoritative
// total. It is the predicate the resolver checks before emitting Complete; if it
// is false the engine must fail or downgrade, never emit Complete.
func (c Completeness) Reconciled() bool {
	return c.State == CompleteState && c.ReconciledCount == c.AuthoritativeCount
}
