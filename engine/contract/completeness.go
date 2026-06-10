package contract

// Completeness is the result of the complete-or-fail invariant — the single
// most important correctness property in Provenir (PRD section 6.2; Build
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

// CompletenessState enumerates the three completeness classifications.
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
	default:
		return "unknown"
	}
}

// Valid reports whether c is a defined completeness state.
func (c CompletenessState) Valid() bool { return c <= PartialState }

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

// IsComplete reports whether the result asserts a reconciled, whole answer.
func (c Completeness) IsComplete() bool { return c.State == CompleteState }

// Reconciled reports whether the reconciled count equals the authoritative
// total. It is the predicate the resolver checks before emitting Complete; if it
// is false the engine must fail or downgrade, never emit Complete.
func (c Completeness) Reconciled() bool {
	return c.State == CompleteState && c.ReconciledCount == c.AuthoritativeCount
}
