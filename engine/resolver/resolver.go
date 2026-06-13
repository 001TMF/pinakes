package resolver

import (
	"context"
	"errors"
	"fmt"

	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/idgraph"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// Source is one registry entry: the connector plus the per-source metadata the
// resolver needs that the frozen contract.Connector interface does NOT expose
// (maturity, license, connector-spec version). The wiring layer (which loads the
// declarative connectors.Spec) builds these and hands them to NewResolver, so the
// engine core never imports the connectors package.
type Source struct {
	// ID is the source/connector id; it MUST equal the key it is registered under
	// and the SourceID the connector stamps on its RecordSet.
	ID string

	// Connector is the frozen plugin implementing Plan/Retrieve/Normalize/
	// FilterSemantics.
	Connector contract.Connector

	// Maturity is the declared integration maturity (from the connector spec). It
	// gates whether determinism is claimable at all (L2+).
	Maturity contract.MaturityLevel

	// License is the per-source license declaration (from the connector spec). Its
	// Snapshot flag and posture gate whether the resolver may materialize a
	// snapshot for this source.
	License contract.License

	// ConnectorSpecVersion is the version of the connector spec/plugin. It is
	// pinned into the manifest and re-checked at Verify so a manifest is only
	// verified against the exact connector code it was built with.
	ConnectorSpecVersion string
}

// Resolver composes the frozen engine layers into the Resolve/Verify pipeline. It
// holds only injected dependencies (no globals) and is safe for concurrent use:
// it never mutates its own state after construction, and the snapshot store
// serializes its own writes.
type Resolver struct {
	sources       map[string]Source
	gov           *contract.Governor
	store         *snapshot.Store
	graph         *idgraph.Graph
	engineVersion string
}

// NewResolver constructs a Resolver. sources is keyed by source id; gov is the
// contract Governor connectors acquire permits through (a zero/nil-hook Governor
// grants immediately, which is what unit tests use); store is the content-
// addressed snapshot store; graph is the versioned identifier graph (may be nil
// if no query uses as-of identifier resolution); engineVersion is stamped into
// every manifest and re-checked at Verify.
//
// The sources map is defensively copied so a later mutation by the caller cannot
// change resolution behavior under a manifest.
func NewResolver(sources map[string]Source, gov *contract.Governor, store *snapshot.Store, graph *idgraph.Graph, engineVersion string) *Resolver {
	cp := make(map[string]Source, len(sources))
	for k, v := range sources {
		cp[k] = v
	}
	return &Resolver{
		sources:       cp,
		gov:           gov,
		store:         store,
		graph:         graph,
		engineVersion: engineVersion,
	}
}

// resolved is the internal product of a serving path, before manifest assembly.
type resolved struct {
	records      contract.NormalizedRecords
	completeness contract.Completeness
	servedFrom   contract.ServedFrom
	// snapVersion is the per-source SnapshotVersion to pin in the manifest: the
	// concrete content hash for a materialized/pinned result, or "" / "latest" for
	// a live result.
	snapVersion   string
	sourceVersion string
	// queryOut is the query as recorded in the manifest. For a materialized result
	// it carries the concrete snapshot pin (not "latest"/empty) so the manifest is
	// re-issuable and honestly reproducible.
	queryOut    contract.NormalizedQuery
	logicalHash string
}

// Resolve executes the query -> plan -> retrieve -> normalize -> resolve-ids ->
// hash -> (materialize) -> manifest pipeline and returns the normalized records
// and a manifest whose Reproducible flag was set by the contract authority.
//
// Serving mode is decided by the query's SnapshotVersion:
//
//   - a concrete pin (not "" / "latest"): served from the pinned snapshot in the
//     store (deterministic; ErrSnapshotNotFound if absent);
//   - "latest": served live, explicitly non-reproducible (no materialization);
//   - "" (default): retrieved fresh and MATERIALIZED into a content-addressed
//     snapshot when the result is determinism-capable, otherwise served live.
func (r *Resolver) Resolve(ctx context.Context, q contract.NormalizedQuery) (*contract.NormalizedRecords, *contract.Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	src, ok := r.sources[q.SourceID]
	if !ok {
		return nil, nil, fmt.Errorf("%w: %q", ErrUnknownSource, q.SourceID)
	}

	var (
		res resolved
		err error
	)
	switch {
	case q.SnapshotVersion != "" && q.SnapshotVersion != reservedLatest:
		res, err = r.servePinned(ctx, q, src, q.SnapshotVersion)
	default:
		res, err = r.serveFresh(ctx, q, src, q.SnapshotVersion == reservedLatest)
	}
	if err != nil {
		return nil, nil, err
	}

	m := r.assembleManifest(src, res)
	m.SetReproducible()
	return &res.records, m, nil
}

// reservedLatest mirrors the contract's reserved, non-reproducible snapshot pin.
const reservedLatest = "latest"

// checkedNormalize calls the connector's Normalize and enforces the RECORD-COUNT-
// PRESERVING invariant: Normalize MUST emit exactly one normalized record per raw
// record. The Completeness the resolver builds (and the manifest carries) reflects
// the count of records actually retrieved/reconciled; the logical-record hash and
// the delivered records are over the NORMALIZED set. If Normalize changed the
// count, the manifest would carry a count that does not match what was hashed and
// delivered — a silent complete-or-fail violation. So we refuse LOUDLY here.
//
// A connector that legitimately needs to drop records MUST filter them in
// Retrieve, where the drop is reconciled against the source's authoritative total
// (so Completeness stays honest) — NEVER in Normalize, which is a pure 1:1
// source-record -> canonical-record mapping.
func checkedNormalize(c contract.Connector, sourceID string, rs contract.RecordSet) (contract.NormalizedRecords, error) {
	nr, err := c.Normalize(rs)
	if err != nil {
		return contract.NormalizedRecords{}, fmt.Errorf("resolver: normalize %q: %w", sourceID, err)
	}
	if len(nr.Records) != len(rs.Records) {
		return contract.NormalizedRecords{}, fmt.Errorf(
			"resolver: normalize %q changed record count (raw=%d normalized=%d): Normalize MUST be record-count-preserving; a connector that drops records must filter in Retrieve where the drop is reconciled against the authoritative total",
			sourceID, len(rs.Records), len(nr.Records))
	}
	return nr, nil
}

// serveFresh retrieves from upstream through the Governor and either materializes
// a reproducible snapshot (when determinism-capable and not forced live) or
// serves the result live and non-reproducible.
func (r *Resolver) serveFresh(ctx context.Context, q contract.NormalizedQuery, src Source, forceLive bool) (resolved, error) {
	plan, err := src.Connector.Plan(q)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: plan %q: %w", q.SourceID, err)
	}
	if err := ctx.Err(); err != nil {
		return resolved{}, err
	}
	rs, completeness, err := src.Connector.Retrieve(plan, r.gov)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: retrieve %q: %w", q.SourceID, err)
	}
	if err := ctx.Err(); err != nil {
		return resolved{}, err
	}

	// Seam check: the connector must stamp its own source id on the RecordSet.
	// writeSnapshot keys the snapshot by rs.SourceID while the manifest records
	// src.ID; a mismatch would materialize/attribute records under the wrong
	// source's maturity/license provenance. Refuse loudly (defense at the seam).
	if rs.SourceID != src.ID {
		return resolved{}, fmt.Errorf("resolver: connector for %q stamped RecordSet.SourceID=%q (must equal the registered source id)", src.ID, rs.SourceID)
	}
	// Complete-or-fail LOUDLY: the engine refuses a connector's false Complete
	// rather than trust it. NewComplete enforces count==authoritative, but a
	// connector could hand-build a Completeness{State: Complete} with mismatched
	// counts; such a result is not actually complete, so reject it.
	if completeness.State == contract.CompleteState && !completeness.Reconciled() {
		return resolved{}, fmt.Errorf("resolver: %q returned an invalid Complete: reconciled=%d != authoritative=%d (a Complete result must reconcile)", src.ID, completeness.ReconciledCount, completeness.AuthoritativeCount)
	}

	// Limit hard ceiling. A positive q.Limit caps the number of records this fresh
	// retrieval may normalize/hash/store/serve. Enforced HERE — after the false-
	// Complete guard above and BEFORE the `capable` gate below — so the downgrade it
	// performs flows naturally through that gate.
	//
	// When the ceiling is actually hit (q.Limit > 0 AND it is below the retrieved
	// count), we:
	//
	//   1. truncate the RAW RecordSet to the FIRST q.Limit records. The connector's
	//      determinism contract (engine/contract/doc.go, invariant 3: IMPOSED
	//      DETERMINISTIC SORT) guarantees Retrieve emits records in a reproducible
	//      order, so "the first q.Limit in that emitted order" is itself reproducible
	//      across runs — this is the load-bearing reason a truncated set is still
	//      byte-stable. We also clamp the start/end reconciliation counts so the raw
	//      set we serialize/normalize is internally consistent with its own length.
	//   2. DOWNGRADE completeness to BestEffort. A truncated answer is NOT the whole
	//      answer, so it must never be presented as Complete (the complete-or-fail
	//      invariant). The downgrade is what makes the result honest.
	//
	// Because the result is now BestEffort, completeness.IsComplete() below is false,
	// so the `capable` gate fails and the result is served LIVE / non-reproducible:
	// NO snapshot is ever materialized for a truncated set. THIS is what keeps the
	// determinism spine intact — a truncated set is never content-addressed, so
	// servePinned/rederive/Verify never observe a truncated snapshot and the
	// "snapshot => Complete" invariant they trust is untouched.
	//
	// When the ceiling is NOT hit (q.Limit == 0, i.e. unbounded, OR q.Limit >=
	// len(rs.Records)) this is a NO-OP: a genuinely-Complete set within the limit
	// keeps its Complete completeness and still materializes a reproducible snapshot,
	// exactly as before this change.
	if total := int64(len(rs.Records)); q.Limit > 0 && total > q.Limit {
		rs.Records = rs.Records[:q.Limit]
		rs.RetrievalStartCount = q.Limit
		rs.RetrievalEndCount = q.Limit
		completeness = contract.NewBestEffort(q.Limit,
			fmt.Sprintf("limited to %d of %d records by query.Limit (a bounded result is not the whole answer, so it is best-effort and non-reproducible)", q.Limit, total))
	}

	capable := !forceLive &&
		src.Maturity.DeterminismClaimable() &&
		completeness.IsComplete() &&
		materializable(src.License)

	if !capable {
		// Live, non-reproducible serve: normalize the fresh RecordSet directly.
		nr, err := checkedNormalize(src.Connector, q.SourceID, rs)
		if err != nil {
			return resolved{}, err
		}
		r.stampGraph(&nr, q)
		hash, err := canon.Hash(nr)
		if err != nil {
			return resolved{}, fmt.Errorf("resolver: hash %q: %w", q.SourceID, err)
		}
		return resolved{
			records:       nr,
			completeness:  completeness,
			servedFrom:    contract.Live(rs.SourceVersion),
			snapVersion:   q.SnapshotVersion, // "" or "latest": non-reproducible
			sourceVersion: rs.SourceVersion,
			queryOut:      q,
			logicalHash:   hash,
		}, nil
	}

	// Materialize: content-address the RAW RecordSet, then normalize the
	// round-tripped form so the hash matches what Verify will re-derive from the
	// store byte-for-byte.
	payload, err := recordSetToJSON(rs)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: serialize record set %q: %w", q.SourceID, err)
	}
	version := canon.HashBytes(payload)

	roundTripped, err := jsonToRecordSet(payload)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: round-trip record set %q: %w", q.SourceID, err)
	}
	// The content-addressed round-trip (recordSetToJSON -> jsonToRecordSet) MUST be
	// a perfect inverse; a count drop here would corrupt the materialized snapshot
	// while the manifest carries the original count. Assert it loudly.
	if len(roundTripped.Records) != len(rs.Records) {
		return resolved{}, fmt.Errorf("resolver: record-set round-trip %q dropped records (original=%d round-tripped=%d)", q.SourceID, len(rs.Records), len(roundTripped.Records))
	}
	nr, err := checkedNormalize(src.Connector, q.SourceID, roundTripped)
	if err != nil {
		return resolved{}, err
	}
	r.stampGraph(&nr, q)
	hash, err := canon.Hash(nr)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: hash %q: %w", q.SourceID, err)
	}

	if err := r.writeSnapshot(version, payload, rs.SourceID, rs.SourceVersion); err != nil {
		return resolved{}, fmt.Errorf("resolver: materialize snapshot %q: %w", q.SourceID, err)
	}

	qOut := q
	qOut.SnapshotVersion = version // the result is pinned to the concrete snapshot
	return resolved{
		records:       nr,
		completeness:  completeness,
		servedFrom:    contract.NewSnapshot(version, rs.SourceVersion),
		snapVersion:   version,
		sourceVersion: rs.SourceVersion,
		queryOut:      qOut,
		logicalHash:   hash,
	}, nil
}

// servePinned serves (or re-derives) a result pinned to a concrete snapshot: it
// reads the RAW RecordSet from the content-addressed store (no upstream call, so
// it is deterministic regardless of source drift), normalizes the round-tripped
// form, and stamps a snapshot-served, determinism-claimable result. The serving
// query is canonicalized to pin snapshotVersion, so the produced manifest's query
// is internally consistent with its source pin.
//
// A snapshot is only ever materialized for a Complete retrieval (see serveFresh),
// so a pinned read is Complete by that invariant. This is the SHARED core used by
// both Resolve's pinned path and Verify's re-derivation, so a manifest verifies
// against exactly the construction that produced it.
//
// query.Limit is deliberately NOT applied here. Limit is a FRESH-retrieval ceiling
// (enforced in serveFresh) that bounds what is normalized/hashed/stored; a pinned
// snapshot is an immutable, exact, Complete artifact and truncating it would change
// its hash and break reproduction. Crucially, because serveFresh only ever
// materializes a NON-truncated Complete set, any materialized snapshot's stored
// query had Limit >= the set size — so the ceiling was never actually hit for a
// pinned read, and ignoring Limit here reproduces the same Complete result.
// Verify reconstructs from the manifest's stored query and re-runs THIS path, so it
// stays consistent for the same reason.
func (r *Resolver) servePinned(ctx context.Context, q contract.NormalizedQuery, src Source, snapshotVersion string) (resolved, error) {
	rs, err := r.loadSnapshot(snapshotVersion)
	if err != nil {
		return resolved{}, err
	}
	if err := ctx.Err(); err != nil {
		return resolved{}, err
	}
	// Seam check: a content-addressed snapshot version could be ANY source's bytes.
	// Refuse a pinned snapshot whose stamped SourceID does not match the queried
	// source, or its records would be normalized by the wrong connector and carry
	// the wrong source provenance (the manifest records src.ID).
	if rs.SourceID != src.ID {
		return resolved{}, fmt.Errorf("resolver: pinned snapshot %q belongs to source %q, not the queried source %q", snapshotVersion, rs.SourceID, src.ID)
	}
	nr, err := checkedNormalize(src.Connector, q.SourceID, rs)
	if err != nil {
		return resolved{}, err
	}
	r.stampGraph(&nr, q)
	hash, err := canon.Hash(nr)
	if err != nil {
		return resolved{}, fmt.Errorf("resolver: hash %q: %w", q.SourceID, err)
	}
	qOut := q
	qOut.SnapshotVersion = snapshotVersion
	// Build Completeness from the DELIVERED normalized count. checkedNormalize
	// guarantees len(nr.Records) == len(rs.Records), so this equals the raw count
	// while honestly reflecting what was hashed and served.
	n := int64(len(nr.Records))
	return resolved{
		records:       nr,
		completeness:  contract.NewComplete(n, n),
		servedFrom:    contract.NewSnapshot(snapshotVersion, rs.SourceVersion),
		snapVersion:   snapshotVersion,
		sourceVersion: rs.SourceVersion,
		queryOut:      qOut,
		logicalHash:   hash,
	}, nil
}

// rederive reconstructs the canonical (expected) manifest for a pinned manifest
// from TRUSTED inputs only — the pinned RAW snapshot bytes, the registered Source
// (connector, maturity, license, spec version), and this engine — using the SAME
// assembly path Resolve uses. Verify compares the result field-by-field to the
// presented manifest; equality proves the manifest is authentic and reproduces.
//
// The query is taken from the presented manifest (it is the recorded request),
// but re-pinned to the source's snapshot version so the expected manifest is
// internally canonical regardless of any query-pin tampering.
func (r *Resolver) rederive(ctx context.Context, m *contract.Manifest, src Source, snapshotVersion string) (*contract.Manifest, error) {
	res, err := r.servePinned(ctx, m.Query, src, snapshotVersion)
	if err != nil {
		return nil, err
	}
	expected := r.assembleManifest(src, res)
	expected.SetReproducible()
	return expected, nil
}

// assembleManifest sources every manifest field explicitly from the resolved
// result, the source registry entry, and the engine. It does NOT set the
// Reproducible flag — the caller invokes SetReproducible, the sole authority.
func (r *Resolver) assembleManifest(src Source, res resolved) *contract.Manifest {
	return &contract.Manifest{
		ManifestSchemaVersion: contract.ManifestSchemaVersion,
		EngineVersion:         r.engineVersion,
		ConnectorSpecVersion:  src.ConnectorSpecVersion,
		FilterLogicHash:       src.Connector.FilterSemantics().Hash,
		SerializerCodec:       contract.DefaultSerializerCodec(canon.SerializerVersion),
		Query:                 res.queryOut,
		// SINGLE-SOURCE INVARIANT — keep in LOCKSTEP with Verify. The resolver serves
		// exactly one source per query today, so this is always a one-element slice.
		// If a future multi-source join makes assembleManifest emit MORE than one
		// SourceProvenance, the multi-source path in Verify MUST be implemented in the
		// SAME change: Verify currently refuses any >1-source manifest with
		// ErrMultiSourceUnsupported (verify.go, refusal step 4) precisely so a
		// multi-source manifest can never be produced here and then silently "verify"
		// against only its first source. Multi-source verification needs per-source
		// FilterLogicHash/spec/schema checks and multi-snapshot re-derivation; do not
		// emit a multi-source manifest until that exists (and do not remove the
		// verify.go refusal before it does).
		Sources: []contract.SourceProvenance{{
			SourceID:        src.ID,
			Maturity:        src.Maturity,
			SnapshotVersion: res.snapVersion,
			SourceVersion:   res.sourceVersion,
			License:         src.License,
		}},
		LogicalRecordHash: res.logicalHash,
		SchemaVersion:     res.records.SchemaVersion,
		Completeness:      res.completeness,
		ServedFrom:        res.servedFrom,
		Provenance:        res.records.Provenance,
	}
}

// materializable reports whether a source's license permits CREATING and SERVING
// a reproducible, content-addressed snapshot of its data. It is the license gate
// on determinism: a result may only be materialized (and thus only ever claim
// reproducibility) when the license authoritatively permits snapshot-and-serve.
//
// It requires the raw redistribute AND snapshot permissions (the source-of-truth
// flags the posture is derived from, checked directly so a hand-built or
// inconsistent License cannot bypass them) AND a HostServe posture. Every other
// posture is excluded at this stage:
//
//   - IndexProxy: redirect/proxy-only (prefer-redirect-not-cache) — never
//     snapshotted-and-served.
//   - CopyleftIsolated: may be served, but only from the isolated-namespace fence
//     (gated on a counsel ruling). Until that fence exists, conservatively NOT
//     materialized.
//   - GatedPassThrough: never re-served.
//
// This is intentionally conservative: it is always safe to serve such a result
// live and stamp it reproducible:false; it is never safe to over-claim.
func materializable(l contract.License) bool {
	return l.Redistribute && l.Snapshot && l.Posture == contract.HostServe
}

// stampGraph records the identifier-graph version in the set-level provenance
// when the query opts into as-of identifier resolution. Record-level idgraph edge
// resolution (rewriting fields / surfacing ambiguities for the `resolve` verb) is
// deferred to a later milestone; stamping the version is enough for the manifest
// to pin the graph and for Verify to detect graph drift. The stamp does not affect the
// logical-record hash (canon hashes per-record fields, not set-level provenance),
// so Verify re-derives the same hash whether or not the graph is consulted.
func (r *Resolver) stampGraph(nr *contract.NormalizedRecords, q contract.NormalizedQuery) {
	if q.AsOfSnapshot && r.graph != nil {
		nr.Provenance.IdentifierGraphVersion = r.graph.Version()
	}
}

// writeSnapshot materializes payload under the content-addressed version label.
// Because the label IS the content hash, an ErrVersionExists is success: the
// identical bytes are already stored (content-addressed idempotency).
func (r *Resolver) writeSnapshot(version string, payload []byte, sourceID, sourceVersion string) error {
	_, err := r.store.WriteSnapshot(payload, snapshot.WriteOptions{
		Version:       version,
		SourceID:      sourceID,
		SourceVersion: sourceVersion,
	}, nil)
	if err != nil && !errors.Is(err, snapshot.ErrVersionExists) {
		return err
	}
	return nil
}

// loadSnapshot reads and decodes the RAW RecordSet pinned at version. A missing
// version maps to ErrSnapshotNotFound; a corrupted store surfaces the store's
// ErrCorrupt unchanged (wrapped), never a silent empty result.
func (r *Resolver) loadSnapshot(version string) (contract.RecordSet, error) {
	payload, err := r.store.ReadSnapshot(version, nil)
	if err != nil {
		if errors.Is(err, snapshot.ErrVersionNotFound) {
			return contract.RecordSet{}, fmt.Errorf("%w: %q", ErrSnapshotNotFound, version)
		}
		return contract.RecordSet{}, fmt.Errorf("resolver: load snapshot %q: %w", version, err)
	}
	return jsonToRecordSet(payload)
}
