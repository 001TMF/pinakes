package idgraph

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	"github.com/pinakes/pinakes/engine/canon"
	"github.com/pinakes/pinakes/engine/contract"
	"golang.org/x/text/unicode/norm"
)

// VersionPrefix prefixes a graph's content-addressed version string.
const VersionPrefix = "idgraph:"

// Sentinel errors. Use errors.Is against these.
var (
	// ErrInvalidEdge is returned when an edge is structurally invalid (empty
	// required field, confidence out of [0,1], or a malformed/inverted validity
	// window). Building fails loudly rather than silently dropping bad data.
	ErrInvalidEdge = errors.New("idgraph: invalid edge")

	// ErrConflictingEdge is returned when two edges share the same
	// (from, to, source, source-version) key but disagree on confidence or
	// validity window — the same source release cannot assert the same mapping two
	// different ways. This is a data error, surfaced, never reconciled silently.
	ErrConflictingEdge = errors.New("idgraph: conflicting edges for the same source-version mapping")

	// ErrInvalidPolicy is returned when an AuthorityPolicy is unusable, e.g.
	// AllowConflict=false with an empty Rank (no basis to pick a single winner).
	ErrInvalidPolicy = errors.New("idgraph: invalid authority policy")

	// ErrInvalidDate is returned for a validity-window or registry date that is not
	// a canonical ISO-8601 calendar date ("YYYY-MM-DD").
	ErrInvalidDate = errors.New("idgraph: date must be ISO-8601 YYYY-MM-DD")

	// ErrVersionMismatch is returned by Load when the recomputed content hash does
	// not match the stored version — the persisted graph was tampered with or
	// corrupted.
	ErrVersionMismatch = errors.New("idgraph: recomputed version does not match stored version")
)

// Edge is one directed identifier-mapping assertion: (FromNamespace, FromID) maps
// to (ToNamespace, ToID), asserted by Source at SourceVersion with a Confidence in
// [0,1], valid over the optional [ValidFrom, ValidUntil] window (ISO-8601 dates;
// empty bounds are unbounded).
type Edge struct {
	FromNamespace string  `json:"from_namespace"`
	FromID        string  `json:"from_id"`
	ToNamespace   string  `json:"to_namespace"`
	ToID          string  `json:"to_id"`
	Source        string  `json:"source"`
	SourceVersion string  `json:"source_version"`
	Confidence    float64 `json:"confidence"`
	ValidFrom     string  `json:"valid_from,omitempty"`
	ValidUntil    string  `json:"valid_until,omitempty"`
}

// Pair is a (from, to) namespace pair, used to key authority policies and the
// resolution index.
type Pair struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// AuthorityPolicy decides, for one namespace pair, how conflicting candidate
// mappings are ordered and whether all are surfaced (DECISIONS F10).
type AuthorityPolicy struct {
	// Rank lists source ids in priority order, highest authority first. A source
	// not in Rank sorts after all ranked sources (then by the lexicographic
	// tiebreak). An empty Rank means all sources are equal priority.
	Rank []string `json:"rank,omitempty"`
	// AllowConflict, when true (the default), surfaces the full candidate set as a
	// contract.Ambiguity. When false, only the single winner is returned — which
	// requires a non-empty Rank to be meaningful (enforced at Build).
	AllowConflict bool `json:"allow_conflict"`
}

// VersionRegistry maps a source-version string (e.g. "ensembl@112") to its
// canonical ISO-8601 release date. It is reproducibility metadata pinned into the
// graph's content hash; the resolver uses it to derive an as-of date from a
// snapshot's per-source version pins (that derivation lives in the resolver, not
// here).
type VersionRegistry map[string]string

// DefaultPolicy is the policy applied to any namespace pair with no explicit
// policy: surface all candidates, no source ranking.
var DefaultPolicy = AuthorityPolicy{AllowConflict: true}

// Graph is an immutable, content-addressed identifier graph. Build it with Build;
// it is never mutated afterward (no exported setters), which is what makes its
// Version a stable reproducibility anchor.
type Graph struct {
	edges    []Edge
	policies map[Pair]AuthorityPolicy
	registry VersionRegistry
	index    map[Pair]map[string][]int // (from,to) -> fromID -> sorted edge indices
	version  string
}

// Resolution is the result of resolving one identifier toward a target namespace.
type Resolution struct {
	// Candidates are the surviving mappings, in authority total order (best first).
	// Empty if nothing maps.
	Candidates []contract.AmbiguityCandidate
	// ResolvedBy is the source of the winning (first) candidate, or "" if none.
	ResolvedBy string
	// Ambiguous reports whether more than one DISTINCT target value survived — the
	// signal that this resolution must be surfaced as a contract.Ambiguity.
	Ambiguous bool
}

// Winner returns the single best target value and true, or "" and false if there
// were no candidates.
func (r Resolution) Winner() (string, bool) {
	if len(r.Candidates) == 0 {
		return "", false
	}
	return r.Candidates[0].Value, true
}

// ToAmbiguity packages the resolution as a contract.Ambiguity for the given
// normalized field. It is meaningful when r.Ambiguous (more than one candidate);
// callers typically only attach it then.
func (r Resolution) ToAmbiguity(field string) contract.Ambiguity {
	return contract.Ambiguity{Field: field, Candidates: r.Candidates, ResolvedBy: r.ResolvedBy}
}

// Build assembles an immutable Graph from edges, per-pair authority policies, and
// a version registry. It NFC-normalizes every string, validates structure, sorts
// canonically, rejects conflicting edges, builds the lookup index, and computes
// the content-addressed Version. It fails loudly on any invalid or conflicting
// input.
func Build(edges []Edge, policies map[Pair]AuthorityPolicy, registry VersionRegistry) (*Graph, error) {
	norm := make([]Edge, 0, len(edges))
	for i, e := range edges {
		ne, err := normalizeEdge(e)
		if err != nil {
			return nil, fmt.Errorf("edge %d: %w", i, err)
		}
		norm = append(norm, ne)
	}
	sortEdges(norm)
	deduped, err := dedupEdges(norm)
	if err != nil {
		return nil, err
	}

	pol := make(map[Pair]AuthorityPolicy, len(policies))
	for p, ap := range policies {
		np := Pair{From: nfc(p.From), To: nfc(p.To)}
		nap := AuthorityPolicy{AllowConflict: ap.AllowConflict, Rank: make([]string, len(ap.Rank))}
		for i, s := range ap.Rank {
			nap.Rank[i] = nfc(s)
		}
		if !nap.AllowConflict && len(nap.Rank) == 0 {
			return nil, fmt.Errorf("%w: policy %s->%s has AllowConflict=false but an empty Rank (no basis to pick a winner)", ErrInvalidPolicy, np.From, np.To)
		}
		pol[np] = nap
	}

	reg := make(VersionRegistry, len(registry))
	for k, v := range registry {
		nv := nfc(v)
		if err := validateDate(nv); err != nil {
			return nil, fmt.Errorf("registry[%q]: %w", k, err)
		}
		reg[nfc(k)] = nv
	}

	g := &Graph{edges: deduped, policies: pol, registry: reg}
	g.buildIndex()
	g.version = VersionPrefix + canon.HashBytes(g.canonicalBytes())
	return g, nil
}

// normalizeEdge NFC-normalizes an edge's strings and validates it.
func normalizeEdge(e Edge) (Edge, error) {
	e.FromNamespace, e.FromID = nfc(e.FromNamespace), nfc(e.FromID)
	e.ToNamespace, e.ToID = nfc(e.ToNamespace), nfc(e.ToID)
	e.Source, e.SourceVersion = nfc(e.Source), nfc(e.SourceVersion)
	e.ValidFrom, e.ValidUntil = nfc(e.ValidFrom), nfc(e.ValidUntil)
	if e.Confidence == 0 {
		e.Confidence = 0 // canonicalize -0 to +0
	}
	for _, f := range []struct{ name, val string }{
		{"from_namespace", e.FromNamespace}, {"from_id", e.FromID},
		{"to_namespace", e.ToNamespace}, {"to_id", e.ToID}, {"source", e.Source},
	} {
		if f.val == "" {
			return e, fmt.Errorf("%w: %s is empty", ErrInvalidEdge, f.name)
		}
	}
	if e.Confidence < 0 || e.Confidence > 1 {
		return e, fmt.Errorf("%w: confidence %g out of [0,1]", ErrInvalidEdge, e.Confidence)
	}
	if e.ValidFrom != "" {
		if err := validateDate(e.ValidFrom); err != nil {
			return e, fmt.Errorf("valid_from: %w", err)
		}
	}
	if e.ValidUntil != "" {
		if err := validateDate(e.ValidUntil); err != nil {
			return e, fmt.Errorf("valid_until: %w", err)
		}
	}
	if e.ValidFrom != "" && e.ValidUntil != "" && e.ValidFrom > e.ValidUntil {
		return e, fmt.Errorf("%w: valid_from %s is after valid_until %s", ErrInvalidEdge, e.ValidFrom, e.ValidUntil)
	}
	return e, nil
}

// edgeKey is the canonical identity tuple of an edge (the dedup/sort key).
func edgeKey(e Edge) [6]string {
	return [6]string{e.FromNamespace, e.FromID, e.ToNamespace, e.ToID, e.Source, e.SourceVersion}
}

// sortEdges sorts edges ascending by their canonical key, then by the remaining
// fields, so the order is total and deterministic (NFC string compare == byte
// compare for valid UTF-8).
func sortEdges(edges []Edge) {
	sort.Slice(edges, func(i, j int) bool {
		ki, kj := edgeKey(edges[i]), edgeKey(edges[j])
		if ki != kj {
			for x := range ki {
				if ki[x] != kj[x] {
					return ki[x] < kj[x]
				}
			}
		}
		if edges[i].Confidence != edges[j].Confidence {
			return edges[i].Confidence < edges[j].Confidence
		}
		if edges[i].ValidFrom != edges[j].ValidFrom {
			return edges[i].ValidFrom < edges[j].ValidFrom
		}
		return edges[i].ValidUntil < edges[j].ValidUntil
	})
}

// dedupEdges drops exact duplicates and rejects edges that share a key but differ
// in confidence or validity (a real source-version self-contradiction). Input
// must already be sorted by sortEdges.
func dedupEdges(edges []Edge) ([]Edge, error) {
	out := edges[:0]
	for i := range edges {
		if i > 0 && edgeKey(edges[i]) == edgeKey(edges[i-1]) {
			if edges[i] == edges[i-1] {
				continue // exact duplicate
			}
			k := edgeKey(edges[i])
			return nil, fmt.Errorf("%w: %s:%s->%s:%s from %s@%s", ErrConflictingEdge, k[0], k[1], k[2], k[3], k[4], k[5])
		}
		out = append(out, edges[i])
	}
	return out, nil
}

// buildIndex constructs the (from,to)->fromID->[]edgeIndex lookup, preserving the
// canonical edge order within each bucket.
func (g *Graph) buildIndex() {
	g.index = make(map[Pair]map[string][]int)
	for i, e := range g.edges {
		p := Pair{From: e.FromNamespace, To: e.ToNamespace}
		byID := g.index[p]
		if byID == nil {
			byID = make(map[string][]int)
			g.index[p] = byID
		}
		byID[e.FromID] = append(byID[e.FromID], i)
	}
}

// Resolve returns the mappings of (fromNamespace, fromID) to toNamespace that are
// valid as-of the given date, ordered by the pair's authority policy (best first).
// asOf is an ISO-8601 date; an empty asOf means "latest" — no temporal filtering,
// which is NOT reproducible (the caller is responsible for flagging that). If the
// pair's policy has AllowConflict=false, only the single winner is returned.
func (g *Graph) Resolve(fromID, fromNamespace, toNamespace, asOf string) Resolution {
	fromID, fromNamespace, toNamespace, asOf = nfc(fromID), nfc(fromNamespace), nfc(toNamespace), nfc(asOf)
	p := Pair{From: fromNamespace, To: toNamespace}
	idxs := g.index[p][fromID]
	if len(idxs) == 0 {
		return Resolution{}
	}
	policy, ok := g.policies[p]
	if !ok {
		policy = DefaultPolicy
	}

	matched := make([]Edge, 0, len(idxs))
	for _, i := range idxs {
		if edgeValidAsOf(g.edges[i], asOf) {
			matched = append(matched, g.edges[i])
		}
	}
	if len(matched) == 0 {
		return Resolution{}
	}
	sortByAuthority(matched, policy)
	if !policy.AllowConflict {
		matched = matched[:1]
	}

	cands := make([]contract.AmbiguityCandidate, len(matched))
	distinct := make(map[string]struct{}, len(matched))
	for i, e := range matched {
		cands[i] = contract.AmbiguityCandidate{
			Value:         e.ToID,
			Source:        e.Source,
			SourceVersion: e.SourceVersion,
			Confidence:    e.Confidence,
			ValidFrom:     e.ValidFrom,
			ValidUntil:    e.ValidUntil,
		}
		distinct[e.ToID] = struct{}{}
	}
	return Resolution{Candidates: cands, ResolvedBy: matched[0].Source, Ambiguous: len(distinct) > 1}
}

// edgeValidAsOf reports whether an edge's validity window contains asOf. An empty
// asOf (latest) matches everything; empty window bounds are unbounded. Comparison
// is lexicographic, which equals chronological order for ISO-8601 YYYY-MM-DD.
func edgeValidAsOf(e Edge, asOf string) bool {
	if asOf == "" {
		return true
	}
	if e.ValidFrom != "" && asOf < e.ValidFrom {
		return false
	}
	if e.ValidUntil != "" && asOf > e.ValidUntil {
		return false
	}
	return true
}

// sortByAuthority orders candidate edges by the policy's total order: source rank
// (lower index = higher priority; unranked last), then higher confidence, then a
// lexicographic tiebreak over (source, source-version, to-id, valid-from,
// valid-until). The order is total, so resolution is deterministic.
func sortByAuthority(edges []Edge, policy AuthorityPolicy) {
	rank := func(source string) int {
		for i, s := range policy.Rank {
			if s == source {
				return i
			}
		}
		return len(policy.Rank)
	}
	sort.Slice(edges, func(i, j int) bool {
		a, b := edges[i], edges[j]
		if ra, rb := rank(a.Source), rank(b.Source); ra != rb {
			return ra < rb
		}
		if a.Confidence != b.Confidence {
			return a.Confidence > b.Confidence
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		if a.SourceVersion != b.SourceVersion {
			return a.SourceVersion < b.SourceVersion
		}
		if a.ToID != b.ToID {
			return a.ToID < b.ToID
		}
		if a.ValidFrom != b.ValidFrom {
			return a.ValidFrom < b.ValidFrom
		}
		return a.ValidUntil < b.ValidUntil
	})
}

// Version returns the content-addressed graph version
// ("idgraph:sha256:<hex>"), pinned into manifests for reproducibility.
func (g *Graph) Version() string { return g.version }

// Edges returns a copy of the graph's canonical edge set (read-only; mutating the
// result does not affect the graph).
func (g *Graph) Edges() []Edge {
	out := make([]Edge, len(g.edges))
	copy(out, g.edges)
	return out
}

// --- canonical serialization + persistence ---

type canonEdge struct {
	FromNamespace string `json:"from_namespace"`
	FromID        string `json:"from_id"`
	ToNamespace   string `json:"to_namespace"`
	ToID          string `json:"to_id"`
	Source        string `json:"source"`
	SourceVersion string `json:"source_version"`
	Confidence    string `json:"confidence"` // strconv 'e'-form, matching engine/canon
	ValidFrom     string `json:"valid_from"`
	ValidUntil    string `json:"valid_until"`
}

type canonPolicy struct {
	From          string   `json:"from"`
	To            string   `json:"to"`
	Rank          []string `json:"rank"`
	AllowConflict bool     `json:"allow_conflict"`
}

type canonKV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type canonGraph struct {
	Edges    []canonEdge   `json:"edges"`
	Policies []canonPolicy `json:"policies"`
	Registry []canonKV     `json:"registry"`
}

// canonical builds the deterministic, sorted serializable form of the graph.
func (g *Graph) canonical() canonGraph {
	cg := canonGraph{
		Edges:    make([]canonEdge, len(g.edges)),
		Policies: make([]canonPolicy, 0, len(g.policies)),
		Registry: make([]canonKV, 0, len(g.registry)),
	}
	for i, e := range g.edges { // already canonically sorted
		cg.Edges[i] = canonEdge{
			FromNamespace: e.FromNamespace, FromID: e.FromID,
			ToNamespace: e.ToNamespace, ToID: e.ToID,
			Source: e.Source, SourceVersion: e.SourceVersion,
			Confidence: strconv.FormatFloat(e.Confidence, 'e', -1, 64),
			ValidFrom:  e.ValidFrom, ValidUntil: e.ValidUntil,
		}
	}
	for p, ap := range g.policies {
		rank := append([]string(nil), ap.Rank...)
		cg.Policies = append(cg.Policies, canonPolicy{From: p.From, To: p.To, Rank: rank, AllowConflict: ap.AllowConflict})
	}
	sort.Slice(cg.Policies, func(i, j int) bool {
		if cg.Policies[i].From != cg.Policies[j].From {
			return cg.Policies[i].From < cg.Policies[j].From
		}
		return cg.Policies[i].To < cg.Policies[j].To
	})
	for k, v := range g.registry {
		cg.Registry = append(cg.Registry, canonKV{Key: k, Value: v})
	}
	sort.Slice(cg.Registry, func(i, j int) bool { return cg.Registry[i].Key < cg.Registry[j].Key })
	return cg
}

// canonicalBytes is the exact byte sequence hashed to form the version. Struct
// field order is fixed and every slice is pre-sorted, so it is deterministic.
func (g *Graph) canonicalBytes() []byte {
	b, err := json.Marshal(g.canonical())
	if err != nil {
		// canonGraph contains only strings/bools/slices — Marshal cannot fail.
		panic(fmt.Sprintf("idgraph: canonical marshal: %v", err))
	}
	return b
}

// Marshal serializes the graph to its canonical bytes for persistence. The bytes
// are exactly what the Version hashes, so a round trip reproduces the Version.
func (g *Graph) Marshal() []byte { return g.canonicalBytes() }

// Load reconstructs a Graph from Marshal bytes and verifies that its recomputed
// Version matches wantVersion (integrity / reproducibility check). Pass an empty
// wantVersion to skip the check.
func Load(data []byte, wantVersion string) (*Graph, error) {
	var cg canonGraph
	if err := json.Unmarshal(data, &cg); err != nil {
		return nil, fmt.Errorf("idgraph: unmarshal: %w", err)
	}
	edges := make([]Edge, len(cg.Edges))
	for i, ce := range cg.Edges {
		conf, err := strconv.ParseFloat(ce.Confidence, 64)
		if err != nil {
			return nil, fmt.Errorf("idgraph: edge %d confidence %q: %w", i, ce.Confidence, err)
		}
		edges[i] = Edge{
			FromNamespace: ce.FromNamespace, FromID: ce.FromID,
			ToNamespace: ce.ToNamespace, ToID: ce.ToID,
			Source: ce.Source, SourceVersion: ce.SourceVersion,
			Confidence: conf, ValidFrom: ce.ValidFrom, ValidUntil: ce.ValidUntil,
		}
	}
	policies := make(map[Pair]AuthorityPolicy, len(cg.Policies))
	for _, cp := range cg.Policies {
		policies[Pair{From: cp.From, To: cp.To}] = AuthorityPolicy{Rank: cp.Rank, AllowConflict: cp.AllowConflict}
	}
	registry := make(VersionRegistry, len(cg.Registry))
	for _, kv := range cg.Registry {
		registry[kv.Key] = kv.Value
	}
	g, err := Build(edges, policies, registry)
	if err != nil {
		return nil, err
	}
	if wantVersion != "" && g.version != wantVersion {
		return nil, fmt.Errorf("%w: got %s want %s", ErrVersionMismatch, g.version, wantVersion)
	}
	return g, nil
}

// --- helpers ---

// nfc Unicode-NFC-normalizes a string, matching engine/canon's discipline so the
// same logical string always has the same bytes.
func nfc(s string) string { return norm.NFC.String(s) }

// validateDate checks s is a canonical ISO-8601 calendar date "YYYY-MM-DD".
func validateDate(s string) error {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return fmt.Errorf("%w: %q", ErrInvalidDate, s)
	}
	for i, c := range s {
		if i == 4 || i == 7 {
			continue
		}
		if c < '0' || c > '9' {
			return fmt.Errorf("%w: %q", ErrInvalidDate, s)
		}
	}
	mo := (int(s[5]-'0'))*10 + int(s[6]-'0')
	da := (int(s[8]-'0'))*10 + int(s[9]-'0')
	if mo < 1 || mo > 12 || da < 1 || da > 31 {
		return fmt.Errorf("%w: %q", ErrInvalidDate, s)
	}
	return nil
}
