// Package idgraph implements Pinakes's versioned, snapshot-aware identifier graph
// (PRD sections 7.2 step 3, 7.4, 8.1; DECISIONS F10). It resolves cross-source
// biological identifiers — e.g. an Ensembl gene id to its UniProt accession, or a
// RefSeq id to a PDB structure — deterministically and reproducibly, surfacing
// conflicting many-to-many mappings as contract.Ambiguity rather than silently
// picking a winner.
//
// # The model
//
// The graph is a set of directed mapping Edges. Each edge carries the source that
// asserted it, that source's version, a confidence, and an optional [ValidFrom,
// ValidUntil] validity window — so a mapping that was only true for a span of
// releases is dated, not assumed eternal. Resolution is "as-of" a date: an edge
// participates only if the as-of date lies within its validity window. The empty
// as-of date means "latest" (no temporal filter) and is, like a `latest` query,
// NOT reproducible.
//
// # Determinism and reproducibility (CONTRACTS.md)
//
// A Graph is IMMUTABLE once Built and is content-addressed: its Version is
// "idgraph:" + the SHA-256 of a canonical serialization of (edges, policies,
// version registry), computed through the same canonical discipline as
// engine/canon (NFC-normalized strings, fixed field/sort order, float64 formatted
// with strconv 'e'-form). The same graph content always yields the same Version,
// and resolving the same (fromID, fromNamespace, toNamespace, asOf) against the
// same Version always yields a byte-identical, totally-ordered candidate list.
// That Version is pinned into contract.NormalizationProvenance.IdentifierGraphVersion
// so verify() can reconstruct the exact graph a result was resolved against.
//
// # Authority and conflict (DECISIONS F10, "hybrid")
//
// When sources disagree about what an id maps to, a per-namespace-pair
// AuthorityPolicy decides the winner via a total order: source rank, then higher
// confidence, then a lexicographic tiebreak. The conflict is not hidden: the full
// candidate set is returned (sorted by that order) and surfaced as a
// contract.Ambiguity whose ResolvedBy names the winning source — so a downstream
// agent sees both the chosen mapping and the alternatives it beat.
//
// # Scope (v1)
//
// Resolution is DIRECT-edge only. Transitive (A→B→C) resolution is deliberately
// out of scope: composing confidence and validity across hops is ambiguous and
// invites cycles and unbounded expansion, which would break the determinism and
// auditability guarantees. A caller that needs a hop chain resolves each leg
// explicitly. Deriving an as-of date from a multi-source snapshot's pinned
// versions is the resolver's concern; idgraph.Resolve takes the date directly.
package idgraph
