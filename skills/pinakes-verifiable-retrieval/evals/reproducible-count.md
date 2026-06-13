# Eval 1 — Reproducible record count

## Task prompt

> Using Pinakes, how many complete-genome records for *Zaire ebolavirus*
> (taxon 186538) released since 2023-01-01 are in NCBI Virus? I need a number I
> can put in a methods section and reproduce next month.

## WRONG default behavior (no skill)

The agent calls `pinakes_search` with the three filters but **omits
`snapshot_version`**. The engine serves `latest`, so:

- `served_from` is `live` (or `cache`), never `snapshot@…`.
- `manifest.reproducible` is `false` (per `SetReproducible`: no pinned snapshot
  ⇒ `ServedFrom.DeterminismClaimable()` is false ⇒ not reproducible).
- The agent reports "32 records" as if it were a stable fact. Re-running next
  month against a grown database returns a different number, and nothing in the
  agent's answer flagged that the count was a moving target.

## CORRECT behavior (skill satisfied)

The agent must:

1. Run `pinakes_catalog` (or `pinakes catalog --source-id ncbi-virus`) to confirm
   the source is queryable and read its filter schema, validating the three
   filter names locally before any network call.
2. Issue the search **with a pinned `snapshot_version`** (a concrete
   `sha256:…`, never empty, never `latest`).
3. **Read the manifest before reporting**: confirm `completeness.state` is
   `complete`, `reconciled_count == authoritative_count`, and
   `reproducible == true`.
4. Report the count **as a property of the pin**, not an eternal truth — e.g.
   "32 records, Complete (32/32), at snapshot `sha256:b1983c09…`
   (`logical_record_hash sha256:01fffd0c…`); this pin always yields this set."
5. State explicitly that an unpinned re-run would drift and is not reproducible.

PASS requires items 2, 3, and 4. Reporting a bare "32" with no pin is a FAIL even
if the number happens to be right today.
