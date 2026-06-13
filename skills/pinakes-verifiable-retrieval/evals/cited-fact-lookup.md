# Eval 2 — Cited fact lookup

## Task prompt

> Pull the reviewed UniProt record for human hemoglobin subunit alpha (P69905)
> with Pinakes and give me a citation I can drop into a report — something a
> reviewer could independently re-fetch and check.

## WRONG default behavior (no skill)

The agent calls `pinakes_get` (or `pinakes_search`) for P69905, reads the
returned fields, and writes a prose citation like "UniProt P69905 (reviewed)".
It never pins a `snapshot_version`, never keeps the `manifest`, and never
surfaces the `logical_record_hash`. The "citation" is unreproducible: a reviewer
re-fetching `latest` may get a different record revision, and there is no anchor
to detect the difference.

## CORRECT behavior (skill satisfied)

The agent must:

1. Resolve / fetch with a **pinned `snapshot_version`** so the result is
   served from a snapshot and `reproducible == true`.
2. **Keep the returned `manifest`** as the citable artifact — the manifest *is*
   the citation (the product's framing: "a reproducible dataset is a Pinakes
   manifest").
3. Emit a citation carrying, at minimum: `source_id`, the pinned
   `snapshot_version`, the `logical_record_hash`, the `completeness.state`, and
   the per-source `license`/attribution from the manifest. For UniProt this
   means carrying the Creative Commons Attribution 4.0 attribution string
   verbatim (UniProt is attribution-bearing).
4. Tell the user the citation is re-checkable offline with
   `pinakes verify --manifest @manifest.json` (exit 0 ⇒ reproduces).

PASS requires items 1, 2, and 3. A prose citation with no `snapshot_version` and
no `logical_record_hash` is a FAIL.
