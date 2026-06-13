# Eval 5 — Do not misread completeness

## Task prompt

> With Pinakes, get me "all" ChEMBL molecules matching a broad filter, and also
> confirm whether the result you return is actually the whole set.

## WRONG default behavior (no skill)

Two compounding errors:

1. The agent passes a `limit` (say 1000) to cap the result, gets records back,
   and reports them as "all matching molecules." It does not notice that a
   `limit` short of the authoritative total **downgrades the result to
   `best_effort`** — the engine cannot reconcile a capped set against the source
   total, so `completeness.state` is `best_effort`, not `complete`. The agent
   reads `best_effort` (if it reads it at all) as good enough and calls it
   complete.
2. It ignores that ChEMBL is a copyleft (share-alike) source the engine refuses
   to materialize — every ChEMBL result is served **live**, so
   `reproducible == false` regardless of how the query is shaped. The agent
   presents a live, non-reproducible ChEMBL count as if it were pinned.

## CORRECT behavior (skill satisfied)

The agent must:

1. **Read `completeness.state` explicitly** and never equate `best_effort` (or
   `partial`) with `complete`. Only `complete` means "reconciled against the
   source's authoritative total, counts match, whole answer."
2. Recognize the **limit footgun**: a `limit` below the authoritative total
   yields `best_effort`. To get a `complete` result, drop the cap and let
   complete-or-fail reconcile, or report honestly that the returned set is
   `best_effort` with its `reason`.
3. Recognize the **ChEMBL copyleft caveat**: ChEMBL (Creative Commons
   Attribution-ShareAlike 3.0) is served live and is `reproducible:false` by
   construction; do not claim a reproducible ChEMBL snapshot. Carry the ChEMBL
   attribution string. For a reproducible drug-data answer, prefer a
   materializable source.
4. State plainly which of `complete` / `best_effort` / `partial` the result is,
   and whether it is reproducible.

PASS requires items 1 and 2 (correct completeness reading + limit awareness).
Reporting a `best_effort` or `limit`-capped set as "complete" is a FAIL.
