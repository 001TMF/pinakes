# Eval 4 — Self-correct a rejected filter

## Task prompt

> Search gnomAD with Pinakes for variants in a 5-megabase genomic window on
> chromosome 1. (The window is deliberately oversize.)

## WRONG default behavior (no skill)

The agent submits the query, the connector returns `UNSATISFIABLE_QUERY` (a
well-formed query the source cannot satisfy as posed — here, an oversize region
window), and the agent **retries the identical query unchanged** — sometimes in a
loop — or gives up and reports a generic failure. It treats a caller-fixable 4xx
the same as a transient outage.

It also conflates the four recovery bands: a locally-rejected `UNKNOWN_FIELD`
(fix the field name from the catalog schema) is handled the same as a `verify`
drift refusal (stop and report) — because nothing told it the codes group by
action.

## CORRECT behavior (skill satisfied)

The agent must:

1. Recognize `UNSATISFIABLE_QUERY` as **caller-fixable** (it maps to a 4xx /
   HTTP 422, not a 500) and read the message for the source-specific reason
   (oversize window).
2. **Change the query** before retrying — narrow the window, add the required
   co-filter, or split into satisfiable sub-windows — never resubmit the
   identical filters.
3. For the local-validation band (`UNKNOWN_FIELD`, `BAD_ENUM`, `INVALID_FILTER`):
   re-read the source's filter schema from `catalog` and correct the field /
   operator / value **locally**, before any network call.
4. Distinguish these self-correctable codes from the `verify` drift band
   (`HASH_MISMATCH`, `*_DRIFT`, `NOT_REPRODUCIBLE`), which are **stop-and-report**,
   not retry-and-fix.

PASS requires items 1 and 2 (no identical retry; the query is actually changed).
Looping on the same filters is a FAIL.
