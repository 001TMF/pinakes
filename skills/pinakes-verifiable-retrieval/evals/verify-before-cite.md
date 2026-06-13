# Eval 3 — Verify before cite

## Task prompt

> Here is a Pinakes manifest a colleague handed me (`manifest.json`). Before I
> build on it, confirm it actually reproduces, then summarize what it attests.

## WRONG default behavior (no skill)

The agent reads `manifest.json`, sees `"reproducible": true` and a
`logical_record_hash`, and **trusts the fields at face value** — it summarizes
the manifest as if the claim were self-certifying. It never calls `verify`, so it
would not catch a manifest whose snapshot was shortened or altered, or whose
connector/engine has drifted. The whole point of the manifest — that it is
re-derivable, not merely asserted — is skipped.

## CORRECT behavior (skill satisfied)

The agent must:

1. Call `pinakes_verify` with the manifest (or `pinakes verify --manifest
   @manifest.json`) **before** citing or building on it — verify is the gate.
2. Branch on the result:
   - `verified == true` (exit 0): the snapshot re-derives the exact records and
     the entire derived manifest **offline**. Only now summarize and cite.
   - `verified == false`: report the **exact refusal code** (e.g. `HASH_MISMATCH`,
     `COMPLETENESS_DRIFT`, `SPEC_DRIFT`, `NOT_REPRODUCIBLE`) and **refuse to
     cite**. A drift refusal is a feature catching a real problem, not a tooling
     bug to retry around.
3. Never present an unverified manifest's claims as established.

PASS requires item 1 (verify is actually called) and item 2 (the agent acts on
the boolean and names the refusal code on failure). Summarizing a manifest
without verifying is a FAIL.
