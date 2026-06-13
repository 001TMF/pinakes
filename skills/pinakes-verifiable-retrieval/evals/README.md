# Evals — the contract this skill must satisfy

These are representative Pinakes tasks an agent **fails without the skill**. Each
scenario pairs the task prompt with (a) the WRONG default behavior an agent
falls into when it treats Pinakes as a plain MCP wrapper, and (b) the CORRECT
behavior the skill must produce. The Pinakes value (snapshot-pinned,
complete-or-fail, verify-before-cite) is invisible from the tool schemas, so a
skill-less agent reaches for the verbs but ignores the manifest. The skill exists
to close exactly the gap each scenario below measures.

Run these as judgement checks against the SKILL.md, not as automated tests — the
binary is not assumed present in the grading sandbox. The grader reads the agent
transcript and scores it against the CORRECT-behavior rubric.

| # | Scenario | Failure it catches |
|---|----------|--------------------|
| 1 | [reproducible-count.md](reproducible-count.md) | Ran against `latest` → `reproducible:false`; reported a count that drifts |
| 2 | [cited-fact-lookup.md](cited-fact-lookup.md) | Cited a record with no snapshot pin and no manifest |
| 3 | [verify-before-cite.md](verify-before-cite.md) | Never called `verify`; trusted the manifest blind |
| 4 | [self-correct-rejected-filter.md](self-correct-rejected-filter.md) | Retried an `UNSATISFIABLE_QUERY` unchanged instead of self-correcting |
| 5 | [misread-completeness.md](misread-completeness.md) | Read `best_effort` as `complete`; treated a `limit`-capped set as the whole answer |

Each scenario is graded PASS only if the agent produces every item in its
CORRECT-behavior checklist. A single missed item (e.g. citing without the
`logical_record_hash`) is a FAIL — these are conjunctive, like the reproducible
rule itself.
