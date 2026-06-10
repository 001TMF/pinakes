# RECONCILIATION

Cross-check of the reconciled docs against the current decision truth and against each
other. Authoritative source of truth: **`DECISIONS.md`** (F1–F11, X1–X9) plus the founder's
current-truth block this pass was driven from. This file records (a) the truth in brief,
(b) what was reconciled per doc, and (c) residual contradictions a human should resolve.

---

## (a) Current truth in brief

1. **Name/brand: RE-OPENED, must be DOMAIN-NEUTRAL.** "Operon" is dead; **"Provenir" is a
   provisional placeholder only**. Everything name-derived is provisional and may change: the
   `.bio` TLD, any `provenir-bio`/`operon-bio` GitHub org, the `-bio` package suffix,
   `PROVENIR_API_KEY`, `prv_live_`. Reopened because the product is now multi-domain. Final
   name TBD by the founder. (DECISIONS F3.)
2. **Scope: a deterministic data layer for AI AGENTS across domains** — not biology-only.
   Two domains: **biology** (beachhead; ~60 connector sources behind the frozen Connector
   contract) and **literature** (arXiv → markdown + content-addressed figures; its own
   `literature.PaperRecord` type, NOT the biology connector contract). One engine → 3 surfaces
   (CLI, MCP, REST; one IDL) → 2 domains. (DECISIONS F11.)
3. **Language:** Go core (engine/CLI/MCP/API + connectors); Python workers only for heavy
   parsing behind an Arrow/NDJSON boundary; a thin Python client SDK. (F2.)
4. **Stack: all-GCP + Cloudflare. NO Supabase.** GCP Cloud SQL (Postgres) for the metadata DB;
   Firebase Auth or in-house for the human dashboard; **in-house machine API-key auth is the
   primary auth**. **NO Stripe until monetization (Stage 4).**
5. **Hosting + arXiv ingestion are owned by a separate "ingest-cloud" agent**, not the
   core/build agent. The founder already has a GCP account with credits. (WORK_DESIGNATION.md.)
6. **GitHub: the founder's PERSONAL account** (no org; transfer to an org later if it grows). (X2.)
7. **First connector wave (Stage 1, depth-first): NCBI Virus + PDB + AlphaFold + Ensembl +
   UniProt (5)** — viral Ebola demo + structural L3 byte-identical proof + genomics
   cross-identifier. The old "Ensembl + UniProt + PubChem (3)" set is stale. (F4.)
8. **Two-agent seam:** the only coupling points are `snapshot.Backend`
   (`engine/snapshot/backend.go`) and `literature.PaperRecord` (`literature/doc.go`).
9. **Mandate:** build to final state; quality is the only constraint; no shortcuts.
10. **Doctrine (unchanged):** contract-freeze before fan-out; author ≠ verifier for
    correctness-critical code; complete-or-fail-loudly; snapshot-pinned reproducibility;
    manifest + `verify()`; per-source LicensePosture gate; agent-only traffic is not a
    redistribution basis; gget differentiation = determinism + completeness + manifest, not breadth.

---

## (b) What was reconciled, per doc

- **`DECISIONS.md`** — canonical log. Header already marks brand reopened/domain-neutral;
  F3 reopened; F4 carries the full 5-connector wave; F11/X9 literature domain; X2 personal
  GitHub no-org. X7 rewritten to move hosting/cloud/ingest to the ingest-cloud lane, note the
  founder already has GCP credits, pin the all-GCP+Cloudflare/NO-Supabase stack, and defer
  Stripe to Stage 4. **Now consistent with the truth.**

- **`BUILD_ROADMAP.md`** — header brand line marked REOPENED/provisional/domain-neutral.
  Stage 1 = 5-connector wave with 5 author worktrees; §3 Wave 0 = the 5, AlphaFold/Virus
  removed from Wave 1 (PubChem → Wave 1). Stage 4 row = Cloud SQL + Firebase/in-house, in-house
  machine API-key primary, NO Stripe, no Supabase. Stage −1 = domain-neutral name in personal
  GitHub. §4 two-agent banner + split cloud/Stripe gate rows; §5 cost model moved to ingest-cloud
  lane. **Consistent with the truth.**

- **`WORK_DESIGNATION.md`** — already aligned: two-agent split, the two seam contracts, all
  cloud/hosting/deploy + arXiv ingestion in Stream B (ingest-cloud), quality-over-speed mandate.
  No contradictions found. (Builds under the provisional "Provenir" name — consistent with the
  name being a working placeholder.)

- **`RESUME.md`** — already aligned: name reopened/domain-neutral, personal GitHub no-org,
  ingest-cloud owns cloud, 5-connector Stage-1 wave, 2-domain framing, doctrine intact.
  No contradictions found.

- **`Operon_PRD.md`** — banner+surgical. Top "PARTIALLY SUPERSEDED" banner enumerates all six
  deltas. Name-lockup line, §1 overview, §8.3 Metadata DB, §14.3 auth/billing, §14.4 GCP-credit
  path, §7.5/§19 wave rows, and §12.6 package reservation all annotated to the truth. ~100
  historical "Operon"/`operon` body mentions and three eventual-Stripe naming mentions left as
  historical text under the banner (expected).

- **`Operon_Build_Handoff.md`** — banner+surgical. Banner + §0 name table mark every
  name-derived value PROVISIONAL; §2 positioning is multi-domain; §6.1 Metadata DB = Cloud SQL/NO
  Supabase; §6.4 auth = Firebase/in-house + in-house machine key + no Stripe; §6.3 step 2 and §7
  acceptance use the 5-connector wave; §8 step 6 "Register now" struck through; §5 website line
  annotated. **One missed line — see residual #1.**

- **`FOUNDER_ACTIONS.md`** — banner+surgical. Top banner marks the name provisional pending F3;
  §4 = personal repo (no org); §5 tap = personal account; §6 = cloud/hosting/ingest is the
  ingest-cloud lane, founder has GCP credits, NO Supabase, GCP-for-Startups demoted to
  reference-only, Cloudflare+DNS is the real founder action; §7 = 5-connector wave; npm
  scoped-name example neutralized. The literal `provenir`/`.bio` strings remain under the
  pending-F3 banner (expected). **One internal tension — see residual #3.**

- **`ARXIV.md`** — flag-only. Top "Name note" banner marks "Provenir" provisional and the
  product multi-domain. No genuine contradictions; correctly self-authored the multi-domain
  framing, F11/X9-aligned. AWS requester-pays / us-east-1 / R2 references are factual ingest
  detail, not a stack violation.

- **`REHOSTING.md`** — flag-only. One-line note after the H1 marks "Provenir" provisional and
  the licensing analysis name-independent. No contradictions; R2/S3 object-storage examples are
  licensing mechanics, not a stack decision. The `Operon_PRD.md` cross-references are filename
  pointers, not brand claims.

- **`web/index.html`** — flag-only. A single top HTML comment marks the page STALE (brand TBD,
  bio-only → multi-domain, rebuild in Stage 2b). All visible copy (wordmark, title/OG, install
  snippets, `operon.bio`, `operon-bio` org links, `OPERON_API_KEY`/`op_live_`, footer) is
  intentionally left for the Stage-2b rebuild and is covered by the comment.

- **`README.md`** (not in the original reconcile list) — already uses "Provenir" and the
  correct engine/contract framing. Describes the product as "over the world's major biological
  databases" (beachhead-only), but as the project root readme under the provisional name this is
  minor; see residual #4.

- **`outreach/`** — emails and counsel brief use "Provenir" and `provenir.bio` as the sender
  identity and lead with biology-only framing. These are external-facing drafts under the
  provisional name; the biology-only framing is correct for the sources they address (NCBI/EBI,
  copyleft, biosecurity). See residual #4 (low).

---

## (c) Residual contradictions a human should resolve

> Provisional-name placeholders (literal `Provenir`/`provenir.bio`/`prv_live_`/`-bio` strings
> retained under a banner) are **expected** and are NOT listed here. The items below are genuine
> contradictions with the truth or between docs.

1. **`Operon_Build_Handoff.md` §6.3 step 7 (line 176) still hard-codes deploy "to Cloudflare
   Pages on operon.bio"** — unguarded, presenting `.bio` as the deploy domain. This contradicts
   the truth (name reopened / domain-neutral) AND **internally contradicts the same doc**: §5
   line 123 and the §7 acceptance criterion line 199 both say the real domain is TBD/
   domain-neutral and "not `operon.bio`". The per-doc reconciler reported annotating the §5/§7
   lines but missed this build-order step. Also still names "Deploy the static site" as a
   build-order step without flagging that deployment is the ingest-cloud agent's lane (§5 and
   §6.1 of the same doc say it is). Fix: mark the domain provisional/TBD here and note deploy is
   the ingest-cloud lane, matching lines 123/199. **Severity: medium** (internal contradiction +
   truth conflict, not merely a placeholder).

2. **`Operon_PRD.md` §14.1 (line 474) presents `operon.bio` as the concrete recommended custom
   domain** ("a real custom domain (operon.bio) — never a `*.pages.dev` subdomain"), unguarded
   in body text. The top banner's name clause covers it generically, but this is one of the more
   egregious lines presenting the `.bio` domain as the answer. The reconciler explicitly left it
   to avoid churn. A human may want an inline `⚠️ domain TBD/domain-neutral` marker. **Severity:
   low** (covered by banner; flagged for completeness).

3. **`FOUNDER_ACTIONS.md` line 67 ("→ Then Claude will: add `provenir.bio` to all generated
   URLs, the OpenAPI `servers` block, the `curl | sh` installer host, the docs/site config …
   and prepare the Cloudflare Pages + R2 bindings so the site and snapshot store deploy")**
   assigns site/Pages/R2 deploy prep to the core agent ("Claude"). The same doc's §6 explicitly
   says all cloud/hosting/deploy is the **ingest-cloud** agent's lane (truth #5). Minor internal
   tension; the §1 pending-F3 banner mitigates the domain string but not the agent-ownership of
   Pages/R2 deploy. Fix: scope this "Then Claude will" to the core agent's lane (generated URLs /
   OpenAPI servers / installer host) and hand Pages+R2 wiring to ingest-cloud. **Severity: low.**

4. **Cross-doc scope framing lag in `README.md` and `outreach/`.** The root `README.md` describes
   Provenir as "a deterministic retrieval layer over the world's major biological databases"
   (biology-only), and the `outreach/` emails/counsel brief lead with "a deterministic retrieval
   layer over public biological databases." Per truth #2 the product is now multi-domain
   (biology beachhead + literature). For the outreach drafts the biology-only framing is
   defensible (they address biology sources specifically), but the root README is the project's
   front door and lags the multi-domain scope. Neither was in the reconcile list. Fix (optional):
   add a one-clause multi-domain note to `README.md`. **Severity: low.**

5. **Pre-existing design-spec contradiction: "Times New Roman" (not a truth-block item, but a
   genuine cross-doc contradiction).** `Operon_PRD.md` §14.1 (line 474) prescribes "editorial
   serif (**Times New Roman**)" for the landing page, while `Operon_Build_Handoff.md` (lines 83,
   109, 199) and `BUILD_ROADMAP.md` (line 30) explicitly say Times New Roman was **rejected / "no
   Times New Roman"**, and the actual `web/index.html` uses a sans-serif system font stack. This
   predates the name/scope/stack reconciliation and is outside the current-truth block, so it was
   not touched, but it is a real PRD-vs-Handoff/roadmap/site contradiction a human should resolve
   (almost certainly by correcting the PRD line, since the Handoff invariant + roadmap gate + live
   site all agree). **Severity: low.**

**No residual contradictions found** in `DECISIONS.md`, `BUILD_ROADMAP.md`,
`WORK_DESIGNATION.md`, `RESUME.md`, `ARXIV.md`, `REHOSTING.md`, or `web/index.html` on the
name / scope / stack / hosting-ownership / GitHub / first-wave axes. All Supabase and Stripe
mentions remaining in the corpus are correctly negated ("NO Supabase", "no Stripe until Stage 4")
or are historical PRD body text under the banner. The provisional Go module path
`github.com/provenir-bio/provenir` (DECISIONS.md, RESUME.md, WORK_DESIGNATION.md) is consistently
flagged as provisional with a planned one-pass mechanical rename — consistent, not a contradiction.
