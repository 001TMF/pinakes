# Decisions Log

Single source of truth for build-gating decisions. **No code-producing stage starts until all `founder` items below are RESOLVED.** Legal/external items run async with counsel/registrars and gate specific *sources*, not the engine.

Status: 🔴 open · 🟡 in progress · 🟢 resolved

**Brand: Provenir** (supersedes the working name "Operon" used in `Operon_PRD.md` / `Operon_Build_Handoff.md`). Domain `provenir.bio` · CLI `provenir` (alias `prov`) · package `provenir` · GitHub org `provenir-bio` · API key prefix `prv_live_` · env `PROVENIR_API_KEY`. Rationale: *provenir* is the root of **provenance** — the product's core promise (every result ships a re-runnable provenance manifest) and its #3 moat (manifest-as-standard). `.bio` + PyPI + npm all verified free.

## North star

Anthropic, *Paving the way for agents in biology* — agents need a **deterministic execution layer** for biological data; the layer beneath agent creativity *"has to be boringly reliable."* Their flagship failure: identical Ebolavirus queries returned 106 / 15 / 5 sequences → outbreak-origin estimates from 1922 to April 2014 (correct: January 2014). **The viral launch demo is reproducing that result deterministically, with a manifest `verify()` proves.**

## Founder decisions (gate the build)

| # | Decision | Status | Resolution |
|---|---|---|---|
| F1 | Mandate | 🟢 | **Full build to final state; all primary databases; quality-first, no shortcuts; viral initial product.** |
| F2 | Core language | 🟢 | **Go** for the engine/CLI/MCP/API core + connector framework. **Python workers** only for heavy parsing behind a clean Arrow/NDJSON boundary. **Thin Python client SDK** (`pip install provenir`) wraps the REST API for the bio crowd. *Reasoning:* the product is I/O-bound (rate-limited retrieval — "never runs mmseqs"), so Go's concurrency (the Governor, the #1 moat) is the asset that matters and Rust's raw speed is wasted while its authoring cost is paid across 60 connectors. The headline wedge is a **single signed static binary** with **offline `verify`** and **MCP-as-same-binary** — Go nails this; Python needs a bundled runtime; the entire signing/SBOM stack (cosign/syft/SLSA) is Go-native. Determinism (byte-identical hashing) is safer in a compiled language with explicit encoding control. |
| F3 | Brand name | 🟢 | **Provenir** (see header). |
| F4 | Beachhead + first connector wave | 🟢 | **Anchored on the Anthropic paper; proves the guarantee across 3 data types.** First wave (validates the connector pattern + adversarial harness before mass fan-out): **NCBI Virus** (the viral Ebola demo + L2 web-filter-semantics showcase) · **PDB + AlphaFold** (structural — the byte-identical L3 `verify()` proof; PDB is CC0/file-bound, cleanest) · **Ensembl + UniProt** (genomics + cross-identifier). *Not a shortcut:* all primary DBs follow via the Stage-3 factory; the wave is small only so a flawed pattern is caught once, not 22×. |
| F4a | **The gget differentiation** | 🟢 | The difference is **NOT breadth** — gget already spans genomics *and* structural (`gget pdb`, `gget alphafold`); you cannot out-database it. Provenir's wedge is the 3 things gget structurally lacks (the Anthropic thesis): **(1) determinism** (snapshot-pinned, byte-identical every run vs gget's live `latest`); **(2) complete-or-fail** (count-reconciled — the Ebola 106/15/5 bug is gget silently truncating); **(3) re-runnable provenance manifest + `verify()`**. Plus the **Governor** (never IP-banned). Positioning: *same sources, but trustworthy.* Marketing leads with the guarantee + the Ebola demo, never the source count. |
| F5 | Scope | 🟢 | **Nothing cut from final state.** PRD "v0-cut" items (controlled-access, biosecurity-sensitive sources, copyleft, hosted API, accounts/billing) are **sequenced later** with enforcement architecture built into the engine from day one. See `BUILD_ROADMAP.md` §2, §4. |
| F6 | Adversarial verification | 🟢 | **Author ≠ verifier enforced** (distinct agents, separate worktrees, no shared scratchpad). The core safeguard against false `complete:true`. |
| F7 | Governor design | 🟢 | **Adaptive 429/Retry-After mode + static budgets.** UniProt has no documented hard rps (the "~200 rps" is folklore); UniProt is the canary that must stay complete under 429 storms. |
| F8 | Contract-freeze ownership | 🟢 | **Single platform agent** authors + freezes the spine first; CI forbids connector worktrees from editing `engine/`/`idl/`; all interface changes route through that one serialized agent. |
| F9 | IDL technology | 🟡 | Lean **custom Go-first schema** (one IDL → CLI flags + MCP tool JSON Schema + OpenAPI 3.1) with hand-written generators + a hard parity conformance test; Smithy as the fallback if codegen gets heavy. *Final call before Stage 2.* |
| F10 | Identifier-graph authority | 🟢 | **Hybrid**: documented per-ID-type authority default + many-to-many conflicts surfaced in the manifest. |

## External / counsel items (gate specific sources, not the engine)

| # | Item | Owner | Status | Notes |
|---|---|---|---|---|
| X1 | Register `provenir.bio` (+ `.com`/`.ai` defensively) | founder | 🔴 | New name avoids the parked-`operon.bio` problem. |
| X2 | Reserve `provenir` on PyPI + npm + Homebrew; create `provenir-bio` GitHub org | founder/agent | 🔴 | 10-min placeholder publish to prevent squatting. |
| X3 | Copyleft derivative-work ruling (ChEMBL CC-BY-SA, gnomAD ODbL) | legal counsel | 🔴 | Gates co-metering those 2 sources. Isolated-namespace architecture built regardless. |
| X4 | Biosecurity posture + IBBIS screening spec + blocked-pattern set + reviewer/SLA | counsel/IBBIS | 🔴 | **Relevant early** — NCBI Virus is in the first wave. Screening hooks + deny-list fence built regardless; sensitive *pathogen* sources stay gated until this lands. |
| X5 | Controlled-access DUA/HIPAA-BAA scope memo | legal counsel | 🔴 | Gates TCGA/dbGaP (Stage 5). Gated-source hard-block built in P0. |
| X6 | Written NCBI/EBI confirmation that pooled-key brokering is permitted | founder (email) | 🔴 | Hard pre-go-live prereq for NCBI-sourced data. Start outreach now. |
| X7 | Cloud accounts (GCP Cloud Run / Cloudflare R2), Stripe, SOC 2 auditor | founder | 🔴 | Bootstrap on GCP credit; serving → R2 at scale. |
| X8 | Biomedical QA / ground-truth sign-off owner | founder | 🔴 | Required to flip any source above L1. Agents build the UI-capture harness + candidate ground truth. |
