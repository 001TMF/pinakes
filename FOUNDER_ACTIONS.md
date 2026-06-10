# Founder Actions — Pinakes

> ✅ **The name is Pinakes — go ahead.** The brand is **locked** (`DECISIONS.md` F3): from the Greek *Pínakes*, the catalogue of the **Library of Alexandria**, the first index of all knowledge — fitting for a deterministic, verifiable catalogue of knowledge for agents. It is domain-neutral, which fits the multi-domain product (biology **+** literature/arXiv). Everything below is final: register `pinakes.ai`, claim `pinakes` on PyPI + npm, use the `pk_live_` API-key prefix and `PINAKES_API_KEY` env var, and create the repo on your personal GitHub. The squatting-sensitive claims (PyPI/npm/domain) can happen now — go.

A step-by-step action pack for standing up the identity surface: domain, package slots, GitHub repo, Homebrew tap, cloud accounts, and the one human gate that lets a data source be promoted above L1.

Final identity: brand **Pinakes** · domain **pinakes.ai** (`.com` is taken) · CLI `pinakes` · package `pinakes` (PyPI + npm, both free) · env `PINAKES_API_KEY` · API-key prefix `pk_live_` · GitHub repo on the **founder's personal account** (no org for now) · Homebrew tap `<user>/homebrew-tap`.

Read this top-to-bottom once, then work the checklist. Each numbered section ends with **"→ Then Claude will: …"** — what I automate the moment your part is done. These map to the open external items **X1, X2, X6, X7, X8** in `DECISIONS.md`.

> **Why this exists now:** none of these block the engine build (Stage 0 / Stage 1 proceed regardless), but they *do* block distribution, the hosted service, and source go-live. The squatting-sensitive items — package names and the repo — are 🔴 do-now precisely because someone else can take them while you wait. The name is locked (F3 = Pinakes), so there is no reason to hold: claim `pinakes` on PyPI/npm and register `pinakes.ai` now. The founder's **personal GitHub repo** can be created now and trivially renamed/transferred later if the project ever moves to an org (GitHub auto-redirects).

---

## Checklist

| # | Item | Priority | Owner | Blocks | Est. time / cost |
|---|------|----------|-------|--------|------------------|
| 1 | Register **pinakes.ai** (the brand domain; `.com` is taken — defensive `.bio`/`.dev` optional) | 🔴 now | Founder | Site, hosted API, signup URLs, all branded links | ~10 min · **~$70–100/yr** (.ai; confirm at checkout) |
| 2 | **PyPI** account + 2FA + scoped API token; claim `pinakes` | 🔴 now | Founder → Claude | `pip install pinakes`; name squatting | ~10 min · free |
| 3 | **npm** account + 2FA; claim `pinakes` | 🔴 now | Founder → Claude | `npm i -g pinakes`; name squatting | ~10 min · free |
| 4 | Create a repo on the **founder's personal GitHub account** + push the working repo | 🔴 now | Founder → Claude | CI, release pipeline, repo home, tap | ~10 min · free |
| 5 | Create empty **`<user>/homebrew-tap`** repo (under personal account) | 🔴 now | Founder | `brew install` channel (formula lands later) | ~2 min · free |
| 6 | **Cloudflare** account + domain DNS (GCP cloud/hosting is the *ingest-cloud* agent's lane) | ⚪ later | Founder | Site hosting (Stage 2b); hosted service (Stage 4) handled by ingest-cloud | ~15 min · $0 now |
| 7 | Recruit a **Biomedical QA / ground-truth owner** | 🟡 counsel-adjacent | Founder (hire/contract) | Promoting any source above L1 (Stage 1+) | Ongoing · part-time/contract |

Counsel-track items (X3 copyleft, X4 biosecurity/IBBIS, X5 controlled-access) and the NCBI/EBI pooled-key permission emails (**X6**) are covered separately in `outreach/email-ncbi.md`, `outreach/email-ebi.md`, and `outreach/counsel-brief.md` — section 7 below and item §6 cross-reference them where they intersect.

---

## 1. Domain registration — `pinakes.ai` (+ optional defensive `.bio` / `.dev`) 🔴

> **The name is locked — register now.** The brand domain is **`pinakes.ai`**. The `.com` is **taken**, which is why `.ai` is the brand domain (and `.ai` reads well for an agent-era product anyway). This is a go: no need to wait on anything.

**The price reality:** `.ai` is pricier than typical TLDs — budget roughly **$70–100/yr** (it renews at about the registration rate, so no first-year-teaser trap). Confirm the exact figure at checkout.

**Registrar recommendation: Porkbun.** Pricing is transparent and it hands you the nameserver control you need to delegate DNS to Cloudflare for Pages + R2 later.

Current Porkbun pricing (verify at [porkbun.com/products/domains](https://porkbun.com/products/domains)):

| TLD | Register (yr 1) | Renewal | Notes |
|-----|-----------------|---------|-------|
| `.ai` | **~$82** | ~$82/yr | The brand domain — register first. (`.com` is taken.) |
| `.bio` | ~$5.66 (sale; list ~$58) | ~$58/yr | Optional defensive — note the steep renewal if you grab it. |
| `.dev` | ~$11 | ~$11/yr | Optional defensive — cheap. |

**Note on Cloudflare Registrar:** Cloudflare Registrar sells at-cost but only for the ~400 TLDs it supports — confirm `.ai` is covered before relying on it ([Cloudflare TLD policies](https://www.cloudflare.com/tld-policies/)). The safe plan: **register at Porkbun, then delegate DNS to Cloudflare** (free) for Pages + R2. Namecheap and Dynadot also carry `.ai` if you prefer.

### Steps

1. Go to [porkbun.com](https://porkbun.com), create an account, enable 2FA on it (Account → Security).
2. Search `pinakes.ai` — **confirm availability and the exact price at checkout** (the registrar checkout is the only authoritative confirmation; race conditions happen).
3. Add to cart: `pinakes.ai` (required). Optionally add a defensive `pinakes.bio`/`pinakes.dev` if you want the cheap insurance — neither is needed for launch.
4. **Decline** the upsells you don't need yet (you'll use Cloudflare for DNS/email-routing, so skip Porkbun's paid DNS/email add-ons). Keep WHOIS privacy (Porkbun includes free WHOIS privacy).
5. Complete purchase.

### Point DNS at Cloudflare (so Pages + R2 work later)

You don't need Cloudflare configured today, but do this once you're ready for the site (Stage 2b):

1. Create a free Cloudflare account (see §6), **Add a site** → enter `pinakes.ai`, choose the **Free** plan ([Cloudflare onboard a domain](https://developers.cloudflare.com/fundamentals/manage-domains/add-site/)).
2. Cloudflare assigns you **two nameservers** (shown in onboarding / zone Overview).
3. In Porkbun: Domain Management → `pinakes.ai` → **Authoritative Nameservers** → replace Porkbun's with the two Cloudflare ones, copied exactly ([Cloudflare change nameservers](https://developers.cloudflare.com/dns/zone-setups/full-setup/setup/)).
4. **If Porkbun shows DNSSEC enabled, turn it OFF before switching nameservers** — switching with DNSSEC active can make the domain unreachable ([Cloudflare update-nameservers](https://developers.cloudflare.com/dns/nameservers/update-nameservers/)).
5. Propagation takes up to 24h; Cloudflare emails you when the zone goes active.

→ **Then:** the core agent wires the brand domain (`pinakes.ai`) into the generated URLs, the OpenAPI `servers` block, the `curl | sh` installer host, and the docs/site config; the **ingest-cloud agent** (`WORK_DESIGNATION.md`) owns the actual Cloudflare Pages + R2 deploy/bindings once the zone is active.

---

## 2. PyPI `pinakes` 🔴

> **The name is Pinakes — go ahead.** `pinakes` is free on PyPI and is the locked name (F3), so claim it now: set up the account + 2FA + token, and the placeholder publish that claims `pinakes` can run as soon as you hand over a token. (Account-scoped tokens cost nothing and carry over.)

**Name-reservation reality (important):** **PyPI does not reserve names without an upload.** There is no "reserve this name" button. You claim `pinakes` by **publishing a minimal package** under that name; first valid upload owns it ([Reserve a name on PyPI](https://philipkiely.com/code/pypi_name); confirmed on [Python.org Packaging discussion](https://discuss.python.org/t/is-it-possible-to-protect-or-reserve-a-package-name-on-pypi/5598)). PEP 752 (namespace prefix reservation) is still a proposal, not available. So the play is: **you create the account + a scoped token, I publish a 10-minute placeholder** that legitimately claims the slot (we will ship the real client, so this is not name-squatting). Note also the community norm: hold a name only if you'll actually publish — we will, so we're clear.

### Steps (founder)

1. Create an account at [pypi.org/account/register](https://pypi.org/account/register/) (use a durable, role-style address you control long-term, not a personal throwaway).
2. Verify your email.
3. **Enable 2FA** — Account settings → "Add 2FA with authentication application" → scan the QR / enter the TOTP secret into your authenticator. PyFound recommends provisioning **two** methods plus **recovery codes** ([PyPI 2FA help](https://pypi.org/help/)). 2FA is mandatory for uploads.
4. **Generate a scoped API token** — Account settings → API tokens → "Add API token." Since the project doesn't exist yet, create an **account-scoped** token now (name it e.g. `pinakes-bootstrap`). The token can only upload, not log in or delete ([Start using 2FA and API tokens on PyPI](https://pyfound.blogspot.com/2020/01/start-using-2fa-and-api-tokens-on-pypi.html)). It is shown **once** — copy it immediately.
5. **Hand the token to me safely** — never paste it into a file that gets committed. Either:
   - export it locally for the upload session: `export TWINE_PASSWORD='pypi-AgE...'` and `export TWINE_USERNAME='__token__'`, or
   - drop it in `~/.pypirc` (chmod 600), which is git-ignored by default and not in this repo.
   The repo `.gitignore` already excludes secrets; I will never write the token to a tracked file.
6. (Optional, recommended for the long run) After the first publish creates the project, **scope the token down to the `pinakes` project** and delete the broad account token, or migrate to **Trusted Publishing** from GitHub Actions so no long-lived token exists at all ([PyPI Trusted Publishers](https://docs.pypi.org/trusted-publishers/)).

→ **Then Claude will:** as soon as you hand over a token, script the placeholder build (a minimal `pyproject.toml` + stub package named `pinakes` with the real description and project URLs pointing at the brand domain / the founder's personal GitHub repo), build the sdist+wheel, and run `twine upload` using `__token__` + your token from the env var — claiming `pinakes` within ~10 minutes. The real thin Python REST client (per `DECISIONS.md` F2) replaces the stub in Stage 2b. After publish I'll wire a GitHub Actions Trusted Publisher so future releases need no stored token.

---

## 3. npm `pinakes` 🔴

> **The name is Pinakes — go ahead.** As with PyPI (§2), `pinakes` is the locked name and is free on npm. Create the account + 2FA, then the publish that claims `pinakes` can run as soon as you're authenticated or hand over a token.

**Name-claim reality:** publishing an **unscoped** package named `pinakes` claims the global name — first publisher owns it ([npm: creating and publishing unscoped public packages](https://docs.npmjs.com/creating-and-publishing-unscoped-public-packages/)). We want the bare top-level name (e.g. `pinakes`), not a scoped `@scope/name`, so this is an unscoped publish. `npm view pinakes` returning a 404 means the name is still free; package details mean it's taken.

### Steps (founder)

1. Create an account at [npmjs.com/signup](https://www.npmjs.com/signup).
2. **Enable 2FA** — Account → Two-Factor Authentication → enable for **"Authorization and Publishing"** (the stronger setting). You'll be prompted for 2FA on publish whether you approve in the CLI or on npmjs.com ([npm publish docs](https://docs.npmjs.com/cli/v11/commands/npm-publish/)).
3. Then either:
   - **(simplest) run `npm login`** in your terminal once and tell me when it's done — I publish from your authenticated session, you approve the 2FA prompt; **or**
   - **(automation) generate a Granular Access / Automation token** — npmjs.com → Access Tokens → choose an **Automation** token (bypasses the interactive 2FA prompt for CI) and hand it to me via `export NPM_TOKEN=...` / a git-ignored `.npmrc`. Don't commit it.

### Note on which to choose

For a one-time name claim, `npm login` + you tapping the 2FA prompt is the least-secret-exposure path. The Automation token only matters once we're publishing real releases from CI — and even then npm's **Trusted Publishing** (OIDC from GitHub Actions) is the no-token endgame ([npm tokens / trusted publishing](https://docs.npmjs.com/cli/v11/commands/npm-publish/)).

→ **Then Claude will:** scaffold a minimal placeholder `package.json` (name `pinakes`, the real description, `homepage`/`repository`/`bugs` pointing at the brand domain and the founder's personal GitHub repo, a stub `bin` or README explaining the package is the CLI/JS shim) and run `npm publish --access public` once you've run `npm login` or provided an automation token — claiming `pinakes` immediately. The real npm artifact (the JS shim that fetches the signed binary, per the single-static-binary distribution plan) replaces the stub in Stage 2b.

---

## 4. GitHub repo — founder's **personal account** (no org) 🔴

Per `DECISIONS.md` **X2**, the repo lives on your **personal GitHub account** for now — **no organization**. Reasons: it's simpler, costs nothing, and an org isn't worth committing to until the project is bigger. **Transferring to an org later is easy and lossless:** GitHub auto-redirects the old URL (clones, `git remote`s, and links keep working) when you transfer the repo. So: personal repo now, org only if/when the project grows.

> **Heads-up on the repo name:** name the repo `pinakes` (matching the locked brand). GitHub redirects on rename if you ever change it, so it's the cheapest identity string to adjust later — but `pinakes` is the right name now.

### Create the repo (founder)

1. Go to [github.com/new](https://github.com/new) (or **+** menu → **New repository**) while signed in to **your personal account**.
2. **Owner:** your personal username (the default). **Repository name:** `pinakes`.
3. Visibility: **Private** until launch is the safe default (you can flip to Public anytime); Public is also fine if you're comfortable building in the open.
4. **Create it empty** — no README, license, or `.gitignore` from GitHub; we already have content locally and I'll add the right license per the copyleft analysis (X3). A non-empty repo would just cause a push conflict.
5. (Hygiene, not blocking) Make sure **2FA is enabled on your personal account** (Settings → Password and authentication) — it protects the repo and is required for some publishing flows.

> **Community-health files** (SECURITY.md, issue/PR templates, funding) — on a personal account these live **inside the repo itself** (in `.github/` and/or the repo root), not in a separate `.github` org repo. I'll add them there. If you move to an org later, you can split them into an org-wide `.github` repo at that point.

### Give Claude / the working repo a home

This local repo at `/Users/tristanfarmer/Projects/operon` is already a git repo with our build artifacts. Once the **empty** personal repo exists, push it. From the repo root, substituting **your GitHub username** for `<user>`:

```bash
# HTTPS (uses a GitHub PAT or gh auth):
git remote add origin https://github.com/<user>/pinakes.git
# — or SSH, if you have keys set up:
# git remote add origin git@github.com:<user>/pinakes.git

git branch -M main
git push -u origin main
```

If `origin` already exists, use `git remote set-url origin <url>` instead of `add`. Authenticate first with `gh auth login` (GitHub CLI) or a Personal Access Token. **I need your GitHub username** to fill in `<user>` (per X2).

→ **Then Claude will:** once the remote is live, wire CI (the contract-freeze guard that rejects connector PRs touching `engine/`/`idl/` per `DECISIONS.md` F8, plus the parity/test gates), add `CODEOWNERS`, add in-repo `.github/` community-health files — SECURITY.md (pointing at the biosecurity posture once it lands) + issue/PR templates — and stand up the signed-release workflow (Sigstore/cosign + syft SBOM + Trusted Publishing to PyPI/npm) targeting this repo. I will not push to your GitHub or change remote settings without you doing the `git push` / auth step yourself.

---

## 5. Homebrew tap — `<user>/homebrew-tap` 🔴

Create the repo now (under your **personal account**, same as §4), empty; the formula is generated later in the build (Stage 2b, with the signed release). Homebrew resolves `brew install <user>/tap/pinakes` to the GitHub repo literally named `homebrew-tap` under your account, so the repo must exist and be **public** for the tap to work. Create it at [github.com/new](https://github.com/new) named exactly **`homebrew-tap`**, public, with a one-line README ("Homebrew tap for Pinakes — `brew install <user>/tap/pinakes`"). That's all for now.

> The formula/CLI name is `pinakes` (the locked brand). The repo name `homebrew-tap` is fixed by Homebrew convention; the tap path `<user>/...` just uses your GitHub username.

→ **Then Claude will:** generate the `Formula/pinakes.rb` (pointing at the signed release artifacts + checksums) and the tap README during the Stage 2b release work, and open it as a PR against this repo so `brew install <user>/tap/pinakes` works at launch.

---

## 6. Cloud accounts — Cloudflare (+ domain DNS) ⚪ later

> **Scope note — this section is mostly handled elsewhere now.** Per `WORK_DESIGNATION.md`, **all cloud / hosting / deploy / arXiv ingestion is owned by the separate "ingest-cloud" agent, not the core build agent (me).** That includes **GCP** (Cloud Run + Cloud SQL), the snapshot-store cloud backend, AWS Open Data registration, and the CI/CD infra. And the **founder already has a GCP account with credits**, so the "apply for GCP for Startups" step below is no longer a blocking founder action — it's recorded for reference only. What's genuinely left for the founder here is the **Cloudflare account + delegating the domain's DNS** (which the founder controls because it's tied to the registrar in §1). None of this blocks the engine (Stage 0/1).

### Cloudflare (R2 + Pages, free) — *founder action*

Create a free account at [dash.cloudflare.com/sign-up](https://dash.cloudflare.com/sign-up). The free tier covers **Pages** (the marketing/docs site) and gets us into **R2** (snapshot store / object storage — no egress fees, which matters for the cost model). Add the brand domain as a zone once §1 is done (the nameserver delegation steps are in §1). The ingest-cloud agent wires R2/Pages *to* this account; you just need the account to exist and the domain delegated.

### GCP — *already handled (ingest-cloud lane)*

The hosted service runs on **Cloud Run + Cloud SQL** (all-GCP + Cloudflare; **no Supabase** — Cloud SQL/Postgres is the metadata DB, with in-house machine API-key auth as the primary auth and Firebase Auth or in-house for the human dashboard). **You already have a GCP account with credits, and the ingest-cloud agent owns the GCP build-out**, so there's no founder cloud-provisioning action required here. *(For reference only, if the credit ever needs topping up:* the [Google for Startups Cloud Program](https://cloud.google.com/startup) offers a Start tier — ~$2,000/12mo for sub-5-year, non-VC-backed companies — and larger Scale/AI tiers for funded startups; re-apply there if the existing credit runs short.)*

### Later — AWS Open Data Sponsorship Program *(ingest-cloud lane)*

This is the path for hosting **the project's own open datasets/snapshots** publicly, *not* for running the service, and it sits in the ingest-cloud agent's lane. The [AWS Open Data Sponsorship Program](https://aws.amazon.com/opendata/open-data-sponsorship-program/) covers storage + egress for high-value, cloud-optimized public datasets for **2 years (renewable)**. It requires a data dictionary/README, a tutorial notebook, and a **dedicated AWS account used only for the dataset** ([apply here](https://application.opendata.aws/)). File this for when there's a published snapshot worth registering on the Registry of Open Data — it's a cost-saver, not a launch dependency.

→ **Then Claude (core) will:** nothing cloud-side — the Cloud Run service, Cloud SQL schema/migrations, R2 bindings, and Pages project are the **ingest-cloud agent's** deliverables (`WORK_DESIGNATION.md`; `DECISIONS.md` X7; `BUILD_ROADMAP.md` Stage 2b/4). On the core side I just keep the snapshot-store interface (`snapshot.Backend`) clean so the R2/S3 backend drops in. Once the Cloudflare account + zone are active, the ingest-cloud agent wires R2 + Pages onto it.

---

## 7. Biomedical QA / ground-truth owner 🟡

**The one human gate for source quality.** Per `DECISIONS.md` F6 / X8 and `BUILD_ROADMAP.md` §1 rule 2 (*author ≠ verifier*): agents build the connectors, capture candidate UI ground truth, and run the adversarial harness — **but no source can be promoted above L1 (basic retrieval) to L2/L3 (filter-semantics / byte-identical `verify()`) without a qualified human signing off that the captured ground truth is correct.** Determinism is only as trustworthy as the truth it's measured against; this role is that anchor.

### Role brief

- **Scope:** capture and sign off the UI/source-of-truth ground truth for each connector (e.g., "this NCBI Virus web query genuinely returns N Ebola sequences with these filter semantics"), so the engine's count-reconciled, complete-or-fail output can be validated against reality. Approve/deny each source's promotion above L1.
- **Commitment:** part-time / contract — it's per-connector review, not full-time, especially during the depth-first Stage 1 (NCBI Virus, PDB, AlphaFold, Ensembl, UniProt — the 5-connector first wave) and the Stage 3 breadth factory.
- **Background:** biology / bioinformatics literacy — comfortable with NCBI/Ensembl/UniProt/PDB web UIs, query semantics, and identifier systems. Does **not** need to code; needs to judge biological correctness.
- **Why it's the gate:** this directly addresses the north-star Ebola failure (identical query → 106/15/5 sequences). The engine guarantees byte-identical *reproducibility*; this person guarantees the thing being reproduced is *correct*. Without them, "deterministic" risks meaning "consistently wrong."

### Where it intersects the outreach track

Promoting NCBI-sourced data above L1 also depends on the **NCBI/EBI written pooled-key permission** (`DECISIONS.md` X6) — see `outreach/email-ncbi.md` and `outreach/email-ebi.md`. The QA owner validates correctness; the NCBI/EBI letters clear the *permission* to broker pooled keys. Both must land before a sensitive source goes live. The copyleft and biosecurity gates (X3/X4) for specific sources are in `outreach/counsel-brief.md`.

→ **Then Claude will:** build the UI-capture harness and produce candidate ground-truth fixtures for each connector so the QA owner's job is *review-and-sign* rather than *capture-from-scratch* — they're handed a diff to approve, not a blank sheet. Source-promotion stays code-blocked above L1 until a sign-off is recorded.

---

## Sources

- .bio pricing: [TLD-List](https://tld-list.com/tld/bio) · [Porkbun](https://porkbun.com/products/domains) · [Namecheap](https://www.namecheap.com/domains/registration/gtld/bio/) · [Dynadot](https://www.dynadot.com/domain/bio)
- Cloudflare Registrar (no .bio): [TLD policies](https://www.cloudflare.com/tld-policies/) · [.bio request](https://community.cloudflare.com/t/bio-domain/785129) · DNS setup: [add a site](https://developers.cloudflare.com/fundamentals/manage-domains/add-site/) · [change nameservers](https://developers.cloudflare.com/dns/zone-setups/full-setup/setup/) · [update nameservers / DNSSEC](https://developers.cloudflare.com/dns/nameservers/update-nameservers/)
- PyPI: [name reservation reality](https://philipkiely.com/code/pypi_name) · [packaging discussion](https://discuss.python.org/t/is-it-possible-to-protect-or-reserve-a-package-name-on-pypi/5598) · [2FA + tokens](https://pyfound.blogspot.com/2020/01/start-using-2fa-and-api-tokens-on-pypi.html) · [help/2FA](https://pypi.org/help/) · [Trusted Publishers](https://docs.pypi.org/trusted-publishers/)
- npm: [unscoped publish](https://docs.npmjs.com/creating-and-publishing-unscoped-public-packages/) · [npm publish / 2FA / tokens](https://docs.npmjs.com/cli/v11/commands/npm-publish/)
- GitHub: [create a repository](https://docs.github.com/en/repositories/creating-and-managing-repositories/creating-a-new-repository) · [transferring a repository](https://docs.github.com/en/repositories/creating-and-managing-repositories/transferring-a-repository) (lossless, auto-redirects — for the personal-repo→org move later)
- GCP (reference only — ingest-cloud lane; founder already has credits): [Startups program benefits/tiers](https://cloud.google.com/startup/benefits) · [apply](https://cloud.google.com/startup)
- AWS Open Data: [Sponsorship Program](https://aws.amazon.com/opendata/open-data-sponsorship-program/) · [application](https://application.opendata.aws/)
