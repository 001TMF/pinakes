# Founder Actions — Provenir

A step-by-step action pack for standing up the **Provenir** identity surface: domain, package slots, GitHub org, Homebrew tap, cloud accounts, and the one human gate that lets a data source be promoted above L1.

Brand: **Provenir** · domain **provenir.bio** · CLI `provenir` · package `provenir` (PyPI + npm) · GitHub org `provenir-bio` · Homebrew tap `provenir-bio/homebrew-tap` · API-key prefix `prv_live_`.

Read this top-to-bottom once, then work the checklist. Each numbered section ends with **"→ Then Claude will: …"** — what I automate the moment your part is done. These map to the open external items **X1, X2, X6, X7, X8** in `DECISIONS.md`.

> **Why this exists now:** none of these block the engine build (Stage 0 / Stage 1 proceed regardless), but they *do* block distribution, the hosted service, and source go-live. The two that are squatting-sensitive — package names and the GitHub org — are 🔴 do-now precisely because someone else can take them while you wait.

---

## Checklist

| # | Item | Priority | Owner | Blocks | Est. time / cost |
|---|------|----------|-------|--------|------------------|
| 1 | Register **provenir.bio** (defensive: provenir.com, provenir.ai) | 🔴 now | Founder | Site, hosted API, signup URLs, all branded links | ~10 min · **~$5.66 yr-1 / ~$58/yr renew** (.bio) + ~$11/yr (.com) + ~$83/yr (.ai) |
| 2 | **PyPI** account + 2FA + scoped API token; claim `provenir` | 🔴 now | Founder → Claude | `pip install provenir`; name squatting | ~10 min · free |
| 3 | **npm** account + 2FA; claim `provenir` | 🔴 now | Founder → Claude | `npm i -g provenir`; name squatting | ~10 min · free |
| 4 | Create GitHub org **provenir-bio** + push working repo | 🔴 now | Founder → Claude | CI, release pipeline, repo home, tap | ~10 min · free |
| 5 | Create empty **provenir-bio/homebrew-tap** repo | 🔴 now | Founder | `brew install` channel (formula lands later) | ~2 min · free |
| 6 | **GCP for Startups** credit + **Cloudflare** account | ⚪ later | Founder | Hosted service (Stage 4), site hosting (Stage 2b) | ~30 min apply · $0 now (credit-funded) |
| 7 | Recruit a **Biomedical QA / ground-truth owner** | 🟡 counsel-adjacent | Founder (hire/contract) | Promoting any source above L1 (Stage 1+) | Ongoing · part-time/contract |

Counsel-track items (X3 copyleft, X4 biosecurity/IBBIS, X5 controlled-access) and the NCBI/EBI pooled-key permission emails (**X6**) are covered separately in `outreach/email-ncbi.md`, `outreach/email-ebi.md`, and `outreach/counsel-brief.md` — section 7 below and item §6 cross-reference them where they intersect.

---

## 1. Domain registration — `provenir.bio` (+ defensive `.com` / `.ai`) 🔴

**The price reality:** `.bio` is **not** a cheap TLD to hold. The headline ~$5 you see is a first-year promo; the **renewal is ~$58/yr**. Budget for the renewal, not the teaser. Across ~100 registrars the floor is roughly $4.66 first-year with renewals in the $56–60 range ([TLD-List .bio](https://tld-list.com/tld/bio)).

**Registrar recommendation: Porkbun.** It sells `.bio`, the pricing is transparent, and it hands you the nameserver control you need to delegate DNS to Cloudflare for Pages + R2 later.

Current Porkbun pricing (verified at [porkbun.com/products/domains](https://porkbun.com/products/domains)):

| TLD | Register (yr 1) | Renewal | Notes |
|-----|-----------------|---------|-------|
| `.bio` | **$5.66** (sale; list $58.19) | **$58.19/yr** | The brand domain — register first. |
| `.com` | $11.08 | $11.08/yr | Defensive — cheap, grab it. |
| `.ai` | $82.70 | $82.70/yr | Defensive — expensive; optional, decide on budget. |

**Note on Cloudflare Registrar:** I checked — **Cloudflare Registrar does not support `.bio`** ([Cloudflare TLD policies](https://www.cloudflare.com/tld-policies/); there's an open [feature request for .bio](https://community.cloudflare.com/t/bio-domain/785129)). So you cannot register the brand domain there. The plan is therefore: **register at Porkbun, then delegate DNS to Cloudflare** (free) for Pages + R2. Cloudflare Registrar sells at-cost but only for the ~400 TLDs it supports — `.bio` isn't one of them. Namecheap (~$5.98 yr-1) and Dynadot (~$5.57 yr-1) also carry `.bio` if you prefer ([Namecheap .bio](https://www.namecheap.com/domains/registration/gtld/bio/), [Dynadot .bio](https://www.dynadot.com/domain/bio)) — same renewal-cost caveat applies everywhere.

### Steps

1. Go to [porkbun.com](https://porkbun.com), create an account, enable 2FA on it (Account → Security).
2. Search `provenir` — **confirm availability at checkout** (we verified `.bio` looked free via registry checks, but the registrar checkout is the only authoritative confirmation; race conditions happen).
3. Add to cart: `provenir.bio` (required), `provenir.com` (recommended — $11 is cheap insurance), `provenir.ai` (optional — only if the $83/yr is worth it to you defensively).
4. **Decline** the upsells you don't need yet (you'll use Cloudflare for DNS/email-routing, so skip Porkbun's paid DNS/email add-ons). Keep WHOIS privacy (Porkbun includes free WHOIS privacy).
5. Complete purchase.

### Point DNS at Cloudflare (so Pages + R2 work later)

You don't need Cloudflare configured today, but do this once you're ready for the site (Stage 2b):

1. Create a free Cloudflare account (see §6), **Add a site** → enter `provenir.bio`, choose the **Free** plan ([Cloudflare onboard a domain](https://developers.cloudflare.com/fundamentals/manage-domains/add-site/)).
2. Cloudflare assigns you **two nameservers** (shown in onboarding / zone Overview).
3. In Porkbun: Domain Management → `provenir.bio` → **Authoritative Nameservers** → replace Porkbun's with the two Cloudflare ones, copied exactly ([Cloudflare change nameservers](https://developers.cloudflare.com/dns/zone-setups/full-setup/setup/)).
4. **If Porkbun shows DNSSEC enabled, turn it OFF before switching nameservers** — switching with DNSSEC active can make the domain unreachable ([Cloudflare update-nameservers](https://developers.cloudflare.com/dns/nameservers/update-nameservers/)).
5. Propagation takes up to 24h; Cloudflare emails you when the zone goes active.

→ **Then Claude will:** add `provenir.bio` to all generated URLs, the OpenAPI `servers` block, the `curl | sh` installer host, the docs/site config, and the signup/status endpoints; and prepare the Cloudflare Pages + R2 bindings so the site and snapshot store deploy onto the zone once it's active.

---

## 2. PyPI `provenir` 🔴

**Name-reservation reality (important):** **PyPI does not reserve names without an upload.** There is no "reserve this name" button. You claim `provenir` by **publishing a minimal package** under that name; first valid upload owns it ([Reserve a name on PyPI](https://philipkiely.com/code/pypi_name); confirmed on [Python.org Packaging discussion](https://discuss.python.org/t/is-it-possible-to-protect-or-reserve-a-package-name-on-pypi/5598)). PEP 752 (namespace prefix reservation) is still a proposal, not available. So the play is: **you create the account + a scoped token, I publish a 10-minute placeholder** that legitimately claims the slot (we will ship the real client, so this is not name-squatting). Note also the community norm: hold a name only if you'll actually publish — we will, so we're clear.

### Steps (founder)

1. Create an account at [pypi.org/account/register](https://pypi.org/account/register/) (use a durable, role-style address you control long-term, not a personal throwaway).
2. Verify your email.
3. **Enable 2FA** — Account settings → "Add 2FA with authentication application" → scan the QR / enter the TOTP secret into your authenticator. PyFound recommends provisioning **two** methods plus **recovery codes** ([PyPI 2FA help](https://pypi.org/help/)). 2FA is mandatory for uploads.
4. **Generate a scoped API token** — Account settings → API tokens → "Add API token." Since the project doesn't exist yet, create an **account-scoped** token now (name it e.g. `provenir-bootstrap`). The token can only upload, not log in or delete ([Start using 2FA and API tokens on PyPI](https://pyfound.blogspot.com/2020/01/start-using-2fa-and-api-tokens-on-pypi.html)). It is shown **once** — copy it immediately.
5. **Hand the token to me safely** — never paste it into a file that gets committed. Either:
   - export it locally for the upload session: `export TWINE_PASSWORD='pypi-AgE...'` and `export TWINE_USERNAME='__token__'`, or
   - drop it in `~/.pypirc` (chmod 600), which is git-ignored by default and not in this repo.
   The repo `.gitignore` already excludes secrets; I will never write the token to a tracked file.
6. (Optional, recommended for the long run) After the first publish creates the project, **scope the token down to the `provenir` project** and delete the broad account token, or migrate to **Trusted Publishing** from GitHub Actions so no long-lived token exists at all ([PyPI Trusted Publishers](https://docs.pypi.org/trusted-publishers/)).

→ **Then Claude will:** script the placeholder build (a minimal `pyproject.toml` + stub `provenir` package with the real description and project URLs pointing at `provenir.bio` / the GitHub org), build the sdist+wheel, and run `twine upload` using `__token__` + your token from the env var — claiming the name within ~10 minutes. The real thin Python REST client (per `DECISIONS.md` F2) replaces the stub in Stage 2b. After publish I'll wire a GitHub Actions Trusted Publisher so future releases need no stored token.

---

## 3. npm `provenir` 🔴

**Name-claim reality:** publishing an **unscoped** package named `provenir` claims the global name — first publisher owns it ([npm: creating and publishing unscoped public packages](https://docs.npmjs.com/creating-and-publishing-unscoped-public-packages/)). We want the bare `provenir`, not `@provenir-bio/provenir`, so this is an unscoped publish. `npm view provenir` returning a 404 means the name is still free; package details mean it's taken.

### Steps (founder)

1. Create an account at [npmjs.com/signup](https://www.npmjs.com/signup).
2. **Enable 2FA** — Account → Two-Factor Authentication → enable for **"Authorization and Publishing"** (the stronger setting). You'll be prompted for 2FA on publish whether you approve in the CLI or on npmjs.com ([npm publish docs](https://docs.npmjs.com/cli/v11/commands/npm-publish/)).
3. Then either:
   - **(simplest) run `npm login`** in your terminal once and tell me when it's done — I publish from your authenticated session, you approve the 2FA prompt; **or**
   - **(automation) generate a Granular Access / Automation token** — npmjs.com → Access Tokens → choose an **Automation** token (bypasses the interactive 2FA prompt for CI) and hand it to me via `export NPM_TOKEN=...` / a git-ignored `.npmrc`. Don't commit it.

### Note on which to choose

For a one-time name claim, `npm login` + you tapping the 2FA prompt is the least-secret-exposure path. The Automation token only matters once we're publishing real releases from CI — and even then npm's **Trusted Publishing** (OIDC from GitHub Actions) is the no-token endgame ([npm tokens / trusted publishing](https://docs.npmjs.com/cli/v11/commands/npm-publish/)).

→ **Then Claude will:** scaffold a minimal placeholder `package.json` (name `provenir`, the real description, `homepage`/`repository`/`bugs` pointing at `provenir.bio` and the GitHub org, a stub `bin` or README explaining the package is the Provenir CLI/JS shim) and run `npm publish --access public` once you've run `npm login` or provided an automation token — claiming `provenir` immediately. The real npm artifact (the JS shim that fetches the signed `provenir` binary, per the single-static-binary distribution plan) replaces the stub in Stage 2b.

---

## 4. GitHub org `provenir-bio` 🔴

You said you'll create the org. Here's the exact path plus the repos to stand up and how to give me a home for the working repo.

### Create the org (founder)

1. Go to [github.com/account/organizations/new](https://github.com/account/organizations/new) (or profile picture → **Your organizations** → **New organization**).
2. Choose the **Free** plan — it gives unlimited public repos with the full feature set, which is all we need ([GitHub: creating a new organization](https://docs.github.com/en/organizations/collaborating-with-groups-in-organizations/creating-a-new-organization-from-scratch)).
3. Organization name: **`provenir-bio`** (this becomes `github.com/provenir-bio`). Billing email: a durable address you control.
4. Skip inviting members for now (add me/teammates later as needed).
5. In org **Settings → enable 2FA requirement** for members once collaborators join (good hygiene; not blocking).

### Recommended initial repos

| Repo | Purpose | Visibility |
|------|---------|------------|
| `provenir-bio/provenir` | Main monorepo — the Go engine, CLI, MCP, REST, connectors (this working repo). | Public (or private until launch, your call) |
| `provenir-bio/homebrew-tap` | Homebrew tap (see §5). | Public (required for `brew`) |
| `provenir-bio/.github` | Org-wide community health files — README, issue/PR templates, SECURITY.md, funding. | Public |

Create `provenir` and `.github` as **empty** (no README/license — we already have content locally and I'll add the right license per the copyleft analysis). Create `homebrew-tap` per §5.

### Give Claude / the working repo a home

This local repo at `/Users/tristanfarmer/Projects/operon` is already a git repo with our build artifacts. Once the org and an **empty** `provenir-bio/provenir` repo exist, push it. From the repo root:

```bash
# HTTPS (uses a GitHub PAT or gh auth):
git remote add origin https://github.com/provenir-bio/provenir.git
# — or SSH, if you have keys set up:
# git remote add origin git@github.com:provenir-bio/provenir.git

git branch -M main
git push -u origin main
```

If `origin` already exists, use `git remote set-url origin <url>` instead of `add`. Authenticate first with `gh auth login` (GitHub CLI) or a Personal Access Token.

→ **Then Claude will:** once the remote is live, wire CI (the contract-freeze guard that rejects connector PRs touching `engine/`/`idl/` per `DECISIONS.md` F8, plus the parity/test gates), add `CODEOWNERS`, populate `.github` with SECURITY.md (pointing at the biosecurity posture once it lands) + issue/PR templates, and stand up the signed-release workflow (Sigstore/cosign + syft SBOM + Trusted Publishing to PyPI/npm) targeting this org. I will not push to your GitHub or change remote settings without you doing the `git push` / auth step yourself.

---

## 5. Homebrew tap — `provenir-bio/homebrew-tap` 🔴

Create the repo now, empty; the formula is generated later in the build (Stage 2b, with the signed release). Homebrew resolves `brew install provenir-bio/tap/provenir` to the GitHub repo literally named `homebrew-tap` under the `provenir-bio` org, so the repo must exist and be **public** for the tap to work. Create it at [github.com/organizations/provenir-bio/repositories/new](https://github.com/organizations/provenir-bio/repositories/new) named exactly **`homebrew-tap`**, public, with a one-line README ("Homebrew tap for Provenir — `brew install provenir-bio/tap/provenir`"). That's all for now.

→ **Then Claude will:** generate the `Formula/provenir.rb` (pointing at the signed release artifacts + checksums) and the tap README during the Stage 2b release work, and open it as a PR against this repo so `brew install provenir-bio/tap/provenir` works at launch.

---

## 6. Cloud accounts — GCP credit + Cloudflare ⚪ later

Neither blocks the engine (Stage 0/1). They're prerequisites for the **hosted service** (Stage 4) and the **site/snapshot store** (Stage 2b). Apply early, though — GCP review takes 7–21 days.

### GCP for Startups (the build bootstraps on the credit)

The plan runs the hosted service on **Cloud Run + Cloud SQL**, funded by the Google for Startups Cloud Program credit. Tiers, current as of the [Startups program benefits page](https://cloud.google.com/startup/benefits):

- **Start tier** — for companies **< 5 years old that have *not* taken institutional VC**: **$2,000 credit for 12 months** + $200 training credits. **This is almost certainly your tier** at this stage — it requires no funding and is the right fit to bootstrap Cloud Run + Cloud SQL.
- **Scale tier** — VC-backed (seed–Series A): up to **$200,000** over two years.
- **AI tier** — for startups building on Gemini/Vertex as the core product: up to **$350,000** over two years (Year 1 covers 100% of eligible usage up to $250k).

**Apply:** [cloud.google.com/startup](https://cloud.google.com/startup) → complete the application (company, funding status, cloud needs). Google matches you to a tier; approval typically 7–21 days, then credits land on your billing account. If/when Provenir takes funding or leans harder on Vertex, re-apply to Scale or AI tier for the larger envelope.

### Cloudflare (R2 + Pages, free)

Create a free account at [dash.cloudflare.com/sign-up](https://dash.cloudflare.com/sign-up). The free tier covers **Pages** (the marketing/docs site) and gets us into **R2** (snapshot store / object storage — no egress fees, which matters for the cost model). Add `provenir.bio` as a zone once §1 is done (the nameserver delegation steps are in §1).

### Later — AWS Open Data Sponsorship Program

This is the path for hosting **Provenir's own open datasets/snapshots** publicly, *not* for running the service. The [AWS Open Data Sponsorship Program](https://aws.amazon.com/opendata/open-data-sponsorship-program/) covers storage + egress for high-value, cloud-optimized public datasets for **2 years (renewable)**. It requires a data dictionary/README, a tutorial notebook, and a **dedicated AWS account used only for the dataset** ([apply here](https://application.opendata.aws/)). File this for when we have a published snapshot worth registering on the Registry of Open Data — it's a cost-saver, not a launch dependency.

→ **Then Claude will:** once the GCP project + billing (on credit) exist, author the Cloud Run service + Cloud SQL schema/migrations and the deploy config; and once the Cloudflare account + zone are active, wire R2 bindings for the snapshot store and a Pages project for the site/docs. All of this code (per `DECISIONS.md` X7 and `BUILD_ROADMAP.md` §4) is built ahead of time so it activates the moment the accounts land.

---

## 7. Biomedical QA / ground-truth owner 🟡

**The one human gate for source quality.** Per `DECISIONS.md` F6 / X8 and `BUILD_ROADMAP.md` §1 rule 2 (*author ≠ verifier*): agents build the connectors, capture candidate UI ground truth, and run the adversarial harness — **but no source can be promoted above L1 (basic retrieval) to L2/L3 (filter-semantics / byte-identical `verify()`) without a qualified human signing off that the captured ground truth is correct.** Determinism is only as trustworthy as the truth it's measured against; this role is that anchor.

### Role brief

- **Scope:** capture and sign off the UI/source-of-truth ground truth for each connector (e.g., "this NCBI Virus web query genuinely returns N Ebola sequences with these filter semantics"), so the engine's count-reconciled, complete-or-fail output can be validated against reality. Approve/deny each source's promotion above L1.
- **Commitment:** part-time / contract — it's per-connector review, not full-time, especially during the depth-first Stage 1 (Ensembl, UniProt, PDB) and the Stage 3 breadth factory.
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
- GitHub org: [create an organization](https://docs.github.com/en/organizations/collaborating-with-groups-in-organizations/creating-a-new-organization-from-scratch)
- GCP: [Startups program benefits/tiers](https://cloud.google.com/startup/benefits) · [apply](https://cloud.google.com/startup)
- AWS Open Data: [Sponsorship Program](https://aws.amazon.com/opendata/open-data-sponsorship-program/) · [application](https://application.opendata.aws/)
