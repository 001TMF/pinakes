# Releasing Pinakes

This document describes how a Pinakes release is built, signed, and published, and
the remaining **founder gates** that must be cleared before the first public signed
release. The engineering pipeline is already in place; the gates are names, domains,
and account/permission actions a maintainer must take.

## How a release works

A push of a `v*` tag drives `.github/workflows/release.yml`:

1. **`gate` job** runs the full CI suite (`make ci`: gofmt, vet, go.mod-tidy,
   IDL drift guard, build, `go test ./... -race`, pinned `govulncheck`). The
   build/sign/publish job **`needs: gate`**, so a signature can never attest to an
   unproven artifact.
2. **`goreleaser` job** (`id-token: write` for keyless signing) runs GoReleaser v2
   per `.goreleaser.yaml`:
   - static cross-build — linux/darwin/windows × amd64/arm64, `CGO_ENABLED=0`,
     `-trimpath`, stripped ldflags, `mod_timestamp` pinned to the commit (reproducible);
   - a **CycloneDX SBOM** per archive (syft);
   - **cosign keyless** signing of `checksums.txt` via Sigstore + GitHub OIDC;
   - a GitHub Release carrying the archives, `checksums.txt`, the cosign
     `.sig`/`.pem`, and the SBOMs.

## Installing (single command)

```sh
curl -fsSL https://get.pinakes.sh | sh
```

`install.sh` resolves the latest release, downloads the platform archive, **always**
verifies the SHA-256 checksum, and — when `cosign` is present — verifies the keyless
signature against an **exact** certificate identity before installing. Override the
source repo with `PINAKES_REPO=owner/repo`.

> Additional single-command paths (an `npm`/`npx` wrapper, a Homebrew tap, the
> `claude mcp add pinakes …` one-liner for agent setup) and an API-key config
> command are being designed — see **Setup-UX improvements (in progress)** below.

## Verifying a release manually

```sh
# checksum
sha256sum --ignore-missing -c checksums.txt
# signature (keyless; identity is pinned to the tagged release workflow)
cosign verify-blob \
  --certificate-identity "https://github.com/001TMF/pinakes/.github/workflows/release.yml@refs/tags/vX.Y.Z" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  --signature checksums.txt.sig --certificate checksums.txt.pem \
  checksums.txt
```

Verifying the one signature over `checksums.txt` transitively verifies every archive.

## Founder gates (before the first public signed release)

None of these block further engineering; they block *publishing a verifiable public
release*. In rough priority order:

1. **Confirm the license.** `LICENSE` proposes **Apache-2.0** (added in the same PR as
   this doc). Apache-2.0 is the common default for developer/agent infrastructure (patent
   grant, broad adoption) and is compatible with a separate commercial hosted service.
   If a different posture is wanted (MIT for maximal permissiveness, or a
   source-available / BSL license to limit third-party hosting of the engine), swap the
   `LICENSE` file before tagging — re-licensing later, once external contributors exist,
   is much harder.
2. **Publish under the public owner `001TMF/pinakes`.** The cosign certificate identity
   `install.sh` checks is pinned to
   `https://github.com/001TMF/pinakes/.github/workflows/release.yml@refs/tags/<tag>`. If
   the repo is ever released from a different owner, default signature
   verification will **fail** for users — either keep releasing from `001TMF/pinakes`, or update
   the `REPO` default in `install.sh` (and this doc's verify command) to match the actual
   owner.
3. **Register the domains.** Register `pinakes.sh` and stand up **`get.pinakes.sh`** to
   serve `install.sh` (e.g. a Cloudflare Pages/Worker that returns the `install.sh` from
   the latest tag). Until this exists, the `curl | sh` one-liner has nothing to fetch.
   **Vanity import path (REQUIRED for `go get`/`go install`).** The Go module path is
   `pinakes.sh/pinakes`, so `https://pinakes.sh/pinakes` must serve a static page carrying
   the go-import meta tag pointing at the GitHub repo:
   `<meta name="go-import" content="pinakes.sh/pinakes git https://github.com/001TMF/pinakes">`
   (also serve it for any `?go-get=1` subpath request). Until this page is live, `go install
   pinakes.sh/pinakes/cmd/pinakes@latest` cannot resolve — though `curl | sh` and a local
   `replace` directive are unaffected (they bypass module resolution). Cosign signing identity
   is independent of the module path: it follows the GitHub repo where `release.yml` runs
   (`github.com/001TMF/pinakes`), so the vanity path does not change verification.
4. **Reserve the package names.** Reserve `pinakes` on **PyPI** and **npm** if shipping
   `pip`/`npm` wrapper packages (see the setup-UX plan for the npm wrapper design).
5. **Wire Homebrew.** Create the **`pinakes-sh/homebrew-tap`** repo and a
   **`HOMEBREW_TAP_GITHUB_TOKEN`** Actions secret, then fill the `brews:` block in
   `.goreleaser.yaml` (it is intentionally left commented with these prerequisites noted).
6. **Branch + tag protection.** Protect `main` (require PRs + green CI, no direct pushes)
   and restrict who may create `v*` tags. The keyless-signing trust model assumes only
   authorized maintainers can trigger `release.yml`; tag protection is what enforces that.

## Cutting a release (once the gates are cleared)

1. Confirm `main` is green (`make ci`).
2. Pick a semver `vX.Y.Z`.
3. Tag and push: `git tag vX.Y.Z && git push origin vX.Y.Z`.
4. Watch `release.yml` (`gate` → `goreleaser`).
5. On a clean machine, install via the one-liner and confirm it verifies.
6. Smoke-test: `pinakes version`, `pinakes catalog` (lists the sources), and a
   `pinakes mcp` `initialize` + `tools/list`.

## Setup-UX improvements (in progress)

A planning workflow is designing, for a future PR: an `npm`/`npx` wrapper that downloads
the prebuilt platform binary (the esbuild/biome pattern), the `claude mcp add pinakes`
one-liner for one-command agent setup, an API-key configuration mechanism
(`pinakes config set-key …`, with the key kept strictly off the determinism hash path),
and an MCP prompt that surfaces in-agent to guide key setup. This section will be updated
when those land.

## Status

| Area | State |
| --- | --- |
| CI gate (`make ci`) + frozen-path guard | done |
| Signed-release pipeline (`release.yml` + GoReleaser + cosign + SBOM) | done |
| `install.sh` (checksum always + cosign when present) | done |
| `LICENSE` | proposed (Apache-2.0; founder-confirm) |
| `SECURITY.md` | done |
| Public owner / domains / package names / Homebrew / protections | founder-gated (above) |
