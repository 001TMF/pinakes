# Installing Pinakes (CLI + MCP server)

Pinakes is **one signed static Go binary** with zero runtime dependencies. The same binary is your CLI (`pinakes search …`), your local REST server (`pinakes serve`), and — the part your agent cares about — a **stdio MCP server** (`pinakes mcp`). Installing it is two moves: (1) get the binary on `PATH`, (2) register `pinakes mcp` as a stdio server in your MCP client. The fastest path does both at once.

---

## TL;DR — the one simplest path

If you already have [Claude Code](https://code.claude.com/docs/en/mcp) and Homebrew:

```bash
brew install pinakes-sh/tap/pinakes        # 1. get the binary
claude mcp add --scope user pinakes -- pinakes mcp   # 2. register it (all projects)
```

Verify:

```bash
pinakes verify          # offline self-check: snapshot + pinned-connector provenance
claude mcp list         # should show: pinakes ✓ Connected
```

That's it. No Node, no Docker, no Python, no API key.

---

## Install flows, ranked (simplest first)

### 1. Homebrew (recommended for macOS / Linux)

The most conventional path for a native binary. The tap formula is built and signed by GoReleaser, so `brew` gets a checksum-verified artifact.

```bash
brew install pinakes-sh/tap/pinakes
claude mcp add --scope user pinakes -- pinakes mcp
```

Upgrades come for free with `brew upgrade pinakes`.

### 2. Signed one-line installer (no Homebrew)

For Linux servers, CI, or anyone without brew. Mirrors the pattern Anthropic uses for the Claude Code native installer (`curl -fsSL https://claude.ai/install.sh | bash`): the script downloads a **signed `manifest.json`**, verifies the **detached cosign signature**, checks the **SHA256** of the platform binary against the manifest, then installs to `~/.local/bin` (or `/usr/local/bin`).

```bash
curl -fsSL https://get.pinakes.sh | sh
claude mcp add --scope user pinakes -- pinakes mcp
```

Pin a version and/or audit the script before piping (the trust-conscious default):

```bash
# read it first
curl -fsSL https://get.pinakes.sh -o install.sh && less install.sh && sh install.sh

# or pin a release
curl -fsSL https://get.pinakes.sh | sh -s -- --version v0.4.0
```

Manual verification, if you'd rather not trust the script's built-in check:

```bash
cosign verify-blob \
  --certificate-identity-regexp 'https://github.com/pinakes/pinakes/.*' \
  --certificate-oidc-issuer 'https://token.actions.githubusercontent.com' \
  --signature pinakes_<os>_<arch>.sig \
  --certificate pinakes_<os>_<arch>.pem \
  pinakes_<os>_<arch>
```

> Trust story: because Pinakes ships **keyless cosign signatures** (Sigstore + GitHub OIDC, the same mechanism the GitHub MCP server uses) plus per-binary SHA256 in a signed manifest, a user can prove the binary came from the official CI before it ever runs. And once installed, `pinakes verify` re-proves *data* provenance offline — a stronger install-time-to-runtime trust chain than any npx/Docker MCP server offers.

### 3. `go install` (Go developers)

Zero extra tooling if you have a Go 1.26 toolchain. No signature step (the Go module proxy + checksum DB are the integrity layer here).

```bash
go install github.com/pinakes/pinakes/cmd/pinakes@latest
claude mcp add --scope user pinakes -- pinakes mcp   # ensure $(go env GOPATH)/bin is on PATH
```

### 4. Direct binary download

From [releases](https://github.com/pinakes/pinakes/releases): grab `pinakes_<os>_<arch>`, `chmod +x`, move onto `PATH`, then run the same `claude mcp add` line. Each release also carries `checksums.txt` + `checksums.txt.sig` (cosign) and an MCP Registry `server.json`.

---

## Registering the MCP server (any client)

You only need **one** of these — they all point your client at the binary you just installed and tell it to spawn `pinakes mcp` over stdio.

### Claude Code (CLI)

```bash
# Available in every project on this machine (recommended for a global tool):
claude mcp add --scope user pinakes -- pinakes mcp

# Or only in the current project:
claude mcp add pinakes -- pinakes mcp
```

The `--`-then-command form **is** the stdio form — Claude Code defaults to stdio transport when you give it a command instead of a URL, so an explicit `--transport stdio` is optional. Everything after `--` is the literal command Claude spawns.

To share with a team via a committed file instead:

```bash
claude mcp add --scope project pinakes -- pinakes mcp   # writes ./.mcp.json
```

### Claude Desktop / generic `claude_desktop_config.json` / `.mcp.json`

Paste this `mcpServers` entry (same shape for `claude_desktop_config.json`, a project `.mcp.json`, `~/.claude.json`, or Cursor/Windsurf/Cline configs):

```json
{
  "mcpServers": {
    "pinakes": {
      "command": "pinakes",
      "args": ["mcp"]
    }
  }
}
```

If `pinakes` isn't on the GUI app's `PATH` (common on macOS GUI launches), use the absolute path — `which pinakes` to find it (e.g. `/opt/homebrew/bin/pinakes` or `~/.local/bin/pinakes`):

```json
{
  "mcpServers": {
    "pinakes": {
      "command": "/opt/homebrew/bin/pinakes",
      "args": ["mcp"]
    }
  }
}
```

No `env`, no token, no `cwd` required — Pinakes runs fully local and offline.

---

## Compared to other MCP tools

| Server | How users install it today | Runtime deps | Per-run cost |
|---|---|---|---|
| **Playwright MCP** | `claude mcp add playwright -- npx -y @playwright/mcp@latest` | Node + browser download (~5 min first run) | `npx` resolves/launches each start |
| **GitHub MCP (Go binary)** | `brew`/download binary, then `claude mcp add-json github '{"command":"github-mcp-server","args":["stdio"],…}'`; or Docker | Go binary (none) or Docker | none / container spin-up |
| **Sentry / Notion / Stripe (remote HTTP)** | `claude mcp add --transport http <name> <url>` + OAuth | network + account | hosted, network round-trips |
| **Pinakes** | `brew install pinakes-sh/tap/pinakes` **+** `claude mcp add --scope user pinakes -- pinakes mcp` | **none** (single static binary) | **none** — spawns instantly, runs offline |

Where Pinakes matches or beats peers:
- **As few steps as the GitHub MCP binary, but simpler registration** — a bare `pinakes mcp` command, not a JSON blob with a `stdio` arg and a required token.
- **No cold-start tax** like `npx` (no package resolution) and **no Docker** (no daemon/image pull) — the two biggest friction sources in peer stdio servers.
- **No account/OAuth** like the remote HTTP servers — it's local and deterministic.
- **Stronger provenance** — cosign-signed releases (like GitHub's) *plus* an offline `pinakes verify` that proves data correctness post-install, which no peer offers.

---

## Friction-elimination checklist

- [ ] **One command for the common case.** Lead with `brew install … && claude mcp add … -- pinakes mcp`. Two short lines, no flags to think about.
- [ ] **Implicit stdio.** Tell users `claude mcp add pinakes -- pinakes mcp` — don't make them type `--transport stdio`; the command form already implies it.
- [ ] **Default to `--scope user`** in docs so the tool works across all their projects, not just the one they happened to be in.
- [ ] **`get.pinakes.sh` is a short, signed, auditable redirect** to the install script; the script verifies cosign signature + SHA256 *before* it moves the binary onto `PATH`, and prints the verified version it installed.
- [ ] **Ship a copy-paste JSON block** for GUI clients, and immediately note the absolute-path fallback (`which pinakes`) — the #1 "it won't connect" cause for desktop apps.
- [ ] **`brew upgrade` / installer `--version`** make version pinning and upgrades obvious; no manual re-download dance.
- [ ] **Publish a `server.json` to the MCP Registry** (GoReleaser does this in the release pipeline) so Pinakes is discoverable/installable from registry-aware clients without copy-paste.
- [ ] **Zero hidden prerequisites.** State plainly: no Node, no Docker, no Python, no API key, works offline. That single sentence removes more friction than any flag.
- [ ] **End every flow with a verify step** (`pinakes verify` + `claude mcp list`) so users get a green check instead of wondering whether it worked.

---

### Sources (accessed 2026-06-12)

- [Connect Claude Code to tools via MCP — Claude Code Docs](https://code.claude.com/docs/en/mcp) — `claude mcp add … -- <command>` stdio syntax, default `local` scope, `--scope user`, `.mcp.json` shape.
- [GitHub MCP server — install-claude.md](https://github.com/github/github-mcp-server/blob/main/docs/installation-guides/install-claude.md) — binary `claude mcp add-json … "args":["stdio"]` pattern; Docker alternative.
- [GoReleaser — MCP Server Registry publishing](https://goreleaser.com/customization/publish/mcp/) — auto-generated `server.json`, MCP Registry publish in the release pipeline.
- [The MCP Registry — modelcontextprotocol.io](https://modelcontextprotocol.io/registry/about) — `server.json` reverse-DNS naming + discovery.
- [sigstore/cosign](https://github.com/sigstore/cosign) and [CI/CD for github-mcp-server (cosign keyless via GitHub OIDC)](https://deepwiki.com/github/github-mcp-server/4.1-cicd-pipeline-and-docker-build) — signed-binary provenance.
- [Claude Code Advanced setup](https://code.claude.com/docs/en/setup) and the native installer (`curl -fsSL https://claude.ai/install.sh | bash`, signed `manifest.json` + detached sig + SHA256) — the signed `curl | sh` pattern Pinakes mirrors at `get.pinakes.sh`.
- [Playwright MCP install (`npx -y @playwright/mcp`)](https://code.claude.com/docs/en/mcp) — peer cold-start comparison.
