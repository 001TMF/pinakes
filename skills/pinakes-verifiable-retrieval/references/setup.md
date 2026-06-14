# Setup — client-neutral install, MCP-or-CLI, graceful degradation

Pinakes is **one static Go binary** with zero runtime dependencies. It is a CLI,
an MCP stdio server, and a loopback REST server in the same executable. It is
**not locked to any one agent client** — register it with whatever client you
use, or call the CLI directly. No token, no Docker, no network at query time
beyond the source databases themselves.

---

## The MCP-or-CLI rule

> Use the MCP `pinakes_<verb>` tool if it is present in your tools; otherwise
> shell out to the identical `pinakes <verb>` CLI with the same arguments.

The 8 verbs are byte-for-byte equivalent across surfaces — same field names, same
error codes, same manifest. Anything you can do as `pinakes_search` you can do as
`pinakes search`, and vice versa. Graceful degradation falls out of this rule:

1. **MCP tools present** → call them.
2. **No MCP tools, `which pinakes` resolves** → use the CLI.
3. **Neither** → you cannot fetch. Say so plainly and stop; do **not** invent
   records or a manifest.

---

## Generic stdio MCP registration

Every standard MCP client (desktop apps, editors, IDE plugins, `.mcp.json`
configs) reads a `mcpServers` block. The Pinakes entry is minimal and identical
everywhere:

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

No `env`, no token, no Docker — fully local and offline. This is the only block
you need; it is not specific to any one vendor's app.

### `which pinakes` absolute-path fallback

If a GUI client launches with a restricted `PATH` and can't find `pinakes`,
replace the bare command with the absolute path:

```sh
which pinakes
# e.g. /opt/homebrew/bin/pinakes  — paste that absolute path below
```

```json
{
  "mcpServers": {
    "pinakes": {
      "command": "/absolute/path/from/which/pinakes",
      "args": ["mcp"]
    }
  }
}
```

### Per-client placement (generic)

- **Editor / IDE with a project `.mcp.json`** → add the `mcpServers` block there.
- **Desktop chat app with a settings JSON** → add the same block to its MCP
  config file.
- **A client with an "add MCP server" CLI** → register a stdio server whose
  command is `pinakes` and whose args are `["mcp"]`.
- **No MCP support at all** → skip registration entirely and use the CLI; the
  MCP-or-CLI rule covers you.

The shape is always the same: a stdio server, command `pinakes`, args `mcp`.

---

## Installing the binary

Any one of these lands the binary on `PATH` (consult the project's own install
docs for the canonical, current commands):

- A package manager tap, or
- An install script that verifies the release checksum (and signature when the
  signing tool is present) before installing, or
- The Go toolchain (`go install …/cmd/pinakes@latest`).

After installing, confirm wiring:

```sh
pinakes catalog        # lists the live sources + maturity + license
```

If that prints the source list, both the CLI and (once registered) the MCP server
are good to go.

---

## Verifying offline

`pinakes verify` proves **data** provenance with **no network access** — it
re-derives a result from its pinned snapshot and refuses any manifest whose
snapshot has been tampered with. This is what makes a Pinakes citation
independently checkable:

```sh
pinakes verify --manifest @manifest.json   # exit 0 / {"verified": true} ⇒ reproduces
```

The bundled `scripts/verify_and_cite.sh` wraps this: it verifies a manifest and,
on success, prints a paste-ready citation; if `pinakes` is absent it degrades to a
clear no-op message rather than failing.

---

## What setup does NOT require

- No API key for the local binary (a future hosted tier may use one; the local
  engine needs none and is fully usable offline).
- No Docker, no daemon, no background service.
- No per-source credentials — the 26 sources are public.
- No out-of-band documentation: `pinakes catalog` and MCP `tools/list` carry the
  live contract in-band.
