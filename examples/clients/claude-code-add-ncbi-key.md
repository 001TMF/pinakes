# Example: a Claude Code slash command to add an NCBI key

> **This is one optional, client-specific convenience — not the way Pinakes works.**
> The real, client-neutral way to set a key is the plain CLI, which works in any
> terminal regardless of which agent/MCP client you use:
> ```sh
> pinakes config set-key ncbi
> ```
> A cross-client in-agent affordance (an **MCP prompt** that surfaces as a slash
> command in *any* MCP client) is planned. The file below is only for users who
> specifically want a one-tap slash command inside **Claude Code** — copy it to
> `.claude/commands/add-ncbi-key.md` in your project (or `~/.claude/commands/`).
> It is deliberately `disable-model-invocation: true` and tool-scoped so the model
> can never trigger it or see your key.

---

```markdown
---
description: Add your personal NCBI api key to raise Pinakes' upstream rate limits (you run it; the assistant cannot).
disable-model-invocation: true
allowed-tools: Bash(pinakes config:*)
---

# Add an NCBI api key

This is a **user-only** command. The assistant cannot invoke it and never sees
your key — the key is read straight from your terminal's stdin by the scoped
`pinakes config` CLI, which is not exposed as an MCP tool or a model action.

An NCBI api key is **optional**. It only raises your own upstream rate limit
(E-utilities and the NCBI Datasets API both lift to ~10 requests/sec with a key,
vs 3–5 without). It **never** changes which records you get back or their hashes —
Pinakes results stay byte-identical and fully reproducible with or without a key.

## What to do

1. Get a free key from your NCBI account:
   <https://www.ncbi.nlm.nih.gov/account/> → **Settings** → **API Key Management**.

2. Set it via the scoped CLI. The key is read from **stdin**, never typed as an
   argument (so it stays out of your shell history and the process list). The
   single `ncbi` alias covers **both** NCBI sources (ncbi-protein and ncbi-virus):

   ```sh
   pinakes config set-key ncbi
   ```

   Paste the key at the prompt and press Enter. To keep it off-screen, pipe it
   instead:

   ```sh
   pinakes config set-key ncbi < /path/to/keyfile
   ```

   The key is written to `~/.config/pinakes/config.yaml` with `0600` permissions
   (owner read/write only, like an SSH private key).

3. Confirm it resolved — this prints **which** sources have a key, never the value:

   ```sh
   pinakes config list
   ```

## Notes

- Prefer the env var `PINAKES_NCBI_API_KEY` for CI / ephemeral shells; it
  overrides the config file and leaves nothing on disk.
- `pinakes config get ncbi` shows the resolved key **redacted** (`…last4`);
  add `--reveal` only if you explicitly need to see the full value.
- `pinakes config unset ncbi` removes the stored key.
- The assistant is restricted to `pinakes config` commands here and cannot read
  your key back: `get` redaction and `list` value-suppression are enforced in the
  CLI itself.
```
