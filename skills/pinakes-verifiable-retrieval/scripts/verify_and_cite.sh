#!/usr/bin/env bash
#
# verify_and_cite.sh — verify a Pinakes manifest, and on success print a
# paste-ready citation assembled from the manifest's own provenance fields.
#
# Purpose : turn a Pinakes manifest into a re-checkable citation. The manifest
#           IS the citation; this script proves it reproduces (offline) and then
#           formats the load-bearing fields for a methods section.
# Inputs  : $1 = path to a manifest JSON file (the artifact a prior search/get/
#           resolve/export returned).
# Outputs : on verify success (exit 0), a citation block on stdout.
#           on verify failure, the stable refusal code on stderr, exit non-zero.
# Degrade : if `pinakes` is not on PATH, print a clear no-op message and exit 0
#           (graceful CLI-only / absent-binary degradation — never a hard crash).
#
# Usage   : scripts/verify_and_cite.sh path/to/manifest.json
#
# Dependencies: pinakes (optional — degrades without it); python3 (optional —
# used only to pretty-extract fields; the script still verifies without it).

set -euo pipefail

usage() {
  printf 'usage: %s <manifest.json>\n' "${0##*/}" >&2
}

main() {
  if [ "$#" -ne 1 ]; then
    usage
    exit 2
  fi

  manifest="$1"

  if [ ! -f "$manifest" ]; then
    printf 'error: manifest not found: %s\n' "$manifest" >&2
    exit 2
  fi

  # Graceful degradation: no binary, no verification — say so, do not crash.
  if ! command -v pinakes >/dev/null 2>&1; then
    printf 'note: pinakes not found on PATH — cannot verify offline.\n'
    printf '      install pinakes, then re-run: %s %s\n' "${0##*/}" "$manifest"
    printf '      (skipping verification; emitting no citation)\n'
    exit 0
  fi

  # Verify is the gate. A non-zero exit means the manifest does NOT reproduce;
  # surface the refusal and refuse to emit a citation.
  if ! verify_out="$(pinakes verify --manifest "@${manifest}" 2>&1)"; then
    printf 'VERIFY FAILED — not citing.\n' >&2
    printf '%s\n' "$verify_out" >&2
    exit 1
  fi

  printf 'VERIFIED (offline): %s\n' "$verify_out"
  printf -- '---\n'

  # Best-effort field extraction for a paste-ready citation. If python3 is
  # absent, fall back to printing the raw manifest path — verification already
  # passed, which is the load-bearing guarantee.
  if command -v python3 >/dev/null 2>&1; then
    python3 - "$manifest" <<'PY'
import json
import sys

with open(sys.argv[1]) as fh:
    m = json.load(fh)

sources = m.get("sources", []) or []
src_ids = ", ".join(s.get("source_id", "?") for s in sources) or "?"
pins = ", ".join(s.get("snapshot_version", "?") for s in sources) or "?"
attrib = "; ".join(
    s.get("license", {}).get("attribution", "")
    for s in sources
    if s.get("license", {}).get("attribution")
)

comp = m.get("completeness", {}) or {}
state = comp.get("state", "?")
recon = comp.get("reconciled_count", "?")
auth = comp.get("authoritative_count", recon)

print("Pinakes citation")
print(f"  source(s)            : {src_ids}")
print(f"  snapshot_version(s)  : {pins}")
print(f"  logical_record_hash  : {m.get('logical_record_hash', '?')}")
print(f"  completeness         : {state} ({recon}/{auth})")
print(f"  reproducible         : {m.get('reproducible', '?')}")
print(f"  engine_version       : {m.get('engine_version', '?')}")
if attrib:
    print(f"  attribution          : {attrib}")
print("  re-check offline     : pinakes verify --manifest @<this-manifest>.json")
PY
  else
    printf 'note: python3 not found — verification passed; cite from: %s\n' "$manifest"
  fi
}

main "$@"
