#!/bin/sh
# Pinakes installer — served at https://get.pinakes.sh
#
#   curl -fsSL https://get.pinakes.sh | sh
#
# Downloads the latest signed release, ALWAYS verifies its SHA-256 checksum, and —
# when cosign is installed — verifies the cosign keyless signature before installing
# the `pinakes` binary. POSIX sh; no bashisms. Override via env vars:
#
#   PINAKES_VERSION  tag to install (default: latest release)       e.g. v0.1.0
#   PINAKES_BINDIR   install dir (default: /usr/local/bin else ~/.local/bin)
#   PINAKES_REPO     owner/repo to fetch from (default: pinakes/pinakes)
#
set -eu

REPO="${PINAKES_REPO:-pinakes/pinakes}"
BIN="pinakes"

info() { printf '\033[36m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[33mwarning:\033[0m %s\n' "$*" >&2; }
err()  { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

need() { command -v "$1" >/dev/null 2>&1 || err "required tool '$1' not found on PATH"; }
need curl
need tar

# --- platform detection ----------------------------------------------------
os=$(uname -s)
arch=$(uname -m)
case "$os" in
  Linux)  os=linux ;;
  Darwin) os=darwin ;;
  *) err "unsupported OS '$os' — see https://github.com/$REPO/releases for manual install" ;;
esac
case "$arch" in
  x86_64 | amd64)  arch=amd64 ;;
  arm64 | aarch64) arch=arm64 ;;
  *) err "unsupported architecture '$arch'" ;;
esac

# --- resolve version -------------------------------------------------------
version="${PINAKES_VERSION:-}"
if [ -z "$version" ]; then
  info "Resolving latest release of $REPO"
  version=$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" \
    | grep '"tag_name":' | head -n1 | sed -E 's/.*"tag_name": *"([^"]+)".*/\1/')
  [ -n "$version" ] || err "could not resolve the latest release tag (is $REPO public and released?)"
fi
ver_noprefix=${version#v}   # goreleaser archive names use the bare version
info "Installing pinakes $version ($os/$arch)"

# --- download --------------------------------------------------------------
base="https://github.com/$REPO/releases/download/$version"
archive="${BIN}_${ver_noprefix}_${os}_${arch}.tar.gz"
tmp=$(mktemp -d 2>/dev/null || mktemp -d -t pinakes)
trap 'rm -rf "$tmp"' EXIT INT TERM

fetch() { curl -fsSL "$1" -o "$2" || err "download failed: $1"; }

info "Downloading $archive"
fetch "$base/$archive"      "$tmp/$archive"
fetch "$base/checksums.txt" "$tmp/checksums.txt"

# --- verify checksum (ALWAYS) ----------------------------------------------
info "Verifying SHA-256 checksum"
expected=$(awk -v f="$archive" '$2 == f { print $1 }' "$tmp/checksums.txt")
[ -n "$expected" ] || err "no checksum entry for $archive in checksums.txt"
if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$tmp/$archive" | awk '{print $1}')
elif command -v shasum >/dev/null 2>&1; then
  actual=$(shasum -a 256 "$tmp/$archive" | awk '{print $1}')
else
  err "need 'sha256sum' or 'shasum' to verify the download"
fi
[ "$actual" = "$expected" ] || err "checksum MISMATCH for $archive
  expected $expected
  actual   $actual"
info "Checksum OK"

# --- verify cosign signature (when cosign is available) --------------------
if command -v cosign >/dev/null 2>&1; then
  info "Verifying cosign keyless signature"
  fetch "$base/checksums.txt.sig" "$tmp/checksums.txt.sig"
  fetch "$base/checksums.txt.pem" "$tmp/checksums.txt.pem"
  # Exact identity (no regexp): the cosign cert SAN for a tag-triggered run of
  # release.yml is github.com/<repo>/.github/workflows/release.yml@refs/tags/<tag>,
  # and we know the exact tag we are installing — so pin owner, repo, workflow,
  # ref-type, AND version. Capture stderr so a genuine failure (tamper) is
  # distinguishable from a transient Rekor outage instead of being swallowed.
  if ! cosign_out=$(cosign verify-blob \
    --certificate "$tmp/checksums.txt.pem" \
    --signature "$tmp/checksums.txt.sig" \
    --certificate-identity "https://github.com/$REPO/.github/workflows/release.yml@refs/tags/$version" \
    --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
    "$tmp/checksums.txt" 2>&1); then
    err "cosign signature verification FAILED — refusing to install:
$cosign_out"
  fi
  info "Signature OK (anchored to the $REPO release workflow @ $version)"
else
  warn "cosign not found — skipping cryptographic signature verification."
  warn "The download was still checksum-verified. For full supply-chain verification,"
  warn "install cosign (https://docs.sigstore.dev/cosign/installation) and re-run."
fi

# --- install ---------------------------------------------------------------
info "Extracting"
tar -xzf "$tmp/$archive" -C "$tmp" "$BIN" || err "failed to extract $BIN from $archive"

bindir="${PINAKES_BINDIR:-}"
if [ -z "$bindir" ]; then
  if [ -w /usr/local/bin ]; then bindir=/usr/local/bin; else bindir="$HOME/.local/bin"; fi
fi
mkdir -p "$bindir"
dest="$bindir/$BIN"

if [ -w "$bindir" ]; then
  install -m 0755 "$tmp/$BIN" "$dest" 2>/dev/null || { cp "$tmp/$BIN" "$dest"; chmod 0755 "$dest"; }
elif command -v sudo >/dev/null 2>&1; then
  warn "elevated permissions needed to write $bindir — using sudo"
  sudo install -m 0755 "$tmp/$BIN" "$dest"
else
  err "$bindir is not writable and sudo is unavailable; set PINAKES_BINDIR to a writable dir"
fi
info "Installed $BIN -> $dest"

case ":$PATH:" in
  *":$bindir:"*) : ;;
  *) warn "$bindir is not on your PATH — add it: export PATH=\"$bindir:\$PATH\"" ;;
esac

if "$dest" version >/dev/null 2>&1; then info "$("$dest" version)"; fi
info "Done. Try: $BIN catalog"
info "Register with an agent: claude mcp add --scope user pinakes -- pinakes mcp"
