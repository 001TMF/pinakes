# Changelog

All notable changes to this project are recorded here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/). While the version is below `1.0.0`, the CLI, MCP, and
REST surfaces may change between minor releases; the determinism contract stays frozen at
`ManifestSchemaVersion 1.0.0` (see [CONTRACTS.md](CONTRACTS.md)).

## [Unreleased]

`0.1.0` will be the first tagged release.

### Added

- The determinism engine: content-addressed snapshots, canonical NDJSON logical-record hashing,
  count reconciliation (complete-or-fail), and an offline `verify` that re-derives a result from
  its pinned snapshot with no network access.
- Three surfaces over one in-process engine: an MCP stdio server, a CLI, and a loopback REST
  server, kept in parity by a generated IDL registry.
- 26 connectors for public biomedical sources, each with a declared license posture (run
  `pinakes catalog` for the live list).
- A signed-release pipeline: cross-platform static binaries, an SBOM, and cosign keyless
  signatures over the checksums, with an installer that verifies them.
