## NCBI protein (E-utilities) L2 connector — first eutils-xml-twostep archetype

NCBI protein sequences via E-utilities (`db=protein`). The **first XML / two-step archetype**, and the
shared `esearch`/`efetch`/`einfo` base that **clinvar** clones.

### Design
Two-step on `eutils.ncbi.nlm.nih.gov`: `esearch.fcgi` (authoritative count + sorted uid list, **forced
`sort=accession`** — NCBI's default relevance order is non-deterministic) → `efetch.fcgi` per uid → the
verbatim `<GBSet><GBSeq>…</GBSeq></GBSet>` XML = `RawRecord.Raw`. `SourceVersion` = `einfo` `dbbuild`
(captured start+end; drift → BestEffort; baked into the snapshot → attested by Verify). Missing record =
HTTP 200 + empty `<GBSet>` (detected by **body inspection, not status**) → skip → BestEffort. Normalize
decodes a **typed `encoding/xml`** struct over stable GBSeq paths (never hashes a re-serialized tree),
1:1 record-count-preserving. WebEnv/query_key never stored or hashed.

### Review
Applied the §6 connector review-hardening checklist from the start, so the **dual adversarial review
returned ship-as-is** (zero blocker/major/minor — a step up from UniProt's 2 majors). Took two hardening
nits: an unknown `einfo` `dbbuild` is treated as an unknown source-version authority (downgrades to
BestEffort, never a false Complete with an empty version — mirrors the unknown-total guard), plus a
get-path missing-id test.

### Gate
32 tests; byte-identical determinism gate (golden `LogicalRecordHash`
`sha256:cf50db859d18052e8133b1b25bec91410337d8af684c51c803e5e207e083a0a3`); `go test ./... -race` green.
Real live-API fixtures (efetch GBSeq XML proven byte-identical across two pulls). `BenchmarkVerified=false`
until a live BioRetrievalBench run. Adds `connectors/ncbi-protein.yaml` + `connectors/ncbiprotein/**` only;
no frozen package touched.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
