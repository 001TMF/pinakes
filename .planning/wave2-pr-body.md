## Final connector batch — pubchem + ncbi-virus + alphafold + chembl

Completes Stage 1. Four independent L2 connectors built in parallel + dual-reviewed. ADD `connectors/<id>.yaml` + `connectors/<id>/**` only; full repo `go test ./... -race` green.

- **pubchem** (offset-json) — CC0/HostServe. 503-as-throttle, forced CID sort, data-derived version. *Fixed 1 MAJOR*: `ListKey` is a JSON string (alphanumeric `MCID_…`), not `json.Number`. **ship after fix.**
- **ncbi-virus** (cursor-header) — CC0/HostServe. Token cursor (`x-ncbi-next-page-token`), header total/version, ndjson Raw, imposed sort (server reorders). **ship-as-is.**
- **alphafold** (two-host cursor/key-lookup) — CC-BY-4.0/HostServe (attribution attested). EBI-Search index + `/api/prediction` records, JSON-array Raw, 1e6 ceiling. *Fixed 1 MAJOR*: accession-level fields now come from the fragment matching the **queried** accession, not `frags[0]` (which can be an isoform); golden regenerated. **ship after fix.**
- **chembl** — the **license-fence prover**. CC-BY-SA-3.0 → `copyleft:true`/`redistribute:false` → `CopyleftIsolated` → `materializable()==false` → **served live, `Reproducible:false`, no snapshot**. e2e asserts the *negative* (`Verify → ErrNotReproducible`), proving copyleft-isolation works end-to-end. **ship-as-is.**

With this, **all 10 connectors** span every archetype (offset-json, cursor-header, eutils-xml, canonicalize-before-hash, graphql, two-host, license-fenced). `BenchmarkVerified=false` until a live BioRetrievalBench run.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
