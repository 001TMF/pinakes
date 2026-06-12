## Wave 1 connector fan-out — clinvar + ensembl + gnomad

Three independent L2 connectors, built in parallel and dual-reviewed, each cloning a proven archetype or proving a new sub-archetype. All add `connectors/<id>.yaml` + `connectors/<id>/**` only; no frozen package touched. Full repo `go test ./... -race` green.

### `clinvar` — eutils-xml (clones the ncbi-protein base)
NCBI ClinVar via E-utilities (`db=clinvar`). Validates the eutils base reuse. **Client-side ascending VariationID sort** (server sort rejected) is the determinism keystone; `efetch rettype=vcv` → verbatim `<VariationArchive>` Raw (typed decode, churny clock attrs projected away); `SourceVersion` = ClinVar `ReleaseDate` via a `Range:` read of the bulk `.xml.gz` root (second host), start+end drift → BestEffort. **Dual review: ship-as-is.** 30 tests.

### `ensembl` — canonicalize-before-hash (new sub-archetype)
Ensembl REST. Its Perl/Catalyst layer **hash-randomizes JSON key order per request**, so `RawRecord.Raw` is **canonicalized (sorted-key, no HTML-escape) before storage/hash** — a test proves 3 differently-ordered bodies collapse to one hash. Total DERIVED from the id-sorted `/overlap/region` array (5 Mb window cap at Plan). **Dual review caught + I fixed one MAJOR** (Retrieve now honors the plan-snapshotted `st.Reconcile`, not the live field) + a canonical-fidelity minor.

### `gnomad` — GraphQL (new sub-archetype)
gnomAD GraphQL. **Frozen compile-time query strings** (GraphQL key order == query field order) are the determinism keystone; fake doer keys by query body. v1 = `short_tandem_repeats(dataset)` single-shot list → total = `len(list)`; Raw = inner `data.<field>` (envelope stripped); not-found read from payload not status; `SourceVersion` = dataset enum. **Confirmed gnomAD is CC0/HostServe, not ODbL** (the earlier hint was wrong). **Dual review: ship-as-is.**

Each golden `LogicalRecordHash` pinned; `BenchmarkVerified=false` until a live BioRetrievalBench run.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
