# The 14-connector routing table — maturity, license, posture

Pinakes ships **14** connectors. `catalog` always carries the live list and each
source's filter schema — this file is the judgement layer (which to reach for,
and the determinism implications of each source's maturity and license posture).

Values below are from `surface/provider/specs/*.yaml`. The arXiv literature
corpus is **in progress and not yet shipped** — it is not in this table.

---

## Maturity ladder (from `engine/contract/maturity.go`)

The level is monotonic in trust (L0 < L1 < L2 < L3) and is an honest, first-class
catalog field.

| Level | Name | Queryable? | Determinism claimable? |
|-------|------|-----------|------------------------|
| L0 | Registered | No (catalog entry only) | No |
| L1 | Proxied | Yes (best-effort live proxy) | **No** — an L1 manifest is **always** `reproducible:false` |
| L2 | Normalized | Yes | **Yes**, but only against a **pinned** snapshot — `latest` is not reproducible |
| L3 | Materialized | Yes | **Yes** — full byte-exact reproducibility + cross-version diff |

`Queryable()` ⇒ L1+. `DeterminismClaimable()` ⇒ L2+. **All 14 shipped connectors
are L2** today, so every one is reproducible against a pinned snapshot — except
where the license posture forbids materialization (ChEMBL; see below).

---

## License posture (from each spec's `license` block)

A source's posture decides whether the engine may **materialize** (snapshot) it:

- **`copyleft: false` + `redistribute: true`** ⇒ **HostServe** posture ⇒
  materializable ⇒ an L2 pinned snapshot is reproducible.
- **`copyleft: true`** (share-alike) ⇒ **CopyleftIsolated** posture ⇒ the engine
  **refuses to materialize** it ⇒ served **live** ⇒ `reproducible:false`. ChEMBL
  is the one shipped example.
- **`redistribute: false`, non-copyleft** (e.g. cBioPortal's **IndexProxy**
  /`index_proxy` posture — it aggregates studies whose underlying license terms are
  uncertain) ⇒ not host-redistributed (index-and-proxy, no L3 materialization);
  treat its reproducibility conservatively and read the per-source manifest stamp
  rather than assuming a snapshot.
- **Attribution-bearing** licenses (the Creative Commons Attribution family)
  require a non-empty attribution string that travels embedded in exports — carry
  it verbatim in citations.

---

## The routing table

| Source id | Domain | Maturity | SPDX | Posture | Reproducible (pinned)? | Attribution required? |
|-----------|--------|----------|------|---------|------------------------|-----------------------|
| `pdb` | structures | L2 | CC0 1.0 | HostServe | Yes | No |
| `uniprot` | proteins | L2 | Creative Commons Attribution 4.0 | HostServe | Yes | **Yes** |
| `ncbi-protein` | sequences | L2 | CC0 1.0 | HostServe | Yes | No |
| `ncbi-virus` | viruses | L2 | CC0 1.0 | HostServe | Yes | No |
| `ncbi-datasets` | genes | L2 | CC0 1.0 | HostServe | Yes | No |
| `clinvar` | variants | L2 | CC0 1.0 | HostServe | Yes | No |
| `ensembl` | genomics | L2 | Apache-2.0 (data: no-restrictions) | HostServe | Yes | No |
| `gnomad` | variants | L2 | CC0 1.0 | HostServe | Yes | No |
| `pubchem` | compounds | L2 | CC0 1.0 | HostServe | Yes | No |
| `alphafold` | structures | L2 | Creative Commons Attribution 4.0 | HostServe | Yes | **Yes** |
| `clinicaltrials` | clinical_trials | L2 | CC0 1.0 | HostServe | Yes | No |
| `openfda` | drug_labels | L2 | CC0 1.0 | HostServe | Yes | No |
| `cbioportal` | cancer_genomics | L2 | ODC-By 1.0 | IndexProxy (`index_proxy`, `redistribute:false`) | conservative — read the stamp | per ODC attribution |
| `chembl` | drugs | L2 | Creative Commons Attribution-ShareAlike 3.0 | **CopyleftIsolated** | **No — served live** | **Yes** |

(SPDX tokens such as `CC0 1.0`, `ODC-By 1.0`, and `Apache-2.0` are public-domain /
permissive postures that materialize; the Creative Commons Attribution family
materializes but is attribution-bearing.)

---

## The ChEMBL caveat (the license-fence prover)

ChEMBL is **Creative Commons Attribution-ShareAlike 3.0** — copyleft
(share-alike) **and** attribution-bearing. Because share-alike forbids the kind of
redistribution a snapshot implies, the spec sets `redistribute: false` and the
posture resolves to **CopyleftIsolated**. The engine's materializability check
requires a HostServe posture, so it **refuses to snapshot ChEMBL**: every ChEMBL
result is served **live** and is **`reproducible:false`** by construction — no
`snapshot_version` makes it reproducible.

Implications for an agent:

- Do **not** promise a reproducible ChEMBL count or a pinned ChEMBL citation.
- **Carry the ChEMBL attribution string** (it travels embedded in exports and is
  mandatory).
- For a **reproducible** drug/compound answer, prefer a materializable source
  (`pubchem` for compounds, `openfda` for labels) and reconcile/verify there.

---

## Picking a source — quick guidance

| You need… | Reach for | Note |
|-----------|-----------|------|
| Protein records / sequences | `uniprot`, `ncbi-protein` | UniProt is attribution-bearing |
| 3D structures / predicted models | `pdb`, `alphafold` | AlphaFold is attribution-bearing |
| Human variants | `clinvar`, `gnomad`, `ensembl` | all public-domain / no-restrictions, reproducible |
| Genes / genome assemblies | `ncbi-datasets`, `ensembl` | mind `requested_assembly` (GRCh37/38/T2T) |
| Viral genomes | `ncbi-virus` | the Ebola flagship source |
| Small molecules / compounds | `pubchem`, `chembl` | **prefer `pubchem`** for reproducibility; ChEMBL is live-only |
| Drug labels / adverse events | `openfda` | public-domain, reproducible |
| Clinical trials | `clinicaltrials` | public-domain, reproducible |
| Cancer genomics studies | `cbioportal` | IndexProxy (`index_proxy`) posture — read the manifest stamp |

Always confirm the live schema with `catalog --source-id <id>` before building
filters; field names and enums are owned by the connector, not by this table.
