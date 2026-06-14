# The 26-connector routing table — maturity, license, posture

Pinakes ships **26** connectors. `catalog` is the live source of truth: it always
carries the current list and each source's filter schema. This file is the
judgement layer (which to reach for, and the determinism implications of each
source's maturity and license posture). If this table and `catalog` ever
disagree, `catalog` wins.

The arXiv literature corpus is **in progress and not yet shipped** — it is not in
this table.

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

`Queryable()` ⇒ L1+. `DeterminismClaimable()` ⇒ L2+. **All 26 shipped connectors
are L2** today, so every one is reproducible against a pinned snapshot — except
where the license posture forbids materialization (the copyleft sources; see
below).

---

## License posture (from each spec's `license` block)

A source's posture decides whether the engine may **materialize** (snapshot) it.
`catalog` reports posture as an integer; the mapping is:

- **`posture: 0` — HostServe** (`copyleft: false` + `redistribute: true`): we host
  and serve snapshots ⇒ materializable ⇒ an L2 pinned snapshot is reproducible.
  Most connectors are here.
- **`posture: 1` — served live / non-redistributable copyleft** (`copyleft: true`,
  share-alike): the engine **refuses to materialize** it ⇒ served **live** ⇒
  `reproducible:false`. The shipped examples are **ChEMBL** and **Guide to
  PHARMACOLOGY**.
- **`posture: 2` — IndexProxy** (`redistribute: false`, non-copyleft): we proxy
  the source and do not rehost it (index-and-proxy, no L3 materialization). The
  underlying terms are restrictive or uncertain. Treat reproducibility
  conservatively and read the per-source manifest stamp rather than assuming a
  snapshot. Shipped examples: cBioPortal, GTEx, GWAS Catalog, JASPAR, Monarch, HPO.
- **Attribution-bearing** licenses (the Creative Commons Attribution family)
  require a non-empty attribution string that travels embedded in exports — carry
  it verbatim in citations.

---

## The routing table

Posture column shows the integer `catalog` reports and its name: `0` HostServe,
`1` served-live copyleft, `2` IndexProxy.

| Source id | Domain | Maturity | SPDX | Posture | Reproducible (pinned)? | Attribution required? |
|-----------|--------|----------|------|---------|------------------------|-----------------------|
| `alphafold` | structures | L2 | CC-BY-4.0 | 0 HostServe | Yes | **Yes** |
| `cbioportal` | cancer_genomics | L2 | ODC-By-1.0 | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `chembl` | drugs | L2 | CC-BY-SA-3.0 | 1 served-live copyleft | **No — served live** | **Yes** |
| `clinicaltrials` | clinical_trials | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `clinvar` | variants | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `complex-portal` | protein_complexes | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `ensembl` | genomics | L2 | Apache-2.0 | 0 HostServe | Yes | No |
| `gene-ontology` | ontology | L2 | CC-BY-4.0 | 0 HostServe | Yes | **Yes** |
| `gnomad` | variants | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `gtex` | expression | L2 | LicenseRef-GTEx-OpenAccess | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `guide-to-pharmacology` | pharmacology | L2 | CC-BY-SA-4.0 | 1 served-live copyleft | **No — served live** | **Yes** |
| `gwas-catalog` | gwas | L2 | LicenseRef-EMBL-EBI-Terms | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `hpo` | phenotypes | L2 | LicenseRef-HPO | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `interpro` | protein_families | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `jaspar` | tf_motifs | L2 | CC-BY-4.0 | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `monarch` | phenotypes | L2 | CC-BY-4.0 | 2 IndexProxy | conservative — read the stamp | **Yes** |
| `ncbi-datasets` | genes | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `ncbi-protein` | sequences | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `ncbi-virus` | viruses | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `openfda` | drug_labels | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `opentargets` | target-disease | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `pdb` | structures | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `pubchem` | compounds | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `reactome` | pathways | L2 | CC0-1.0 | 0 HostServe | Yes | No |
| `rhea` | reactions | L2 | CC-BY-4.0 | 0 HostServe | Yes | **Yes** |
| `uniprot` | proteins | L2 | CC-BY-4.0 | 0 HostServe | Yes | **Yes** |

`CC0-1.0`, `Apache-2.0`, `ODC-By-1.0`, and the EBI/GTEx/HPO `LicenseRef-*` tokens
denote the posture in the `Posture` column directly. The Creative Commons
Attribution family (`CC-BY-4.0`) materializes when posture is HostServe but is
always attribution-bearing; `CC-BY-SA-*` is share-alike copyleft and is served
live. JASPAR and Monarch are `CC-BY-4.0` yet sit at IndexProxy because their
aggregated upstream terms keep them non-redistributable — posture, not SPDX
alone, decides materialization, so read the `catalog` posture.

---

## The copyleft caveat (the license-fence prover)

Two shipped sources are copyleft (share-alike) **and** attribution-bearing:
**ChEMBL** (Creative Commons Attribution-ShareAlike 3.0) and **Guide to
PHARMACOLOGY** (Creative Commons Attribution-ShareAlike 4.0). Because share-alike
forbids the kind of redistribution a snapshot implies, each spec sets
`redistribute: false` and the posture resolves to served-live copyleft
(`posture: 1`). The engine's materializability check requires a HostServe
posture, so it **refuses to snapshot** either one: every result is served **live**
and is **`reproducible:false`** by construction — no `snapshot_version` makes it
reproducible.

Implications for an agent:

- Do **not** promise a reproducible count or a pinned citation from ChEMBL or
  Guide to PHARMACOLOGY.
- **Carry the attribution string** (it travels embedded in exports and is
  mandatory).
- For a **reproducible** drug/compound answer, prefer a materializable source
  (`pubchem` for compounds, `openfda` for labels) and reconcile/verify there.

---

## Picking a source — quick guidance

| You need… | Reach for | Note |
|-----------|-----------|------|
| Protein records / sequences | `uniprot`, `ncbi-protein` | UniProt is attribution-bearing |
| Protein families / domains | `interpro` | public-domain, reproducible |
| Protein complexes | `complex-portal` | public-domain, reproducible |
| 3D structures / predicted models | `pdb`, `alphafold` | AlphaFold is attribution-bearing |
| Human variants | `clinvar`, `gnomad`, `ensembl` | all public-domain / no-restrictions, reproducible |
| Genes / genome assemblies | `ncbi-datasets`, `ensembl` | mind `requested_assembly` (GRCh37/38/T2T) |
| Viral genomes | `ncbi-virus` | the Ebola flagship source |
| Small molecules / compounds | `pubchem`, `chembl` | **prefer `pubchem`** for reproducibility; ChEMBL is live-only |
| Pharmacology / ligand-target | `guide-to-pharmacology` | copyleft — served live, not reproducible |
| Drug labels / adverse events | `openfda` | public-domain, reproducible |
| Target–disease associations | `opentargets` | public-domain, reproducible |
| Clinical trials | `clinicaltrials` | public-domain, reproducible |
| Pathways / reactions | `reactome`, `rhea` | public-domain / attribution, reproducible |
| Gene/term ontology | `gene-ontology` | attribution-bearing |
| Phenotypes / disease ontology | `hpo`, `monarch` | IndexProxy posture — read the manifest stamp |
| Tissue expression | `gtex` | IndexProxy posture — read the manifest stamp |
| GWAS associations | `gwas-catalog` | IndexProxy posture — read the manifest stamp |
| TF binding motifs | `jaspar` | IndexProxy posture — read the manifest stamp |
| Cancer genomics studies | `cbioportal` | IndexProxy posture — read the manifest stamp |

Always confirm the live schema with `catalog --source-id <id>` before building
filters; field names and enums are owned by the connector, not by this table.
