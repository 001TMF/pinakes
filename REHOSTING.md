# REHOSTING — Can Provenir rehost these datasets on its own object storage and serve them?

> **Note:** "Provenir" is a provisional working name (the project's name/brand is re-opened and TBD). This licensing analysis is entirely name-independent — every verdict turns on the source's own license, not on the product's name, domain, or branding.

**Question under test:** May Provenir snapshot each public biological dataset onto its OWN object storage (Cloudflare R2 / AWS S3) and serve it to users and agents — in part to reduce load on the upstream providers?

**Status:** Definitive synthesis over five verified license-bucket reports. Every claim below was verified against PRIMARY sources (actual license text + each provider's data-usage / redistribution page); citation URLs are inline. This supersedes any implicit "all listed open sources are rehostable" reading of `Operon_PRD.md` §13 / Appendix C.

---

## 1. Bottom line

Rehosting authority comes ONLY from the source's own license (or an explicit provider data-sharing agreement) — never from how Provenir restricts its consumers and never from a benevolent traffic-reduction motive. On that basis: most genuinely-open sources (CC0 / CC-BY-4.0 / Apache-2.0 / US-gov public-domain) ARE rehost-and-serve with mandatory per-source attribution embedded in the exported artifact; the two copyleft sources (ChEMBL CC-BY-SA 3.0, gnomAD ODbL) plus cBioPortal (ODbL) may be rehosted only as standalone, separately-licensed, share-alike datasets that are NEVER co-mingled into Provenir's metered proprietary blob (and gnomAD's ODbL §4.7 forces a free parallel open copy if any metered copy is served); the submitter-IP-encumbered NCBI archives (SRA, GEO, raw E-utilities, NCBI Virus) should default to index-and-proxy because the bytes are already free in-region on AWS/GCP and submitter IP can attach per-record; and the controlled / non-commercial sources (dbGaP, TCGA-controlled, COSMIC, the CC-BY-NC DrugBank knowledgebase) are PROHIBITED from Provenir storage outright. **MSigDB is the single most dangerous mistaken assumption: it must NOT be rehosted as a single blob** — it blends CC-BY-4.0 with CC-BY-SA-4.0 copyleft, non-redistributable KEGG/BioCarta third-party subsets, behind a registration wall. Both founder framings — "agent-only access" and "we're helping their traffic" — are rejected as a legal basis for rehosting; neither enlarges a redistribution right that the license does not already grant. The legitimate free-rehosting mechanism for genuinely open data is the AWS Open Data Sponsorship Program (open-license-only; it cannot host the proprietary metered layer).

---

## 2. Per-source rehost-permission matrix

Verdict vocabulary: **rehost-and-serve** (open license permits redistribution with attribution) · **rehost-but-share-alike** (copyleft attaches to the derivative DB; conflicts with the metered bundle) · **index-proxy-no-rehost** (do not re-serve bytes; redirect/proxy) · **prohibited** (controlled / DUA / non-commercial / non-redistributable).

> `Posture` column = the engine's per-source `LicensePosture` gate (`engine/contract/license.go`). See §6.

### 2A. rehost-and-serve → engine posture `HostServe`

| Source | License | Verdict | Conditions | Posture |
|---|---|---|---|---|
| **PDB (RCSB / wwPDB)** | CC0 1.0 | rehost-and-serve | No legal restriction; commercial OK. Attribution encouraged, not required — still emit per-record provenance (PDB ID, deposition authors). Carry the no-warranty disclaimer. | HostServe |
| **AlphaFold DB (DeepMind / EMBL-EBI)** | CC-BY-4.0 | rehost-and-serve | Academic AND commercial OK. MUST attribute (Jumper et al. 2021; Varadi et al.; credit DeepMind/EMBL-EBI) + CC-BY notice + warranty disclaimer embedded in exports. Free in-region ingest via Google Cloud Public Datasets. | HostServe |
| **UniProt** | CC-BY-4.0 | rehost-and-serve | Commercial OK. MUST attribute UniProt (current NAR paper + link) and carry CC-BY notice in exports. | HostServe |
| **Ensembl** | Apache-2.0 (code); Ensembl-generated data "available without restriction"; embedded third-party data varies | rehost-and-serve | Rehostable, but NOT a blanket CC0 — Ensembl's legal page warns some included data/software is subject to third-party constraints. Per-track license check; segregate/flag imported third-party tracks; carry source-level provenance. | HostServe |
| **Reactome** | Data: CC0; diagrams: CC-BY-4.0 | rehost-and-serve | Relational/textual DATA (what Provenir indexes) is CC0 — rehost freely. If pathway IMAGE assets are ever served, those are CC-BY-4.0 — attribute them. | HostServe |
| **Gene Ontology (GO Consortium)** | CC-BY-4.0 | rehost-and-serve | Commercial OK. MUST attribute GO Consortium + copyright notice + CC-BY notice + warranty disclaimer + **release version/date** + URI. Preserve contributing-DB GAF attributions. | HostServe |
| **HPO (Jackson Lab / Monarch)** | Current: CC-BY-4.0 (legacy: custom no-derivatives) | rehost-and-serve | FLAG: ingest ONLY current CC-BY-4.0 releases. Attribute HPO Consortium, cite current (2024) paper, stamp release version/date. Do NOT rely on the legacy no-alteration license still surfaced on the old github.io page. | HostServe |
| **JASPAR** | CC-BY-4.0 | rehost-and-serve | Commercial OK. MUST attribute with the version-specific JASPAR citation; stamp release version. | HostServe |
| **Human Protein Atlas (HPA)** | CC-BY-4.0 | rehost-and-serve | Commercial OK with attribution ("Human Protein Atlas / proteinatlas.org" + versioned URL). CAVEAT: license page warns embedded third-party data may be included — segregate/flag and carry provenance. | HostServe |
| **OpenFDA** | CC0 1.0 | rehost-and-serve | Commercial OK, no attribution legally required. Two constraints: (1) must not imply FDA endorsement; carry warranty disclaimer. (2) **Exclude GMDN fields** from a metered product — GMDN needs a separate commercial license from The GMDN Agency. | HostServe |
| **ClinicalTrials.gov** | US-gov public domain (NLM/NCBI) | rehost-and-serve | Freely distributable. Apply NLM redistributor conditions: keep most-current version OR conspicuously disclaim staleness, AND conspicuously acknowledge NLM/ClinicalTrials.gov; carry no-endorsement / as-is disclaimer. Bulk API v2. | HostServe |
| **ClinVar** | NCBI molecular-data policy (US-gov + submitter IP); attribution requested | rehost-and-serve | ClinVar explicitly invites redistribution (request, not copyleft — compatible with metering). Materialize the bulk-FTP snapshot, attribute ClinVar, embed not-for-direct-diagnostic-use disclaimer, version-pin. Cleanest NCBI rehost candidate. Residual submitter-IP risk per record. | HostServe |
| **dbSNP** | NCBI molecular-data policy (US-gov public domain; submitter IP possible) | rehost-and-serve | Curated reference variation via bulk FTP. Rehostable as an L3 snapshot with NLM acknowledgment + currency-or-disclaim + "submitter IP may attach" caveat surfaced in the manifest. Lower submitter-IP exposure than SRA/GEO. Confirm with counsel. | HostServe |
| **DrugBank — CC0 subsets ONLY** ("Vocabulary", "Structures") | CC0 | rehost-and-serve | ONLY the CC0 Vocabulary/Structures subsets may be rehosted, and only if isolated and clearly scoped. The substantive knowledgebase is CC-BY-NC — see §2D (prohibited). | HostServe |

**Primary sources (2A):** PDB https://www.rcsb.org/pages/usage-policy · https://www.wwpdb.org/about/usage-policies · https://creativecommons.org/publicdomain/zero/1.0/ | AlphaFold https://alphafold.ebi.ac.uk/faq · https://alphafold.ebi.ac.uk/assets/License-Disclaimer.pdf · https://www.ebi.ac.uk/about/terms-of-use | UniProt https://www.uniprot.org/help/license · https://www.uniprot.org/help/copyright | Ensembl https://www.ensembl.org/info/about/legal/disclaimer.html · https://www.ensembl.org/info/about/legal/code_licence.html | Reactome https://reactome.org/license | GO http://geneontology.org/docs/go-citation-policy/ | HPO https://obofoundry.org/ontology/hp.html · http://human-phenotype-ontology.github.io/license.html · https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10767975/ | JASPAR https://jaspar.elixir.no/faq/ | HPA https://www.proteinatlas.org/about/licence | OpenFDA https://open.fda.gov/license/ · https://open.fda.gov/apis/authentication/ | ClinicalTrials.gov https://www.ncbi.nlm.nih.gov/home/about/policies/ · https://www.nlm.nih.gov/databases/download.html · https://clinicaltrials.gov/about-site/terms-conditions | ClinVar https://www.ncbi.nlm.nih.gov/clinvar/docs/maintenance_use/ | dbSNP https://www.ncbi.nlm.nih.gov/home/about/policies/ | DrugBank CC0 split https://academic.oup.com/nar/article/52/D1/D1265/7416367

### 2B. rehost-but-share-alike → engine posture `CopyleftIsolated`

| Source | License | Verdict | Conditions | Posture |
|---|---|---|---|---|
| **ChEMBL** | CC-BY-SA 3.0 Unported | rehost-but-share-alike | A byte-faithful verbatim mirror = a "Collection" (safe to rehost under attribution: ChEMBL URL + release version, e.g. ChEMBL_07). But a NORMALIZED record reshaped into Provenir's schema is an "Adaptation" that §4(b) forces back under CC-BY-SA 3.0 — it CANNOT be relicensed proprietary, conflicting with the metered bundle. §4(a) also bars technological measures that restrict a recipient's exercise of the granted rights. NEVER co-mingle into the metered blob. | CopyleftIsolated |
| **gnomAD** | ODbL 1.0 | rehost-but-share-alike | A faithful dump is still ODbL-bound on redistribution (§4.2). Loading a substantial part into Provenir's normalized store = a "Derivative Database" that §4.4 forces under ODbL (open) — cannot be folded into a proprietary metered DB. A single query result is a "Produced Work" (§4.3 attribution notice only, no share-alike). **§4.7: if any metered/access-controlled copy is served, a FREE unrestricted ODbL copy must be published at least as accessibly (parallel distribution).** Screen out sub-source exceptions (e.g. SpliceAI = CC-BY-NC, non-commercial → §2D). The AWS registry "MIT" tag covers the code repo, NOT the data; the operative data license is ODbL. | CopyleftIsolated |
| **cBioPortal (open hosted data)** | Data: ODbL; software: AGPLv3 | rehost-but-share-alike | A derivative database publicly used must be offered under ODbL — same metering conflict as gnomAD. Isolate from the proprietary blob, keep ODbL + attribute the ORIGINAL studies (not just cBioPortal). Many studies are TCGA/dbGaP-derived — the open subset only; controlled-access TCGA stays gated/BYO-cloud (§2D). | CopyleftIsolated |
| **MSigDB — CC-BY-SA subset** (`KEGG_MEDICUS_*`) | CC-BY-SA-4.0 | rehost-but-share-alike | Copyleft; rehosting/metering risks share-alike attaching to a blended derivative. Isolate from the metered bundle. (The rest of MSigDB is partly prohibited — see §2D.) | CopyleftIsolated |

**Primary sources (2B):** ChEMBL http://chembl.github.io/chembl-licensing/ · https://creativecommons.org/licenses/by-sa/3.0/legalcode · https://www.ebi.ac.uk/about/terms-of-use/ | gnomAD https://gnomad.broadinstitute.org/policies · https://opendatacommons.org/licenses/odbl/1-0/ · https://reusabledata.org/gnomad.html · https://github.com/awslabs/open-data-registry/blob/main/datasets/broad-gnomad.yaml | cBioPortal https://docs.cbioportal.org/user-guide/faq/ · https://github.com/cBioPortal/cbioportal/blob/master/LICENSE | MSigDB https://www.gsea-msigdb.org/gsea/msigdb_license_terms.jsp · https://www.gsea-msigdb.org/gsea/msigdb/collection_details.jsp

### 2C. index-proxy-no-rehost → engine posture `IndexProxy`

| Source | License | Verdict | Conditions | Posture |
|---|---|---|---|---|
| **NCBI E-utilities (raw Entrez/EFetch/ESearch responses)** | US-gov public domain for NCBI content; submitter IP may attach | index-proxy-no-rehost | The E-utilities page does NOT authorize re-serving responses as a hosted API. Honor usage policy (≤3 req/s no key, ≤10 with key; large jobs off-peak). For scale, NCBI's OWN preferred pattern is bulk-download-and-host-your-own-mirror under the policy, not live re-proxying. Embed per-record submitter provenance. | IndexProxy |
| **SRA (~49 PB)** | Public: no NCBI redistribution restriction; controlled human data via dbGaP (out of scope) | index-proxy-no-rehost | Reads ALREADY live in free AWS Open Data buckets (sra-pub-run-odp, us-east-1) and GCP with FREE egress. Rehosting ~49 PB would cost ~$760k/mo to duplicate already-free bytes AND would NOT reduce NCBI traffic (AWS/GCP serve them). Index metadata, proxy/redirect bytes, cache only hot slices. | IndexProxy |
| **GEO** | "NCBI places no restrictions"; submitter IP may attach | index-proxy-no-rehost | Not flatly prohibited, but submitter-IP exposure per record → index+proxy default. If serving normalized metadata, embed submitter provenance + NLM acknowledgment + currency conditions. Do not co-mingle into a metered blob. | IndexProxy |
| **NCBI Virus** | Derived layer over GenBank/RefSeq; inherits NCBI policy + submitter IP | index-proxy-no-rehost | Underlying sequences carry submitter IP AND biosecurity/dual-use exposure (PRD §12.3). Index curated metadata, proxy/redirect sequence bytes, embed provenance, apply sequence-of-concern screening before serving. Conservative redirect-not-cache. | IndexProxy |

> Engine note: the PRD/Appendix C blanket-classifies ALL NCBI as redirect-not-cache. Verification shows that is conservative — ClinVar and dbSNP (NCBI's own curated reference sets, offered via bulk FTP) are reasonably rehostable as L3 snapshots and are placed in §2A. Recommend the catalog distinguish "submitter-encumbered raw archives (proxy)" from "NCBI curated reference sets (snapshot OK)" rather than blanket-redirecting all NCBI.

**Primary sources (2C):** E-utilities https://www.ncbi.nlm.nih.gov/books/NBK25497/ · https://www.ncbi.nlm.nih.gov/home/about/policies/ | SRA https://www.ncbi.nlm.nih.gov/sra/docs/sra-cloud/ · https://registry.opendata.aws/ncbi-sra/ | GEO https://www.ncbi.nlm.nih.gov/geo/info/disclaimer.html | NCBI Virus https://www.ncbi.nlm.nih.gov/labs/virus/vssi/

### 2D. prohibited → engine posture `GatedPassThrough` (controlled) or excluded (proprietary / non-commercial / non-redistributable)

| Source | License | Verdict | Conditions | Posture |
|---|---|---|---|---|
| **dbGaP** | NIH GDS Policy + DUC, controlled-access | prohibited | Per-PI / per-institution / per-project, time-limited DAR. Redistribution to anyone not on the DAR is forbidden; data "may not be sold ... for any purpose"; cloud images deleted on close-out (Jan-2025 DUC). Provenir is not an Approved User and its tenants are not on the DAR. Controlled data is BYO-cloud pass-through inside the customer's own approved boundary ONLY — never on Provenir storage. | GatedPassThrough |
| **TCGA controlled tier** | TCGA DUC, controlled-access | prohibited | §6 requires servers "not accessible directly from the internet" — incompatible with a public/agent API serving from a shared bucket. §5 no-distribution-outside-DAR; no sale "for any purpose"; §11 destroy-on-closeout. BYO-cloud pass-through under the customer's own DUC ONLY. (Open-access TCGA tier is separate and not covered here.) | GatedPassThrough |
| **COSMIC (Sanger / QIAGEN)** | Proprietary; academic T&C + paid commercial license | prohibited | TWO independent bars: (1) commercial use of a for-profit hosted service requires a paid Commercial Licence (Clause 2.2.1, distributed by QIAGEN); (2) EVEN the academic license forbids redistribution/rehosting/public re-serving (Clauses 2.1.2, 4.7, Part C(g)). Do not put on Provenir storage absent a negotiated commercial redistribution license. | (excluded) |
| **DrugBank — knowledgebase XML** (targets, interactions, pharmacology) | CC-BY-NC 4.0 + restrictive ToU | prohibited | Non-commercial grant does NOT cover a for-profit service; commercial use needs a paid license. ToU also bars "making available to others/any third party." Do NOT co-mingle the CC-BY-NC payload into the metered bundle. (CC0 Vocabulary/Structures subsets are in §2A.) | (excluded) |
| **MSigDB — KEGG legacy + BioCarta subsets** | Kanehisa "qualified permission" (NOT redistributable); BioCarta "all rights reserved" | prohibited | Provenir has NO right to redistribute these. Exclude all `KEGG_*` and `BIOCARTA_*` sets; redirect users to KEGG's own licensing (pathway.jp, kegg.jp). Plus the whole of MSigDB sits behind a registration/login wall, undercutting any "already public" rationale. | (excluded) |

**Primary sources (2D):** dbGaP DUC (Jan 25 2025) https://dbgap.ncbi.nlm.nih.gov/aa/wga.cgi?view_pdf=&stacc=phs000424.v2.p1 · https://grants.nih.gov/policy-and-compliance/policy-topics/sharing-policies/accessing-data/using-genomic-data | TCGA DUC https://www.cancer.gov/about-nci/organization/ccg/research/structural-genomics/tcga/history/policies/tcga-data-use-certification-agreement.pdf · https://gdc.cancer.gov/about-gdc/gdc-policies | COSMIC https://www.cosmickb.org/licensing · https://www.cosmickb.org/terms/ · https://cancer.sanger.ac.uk/cancergenome/assets/COSMIC_non-commercial_license_May2021.pdf | DrugBank https://trust.drugbank.com/drugbank-trust-center/terms-of-use · https://reusabledata.org/drugbank.html | MSigDB / KEGG https://www.gsea-msigdb.org/gsea/register.jsp · https://www.kegg.jp/kegg/legal.html

---

## 3. The two founder framings — both REJECTED as a redistribution basis

### (a) "Agent-only access" — does restricting consumers to AI agents change redistribution rights or ToS exposure? **NO.**

1. **Copyright/database-license scope is defined by the ACT, not the consumer.** Rehosting on R2/S3 and serving copies exercises the reproduction and distribution rights (US 17 U.S.C. §106(1)/(3); EU sui generis database right). Those rights are granted, or not, by the license — conditioned on the act of copying/distributing/adapting, never on whether the reader is a human or a machine. Creative Commons confirms its licenses "apply uniformly regardless of the downstream user type" with "no distinction ... based on whether the user is human or AI" (https://creativecommons.org/faq/). CC0/CC-BY/CC-BY-SA/ODbL and the bespoke licenses here grant rights to "You"/licensees generically; none grants extra rights for machine consumers. If a license forbids redistribution (MSigDB KEGG/BioCarta; COSMIC; the CC-BY-NC DrugBank payload) or imposes share-alike, serving the bytes to an agent infringes/triggers exactly as serving them to a human — Provenir is still the redistributor. "Recipient" under CC-BY-SA 3.0 §4(a)/(b) and "Publicly" under ODbL (made available to persons other than you / under your control) are both licensee-agnostic.

2. **It can make ToS/anti-scraping exposure WORSE.** Serving agents at scale is high-volume automated copying — precisely what data-use terms, rate-limit, and anti-scraping clauses target (NCBI E-utilities keys on request volume/IP; pooling all tenants behind one key/IP creates a shared-ban blast radius, PRD §12.5). *hiQ v. LinkedIn* (9th Cir. 2022), read with *Van Buren* (2021), holds scraping PUBLIC data likely doesn't violate the CFAA — but the SAME litigation ended Nov 2022 with LinkedIn WINNING on breach of contract for the ToS violation. **Avoiding CFAA liability is not avoiding liability.** Agent-only does not shrink contract exposure; bulk programmatic pulls may increase it. It also raises biosecurity aggregation risk (low-and-slow reassembly of a select-agent genome, PRD §12.3).

3. **Mandatory attribution does not vanish for machine consumers.** CC-BY-4.0 (AlphaFold, UniProt, GO, JASPAR, HPA, MSigDB-Broad parts), CC-BY-SA (ChEMBL, KEGG_MEDICUS), and ODbL (gnomAD, cBioPortal) attribution + license-notice + warranty-disclaimer obligations are mandatory regardless of audience. "Agents don't need attribution" is wrong: the obligation is on Provenir as redistributor, satisfied by embedding machine-readable per-source attribution INSIDE the exported artifact/manifest — and is *easier* to omit (and thus breach) in an agent pipeline.

**Conclusion:** agent-only access changes nothing about redistribution rights and may worsen exposure. It is a product-surface choice, not a legal basis.

### (b) "To help their traffic" — does caching/mirroring to reduce upstream load grant a rehosting right? **NO.**

1. **No redistribution right flows from a benevolent motive.** Copyright's §106 reproduction/distribution rights are infringed by the ACT of copying and serving, irrespective of intent. There is no "reduce-the-provider's-load" exception. No NCBI/NLM/FDA/EBI/Broad policy says "you may mirror our data IF it lowers our bandwidth." Fair use is a separate, fact-intensive four-factor test that does NOT turn on "helping the provider" and cannot be assumed for systematic, wholesale, commercial rehosting. (HTTP/CDN "caching" permissions cover transient caching of content you are already authorized to serve — not republishing a third party's dataset as a product.)

2. **For the petabyte giants the premise is simply false.** SRA (~49 PB), gnomAD bulk, and similar are ALREADY served from AWS Open Data and GCP under AWS's Open Data Sponsorship Program with free egress — those bytes are served by AWS/GCP, NOT by NCBI/Broad. Re-hosting them on Provenir's own R2/S3 does NOT reduce the upstream's traffic at all; it duplicates an already-free copy at ~$760k/mo (PRD §10.2).

3. **Where reducing load IS real, the provider's OWN preferred mechanism is index+proxy+snapshot, not bulk re-proxy.** NCBI's E-utilities guidelines direct large/bulk users to download a local copy from the NLM FTP site and run jobs off-peak. The PRD §8.4 / §9.5 governor + L3 snapshot layer is exactly that. Goodwill is not consent: the right way to reduce a provider's bandwidth bill is to ASK for a redistribution/mirror agreement or use sanctioned bulk/cloud mirrors — not to unilaterally rehost.

**Conclusion:** load reduction is a benefit Provenir *realizes* once an open license or a provider agreement already grants the right. It is never itself the source of the right. For the encumbered sources it actively points AGAINST rehosting.

---

## 4. The AWS Open Data path — the legitimate free-rehosting mechanism for open data

The AWS Open Data Sponsorship Program is the one clean free-hosting route, but **only for genuinely open-licensed data — it does not launder restricted data.** Verified terms (https://aws.amazon.com/opendata/open-data-sponsorship-program/terms/):

- **Open-license-only.** The provider must make Program Content available under "a permissive license of your choosing that requires no monetary payment for access to or usage" (T&C §1.1(d)); absent a stated license it defaults to CC-BY-4.0. **Provenir's proprietary metered layer therefore CANNOT live here.** Copyleft (CC-BY-SA / ODbL) would force share-alike on the registered derivative and conflict with metering — isolate those.
- **Rights warranty.** The provider warrants it has all rights to comply with §1.1(d) (§1.2) — so Provenir may register only datasets it has the right to openly license (its own open-licensed derivatives, or CC0/CC-BY/permissive upstreams whose terms allow it).
- **Mechanics.** A dedicated Program Account; a data dictionary / README + tutorial notebook; AWS pays storage + sharing costs; 2-year auto-terminating term.
- **AWS disclaims third-party dataset warranties** — "check dataset licenses"; Registry presence does NOT override an upstream dataset's own license.

**How Provenir should use it:** (a) **READ** the existing sponsored petabytes (SRA, gnomAD bulk) free in-region (same-Region S3-to-compute incurs no transfer charge; watch "Requester Pays" buckets) — this satisfies framing (b)'s real traffic goal via architecture, not via a rehosting claim; and (b) **REGISTER** Provenir's OWN normalized, open-licensed derivatives for free permanent hosting plus a Registry of Open Data listing that doubles as a discovery/SEO surface. The legitimate load-reduction stack is: rehost only open-redistributable sources → index-and-proxy everything else (redirect/stream from source or the provider's AWS bucket, never re-serve from your store) → read provider-hosted datasets free in-region. **Load reduction is achieved by architecture, not by asserting a rehosting right the license never granted.** (Sources: https://aws.amazon.com/opendata/open-data-sponsorship-program/ · https://registry.opendata.aws/ · https://assets.opendata.aws/aws-onboarding-handbook-for-data-providers.pdf)

---

## 5. Residual questions for counsel (see `outreach/counsel-brief.md`)

These are genuinely-unclear items — flagged needs-counsel rather than guessed:

1. **Derivative-DB boundary for copyleft (counsel-brief Q1; PRD Open Decision #7).** Verification CONFIRMS that a normalized/adapted ChEMBL record is a CC-BY-SA "Adaptation" and a normalized substantial part of gnomAD is an ODbL "Derivative Database" — both inherit share-alike. Counsel must rule on: (a) exactly where the share-alike boundary falls (raw record vs normalized record vs a multi-source query result); (b) whether the isolated-namespace + separate-artifact + embedded-attribution design is sufficient to keep the metered bundle clean; (c) the exact attribution strings required inside exports; and (d) gnomAD ODbL §4.7 parallel-distribution — confirm Provenir must publish a free unrestricted ODbL copy if it serves any metered copy.

2. **ChEMBL/gnomAD copyleft incompatibility.** ChEMBL is CC-BY-SA 3.0 (one-way upgrade-compatible to 4.0); CC-BY-SA and ODbL are mutually incompatible, so a single artifact mixing ChEMBL and gnomAD cannot satisfy both — confirm they must remain separate isolated datasets, never one blended DB.

3. **NCBI submitter-IP residual risk + pooled-key brokering.** NCBI accepts only data it won't restrict but cannot transfer rights it doesn't hold; individual submitters may retain IP per record (GenBank/SRA/GEO/dbSNP/NCBI Virus). Counsel should confirm the per-record-provenance + no-relicensing posture, and obtain written confirmation from NCBI/EBI that pooled brokering is permitted (PRD §12.5; see `outreach/email-ncbi.md`, `outreach/email-ebi.md`).

4. **MSigDB collection-by-collection clearance.** Confirm which Broad-authored CC-BY-4.0 collections (e.g. Hallmark/H) are safe to serve commercially after excluding all `KEGG_*` / `BIOCARTA_*` sets and isolating `KEGG_MEDICUS_*` (CC-BY-SA); and whether the registration wall affects redistribution rights even for the clean subsets.

5. **Biosecurity / dual-use posture (counsel-brief Q2; PRD §12.3).** Blocked-pattern set, reviewer, SLA, and EAR / Federal Select Agent obligations for re-serving NCBI Virus sequences — gates NCBI Virus going live.

6. **Controlled-access / HIPAA (counsel-brief Q3; PRD §12.2).** DUA exposure and HIPAA Business-Associate status for the future TCGA/dbGaP BYO-cloud pass-through — even though prohibited from Provenir storage, the enforcement architecture is being built now.

7. **License-version pinning.** DrugBank ToU, COSMIC (May 2021), and dbGaP DUC (Jan 2025) have all changed; HPO changed from custom no-derivatives to CC-BY-4.0. Pin and re-verify the version in force at each source's onboarding.

8. **Note (medium confidence).** ClinicalTrials.gov and NCBI Virus terms pages are JavaScript-rendered; their data-use posture was derived from the governing NLM/NCBI parent policy + NLM download conditions. Counsel should confirm against the live rendered terms.

---

## 6. Tying each verdict to the engine's per-source license gate

The engine enforces the verdict at runtime via `LicensePosture` in `engine/contract/license.go`. The mapping is exact:

| Verdict (this doc) | `LicensePosture` (token) | What the gate permits | Key code semantics |
|---|---|---|---|
| rehost-and-serve | **`HostServe`** (`host_serve`) | snapshot + serve from Provenir storage, with embedded per-source attribution | `Redistributable()` == true ONLY for `HostServe`; `Cacheable()` == true |
| rehost-but-share-alike | **`CopyleftIsolated`** (`copyleft_isolated`) | serve only from an isolated namespace, never co-mingled into the metered proprietary blob; co-metering gated on the counsel derivative-work ruling | `Redistributable()` == false; `Cacheable()` == true (the isolated copy may be cached, but NOT relicensed into the bundle). `License.Copyleft` must be true → posture must be `CopyleftIsolated` (never `HostServe`) |
| index-proxy-no-rehost | **`IndexProxy`** (`index_proxy`) | index metadata; stream/redirect raw bytes from source; prefer redirect-not-cache | `Redistributable()` == false; `Cacheable()` == false (conservative engine default); `License.Snapshot` typically false |
| prohibited (controlled) | **`GatedPassThrough`** (`gated_pass_through`) | never re-served; authorization is the user's own, inside the user's own cloud | `Redistributable()` == false; `Cacheable()` == false. HARD RULE: never transits multi-tenant infra; no payload in cache/logs/manifests (PRD §12.2) |
| prohibited (proprietary / non-commercial / non-redistributable) | excluded — do NOT onboard | not served at all absent a negotiated commercial redistribution license | n/a — COSMIC, DrugBank CC-BY-NC payload, MSigDB KEGG/BioCarta subsets are not given any redistributing posture |

Enforcement reminders the engine bakes in: `License.Copyleft == true` forbids `HostServe`; gated sources hard-disable cache writes and disk spill; and per-source attribution travels INSIDE the exported artifact, not only in the sidecar manifest (`License.Attribution`, PRD §2.2). **Counsel must confirm the posture before the unified schema is architected for a source** — the engine encodes the answer, it does not decide it.
