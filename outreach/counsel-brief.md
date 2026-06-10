# Counsel brief — Provenir

**Prepared for:** [Attorney name], [Firm]
**Prepared by:** [Founder name], [Title], Provenir — [email] · [phone]
**Date:** [date]
**Privilege:** Attorney–client privileged & confidential. Prepared to obtain legal advice.

---

## What Provenir is, and why these questions gate the build

Provenir is a **deterministic retrieval layer over public biological databases**: a single hosted engine (behind a CLI, an MCP server, and a REST API) that retrieves public biological data on behalf of researchers and their software agents, and ships every result with a **re-runnable provenance manifest** so the same query returns the same bytes and can be independently verified. We retrieve from public sources (e.g., NCBI, Ensembl, UniProt, the PDB), normalize the results into a common shape, cache snapshots, and meter a hosted service on top. We are pre-launch and bootstrapped; the architecture is being built now, so we are fencing each source until we have a defensible answer rather than retrofitting later.

Three questions gate specific parts of the build. Each one decides which sources we can turn on, how our metered output must be isolated, and what screening or controls we must ship **before** go-live. We have built the *enforcement hooks* for all three regardless of the answers (license-gated isolated namespaces, a sequence-screening dispatcher fence, and a controlled-access hard-block); what we need from you is the **scope and posture** so we know what to activate and what to keep gated.

---

## Question 1 — Copyleft / derivative works (gates co-metering ChEMBL and gnomAD)

**Decision needed:** Whether Provenir's **normalized output** that incorporates **ChEMBL (CC-BY-SA 3.0)** or **gnomAD (ODbL)** constitutes a **"derivative database"** that inherits share-alike, and if so, what technical/legal isolation is required so that a metered, proprietary, multi-source bundle **never co-mingles** those sources with non-copyleft data we meter as our own.

**Facts:**
- We retrieve records from many sources and normalize them into a common schema. Some of that output is bundled and **metered** (sold) as part of a hosted service.
- Two first-wave-adjacent sources carry share-alike terms: **ChEMBL** under **CC-BY-SA 3.0**, and **gnomAD** under the **Open Database License (ODbL)**.
- Our current design isolates copyleft sources in a **separate namespace** that is never blended into the proprietary metered bundle, and embeds **per-source attribution inside every exported artifact**. We have *not* yet had counsel confirm that this isolation is sufficient, or define where exactly the share-alike boundary falls (raw record vs. normalized record vs. a query result that mixes sources).

**Why it gates the build:** Until we know whether and when share-alike attaches, we cannot turn on **co-metering** of ChEMBL or gnomAD alongside proprietary content without risking that our entire blended/normalized output inherits CC-BY-SA / ODbL share-alike obligations. We need: (a) a ruling on whether our normalized output is a derivative/produced/adapted database under each license; (b) the specific isolation that keeps a metered bundle clean (namespace separation, separate artifacts, attribution placement); and (c) the attribution language required inside exports. (Ref: PRD §13.)

---

## Question 2 — Biosecurity / dual-use (gates pathogen/viral sources; NCBI Virus is first-wave)

**Decision needed:** A **defensible launch posture for sequence-of-concern screening** — which pathogen/toxin sources we **gate, screen, and/or KYC** versus serve openly — and our **export-control / select-agent** obligations as a service that retrieves **viral genomic data**. **NCBI Virus is in our first connector wave**, so this is needed early, not later.

**Facts:**
- Provenir retrieves and returns public sequence data, including **viral genomic data** (NCBI Virus). The service is **deterministic**, which means a motivated actor could, in principle, reassemble a sequence of concern through many small, repeatable queries ("low-and-slow" reassembly across keys).
- We intend to follow the **IBBIS Common Mechanism** approach to sequence-of-concern screening at the connector layer, plus **cross-identity cumulative-aggregation tracking** to defeat reassembly, **deny-by-default holds** on flagged patterns pending human review (with a defined reviewer, SLA, and escalation), and capture of destination/end-use. The screening dispatcher fence is built; the **blocked-pattern set, reviewer, and SLA are not yet defined** and the sensitive pathogen sources stay gated until they are.

**Why it gates the build:** We will not enable any biosecurity-sensitive pathogen source until we have a posture you can defend. We need: (a) which categories of pathogen/toxin sequence we may serve openly vs. must screen vs. must gate behind identity/KYC; (b) our obligations under **U.S. export-control (EAR) and the Federal Select Agent Program** for retrieving and re-serving viral genomic data, including whether re-serving public sequences triggers any registration or end-use/end-user controls; (c) whether a hold-and-review screening posture (and our audit logging of blocked attempts) is sufficient to be defensible; and (d) any obligations arising specifically because the service is hosted and brokers on behalf of third parties. (Ref: PRD §12.3.)

---

## Question 3 — Controlled-access / PHI (gates future TCGA / dbGaP BYO-cloud pass-through)

**Decision needed:** For a **future BYO-cloud gated pass-through** of **TCGA / dbGaP** controlled data — architected so the controlled payload **never transits Provenir's multi-tenant infrastructure** and we **never store the user's DUA/dbGaP credentials** — what is our **Data Use Agreement (DUA) exposure**, and could brokering PHI-adjacent data make Provenir a **HIPAA Business Associate**?

**Facts:**
- This is a **later-stage** capability (not in the first waves) but the enforcement architecture is being built now.
- Design constraints already in code/plan: raw controlled, individually-genotypic data runs **only inside the customer's own VPC / BYO-cloud**, never our cloud; authorization uses **short-lived, user-initiated token exchange within the customer boundary** and we **do not store dbGaP/DUA credentials** server-side; **no controlled payload** lands in our cache, logs, or manifests (manifests record only the query, an access event, and a non-reversible digest — never per-record genotypic identifiers).
- We have **not** had counsel review this design against the **actual DUA text** for dbGaP/TCGA, nor confirmed our HIPAA status.

**Why it gates the build:** We will not enable controlled-access pass-through until counsel signs off. We need: (a) whether, given the BYO-cloud / no-credential-storage / no-payload-transit design, Provenir takes on **direct DUA obligations** or remains a tool the authorized user operates within their own boundary; (b) whether brokering or facilitating access to PHI-adjacent controlled data makes Provenir a **HIPAA Business Associate** (and thus whether we need BAAs), or whether the architecture keeps us outside that status; and (c) the specific contractual or technical attestations we must give customers so they remain compliant with their own DUAs while using Provenir. (Ref: PRD §12.2.)

---

## What we need back

For each question: a **go / no-go (or go-with-conditions)** for the relevant sources, the **specific conditions** (isolation, screening rules, attestations, attribution language), and any **registrations or agreements** we must execute before launch. Items 1 and 2 are near-term (first-wave sources); item 3 is later-stage but architecture-gating now.
