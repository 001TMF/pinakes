# Email — EMBL-EBI / Ensembl support

**Verified recipients & sources** (confirmed 2026-06-10):
- **Ensembl REST:** `helpdesk@ensembl.org` (Ensembl Helpdesk); developer list `dev@ensembl.org`.
  - Source: <https://www.ensembl.org/info/about/contact/index.html> (Helpdesk + `dev` mailing list)
- **EMBL-EBI data resources (UniProt / Proteins API / general):** EMBL-EBI directs support and feedback to its web support form rather than a single published email address.
  - Source: <https://www.ebi.ac.uk/support/> ("Please use this form if you are having problems using one of the EMBL-EBI data resources or tools")
  - Source: <https://www.ebi.ac.uk/about/contact/> (Online support & feedback → the form above; reception +44 (0)1223 494 444)
- **UniProt** directs queries to the "contact us" link / green "help" tab on uniprot.org.
  - Source: <https://www.uniprot.org/help/programmatic_access>
- **Rate limits referenced below:**
  - Ensembl REST: 55,000 requests/hour (~15 req/s), HTTP 429 + `Retry-After`, `X-RateLimit-*` headers. Source: <https://github.com/Ensembl/ensembl-rest/wiki/Rate-Limits>
  - EBI Proteins API: ~200 requests/second/user; ID-mapping jobs capped at 100,000 IDs. Source: <https://www.ebi.ac.uk/proteins/api/doc/>, <https://www.uniprot.org/help/programmatic_access>

> **Send to:** `helpdesk@ensembl.org` for the Ensembl REST questions. For the UniProt / Proteins API questions, submit the same text via the **EBI support form** at <https://www.ebi.ac.uk/support/> (selecting UniProt as the topic). One combined draft below; CC both routes or send twice with the resource-specific subject line.

---

**To:** helpdesk@ensembl.org (and via the EBI support form at https://www.ebi.ac.uk/support/, topic: UniProt)
**Subject:** Permission & bulk-access guidance for a polite, caching hosted aggregator (Ensembl REST + UniProt / EBI Proteins API)

Dear Ensembl Helpdesk / EMBL-EBI team,

I am writing on behalf of **Provenir** ([founder name], [title]), a small team building a deterministic retrieval layer over public biological databases. Provenir is a single interface (CLI / API) that retrieves public data on behalf of researchers and their software agents, and ships every result with a re-runnable provenance manifest so a query can be reproduced byte-for-byte. **Ensembl** and **UniProt** are in our first wave of sources.

We want to be a well-behaved client before we serve anyone, so we are building in a politeness posture from day one:

- An **"upstream governor"** that respects each resource's published limits — Ensembl REST's 55,000 req/hour (~15 req/s), and the Proteins API's ~200 req/s/user — and adapts to `X-RateLimit-*` headers, backing off on HTTP 429 and honoring `Retry-After`.
- A **snapshot cache** so we do not re-fetch the same record repeatedly, and we **embed per-source attribution** (Ensembl, UniProt, and their CC-BY terms) inside every exported artifact and manifest.
- Per-user attribution carried internally and in our audit log.

Three questions on which we would value guidance so we can launch in compliance:

1. **Brokering on behalf of many users.** Is it acceptable for a hosted service to retrieve **Ensembl REST** and **UniProt / EBI Proteins API** data on behalf of many end users through our single interface (with caching and attribution as above), and are there terms we should be aware of for redistributing or re-serving cached responses?

2. **Bulk-access options.** For large or repeated retrievals, would you prefer we move off the REST API to **bulk downloads / FTP / the public datasets** where available, and is that the recommended path for an aggregator at scale? We are glad to follow whatever pattern reduces load on your services.

3. **Rate-limit agreement.** For a caching, 429-respecting, header-aware aggregator, is there a process to **agree a higher or dedicated rate limit**, or any registration / identification you would like our traffic to carry?

We are happy to share our governor design and adapt to whatever posture you prefer. Thank you for maintaining these resources and for any guidance you can offer.

Best regards,
[Founder name]
[Title], Provenir
[email] · [phone] · provenir.bio
