# Email — NCBI E-utilities support

**Verified recipient & sources** (confirmed 2026-06-10):
- **To:** `eutilities@ncbi.nlm.nih.gov` — the address NCBI gives for registering software, joining the E-utilities mailing list, and requesting higher rate limits.
  - Source: <https://eutilities.github.io/site/API_Key/usageandkey/> ("Higher rates are available by request at eutilities@ncbi.nlm.nih.gov")
  - Source: <https://www.ncbi.nlm.nih.gov/books/NBK25497/> (E-utilities usage policy; `tool`/`email` registration)
- **Usage policy referenced below:**
  - ≤3 requests/second without an API key; ≤10 requests/second with an API key by default; higher rates available by request. Large jobs should run on weekends or 9 PM–5 AM ET on weekdays. Requests must carry `tool` and `email` parameters. (Sources above.)

---

**To:** eutilities@ncbi.nlm.nih.gov
**Subject:** Usage-policy guidance for a polite hosted E-utilities aggregator (pooled vs. per-user keys; enhanced rate limit)

Dear NCBI E-utilities team,

I am writing on behalf of **Provenir** ([founder name], [title]), a small team building a deterministic retrieval layer over public biological databases. Provenir is a single interface (CLI / API) that retrieves public data on behalf of researchers and their software agents, and ships every result with a re-runnable provenance manifest so a query can be reproduced byte-for-byte. NCBI Virus and the E-utilities are part of our first wave of sources.

We want to be a well-behaved client before we serve anyone, so we are building in a politeness posture from day one:

- An **"upstream governor"** that holds us to NCBI's recommended limits (≤3 req/s without a key, ≤10 req/s with a key), honors `Retry-After` and 429 responses with backoff, and schedules large jobs off-peak (weekends / 9 PM–5 AM ET).
- Every request sends the `tool` and `email` parameters, and we **embed NCBI attribution** in the records we return and the manifests we generate.
- A **snapshot cache** so we do not re-fetch the same record repeatedly. For NCBI-sourced records we follow your guidance and prefer indexing metadata and redirecting to the source rather than re-serving payloads.

Two questions on which we would value written guidance so we can launch in compliance:

1. **Pooled key vs. per-user keys for a hosted broker.** As a hosted service retrieving E-utilities data on behalf of many users, is it acceptable under NCBI's usage policy for us to operate under a **single registered tool + API key** (with per-user attribution carried internally and in our audit log), or does NCBI require that **each end user supply their own API key**? We would rather get this right than guess.

2. **Enhanced rate limit for a caching aggregator.** For a service that caches, respects 429/`Retry-After`, schedules large jobs off-peak, and registers `tool`/`email`, would NCBI consider an **agreed rate above the default 10 req/s**, and if so what process and information do you need from us?

We are happy to share our governor design, register our `tool` string, and adapt to whatever posture you prefer. Thank you for maintaining these resources and for any guidance you can offer.

Best regards,
[Founder name]
[Title], Provenir
[email] · [phone] · provenir.bio
