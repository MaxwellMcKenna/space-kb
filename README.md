# space-kb

A $0, local-first knowledge base over the space economy — missions, spacecraft, organizations, contracts, regulations, papers, capabilities — entity-resolved and AI-queryable.

The structural sibling of `ai-trajectory-kb`. Same playbook: pull public data, do the entity-resolution work nobody else has done, index for FTS + structured query, drive AI agents on top.

## Motivation

Information in the space industry is fragmented across NASA TechPort, NSSDC, ESA/JAXA/ISRO archives, FCC/ITU/FAA filings, SBIR.gov, SAM.gov, ArXiv, Wikipedia, Gunter's Space Page, Space-Track, primes' earnings calls, trade press, and ~3K X/Twitter accounts. Nobody has merged it into one entity-resolved, AI-queryable graph.


## Architecture

Mirrors `ai-trajectory-kb`:

- `sources/` — one module per data source (NASA TechPort, SBIR.gov, FCC IBFS, ArXiv, Wikidata, etc.). Each yields rows + provenance.
- `ingest/` — entity resolution + FTS5 indexing.
- `structure/` — SQLite schema.
- `query/` — `kb` CLI (search, sql, stats, schema, build).
- `eval/` — quality evals (FTS recall on a curated query set, entity-resolution precision).
- `data/kb.sqlite` — the database.
- `config.yaml` — scope, sources, schemas.

## Canonical entities (the schema spine)

- **orgs** — companies, agencies, universities, labs
- **missions** — named missions (Artemis IV, Chandrayaan-3, Chang'e-7, etc.)
- **spacecraft** — physical artifacts (satellites, landers, rovers, probes)
- **instruments** — payloads aboard spacecraft
- **contracts** — federal awards (SBIR, OTA, CLPS, etc.)
- **regulations** — FCC/ITU/FAA filings, treaty references
- **people** — founders, PIs, key engineers
- **papers** — academic and primary-source pubs
- **capabilities** — technical capability tags (e.g., "PSR perception", "cryo gripper", "in-orbit servicing")
- **sources** + **provenance** — every fact tracked to its origin

## Status

Day 0. Setting up scaffold + canonical schema + first ingesters.
