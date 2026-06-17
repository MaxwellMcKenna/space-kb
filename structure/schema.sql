-- space-kb canonical schema
-- Mirrors ai-trajectory-kb's pattern: entity-resolved canonical tables + provenance + FTS5.
-- Every fact tracks back to a source. The entity resolution is the moat.

PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;

-- ---------- Canonical entities ----------

-- Organizations: agencies, primes, startups, universities, labs.
CREATE TABLE IF NOT EXISTS orgs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_name  TEXT NOT NULL UNIQUE,
    wikidata_qid    TEXT,             -- canonical Wikidata QID when known
    category        TEXT,             -- prime | startup | agency | university | lab | nonprofit
    country         TEXT,
    founded_year    INTEGER,
    website         TEXT,
    description     TEXT
);
CREATE INDEX IF NOT EXISTS ix_orgs_wikidata ON orgs(wikidata_qid);
CREATE INDEX IF NOT EXISTS ix_orgs_category ON orgs(category);

-- Missions: named space missions (Artemis IV, Chang'e-7, Galileo, etc.)
CREATE TABLE IF NOT EXISTS missions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_name  TEXT NOT NULL UNIQUE,
    wikidata_qid    TEXT,
    operator_org_id INTEGER REFERENCES orgs(id),
    launch_date     TEXT,             -- ISO; planned or actual
    status          TEXT,             -- planned | active | completed | failed | cancelled
    destination     TEXT,             -- LEO | MEO | GEO | Moon | Mars | etc.
    domain          TEXT,             -- civil | defense | commercial | science
    summary         TEXT
);
CREATE INDEX IF NOT EXISTS ix_missions_wikidata ON missions(wikidata_qid);
CREATE INDEX IF NOT EXISTS ix_missions_status ON missions(status);
CREATE INDEX IF NOT EXISTS ix_missions_destination ON missions(destination);

-- Spacecraft: physical artifacts. May belong to a mission, may have instruments aboard.
CREATE TABLE IF NOT EXISTS spacecraft (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_name  TEXT NOT NULL,
    wikidata_qid    TEXT,
    norad_id        INTEGER,          -- when applicable
    cospar_id       TEXT,             -- international designator e.g. 2024-001A
    mission_id      INTEGER REFERENCES missions(id),
    builder_org_id  INTEGER REFERENCES orgs(id),
    operator_org_id INTEGER REFERENCES orgs(id),
    spacecraft_type TEXT,             -- satellite | lander | rover | probe | cubesat | crewed | station
    mass_kg         REAL,
    launch_date     TEXT,
    status          TEXT,
    UNIQUE(canonical_name, mission_id)
);
CREATE INDEX IF NOT EXISTS ix_spacecraft_norad ON spacecraft(norad_id);
CREATE INDEX IF NOT EXISTS ix_spacecraft_cospar ON spacecraft(cospar_id);
CREATE INDEX IF NOT EXISTS ix_spacecraft_mission ON spacecraft(mission_id);

-- Instruments: payloads aboard spacecraft.
CREATE TABLE IF NOT EXISTS instruments (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_name  TEXT NOT NULL,
    spacecraft_id   INTEGER REFERENCES spacecraft(id),
    provider_org_id INTEGER REFERENCES orgs(id),
    instrument_type TEXT,             -- spectrometer | camera | radar | drill | etc.
    description     TEXT
);
CREATE INDEX IF NOT EXISTS ix_instruments_spacecraft ON instruments(spacecraft_id);

-- Contracts: federal awards (SBIR, OTA, CLPS, large procurements). The money trail.
CREATE TABLE IF NOT EXISTS contracts (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    contract_id         TEXT UNIQUE,           -- official identifier (e.g., SBIR award number, contract no.)
    awarding_agency     TEXT,                  -- NASA | DoD | USSF | DARPA | etc.
    awarding_sub_org    TEXT,                  -- specific program office
    recipient_org_id    INTEGER REFERENCES orgs(id),
    contract_type       TEXT,                  -- SBIR-Phase-I | SBIR-Phase-II | OTA | CLPS | FAR | etc.
    amount_usd          REAL,
    start_date          TEXT,
    end_date            TEXT,
    program             TEXT,                  -- e.g., "Fission Surface Power", "Tipping Point"
    title               TEXT,
    abstract            TEXT,
    topic_code          TEXT,                  -- SBIR topic / NASA solicitation reference
    capability_tags     TEXT                   -- JSON array of capability tags
);
CREATE INDEX IF NOT EXISTS ix_contracts_agency ON contracts(awarding_agency);
CREATE INDEX IF NOT EXISTS ix_contracts_recipient ON contracts(recipient_org_id);
CREATE INDEX IF NOT EXISTS ix_contracts_amount ON contracts(amount_usd);
CREATE INDEX IF NOT EXISTS ix_contracts_dates ON contracts(start_date, end_date);

-- People: founders, PIs, key engineers, program officers.
CREATE TABLE IF NOT EXISTS people (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_name  TEXT NOT NULL,
    wikidata_qid    TEXT,
    current_org_id  INTEGER REFERENCES orgs(id),
    role            TEXT,                       -- founder | CEO | CTO | PI | program-officer | etc.
    bio             TEXT
);
CREATE INDEX IF NOT EXISTS ix_people_org ON people(current_org_id);

-- Papers: academic + primary-source publications.
CREATE TABLE IF NOT EXISTS papers (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    arxiv_id        TEXT,
    doi             TEXT,
    title           TEXT,
    abstract        TEXT,
    publication_date TEXT,
    authors         TEXT,                       -- JSON
    venue           TEXT,
    cited_by_count  INTEGER,
    space_relevance TEXT                        -- direct | adjacent | indirect (curation tag)
);
CREATE INDEX IF NOT EXISTS ix_papers_arxiv ON papers(arxiv_id);
CREATE INDEX IF NOT EXISTS ix_papers_date ON papers(publication_date);

-- Regulations: FCC/ITU/FAA filings, treaty refs.
CREATE TABLE IF NOT EXISTS regulations (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    filing_id       TEXT UNIQUE,
    authority       TEXT,                       -- FCC | ITU | FAA | OSC | UN
    filing_type     TEXT,                       -- license | NPRM | order | treaty | TT&C-grant | etc.
    filer_org_id   INTEGER REFERENCES orgs(id),
    title           TEXT,
    summary         TEXT,
    filed_date      TEXT,
    effective_date  TEXT
);
CREATE INDEX IF NOT EXISTS ix_regs_authority ON regulations(authority);
CREATE INDEX IF NOT EXISTS ix_regs_filer ON regulations(filer_org_id);

-- Capabilities: technical capability tags. Curated taxonomy seeded from config.yaml.
CREATE TABLE IF NOT EXISTS capabilities (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    tag             TEXT NOT NULL UNIQUE,
    category        TEXT,                       -- robotics | autonomy | power | propulsion | comms | etc.
    description     TEXT,
    parent_id       INTEGER REFERENCES capabilities(id)  -- hierarchical taxonomy
);
CREATE INDEX IF NOT EXISTS ix_caps_parent ON capabilities(parent_id);

-- Many-to-many: orgs ↔ capabilities (what each org demonstrably does)
CREATE TABLE IF NOT EXISTS org_capabilities (
    org_id          INTEGER REFERENCES orgs(id),
    capability_id   INTEGER REFERENCES capabilities(id),
    evidence_source_id INTEGER,                 -- references sources(id), set after sources is created
    confidence      REAL DEFAULT 1.0,
    PRIMARY KEY (org_id, capability_id)
);

-- ---------- Sources & provenance ----------

CREATE TABLE IF NOT EXISTS sources (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_name     TEXT NOT NULL,              -- e.g., "nasa_techport"
    source_url      TEXT,
    accessed_at     TEXT,
    license         TEXT,
    notes           TEXT
);
CREATE INDEX IF NOT EXISTS ix_sources_name ON sources(source_name);

-- Generic provenance: each (table, row_id) fact maps to a source.
CREATE TABLE IF NOT EXISTS provenance (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    entity_table    TEXT NOT NULL,              -- 'orgs' | 'missions' | 'spacecraft' | etc.
    entity_id       INTEGER NOT NULL,
    source_id       INTEGER NOT NULL REFERENCES sources(id),
    field_name      TEXT,                       -- specific field (NULL = entire row)
    field_value     TEXT,                       -- value at time of capture
    captured_at     TEXT
);
CREATE INDEX IF NOT EXISTS ix_provenance_entity ON provenance(entity_table, entity_id);
CREATE INDEX IF NOT EXISTS ix_provenance_source ON provenance(source_id);

-- ---------- FTS5 over the searchable corpus ----------

-- One unified FTS table over titles, abstracts, descriptions across entity types.
CREATE VIRTUAL TABLE IF NOT EXISTS fts_docs USING fts5(
    doc_id UNINDEXED,
    kind UNINDEXED,         -- 'mission' | 'spacecraft' | 'contract' | 'paper' | 'regulation' | 'org' | 'person'
    title,
    body,
    url UNINDEXED,
    date UNINDEXED,
    tokenize='porter unicode61'
);

-- ---------- Aliases (manual entity-resolution overrides) ----------

CREATE TABLE IF NOT EXISTS aliases (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    entity_table    TEXT NOT NULL,
    entity_id       INTEGER NOT NULL,
    alias           TEXT NOT NULL,
    alias_type      TEXT,                       -- abbreviation | former-name | informal | localization
    UNIQUE(entity_table, alias)
);
CREATE INDEX IF NOT EXISTS ix_aliases_alias ON aliases(alias);

-- ---------- Meta (single-row config + run metadata) ----------

CREATE TABLE IF NOT EXISTS meta (
    key             TEXT PRIMARY KEY,
    value           TEXT,
    updated_at      TEXT
);
