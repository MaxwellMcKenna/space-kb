"""FTS5 indexer.

Rebuilds the unified `fts_docs` table from the canonical tables. Run after any
ingest. Mirrors ai-trajectory-kb's pattern: one FTS table, kind column to filter
across entity types.

Doc-kind mapping:
    contracts   -> kind='contract'
    missions    -> kind='mission'
    spacecraft  -> kind='spacecraft'
    papers      -> kind='paper'
    regulations -> kind='regulation'
    orgs        -> kind='org'
    people      -> kind='person'
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "kb.sqlite"


def rebuild(conn: sqlite3.Connection) -> dict[str, int]:
    """Wipe and rebuild fts_docs from canonical tables."""
    stats: dict[str, int] = {}

    conn.execute("DELETE FROM fts_docs")

    # Contracts
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'contract', COALESCE(title, ''), "
        "       COALESCE(title, '') || ' | ' || COALESCE(program, '') || ' | ' || "
        "       COALESCE(awarding_sub_org, '') || ' | ' || COALESCE(abstract, ''), "
        "       NULL, COALESCE(start_date, '') FROM contracts"
    ).rowcount
    stats["contracts"] = n

    # Missions
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'mission', COALESCE(canonical_name, ''), "
        "       COALESCE(canonical_name, '') || ' | ' || COALESCE(destination, '') || ' | ' || "
        "       COALESCE(summary, ''), NULL, COALESCE(launch_date, '') FROM missions"
    ).rowcount
    stats["missions"] = n

    # Spacecraft
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'spacecraft', COALESCE(canonical_name, ''), "
        "       COALESCE(canonical_name, '') || ' | ' || COALESCE(spacecraft_type, ''), "
        "       NULL, COALESCE(launch_date, '') FROM spacecraft"
    ).rowcount
    stats["spacecraft"] = n

    # Papers
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'paper', COALESCE(title, ''), "
        "       COALESCE(title, '') || ' | ' || COALESCE(abstract, ''), "
        "       NULL, COALESCE(publication_date, '') FROM papers"
    ).rowcount
    stats["papers"] = n

    # Regulations
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'regulation', COALESCE(title, ''), "
        "       COALESCE(title, '') || ' | ' || COALESCE(authority, '') || ' | ' || "
        "       COALESCE(filing_type, '') || ' | ' || COALESCE(summary, ''), "
        "       NULL, COALESCE(filed_date, '') FROM regulations"
    ).rowcount
    stats["regulations"] = n

    # Orgs
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'org', COALESCE(canonical_name, ''), "
        "       COALESCE(canonical_name, '') || ' | ' || COALESCE(category, '') || ' | ' || "
        "       COALESCE(description, ''), COALESCE(website, ''), '' FROM orgs"
    ).rowcount
    stats["orgs"] = n

    # Capabilities
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'capability', COALESCE(tag, ''), "
        "       COALESCE(tag, '') || ' | ' || COALESCE(category, '') || ' | ' || "
        "       COALESCE(description, ''), NULL, '' FROM capabilities"
    ).rowcount
    stats["capabilities"] = n

    # People
    n = conn.execute(
        "INSERT INTO fts_docs (doc_id, kind, title, body, url, date) "
        "SELECT id, 'person', COALESCE(canonical_name, ''), "
        "       COALESCE(canonical_name, '') || ' | ' || COALESCE(role, '') || ' | ' || "
        "       COALESCE(bio, ''), NULL, '' FROM people"
    ).rowcount
    stats["people"] = n

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) "
        "VALUES ('fts.last_rebuild', ?, datetime('now'))",
        (str(sum(stats.values())),),
    )
    conn.commit()
    return stats


def main() -> int:
    conn = sqlite3.connect(DB_PATH)
    stats = rebuild(conn)
    conn.close()
    total = sum(stats.values())
    print(f"FTS rebuilt: {total} docs", file=sys.stderr)
    for k, v in stats.items():
        print(f"  {k}: {v}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
