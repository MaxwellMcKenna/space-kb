"""ArXiv corpus reuse from ai-trajectory-kb.

Rather than re-ingesting arXiv (the sibling KB already has 623K papers indexed),
we query its fts_docs for space-relevant terms and copy hits to space-kb's papers
table. Saves a multi-hour OAI-PMH walk.

Sibling KB: /Volumes/CrucialX9/Win/ai-trajectory-kb/data/kb.sqlite
Same FTS5 schema. We pull papers matching space-relevant queries.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
SIBLING_DB = Path("/Volumes/CrucialX9/Win/ai-trajectory-kb/data/kb.sqlite")

# FTS5 queries that pull space-relevant arXiv papers from the sibling KB.
# Each query result tagged with space_relevance = 'direct' | 'adjacent'.
SPACE_QUERIES = [
    ("lunar OR moon OR cislunar", "direct"),
    ("Mars OR martian", "direct"),
    ("\"in-orbit servicing\" OR \"satellite servicing\"", "direct"),
    ("\"space domain awareness\" OR \"orbital debris\"", "direct"),
    ("regolith OR \"in-situ resource\"", "direct"),
    ("Astrobee OR \"free-flying\"", "direct"),
    ("\"reaction wheel\" AND spacecraft", "direct"),
    ("microgravity OR \"low gravity\"", "direct"),
    ("\"permanently shadowed\" OR \"lava tube\"", "direct"),
    ("ReachBot OR \"gecko adhesive\" OR \"tendon-driven\"", "direct"),
    ("\"fission surface power\" OR TRISO", "direct"),
    ("asteroid AND (mining OR prospecting)", "direct"),
    ("\"deep space\" AND (autonomy OR comms)", "adjacent"),
    ("\"orbital mechanics\" OR \"rendezvous\"", "adjacent"),
]


def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("arxiv_reuse",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        ("arxiv_reuse", "ai-trajectory-kb sibling", "arXiv terms", "Space-filtered arXiv copy"),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _copy_paper(conn: sqlite3.Connection, paper: dict, relevance: str, source_id: int) -> None:
    """Insert paper if new. Track provenance."""
    arxiv_id = paper.get("arxiv_id")
    if not arxiv_id:
        return
    cur = conn.execute("SELECT id FROM papers WHERE arxiv_id = ?", (arxiv_id,))
    if cur.fetchone():
        return  # already imported

    cur = conn.execute(
        "INSERT INTO papers (arxiv_id, doi, title, abstract, publication_date, authors, venue, cited_by_count, space_relevance) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            arxiv_id,
            paper.get("doi"),
            paper.get("title"),
            paper.get("abstract"),
            paper.get("publication_date"),
            paper.get("authors"),
            paper.get("venue"),
            paper.get("cited_by_count"),
            relevance,
        ),
    )
    paper_id = cur.lastrowid
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, captured_at) "
        "VALUES (?, ?, ?, ?, datetime('now'))",
        ("papers", paper_id, source_id, None),
    )


def ingest(limit_per_query: int = 500) -> dict[str, int]:
    if not SIBLING_DB.exists():
        print(f"sibling KB not found at {SIBLING_DB}; skipping arxiv reuse", file=sys.stderr)
        return {"copied": 0, "skipped_no_sibling": 1}

    stats = {"copied": 0, "errors": 0}
    sibling = sqlite3.connect(SIBLING_DB)
    sibling.row_factory = sqlite3.Row

    dest = sqlite3.connect(DB_PATH, timeout=60.0)
    dest.execute("PRAGMA foreign_keys = ON")
    dest.execute("PRAGMA busy_timeout = 60000")
    source_id = _ensure_source_row(dest)
    dest.commit()

    for query, relevance in SPACE_QUERIES:
        # Sibling KB stores doc_id as 'paper:W<openalex_id>' or 'paper:arxiv:<id>'.
        # Strip the prefix to join against papers.openalex_id.
        try:
            rows = sibling.execute(
                "SELECT p.arxiv_id, p.doi, p.title, p.abstract, p.publication_date, "
                "p.authors, p.venue, p.cited_by_count "
                "FROM fts_docs f "
                "JOIN papers p ON p.openalex_id = substr(f.doc_id, 7) "
                "WHERE f.fts_docs MATCH ? AND f.kind = 'paper' "
                "ORDER BY rank LIMIT ?",
                (query, limit_per_query),
            ).fetchall()
        except sqlite3.OperationalError as exc:
            print(f"[arxiv_reuse] FTS join failed for '{query}': {exc}", file=sys.stderr)
            stats["errors"] += 1
            continue

        for r in rows:
            try:
                _copy_paper(dest, dict(r), relevance, source_id)
                stats["copied"] += 1
            except Exception as exc:
                stats["errors"] += 1
                print(f"[arxiv_reuse] insert error: {exc}", file=sys.stderr)

        dest.commit()
        print(f"[arxiv_reuse] '{query}' [{relevance}]: {len(rows)} candidates", file=sys.stderr)

    dest.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("arxiv_reuse.last_ingest", json.dumps(stats)),
    )
    dest.commit()
    dest.close()
    sibling.close()
    return stats


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit-per-query", type=int, default=500)
    args = parser.parse_args()
    result = ingest(limit_per_query=args.limit_per_query)
    print(json.dumps(result, indent=2))
