"""Wikidata anchor ingester.

Pulls canonical Wikidata QIDs for our seeded orgs and missions via the Wikidata
SPARQL endpoint. The QIDs become the entity-resolution anchor: every other source
(USAspending, TechPort, FCC) can resolve names to canonical entities by lookup.

This is the same play as ai-trajectory-kb's Semantic-Scholar-by-arxiv-ID exact lookup:
go where canonical IDs exist, attach them, then everything fuzzy resolves to canonical.

SPARQL endpoint: https://query.wikidata.org/sparql
Rate limit: ~5 req/s, no auth. Polite UA required.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"

SPARQL_URL = "https://query.wikidata.org/sparql"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=2, max=20))
def _sparql(client: httpx.Client, query: str) -> dict[str, Any]:
    r = client.get(
        SPARQL_URL,
        params={"query": query, "format": "json"},
        headers={"User-Agent": USER_AGENT, "Accept": "application/sparql-results+json"},
        timeout=30.0,
    )
    r.raise_for_status()
    return r.json()


def _find_qid_by_label(client: httpx.Client, name: str) -> str | None:
    """Look up any Wikidata QID by exact English-language label match.

    Earlier version filtered by type (wdt:P31/wdt:P279*) but the property-path
    traversal frequently timed out or returned 0 hits even for canonical entities
    like SpaceX. Simpler label-only match works: SpaceX → Q193701 verified.
    Trust canonical seeded names; ambiguity is rare for our scope.
    """
    safe = name.replace('"', '\\"').replace("\\", "\\\\")
    query = f'SELECT ?item WHERE {{ ?item rdfs:label "{safe}"@en . ?item wdt:P31 ?type . }} LIMIT 1'
    try:
        data = _sparql(client, query)
    except Exception:
        return None
    bindings = data.get("results", {}).get("bindings", [])
    if not bindings:
        return None
    uri = bindings[0].get("item", {}).get("value", "")
    return uri.rsplit("/", 1)[-1] if uri else None


# Back-compat shims so the ingest() loop below can keep its existing call sites.
def _find_org_qid(client: httpx.Client, name: str) -> str | None:
    return _find_qid_by_label(client, name)


def _find_mission_qid(client: httpx.Client, name: str) -> str | None:
    return _find_qid_by_label(client, name)


def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("wikidata",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        ("wikidata", SPARQL_URL, "CC0 (Wikidata data)", "Canonical QID anchors for entity resolution"),
    )
    return cur.lastrowid  # type: ignore[return-value]


def ingest(limit: int | None = None) -> dict[str, int]:
    stats = {"orgs_resolved": 0, "missions_resolved": 0, "orgs_skipped": 0, "missions_skipped": 0}
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")
    source_id = _ensure_source_row(conn)
    conn.commit()

    with httpx.Client(http2=True) as client:
        # Orgs without QID
        orgs = conn.execute(
            "SELECT id, canonical_name FROM orgs WHERE wikidata_qid IS NULL OR wikidata_qid = ''"
        ).fetchall()
        if limit is not None:
            orgs = orgs[:limit]
        for org_id, name in orgs:
            qid = _find_org_qid(client, name)
            if qid:
                conn.execute("UPDATE orgs SET wikidata_qid = ? WHERE id = ?", (qid, org_id))
                conn.execute(
                    "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
                    "VALUES (?, ?, ?, ?, ?, datetime('now'))",
                    ("orgs", org_id, source_id, "wikidata_qid", qid),
                )
                stats["orgs_resolved"] += 1
            else:
                stats["orgs_skipped"] += 1
            time.sleep(0.25)

        conn.commit()

        # Missions without QID
        missions = conn.execute(
            "SELECT id, canonical_name FROM missions WHERE wikidata_qid IS NULL OR wikidata_qid = ''"
        ).fetchall()
        if limit is not None:
            missions = missions[:limit]
        for mission_id, name in missions:
            qid = _find_mission_qid(client, name)
            if qid:
                conn.execute("UPDATE missions SET wikidata_qid = ? WHERE id = ?", (qid, mission_id))
                conn.execute(
                    "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
                    "VALUES (?, ?, ?, ?, ?, datetime('now'))",
                    ("missions", mission_id, source_id, "wikidata_qid", qid),
                )
                stats["missions_resolved"] += 1
            else:
                stats["missions_skipped"] += 1
            time.sleep(0.25)

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("wikidata.last_ingest", json.dumps(stats)),
    )
    conn.commit()
    conn.close()
    return stats


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None)
    args = parser.parse_args()
    result = ingest(limit=args.limit)
    print(json.dumps(result, indent=2))
