"""NASA TechPort ingester.

Pulls all NASA technology development projects from https://techport.nasa.gov/api.

TechPort is the canonical NASA registry of funded technology projects — every
SBIR/STTR award, every Tipping Point award, every Flight Opportunities project,
every Mission Directorate technology investment. ~20K projects historical.

API contract (verified 2026-05):
    GET /api/projects                  -> { projects: [{projectId, lastUpdated}, ...] }
    GET /api/projects/{id}             -> { projectId, project: {...full record...} }

License: US Government public domain.
Rate limit: undocumented; we pace at ~5 req/s with retry/backoff.
"""

from __future__ import annotations

import json
import re
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Iterable

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
CACHE_DIR = KB_ROOT / "data" / "raw" / "nasa_techport"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

LIST_URL = "https://techport.nasa.gov/api/projects"
DETAIL_URL = "https://techport.nasa.gov/api/projects/{project_id}"
REQUEST_DELAY = 0.2  # seconds between detail fetches (skipped for cache hits)
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"

# Destination canonicalisation: TechPort's destinationType array → our missions.destination.
DESTINATION_MAP = {
    "Earth": "Earth",
    "Low_Earth_Orbit": "LEO",
    "Geosynchronous_Orbit": "GEO",
    "Moon_and_Cislunar": "Moon/Cislunar",
    "Moon": "Moon",
    "Mars": "Mars",
    "Asteroid": "Asteroid",
    "Outer_Planets": "Outer Planets",
    "Sun_Earth_System": "Sun-Earth System",
    "Interstellar": "Interstellar",
}


def _html_strip(html: str | None) -> str:
    """Crude HTML-tag stripper. TechPort descriptions are <p>-wrapped HTML."""
    if not html:
        return ""
    return re.sub(r"<[^>]+>", "", html).strip()


@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=1, max=30))
def _fetch_json(client: httpx.Client, url: str) -> dict[str, Any]:
    r = client.get(url, headers={"User-Agent": USER_AGENT}, timeout=30.0)
    r.raise_for_status()
    return r.json()


def list_project_ids(client: httpx.Client) -> list[int]:
    """Return the full list of TechPort project IDs."""
    data = _fetch_json(client, LIST_URL)
    return [p["projectId"] for p in data.get("projects", [])]


def fetch_project(client: httpx.Client, project_id: int, use_cache: bool = True) -> dict[str, Any]:
    """Fetch a single project detail, with disk cache."""
    cache_path = CACHE_DIR / f"{project_id}.json"
    if use_cache and cache_path.exists():
        return json.loads(cache_path.read_text())
    data = _fetch_json(client, DETAIL_URL.format(project_id=project_id))
    cache_path.write_text(json.dumps(data))
    return data


def _ensure_source_row(conn: sqlite3.Connection) -> int:
    """Insert/lookup the canonical sources row for nasa_techport. Returns its id."""
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("nasa_techport",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        (
            "nasa_techport",
            "https://techport.nasa.gov/api/projects",
            "US Government public domain",
            "Canonical NASA technology projects registry",
        ),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_org(conn: sqlite3.Connection, name: str, category: str = "agency") -> int | None:
    """Insert org if new; return id (or None for blank names)."""
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category) VALUES (?, ?)",
        (name, category),
    )
    return cur.lastrowid


def _project_to_rows(project: dict[str, Any], source_id: int, conn: sqlite3.Connection) -> dict[str, Any]:
    """Map a TechPort project payload to a contracts row.

    TechPort projects are funded NASA technology developments — best modeled as contracts
    in our schema. The lead organization becomes an org. The mission directorate becomes
    awarding_sub_org.
    """
    p = project.get("project", {})
    program = p.get("program") or {}
    md = program.get("responsibleMd") or {}

    # Lead organization (if present) goes into orgs table.
    lead_org_id = None
    lead_orgs = p.get("leadOrganization") or {}
    if isinstance(lead_orgs, dict) and lead_orgs.get("organizationName"):
        org_type = (lead_orgs.get("organizationType") or "").lower()
        category = (
            "agency" if "nasa" in org_type or "government" in org_type else
            "university" if "university" in org_type or "academic" in org_type else
            "startup" if "small_business" in org_type else
            "company"
        )
        lead_org_id = _upsert_org(conn, lead_orgs["organizationName"], category)

    destinations = p.get("destinationType") or []
    capability_tags = json.dumps([DESTINATION_MAP.get(d, d) for d in destinations])

    description = _html_strip(p.get("description"))
    benefits = _html_strip(p.get("benefits"))
    body = "\n\n".join(filter(None, [description, benefits])).strip()

    return {
        "contract_id": f"TECHPORT-{p.get('projectId')}",
        "awarding_agency": "NASA",
        "awarding_sub_org": md.get("organizationName") or program.get("title"),
        "recipient_org_id": lead_org_id,
        "contract_type": "NASA-TechPort",
        "amount_usd": None,  # TechPort has detailedFunding=false on most rows; would need /api/projects/{id}/funding
        "start_date": p.get("startDate"),
        "end_date": p.get("endDate"),
        "program": program.get("title"),
        "title": p.get("title"),
        "abstract": body,
        "topic_code": program.get("acronym"),
        "capability_tags": capability_tags,
    }


def _upsert_contract(conn: sqlite3.Connection, row: dict[str, Any], source_id: int) -> int:
    """Insert/update a contracts row. Returns its id."""
    cur = conn.execute("SELECT id FROM contracts WHERE contract_id = ?", (row["contract_id"],))
    existing = cur.fetchone()
    fields = (
        row["awarding_agency"], row["awarding_sub_org"], row["recipient_org_id"],
        row["contract_type"], row["amount_usd"], row["start_date"], row["end_date"],
        row["program"], row["title"], row["abstract"], row["topic_code"], row["capability_tags"],
    )
    if existing:
        contract_id_int = existing[0]
        conn.execute(
            "UPDATE contracts SET awarding_agency=?, awarding_sub_org=?, recipient_org_id=?, "
            "contract_type=?, amount_usd=?, start_date=?, end_date=?, program=?, title=?, "
            "abstract=?, topic_code=?, capability_tags=? WHERE id=?",
            fields + (contract_id_int,),
        )
    else:
        cur = conn.execute(
            "INSERT INTO contracts (contract_id, awarding_agency, awarding_sub_org, recipient_org_id, "
            "contract_type, amount_usd, start_date, end_date, program, title, abstract, topic_code, "
            "capability_tags) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (row["contract_id"],) + fields,
        )
        contract_id_int = cur.lastrowid  # type: ignore[assignment]

    # Provenance: this contract row was sourced from nasa_techport.
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, captured_at) "
        "VALUES (?, ?, ?, ?, datetime('now'))",
        ("contracts", contract_id_int, source_id, None),
    )
    return contract_id_int  # type: ignore[return-value]


def ingest(limit: int | None = None, project_ids: Iterable[int] | None = None) -> dict[str, int]:
    """Pull TechPort projects into the KB.

    Args:
        limit: stop after this many projects (None = all).
        project_ids: explicit list to fetch (overrides the registry walk).

    Returns: stats dict { fetched, inserted, updated }.
    """
    stats = {"fetched": 0, "inserted": 0, "updated": 0, "errors": 0}
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")
    source_id = _ensure_source_row(conn)
    conn.commit()

    with httpx.Client(http2=True) as client:
        if project_ids is None:
            ids = list_project_ids(client)
            print(f"[techport] Registry returned {len(ids)} project IDs", file=sys.stderr)
        else:
            ids = list(project_ids)

        if limit is not None:
            ids = ids[:limit]

        for i, pid in enumerate(ids, start=1):
            cache_hit = (CACHE_DIR / f"{pid}.json").exists()
            try:
                project = fetch_project(client, pid)
                stats["fetched"] += 1
                row = _project_to_rows(project, source_id, conn)
                if row["title"]:
                    _upsert_contract(conn, row, source_id)
                    stats["inserted"] += 1
                if i % 500 == 0:
                    conn.commit()
                    print(f"[techport] {i}/{len(ids)} ingested", file=sys.stderr)
                if not cache_hit:
                    time.sleep(REQUEST_DELAY)  # only sleep when we actually hit the network
            except Exception as exc:
                stats["errors"] += 1
                print(f"[techport] error on project {pid}: {exc}", file=sys.stderr)

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("techport.last_ingest", json.dumps(stats)),
    )
    conn.commit()
    conn.close()
    return stats


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingest NASA TechPort into space-kb")
    parser.add_argument("--limit", type=int, default=None, help="Max projects to fetch")
    args = parser.parse_args()
    result = ingest(limit=args.limit)
    print(json.dumps(result, indent=2))
