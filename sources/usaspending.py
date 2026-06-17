"""USAspending.gov ingester.

Federal contracts API — covers all federal spending including SBIRs, OTAs, FAR
contracts, CLPS, fission-surface-power awards, etc. Federal-wide alternative to
SBIR.gov which is intermittently down for maintenance.

API: https://api.usaspending.gov/api/v2/search/spending_by_award/
Public, no auth, well-documented, currently online (verified 2026-05-27).

We pull NASA + DoD/USSF awards from 2015 onward, filtered to contract types A/B/C/D
(definitive contracts, purchase orders, delivery orders, BPAs). Grants and direct
payments are separate filters.

License: US Government public domain.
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
CACHE_DIR = KB_ROOT / "data" / "raw" / "usaspending"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://api.usaspending.gov/api/v2/search/spending_by_award/"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"

# Federal agencies relevant to space.
AGENCIES = [
    "National Aeronautics and Space Administration",
    "Department of Defense",  # covers Air Force, Space Force, DARPA
]

# Contract type codes: A=definitive, B=purchase order, C=delivery order, D=BPA.
# We exclude grants (02, 03, 04, 05) and direct payments (06, 10) for now.
CONTRACT_TYPES = ["A", "B", "C", "D"]

# Space NAICS — the targeted filter that surfaces prime contracts agency×$ pulls miss
# (a $300M space-nuclear prime never cracks DoD's top-1,000 awards behind F-35s/ships).
#   336414 Guided Missile & Space Vehicle Manufacturing
#   336415 Space Vehicle Propulsion Units & Propulsion Unit Parts
#   927110 Space Research & Technology
SPACE_NAICS = ["336414", "336415", "927110"]

# Strategic-program keyword sweeps for ecosystems that don't share a clean NAICS
# (OTAs, R&D services). Each runs as its own ≤10K-result query, so it sidesteps the
# per-query pagination cap and pulls the long tail the NAICS pass would bury.
SPACE_KEYWORDS = [
    "nuclear thermal propulsion", "fission surface power", "nuclear electric propulsion",
    "cislunar", "on-orbit servicing", "rendezvous proximity operations",
    "in-space manufacturing", "lunar lander", "space domain awareness",
]

FIELDS = [
    "Award ID", "Recipient Name", "Award Amount", "Description",
    "Start Date", "End Date", "Awarding Agency", "Awarding Sub Agency",
    "NAICS", "PSC",
]

PAGE_SIZE = 100


@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=2, max=30))
def _post(client: httpx.Client, payload: dict[str, Any]) -> dict[str, Any]:
    r = client.post(BASE_URL, json=payload, headers={"User-Agent": USER_AGENT, "Content-Type": "application/json"}, timeout=60.0)
    r.raise_for_status()
    return r.json()


def _build_payload(year_from: int, year_to: int, page: int, *,
                   agency: str | None = None,
                   naics_codes: list[str] | None = None,
                   keywords: list[str] | None = None) -> dict[str, Any]:
    """Build a spending_by_award payload. Any of agency / naics_codes / keywords may be
    set; absent ones simply widen the query. Always sorted by amount desc so the most
    consequential awards land first (important given the API's 10K-result ceiling)."""
    filters: dict[str, Any] = {
        "award_type_codes": CONTRACT_TYPES,
        "time_period": [{"start_date": f"{year_from}-01-01", "end_date": f"{year_to}-12-31"}],
    }
    if agency:
        filters["agencies"] = [{"type": "awarding", "tier": "toptier", "name": agency}]
    if naics_codes:
        filters["naics_codes"] = naics_codes
    if keywords:
        filters["keywords"] = keywords
    return {
        "fields": FIELDS,
        "page": page,
        "limit": PAGE_SIZE,
        "sort": "Award Amount",
        "order": "desc",
    } | {"filters": filters}


def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("usaspending",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        ("usaspending", BASE_URL, "US Government public domain", "All federal contract awards"),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_org(conn: sqlite3.Connection, name: str) -> int | None:
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category) VALUES (?, ?)",
        (name, "company"),  # USAspending doesn't tell us startup vs. prime; default to company
    )
    return cur.lastrowid


def _upsert_contract(conn: sqlite3.Connection, award: dict[str, Any], source_id: int) -> int | None:
    award_id = award.get("Award ID")
    if not award_id:
        return None

    contract_id = f"USASPEND-{award_id}"
    recipient_id = _upsert_org(conn, award.get("Recipient Name") or "")

    def _stringify(v):
        # USAspending returns some fields as {"code": "...", "description": "..."}.
        if isinstance(v, dict):
            return v.get("code") or v.get("description") or ""
        return v

    fields = (
        _stringify(award.get("Awarding Agency")),
        _stringify(award.get("Awarding Sub Agency")),
        recipient_id,
        "FAR-Contract",
        award.get("Award Amount"),
        award.get("Start Date"),
        award.get("End Date"),
        None,  # program — not in this endpoint
        _stringify(award.get("Description")) or award_id,  # USAspending Description ≈ title
        _stringify(award.get("Description")),
        _stringify(award.get("PSC") or award.get("NAICS")),
        "[]",
    )

    cur = conn.execute("SELECT id FROM contracts WHERE contract_id = ?", (contract_id,))
    existing = cur.fetchone()
    if existing:
        contract_db_id = existing[0]
        conn.execute(
            "UPDATE contracts SET awarding_agency=?, awarding_sub_org=?, recipient_org_id=?, "
            "contract_type=?, amount_usd=?, start_date=?, end_date=?, program=?, title=?, "
            "abstract=?, topic_code=?, capability_tags=? WHERE id=?",
            fields + (contract_db_id,),
        )
    else:
        cur = conn.execute(
            "INSERT INTO contracts (contract_id, awarding_agency, awarding_sub_org, recipient_org_id, "
            "contract_type, amount_usd, start_date, end_date, program, title, abstract, topic_code, "
            "capability_tags) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (contract_id,) + fields,
        )
        contract_db_id = cur.lastrowid  # type: ignore[assignment]

    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, captured_at) "
        "VALUES (?, ?, ?, ?, datetime('now'))",
        ("contracts", contract_db_id, source_id, None),
    )
    return contract_db_id


# spending_by_award caps results at 10,000 per query (page*limit <= 10000).
MAX_PAGE = 10_000 // PAGE_SIZE


def _run_pass(client: httpx.Client, conn: sqlite3.Connection, source_id: int,
              stats: dict[str, int], label: str, *, year_from: int, year_to: int,
              min_amount: float | None, **payload_kwargs: Any) -> None:
    """Paginate one filter-set to exhaustion (or the API's 10K ceiling) and upsert.
    Dedup across passes is free — contract_id = USASPEND-{award_id}, upserted."""
    page = 1
    pass_inserted = 0
    while page <= MAX_PAGE:
        payload = _build_payload(year_from, year_to, page, **payload_kwargs)
        try:
            data = _post(client, payload)
        except Exception as exc:
            print(f"[usaspending] {label} page {page} failed: {exc}", file=sys.stderr)
            stats["errors"] += 1
            return
        results = data.get("results", [])
        if not results:
            break
        for award in results:
            stats["fetched"] += 1
            if min_amount is not None and (award.get("Award Amount") or 0) < min_amount:
                continue
            try:
                _upsert_contract(conn, award, source_id)
                stats["inserted"] += 1
                pass_inserted += 1
            except Exception as exc:
                stats["errors"] += 1
                print(f"[usaspending] insert error: {exc}", file=sys.stderr)
        conn.commit()
        if not data.get("page_metadata", {}).get("hasNext", False):
            break
        if page == MAX_PAGE:
            # No silent truncation: this filter-set has >10K matches; the tail is dropped.
            print(f"[usaspending] {label}: HIT 10K CEILING — tail beyond ${award.get('Award Amount')} dropped", file=sys.stderr)
        page += 1
        time.sleep(0.3)
    print(f"[usaspending] {label}: {pass_inserted} inserted", file=sys.stderr)


def ingest(year_from: int = 2015, year_to: int = 2026, limit: int | None = None,
           min_amount: float | None = 100_000) -> dict[str, int]:
    """Pull space-relevant federal contracts in complementary passes:
      1. NASA / DoD by award amount  — captures the agency mega-contracts (ISS, SLS, JWST).
      2. Space NAICS across ALL agencies — surfaces the space-vehicle primes (Lockheed/
         Northrop/Boeing) that DoD's top-by-$ list buries behind non-space giants.
      3. Strategic keyword sweeps — DRACO/FSP/cislunar ecosystems incl. OTAs & R&D services.
    Each pass is its own ≤10K query, so partitioning multiplies effective coverage. The
    `limit` arg (if set) caps total fetched across all passes for quick test runs.
    """
    stats = {"fetched": 0, "inserted": 0, "errors": 0}
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")
    source_id = _ensure_source_row(conn)
    conn.commit()

    with httpx.Client(http2=True) as client:
        # Pass 1: NASA mega-contracts (NASA is ~100% space — safe to take whole).
        # DoD is deliberately NOT swept whole: its top awards are submarines/jets, which
        # would flood the KB with 10K non-space rows. DoD *space* primes arrive via the
        # NAICS and keyword passes below (the probe confirms Lockheed/Northrop space land
        # under NAICS 336414).
        nasa = "National Aeronautics and Space Administration"
        if limit is None or stats["fetched"] < limit:
            print(f"[usaspending] pass=agency {nasa}", file=sys.stderr)
            _run_pass(client, conn, source_id, stats, "agency:NASA",
                      year_from=year_from, year_to=year_to, min_amount=min_amount, agency=nasa)

        # Pass 2: space NAICS across all agencies — the prime-contract layer.
        if limit is None or stats["fetched"] < limit:
            print(f"[usaspending] pass=naics {SPACE_NAICS}", file=sys.stderr)
            _run_pass(client, conn, source_id, stats, "naics:space",
                      year_from=year_from, year_to=year_to, min_amount=min_amount,
                      naics_codes=SPACE_NAICS)

        # Pass 3: strategic keyword sweeps (lower min_amount — these surface the R&D tail).
        for kw in SPACE_KEYWORDS:
            if limit is not None and stats["fetched"] >= limit:
                break
            print(f"[usaspending] pass=keyword {kw!r}", file=sys.stderr)
            _run_pass(client, conn, source_id, stats, f"kw:{kw[:24]}",
                      year_from=year_from, year_to=year_to, min_amount=None, keywords=[kw])

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("usaspending.last_ingest", json.dumps(stats)),
    )
    conn.commit()
    conn.close()
    return stats


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--year-from", type=int, default=2015)
    parser.add_argument("--year-to", type=int, default=2026)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--min-amount", type=float, default=100_000)
    args = parser.parse_args()
    result = ingest(year_from=args.year_from, year_to=args.year_to, limit=args.limit, min_amount=args.min_amount)
    print(json.dumps(result, indent=2))
