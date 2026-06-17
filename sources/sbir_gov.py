"""SBIR.gov ingester.

Pulls all SBIR/STTR awards across federal agencies (NASA, DoD, USSF, DARPA, NIH, etc.).
The money trail for the entire deep-tech startup ecosystem — every space startup that's
raised non-dilutive federal money is in this dataset.

API contract (verified 2026-05):
    GET /public/api/awards?agency=NASA&rows=100&year=2024
    PUBLIC — no authentication required. See https://www.sbir.gov/api
    Currently returns 403 "TooManyRequestsError" because the endpoint is in
    maintenance (per the banner at https://www.sbir.gov/api). The wording is
    misleading; it's not rate-limit, it's a maintenance gate. The ingester
    works as-written when the endpoint comes back. Contact for status:
    sba.sbir.support@decisionpointcorp.com

Filter scope: agencies relevant to space.
    NASA, DoD (including Air Force/USSF subagencies), DARPA, NSF (partially), DOE (partially).

License: US Government public domain.
"""

from __future__ import annotations

import hashlib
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
CACHE_DIR = KB_ROOT / "data" / "raw" / "sbir_gov"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://api.www.sbir.gov/public/api/awards"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"
DEFAULT_AGENCIES = ["NASA", "DOD", "USAF", "USSF", "DARPA"]
ROWS_PER_PAGE = 100


@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=2, max=60))
def _fetch(client: httpx.Client, params: dict[str, Any]) -> list[dict[str, Any]]:
    r = client.get(BASE_URL, params=params, headers={"User-Agent": USER_AGENT}, timeout=30.0)
    if r.status_code in (403, 429):
        # SBIR.gov returns 403 with "TooManyRequestsError" body during maintenance.
        # Misleading wording — it's not auth or rate limit; the endpoint is offline.
        try:
            body = r.json()
        except Exception:
            body = {}
        msg = body.get("Message") or body.get("message") or r.text
        raise RuntimeError(
            f"SBIR API unavailable ({r.status_code}): {msg}. "
            "Likely under maintenance (see https://www.sbir.gov/api banner). "
            "No API key is required when the endpoint is live."
        )
    r.raise_for_status()
    return r.json()


def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("sbir_gov",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        (
            "sbir_gov",
            BASE_URL,
            "US Government public domain",
            "SBIR/STTR awards across all federal agencies",
        ),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_org(conn: sqlite3.Connection, name: str, state: str | None = None) -> int | None:
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category) VALUES (?, ?)",
        (name, "startup"),  # SBIR awardees are by definition small businesses
    )
    return cur.lastrowid


def _award_to_row(award: dict[str, Any]) -> dict[str, Any]:
    return {
        "contract_id": f"SBIR-{award.get('contract', award.get('award_link', ''))}",
        "awarding_agency": award.get("agency"),
        "awarding_sub_org": award.get("branch") or award.get("agency_tracking_number"),
        "recipient_org_name": award.get("firm"),
        "recipient_state": award.get("state"),
        "contract_type": f"SBIR-{award.get('phase', '')}".strip("-"),
        "amount_usd": _coerce_money(award.get("award_amount")),
        "start_date": award.get("proposal_award_date") or award.get("award_year"),
        "end_date": award.get("contract_end_date"),
        "program": award.get("program"),
        "title": award.get("award_title"),
        "abstract": award.get("abstract"),
        "topic_code": award.get("topic_code"),
        "capability_tags": "[]",
    }


def _coerce_money(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(str(value).replace("$", "").replace(",", ""))
    except ValueError:
        return None


def _upsert_contract(conn: sqlite3.Connection, row: dict[str, Any], source_id: int) -> int:
    recipient_id = _upsert_org(conn, row.pop("recipient_org_name") or "")
    row.pop("recipient_state", None)
    row["recipient_org_id"] = recipient_id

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

    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, captured_at) "
        "VALUES (?, ?, ?, ?, datetime('now'))",
        ("contracts", contract_id_int, source_id, None),
    )
    return contract_id_int  # type: ignore[return-value]


def ingest(
    limit: int | None = None,
    agencies: Iterable[str] = tuple(DEFAULT_AGENCIES),
    year_from: int = 2015,
) -> dict[str, int]:
    stats = {"fetched": 0, "inserted": 0, "errors": 0}
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    source_id = _ensure_source_row(conn)
    conn.commit()

    with httpx.Client(http2=True) as client:
        for agency in agencies:
            start = 0
            while True:
                if limit is not None and stats["fetched"] >= limit:
                    break
                params = {
                    "agency": agency,
                    "year": year_from,  # pull from year_from forward, paginate via start
                    "rows": ROWS_PER_PAGE,
                    "start": start,
                }
                try:
                    awards = _fetch(client, params)
                except Exception as exc:
                    print(f"[sbir] {agency} fetch failed at start={start}: {exc}", file=sys.stderr)
                    stats["errors"] += 1
                    break

                if not awards:
                    break

                for award in awards:
                    stats["fetched"] += 1
                    try:
                        row = _award_to_row(award)
                        if row["title"]:
                            _upsert_contract(conn, row, source_id)
                            stats["inserted"] += 1
                    except Exception as exc:
                        stats["errors"] += 1
                        print(f"[sbir] error on award: {exc}", file=sys.stderr)
                    if limit is not None and stats["fetched"] >= limit:
                        break

                conn.commit()
                start += ROWS_PER_PAGE
                print(f"[sbir] {agency}: {stats['fetched']} fetched", file=sys.stderr)
                time.sleep(0.5)  # polite pacing

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("sbir.last_ingest", json.dumps(stats)),
    )
    conn.commit()
    conn.close()
    return stats


# ---------------------------------------------------------------------------
# Bulk-CSV path — THE recommended ingest. Sidesteps the API maintenance entirely.
#
# SBIR.gov serves a static, complete dump of every SBIR/STTR award (all agencies,
# all years) from a DIFFERENT host than the (frequently-down) API:
#     https://data.www.sbir.gov/awarddatapublic/award_data.csv          (with abstracts, ~350 MB)
#     https://data.www.sbir.gov/mod_awarddatapublic_no_abstract/award_data_no_abstract.csv
# `data.www.sbir.gov` is a plain file host — independent of `api.www.sbir.gov`.
# Download once to data/raw/sbir_gov/award_data.csv, then ingest offline. No auth,
# no rate limit, no downtime. 42 columns incl. Abstract, PI, Phase, Topic, demographics.
# ---------------------------------------------------------------------------

BULK_CSV_URL = "https://data.www.sbir.gov/awarddatapublic/award_data.csv"
BULK_CSV_PATH = CACHE_DIR / "award_data.csv"

# NASA is 100% space — keep every award. Other agencies are filtered to space-relevant
# awards by keyword match over title+abstract+topic+program (DoD/USSF/DARPA cislunar &
# space-defense startups live here; DOE has space-nuclear).
NASA_NAMES = {"national aeronautics and space administration", "nasa"}

_SPACE_KEYWORDS = [
    r"space", r"aerospace", r"satellite", r"spacecraft", r"orbit", r"orbital",
    r"lunar", r"moon", r"mars", r"martian", r"cislunar", r"launch vehicle",
    r"rocket", r"cubesat", r"smallsat", r"nanosat", r"constellation",
    r"rendezvous", r"regolith", r"re-?entry", r"hypersonic", r"suborbital",
    r"deorbit", r"thruster", r"ion engine", r"hall(?:-| )?effect", r"nuclear thermal",
    r"planetary", r"asteroid", r"deep space", r"attitude control", r"star tracker",
    r"solar sail", r"propellant", r"ground station", r"in-?space", r"on-?orbit",
    r"telemetr", r"GNSS", r"ionospher", r"magnetospher", r"station-?keeping",
]
_SPACE_RE = re.compile(r"(?<![A-Za-z])(?:" + "|".join(_SPACE_KEYWORDS) + r")(?![A-Za-z])", re.IGNORECASE)


def _is_space_relevant(text: str) -> bool:
    return bool(_SPACE_RE.search(text or ""))


def _normalize_date(value: str | None) -> str | None:
    """SBIR dates are MM/DD/YYYY. Normalize to ISO YYYY-MM-DD; pass through anything else."""
    if not value:
        return None
    value = value.strip()
    if "/" in value:
        parts = value.split("/")
        if len(parts) == 3 and len(parts[2]) == 4:
            mm, dd, yyyy = parts
            return f"{yyyy}-{mm.zfill(2)}-{dd.zfill(2)}"
    return value or None


def _bulk_contract_id(rec: dict[str, str]) -> str:
    """Stable, unique, idempotent contract_id for a bulk CSV record."""
    contract = (rec.get("Contract") or "").strip()
    tracking = (rec.get("Agency Tracking Number") or "").strip()
    if contract:
        return f"SBIR-{contract}"
    if tracking:
        return f"SBIR-T-{tracking}"
    base = f"{rec.get('Company','')}|{rec.get('Award Title','')}|{rec.get('Award Year','')}"
    return "SBIR-H-" + hashlib.md5(base.encode("utf-8", "replace")).hexdigest()[:16]


def _upsert_org_enriched(conn: sqlite3.Connection, name: str, website: str | None, country: str = "United States") -> int | None:
    """Like _upsert_org but also backfills website/country for SBIR small businesses."""
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id, website FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        org_id, existing_site = row
        if website and not existing_site:
            conn.execute("UPDATE orgs SET website = ? WHERE id = ?", (website.strip(), org_id))
        return org_id
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category, country, website) VALUES (?, 'startup', ?, ?)",
        (name, country, (website or "").strip() or None),
    )
    return cur.lastrowid


def _upsert_pi(conn: sqlite3.Connection, pi_name: str | None, org_id: int | None) -> None:
    """Record the principal investigator as a person linked to the awardee org."""
    pi_name = (pi_name or "").strip()
    if not pi_name or org_id is None:
        return
    cur = conn.execute(
        "SELECT id FROM people WHERE canonical_name = ? AND current_org_id IS ?",
        (pi_name, org_id),
    )
    if cur.fetchone():
        return
    conn.execute(
        "INSERT INTO people (canonical_name, current_org_id, role) VALUES (?, ?, 'PI')",
        (pi_name, org_id),
    )


def ingest_bulk(
    csv_path: Path | str = BULK_CSV_PATH,
    limit: int | None = None,
    space_only_nonspace_agencies: bool = True,
    commit_every: int = 1000,
) -> dict[str, int]:
    """Ingest the static bulk awards CSV. NASA kept whole; other agencies filtered to
    space-relevant awards. Records PI (people) and awardee website (orgs)."""
    csv_path = Path(csv_path)
    stats = {"scanned": 0, "kept": 0, "inserted": 0, "skipped_nonspace": 0, "errors": 0}
    if not csv_path.exists():
        print(f"[sbir-bulk] missing {csv_path}; download with: "
              f"curl -L '{BULK_CSV_URL}' -o '{csv_path}'", file=sys.stderr)
        return stats

    import csv as _csv
    _csv.field_size_limit(50_000_000)

    conn = sqlite3.connect(DB_PATH, timeout=120.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 120000")  # another writer (TechPort) may hold the lock
    source_id = _ensure_source_row(conn)
    conn.commit()

    with csv_path.open(newline="", encoding="utf-8", errors="replace") as f:
        reader = _csv.DictReader(f)
        for rec in reader:
            stats["scanned"] += 1
            agency = (rec.get("Agency") or "").strip()
            is_nasa = agency.lower() in NASA_NAMES

            if not is_nasa and space_only_nonspace_agencies:
                blob = " ".join(filter(None, [
                    rec.get("Award Title"), rec.get("Abstract"),
                    rec.get("Topic Code"), rec.get("Program"),
                ]))
                if not _is_space_relevant(blob):
                    stats["skipped_nonspace"] += 1
                    continue

            stats["kept"] += 1
            try:
                org_id = _upsert_org_enriched(conn, rec.get("Company"), rec.get("Company Website"))
                program = (rec.get("Program") or "SBIR").strip()
                phase = (rec.get("Phase") or "").strip()
                contract_id = _bulk_contract_id(rec)

                fields = (
                    agency,
                    (rec.get("Branch") or "").strip() or None,
                    org_id,
                    f"{program}-{phase}".strip("-") or "SBIR",
                    _coerce_money(rec.get("Award Amount")),
                    _normalize_date(rec.get("Proposal Award Date")) or (rec.get("Award Year") or None),
                    _normalize_date(rec.get("Contract End Date")),
                    program,
                    (rec.get("Award Title") or "").strip(),
                    (rec.get("Abstract") or "").strip() or None,
                    (rec.get("Topic Code") or "").strip() or None,
                    "[]",
                )

                cur = conn.execute("SELECT id FROM contracts WHERE contract_id = ?", (contract_id,))
                existing = cur.fetchone()
                if existing:
                    cid = existing[0]
                    conn.execute(
                        "UPDATE contracts SET awarding_agency=?, awarding_sub_org=?, recipient_org_id=?, "
                        "contract_type=?, amount_usd=?, start_date=?, end_date=?, program=?, title=?, "
                        "abstract=?, topic_code=?, capability_tags=? WHERE id=?",
                        fields + (cid,),
                    )
                else:
                    cur = conn.execute(
                        "INSERT INTO contracts (contract_id, awarding_agency, awarding_sub_org, recipient_org_id, "
                        "contract_type, amount_usd, start_date, end_date, program, title, abstract, topic_code, "
                        "capability_tags) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (contract_id,) + fields,
                    )
                    cid = cur.lastrowid
                    conn.execute(
                        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, captured_at) "
                        "VALUES ('contracts', ?, ?, NULL, datetime('now'))",
                        (cid, source_id),
                    )

                _upsert_pi(conn, rec.get("PI Name"), org_id)
                stats["inserted"] += 1
            except Exception as exc:
                stats["errors"] += 1
                if stats["errors"] <= 20:
                    print(f"[sbir-bulk] row error: {exc}", file=sys.stderr)

            if stats["kept"] % commit_every == 0:
                conn.commit()
                print(f"[sbir-bulk] scanned={stats['scanned']} kept={stats['kept']} "
                      f"inserted={stats['inserted']}", file=sys.stderr)
            if limit is not None and stats["kept"] >= limit:
                break

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES ('sbir.bulk_last_ingest', ?, datetime('now'))",
        (json.dumps(stats),),
    )
    conn.commit()
    conn.close()
    return stats


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingest SBIR/STTR awards (bulk CSV preferred)")
    parser.add_argument("--bulk", action="store_true",
                        help="Ingest from the static bulk CSV (recommended; sidesteps API downtime)")
    parser.add_argument("--csv", default=str(BULK_CSV_PATH), help="Path to the bulk award_data.csv")
    parser.add_argument("--all-agencies", action="store_true",
                        help="With --bulk: keep awards from ALL agencies, not just NASA + space-filtered")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--agencies", nargs="*", default=DEFAULT_AGENCIES,
                        help="(API path only) agencies to query")
    parser.add_argument("--year-from", type=int, default=2015, help="(API path only)")
    args = parser.parse_args()

    if args.bulk:
        result = ingest_bulk(
            csv_path=args.csv,
            limit=args.limit,
            space_only_nonspace_agencies=not args.all_agencies,
        )
    else:
        result = ingest(limit=args.limit, agencies=args.agencies, year_from=args.year_from)
    print(json.dumps(result, indent=2))
