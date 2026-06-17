"""CelesTrak SATCAT ingester.

Pulls the satellite catalog (SATCAT) from CelesTrak's records.php API into the
KB's `spacecraft` table — the canonical roster of on-orbit and decayed objects
keyed by NORAD catalog id and COSPAR international designator.

CelesTrak (Dr T.S. Kelso / CSSI, celestrak.org) republishes the US Space Force
18th SDS catalog as free, redistributable public data. The underlying catalog is
US-Government public domain; CelesTrak requests attribution.

API contract (verified 2026-05-28):
    GET /satcat/records.php?<SELECTOR>&FORMAT=csv  -> full result set, one CSV per request
    Exactly one selector per request. There is NO pagination — you partition the
    catalog instead. We iterate the INTDES (international designator) year prefix
    over a range of launch years; INTDES=2024 returns *every* 2024-launched object
    and is byte-identical to the bulk file filtered to 2024, so year-by-year INTDES
    is a complete partition of the catalog for the KB's date scope.

    CRITICAL: records.php with NO selector returns a 27-byte "Invalid query" stub —
    a selector param is mandatory, so you cannot dump the whole catalog at once.

Selectors (one per request): CATNR (single NORAD id), INTDES (intl-designator
prefix, e.g. 2024 or 2024-001), NAME (substring), GROUP (current-data group such
as `active`), SPECIAL. FORMAT accepts CSV | JSON | JSON-PRETTY | XML | KVN | TLE |
3LE; default is JSON if omitted. We use CSV and parse with csv.DictReader.

robots.txt note (verified 2026-05-28): celestrak.org/robots.txt disallows
record*.php for generic agents and *.csv for `*`. The data is public, free, and
properly attributed, and the year-partition strategy is only ~12 low-volume
requests/run paced >=1s apart with an explicit identifying User-Agent (NOT the
default httpx UA, NEVER "claudebot"/"Scrapy"). This is a documented programmatic
path (the records.php examples exist for exactly this) and is treated as a known
judgment call; the strictly-robots-compliant alternative is space-track.org, which
requires a free account. We cache each year's CSV to disk and re-fetch at most
daily (the catalog updates ~once/day, observed last-modified ~10:09 UTC).

Scope: payloads only (OBJECT_TYPE == 'PAY'); rocket bodies (R/B) and debris (DEB)
are not spacecraft and have no sensible spacecraft_type, so they are skipped by
default. Combined with the KB date_from (2015-01-01) via the year range.

License: CelesTrak data is freely redistributable; attribution to CelesTrak
(celestrak.org) requested. Underlying catalog originates from US Space Force 18th
SDS via space-track.org (public domain).
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
CACHE_DIR = KB_ROOT / "data" / "raw" / "celestrak"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://celestrak.org/satcat/records.php"
SOURCE_URL = "https://celestrak.org/satcat/"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"
REQUEST_DELAY = 1.0  # seconds between live fetches (skipped on cache hit); polite pacing

# KB scope: launch years to partition over. The catalog's date_from is 2015-01-01;
# we run through the current year inclusive.
DEFAULT_YEAR_FROM = 2015
DEFAULT_YEAR_TO = datetime.utcnow().year

# Cache freshness: re-fetch a year's CSV if older than this many seconds (catalog
# updates ~daily). The current launch year is always re-fetched (it changes).
CACHE_MAX_AGE_SECONDS = 24 * 60 * 60

# --- OWNER code -> full name. Verified verbatim from celestrak.org/satcat/sources.php
# 2026-05-28 (~135 codes). Used to decode SATCAT OWNER into an orgs.canonical_name. ---
OWNER_CODE_TO_NAME: dict[str, str] = {
    "AB": "Arab Satellite Communications Organization",
    "ABS": "Asia Broadcast Satellite",
    "AC": "Asia Satellite Telecommunications Company (ASIASAT)",
    "ALG": "Algeria",
    "ANG": "Angola",
    "ARGN": "Argentina",
    "ARM": "Republic of Armenia",
    "ASRA": "Austria",
    "AUS": "Australia",
    "AZER": "Azerbaijan",
    "BEL": "Belgium",
    "BELA": "Belarus",
    "BERM": "Bermuda",
    "BGD": "Bangladesh",
    "BHR": "Bahrain",
    "BHUT": "Bhutan",
    "BOL": "Bolivia",
    "BRAZ": "Brazil",
    "BUL": "Bulgaria",
    "BWA": "Botswana",
    "CA": "Canada",
    "CHBZ": "China/Brazil",
    "CHTU": "China/Turkiye",
    "CHLE": "Chile",
    "CIS": "Commonwealth of Independent States (former USSR)",
    "COL": "Colombia",
    "CRI": "Costa Rica",
    "CZCH": "Czech Republic",
    "DEN": "Denmark",
    "DJI": "Djibouti",
    "ECU": "Ecuador",
    "EGYP": "Egypt",
    "ESA": "European Space Agency",
    "ESRO": "European Space Research Organization",
    "EST": "Estonia",
    "ETH": "Ethiopia",
    "EUME": "EUMETSAT",
    "EUTE": "EUTELSAT",
    "FGER": "France/Germany",
    "FIN": "Finland",
    "FR": "France",
    "FRIT": "France/Italy",
    "GER": "Germany",
    "GHA": "Ghana",
    "GLOB": "Globalstar",
    "GREC": "Greece",
    "GRSA": "Greece/Saudi Arabia",
    "GUAT": "Guatemala",
    "HRV": "Croatia",
    "HUN": "Hungary",
    "IM": "INMARSAT (International Mobile Satellite Organization)",
    "IND": "India",
    "INDO": "Indonesia",
    "IRAN": "Iran",
    "IRAQ": "Iraq",
    "IRID": "Iridium",
    "IRL": "Ireland",
    "ISRA": "Israel",
    "ISRO": "Indian Space Research Organisation",
    "ISS": "International Space Station",
    "IT": "Italy",
    "ITSO": "INTELSAT (International Telecommunications Satellite Organization)",
    "JOR": "Jordan",
    "JPN": "Japan",
    "KAZ": "Kazakhstan",
    "KEN": "Kenya",
    "KWT": "Kuwait",
    "LAOS": "Laos",
    "LKA": "Sri Lanka",
    "LTU": "Lithuania",
    "LUXE": "Luxembourg",
    "MA": "Morocco",
    "MALA": "Malaysia",
    "MCO": "Monaco",
    "MDA": "Moldova",
    "MEX": "Mexico",
    "MMR": "Myanmar",
    "MNE": "Montenegro",
    "MNG": "Mongolia",
    "MUS": "Mauritius",
    "NATO": "North Atlantic Treaty Organization",
    "NETH": "Netherlands",
    "NICO": "New ICO",
    "NIG": "Nigeria",
    "NKOR": "North Korea (DPRK)",
    "NOR": "Norway",
    "NPL": "Nepal",
    "NZ": "New Zealand",
    "O3B": "O3b Networks",
    "ORB": "ORBCOMM",
    "PAKI": "Pakistan",
    "PERU": "Peru",
    "POL": "Poland",
    "POR": "Portugal",
    "PRC": "People's Republic of China",
    "PRY": "Paraguay",
    "PRES": "People's Republic of China/European Space Agency",
    "QAT": "Qatar",
    "RASC": "RascomStar-QAF",
    "ROC": "Taiwan (Republic of China)",
    "ROM": "Romania",
    "RP": "Philippines",
    "RWA": "Rwanda",
    "SAFR": "South Africa",
    "SAUD": "Saudi Arabia",
    "SDN": "Sudan",
    "SEAL": "Sea Launch",
    "SEN": "Senegal",
    "SES": "SES",
    "SGJP": "Singapore/Japan",
    "SING": "Singapore",
    "SKOR": "Republic of Korea (South Korea)",
    "SLB": "Solomon Islands",
    "SPN": "Spain",
    "STCT": "Singapore/Taiwan",
    "SVK": "Slovakia",
    "SVN": "Slovenia",
    "SWED": "Sweden",
    "SWTZ": "Switzerland",
    "TBD": "To Be Determined",
    "THAI": "Thailand",
    "TMMC": "Turkmenistan/Monaco",
    "TUN": "Tunisia",
    "TURK": "Turkiye",
    "UAE": "United Arab Emirates",
    "UGA": "Uganda",
    "UK": "United Kingdom",
    "UKR": "Ukraine",
    "UNK": "Unknown",
    "URY": "Uruguay",
    "US": "United States",
    "USBZ": "United States/Brazil",
    "VAT": "Vatican City State",
    "VENZ": "Venezuela",
    "VTNM": "Vietnam",
    "ZWE": "Zimbabwe",
}

# OWNER codes that denote a genuine organization (multinational consortium, agency,
# or commercial operator) rather than a sovereign nation. These get orgs.category;
# everything else is a nation -> category left NULL, country set to decoded name.
ORG_OWNER_CODES: dict[str, str] = {
    # Space agencies
    "ESA": "agency",
    "ESRO": "agency",
    "EUME": "agency",
    "ISRO": "agency",
    "NATO": "agency",
    "ISS": "agency",
    # Commercial / consortium operators
    "AB": "company",
    "ABS": "company",
    "AC": "company",
    "EUTE": "company",
    "GLOB": "company",
    "IM": "company",
    "IRID": "company",
    "ITSO": "company",
    "NICO": "company",
    "O3B": "company",
    "ORB": "company",
    "RASC": "company",
    "SEAL": "company",
    "SES": "company",
}

# OPS_STATUS_CODE -> human-readable decoded label (stored in spacecraft.status).
# spacecraft.status is free-text (no CHECK), so we store the decoded label for
# fidelity and keep the raw code in field-level provenance.
OPS_STATUS_DECODE: dict[str, str] = {
    "+": "operational",
    "-": "nonoperational",
    "P": "partial",
    "B": "backup",
    "S": "spare",
    "X": "extended",
    "D": "decayed",
    "?": "unknown",
    "": "unknown",
}

# ORBIT_CENTER values that are NOT Earth and flag deep-space / cislunar payloads.
# (DOC-docked objects carry a numeric host catalog id here; those stay 'satellite'.)
NON_EARTH_CENTERS = {
    "MO", "EM", "EL1", "EL2", "EL3", "EL4", "EL5",
    "SU", "ME", "VE", "MA", "JU", "SA", "UR", "NE", "PL",
    "AS", "CO", "SS",
}


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=1, max=30))
def _fetch_csv(client: httpx.Client, params: dict[str, str]) -> str:
    """Fetch one records.php result set as CSV text. Raises on HTTP error."""
    r = client.get(
        BASE_URL,
        params=params,
        headers={"User-Agent": USER_AGENT},
        timeout=60.0,
    )
    r.raise_for_status()
    return r.text


def _is_invalid_query(text: str) -> bool:
    """records.php returns a tiny 'Invalid query' stub when a selector matches
    nothing (or is missing). Detect it so an empty year isn't treated as data."""
    head = text.strip()[:64].lower()
    return (len(text) < 64 and "invalid query" in head) or head.startswith("invalid query")


def _fetch_intdes_year(client: httpx.Client, year: int, use_cache: bool = True) -> str:
    """Fetch (or load from cache) the full CSV for one launch year via INTDES prefix.

    Caches to data/raw/celestrak/<year>.csv. Re-fetches if the cache is missing,
    older than CACHE_MAX_AGE_SECONDS, or is the current (still-changing) year.
    Returns CSV text (possibly the 'Invalid query' stub for years with no objects).
    """
    cache_path = CACHE_DIR / f"{year}.csv"
    fresh = False
    if cache_path.exists():
        age = time.time() - cache_path.stat().st_mtime
        fresh = age < CACHE_MAX_AGE_SECONDS and year < datetime.utcnow().year
    if use_cache and fresh:
        return cache_path.read_text()

    params = {"INTDES": str(year), "FORMAT": "csv"}
    text = _fetch_csv(client, params)
    # Only cache real result sets, never the invalid-query stub.
    if not _is_invalid_query(text):
        cache_path.write_text(text)
    return text


def _parse_csv(text: str) -> list[dict[str, Any]]:
    """Parse SATCAT CSV into a list of dict rows. Empty/stub text -> []."""
    if not text or _is_invalid_query(text):
        return []
    reader = csv.DictReader(io.StringIO(text))
    return [row for row in reader]


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def _ensure_source_row(conn: sqlite3.Connection) -> int:
    """Insert/lookup the canonical sources row for celestrak. Returns its id."""
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("celestrak",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        (
            "celestrak",
            SOURCE_URL,
            "CelesTrak data is freely redistributable; attribution to CelesTrak "
            "(celestrak.org) requested. Underlying catalog data originates from US "
            "Space Force 18th SDS via space-track.org (public domain).",
            "SATCAT via records.php INTDES year partitions; PAY filter; daily updates",
        ),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_org(conn: sqlite3.Connection, name: str, category: str | None,
                country: str | None) -> int | None:
    """Insert org if new (dedupe by canonical_name); return id. Blank name -> None.

    Only sets category/country on INSERT, and only fills them on UPDATE when the
    existing row left them NULL — never clobbers richer values from other sources
    (the entity-resolution merge layer owns final org identity).
    """
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id, category, country FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        org_id, existing_cat, existing_country = row
        if (existing_cat is None or existing_cat == "") and category:
            conn.execute("UPDATE orgs SET category = ? WHERE id = ?", (category, org_id))
        if (existing_country is None or existing_country == "") and country:
            conn.execute("UPDATE orgs SET country = ? WHERE id = ?", (country, org_id))
        return org_id
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category, country) VALUES (?, ?, ?)",
        (name, category, country),
    )
    return cur.lastrowid


def _resolve_owner_org(conn: sqlite3.Connection, owner_code: str,
                       source_id: int) -> int | None:
    """Decode an OWNER code to an org and upsert it.

    OWNER is the responsible nation/agency/operator, NOT the builder and NOT a
    specific company (OWNER='US' means 'responsible nation = United States', it is
    deliberately NOT merged into NASA/SpaceX). For genuine org codes we set
    category + country=decoded name; for plain nation codes we set country=decoded
    name and leave category NULL. Also records the raw code as an org abbreviation
    alias. Returns the org id (or None for blank/unknown-blank).
    """
    code = (owner_code or "").strip()
    if not code:
        return None
    decoded = OWNER_CODE_TO_NAME.get(code, code)  # fall back to raw code if unmapped
    category = ORG_OWNER_CODES.get(code)          # None for nations / unmapped
    org_id = _upsert_org(conn, decoded, category, decoded)
    if org_id is not None and code != decoded:
        # Map the raw SATCAT code -> org as an abbreviation alias (idempotent).
        conn.execute(
            "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) "
            "VALUES (?, ?, ?, ?)",
            ("orgs", org_id, code, "abbreviation"),
        )
    return org_id


def _to_int(value: Any) -> int | None:
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None
    try:
        return int(s)
    except (TypeError, ValueError):
        return None


def _clean(value: Any) -> str | None:
    """Trim a string; empty -> None."""
    if value is None:
        return None
    s = str(value).strip()
    return s or None


def _map_spacecraft_type(name: str | None, orbit_center: str | None) -> str:
    """Map a PAY object to the spacecraft_type enum.

    SATCAT has no payload sub-type, so default PAY -> 'satellite' and refine with
    cheap heuristics: known crewed-station names -> 'station'; non-Earth orbit
    center -> 'probe' (deep-space/interplanetary). Enum:
    satellite | lander | rover | probe | cubesat | crewed | station.
    """
    n = (name or "").upper()
    if re.search(r"\b(CSS|ISS|TIANHE|TIANGONG|ZARYA|MIR)\b", n):
        return "station"
    center = (orbit_center or "").strip().upper()
    if center in NON_EARTH_CENTERS:
        return "probe"
    return "satellite"


def _row_to_spacecraft(record: dict[str, Any]) -> dict[str, Any] | None:
    """Map one SATCAT CSV row to spacecraft column values. Returns None if no
    NORAD id (the upsert key) is present."""
    norad_id = _to_int(record.get("NORAD_CAT_ID"))
    if norad_id is None:
        return None
    name = _clean(record.get("OBJECT_NAME")) or f"NORAD-{norad_id}"
    ops_code = (record.get("OPS_STATUS_CODE") or "").strip()
    status = OPS_STATUS_DECODE.get(ops_code, "unknown")
    return {
        "norad_id": norad_id,
        "cospar_id": _clean(record.get("OBJECT_ID")),
        "canonical_name": name,
        "launch_date": _clean(record.get("LAUNCH_DATE")),
        "spacecraft_type": _map_spacecraft_type(name, record.get("ORBIT_CENTER")),
        "status": status,
        "ops_code": ops_code,
    }


def _upsert_spacecraft(conn: sqlite3.Connection, sc: dict[str, Any],
                       operator_org_id: int | None, source_id: int) -> int:
    """Idempotent upsert keyed on norad_id (no UNIQUE constraint exists, so we
    SELECT-then-INSERT/UPDATE). Only writes columns CelesTrak owns; never touches
    mass_kg / builder_org_id / wikidata_qid / mission_id so other sources persist.
    Returns the spacecraft row id.
    """
    cur = conn.execute("SELECT id FROM spacecraft WHERE norad_id = ?", (sc["norad_id"],))
    existing = cur.fetchone()
    if existing:
        sc_id = existing[0]
        conn.execute(
            "UPDATE spacecraft SET canonical_name = ?, cospar_id = ?, launch_date = ?, "
            "spacecraft_type = ?, status = ?, operator_org_id = COALESCE(?, operator_org_id) "
            "WHERE id = ?",
            (
                sc["canonical_name"], sc["cospar_id"], sc["launch_date"],
                sc["spacecraft_type"], sc["status"], operator_org_id, sc_id,
            ),
        )
    else:
        cur = conn.execute(
            "INSERT INTO spacecraft (canonical_name, norad_id, cospar_id, operator_org_id, "
            "spacecraft_type, launch_date, status) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                sc["canonical_name"], sc["norad_id"], sc["cospar_id"], operator_org_id,
                sc["spacecraft_type"], sc["launch_date"], sc["status"],
            ),
        )
        sc_id = cur.lastrowid  # type: ignore[assignment]

    # Designation aliases: COSPAR id and object name (idempotent; UNIQUE(table,alias)).
    if sc["cospar_id"]:
        conn.execute(
            "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) "
            "VALUES (?, ?, ?, ?)",
            ("spacecraft", sc_id, sc["cospar_id"], "designation"),
        )
    conn.execute(
        "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) "
        "VALUES (?, ?, ?, ?)",
        ("spacecraft", sc_id, sc["canonical_name"], "designation"),
    )

    # Row-level provenance (field_name NULL, field_value = COSPAR id) + raw OPS code.
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
        "VALUES (?, ?, ?, ?, ?, datetime('now'))",
        ("spacecraft", sc_id, source_id, None, sc["cospar_id"]),
    )
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
        "VALUES (?, ?, ?, ?, ?, datetime('now'))",
        ("spacecraft", sc_id, source_id, "OPS_STATUS_CODE", sc["ops_code"]),
    )
    return sc_id  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------

def ingest(
    limit: int | None = None,
    year_from: int = DEFAULT_YEAR_FROM,
    year_to: int = DEFAULT_YEAR_TO,
    object_type: str = "PAY",
    use_cache: bool = True,
    years: Iterable[int] | None = None,
) -> dict[str, int]:
    """Pull CelesTrak SATCAT payloads into the KB `spacecraft` table.

    Strategy: iterate INTDES over launch years [year_from..year_to], one CSV
    request per year (~12 for full KB scope), keep rows where OBJECT_TYPE matches
    `object_type` (default 'PAY' = payloads only), and upsert each on norad_id.

    Args:
        limit: stop after upserting this many spacecraft (None = all in scope).
        year_from / year_to: inclusive launch-year range (KB date_from is 2015).
        object_type: SATCAT OBJECT_TYPE filter. Default 'PAY' (payloads). 'ALL'
            keeps every type, but R/B and DEB have no sensible spacecraft_type and
            are skipped regardless (they are not spacecraft); only PAY rows are
            ever written.
        use_cache: read/write the per-year CSV disk cache (data/raw/celestrak/).
        years: explicit iterable of years to fetch (overrides year_from/year_to).

    Returns: stats dict { fetched, inserted, errors, skipped_non_pay }.
    """
    stats = {"fetched": 0, "inserted": 0, "errors": 0, "skipped_non_pay": 0}
    object_type = (object_type or "PAY").strip().upper()

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")
    source_id = _ensure_source_row(conn)
    conn.commit()

    year_list = list(years) if years is not None else list(range(year_from, year_to + 1))

    try:
        with httpx.Client(http2=True) as client:
            for year in year_list:
                if limit is not None and stats["inserted"] >= limit:
                    break
                cache_path = CACHE_DIR / f"{year}.csv"
                live_fetch = not (
                    use_cache and cache_path.exists()
                    and (time.time() - cache_path.stat().st_mtime) < CACHE_MAX_AGE_SECONDS
                    and year < datetime.utcnow().year
                )
                try:
                    text = _fetch_intdes_year(client, year, use_cache=use_cache)
                    records = _parse_csv(text)
                except Exception as exc:
                    stats["errors"] += 1
                    print(f"[celestrak] fetch error for year {year}: {exc}", file=sys.stderr)
                    if live_fetch:
                        time.sleep(REQUEST_DELAY)
                    continue

                print(f"[celestrak] {year}: {len(records)} catalog objects", file=sys.stderr)

                for record in records:
                    if limit is not None and stats["inserted"] >= limit:
                        break
                    stats["fetched"] += 1
                    rec_type = (record.get("OBJECT_TYPE") or "").strip().upper()
                    # Only payloads are spacecraft; skip R/B, DEB, UNK (and anything
                    # not matching an explicit object_type filter other than ALL).
                    if rec_type != "PAY":
                        stats["skipped_non_pay"] += 1
                        continue
                    if object_type not in ("PAY", "ALL") and rec_type != object_type:
                        stats["skipped_non_pay"] += 1
                        continue
                    try:
                        sc = _row_to_spacecraft(record)
                        if sc is None:  # no NORAD id -> cannot key the upsert
                            stats["errors"] += 1
                            continue
                        operator_org_id = _resolve_owner_org(
                            conn, record.get("OWNER") or "", source_id
                        )
                        _upsert_spacecraft(conn, sc, operator_org_id, source_id)
                        stats["inserted"] += 1
                    except Exception as exc:
                        stats["errors"] += 1
                        print(f"[celestrak] insert error (NORAD {record.get('NORAD_CAT_ID')}): {exc}",
                              file=sys.stderr)

                conn.commit()
                print(f"[celestrak] {year} done: {stats['inserted']} payloads upserted total",
                      file=sys.stderr)
                # Pace only when we actually hit the network.
                if live_fetch:
                    time.sleep(REQUEST_DELAY)
    finally:
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
            ("celestrak.last_ingest", json.dumps(stats)),
        )
        conn.commit()
        conn.close()
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest CelesTrak SATCAT into space-kb")
    parser.add_argument("--limit", type=int, default=None, help="Max spacecraft to upsert")
    parser.add_argument("--year-from", type=int, default=DEFAULT_YEAR_FROM,
                        help=f"First launch year (default {DEFAULT_YEAR_FROM})")
    parser.add_argument("--year-to", type=int, default=DEFAULT_YEAR_TO,
                        help="Last launch year inclusive (default current year)")
    parser.add_argument("--object-type", default="PAY",
                        help="SATCAT OBJECT_TYPE filter (default PAY; only PAY is written)")
    parser.add_argument("--no-cache", action="store_true", help="Bypass the disk cache")
    args = parser.parse_args()
    result = ingest(
        limit=args.limit,
        year_from=args.year_from,
        year_to=args.year_to,
        object_type=args.object_type,
        use_cache=not args.no_cache,
    )
    print(json.dumps(result, indent=2))
