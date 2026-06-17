"""GCAT (General Catalog of Artificial Space Objects) ingester.

Jonathan McDowell's GCAT is the most rigorous open catalog of every artificial
object in space — payloads, rocket stages, debris, components — with hand-curated
organization, launch, and orbit cross-references. We use it as the canonical spine
for the `spacecraft` table and as a high-quality org-resolution source.

Bulk download (verified 2026-05): each table is a single tab-delimited TSV fetched
in one streaming GET. No auth, no pagination, no rate limit. Static Apache server.

    tsv/tables/orgs.tsv     ~0.7 MB / ~4,060 rows   organizations (the spine)
    tsv/cat/satcat.tsv      ~18.7 MB / ~69,000 rows  catalogued objects (payloads etc.)
    tsv/launch/launch.tsv   ~11.6 MB                 launches (mission enrichment)

FORMAT GOTCHAS (all handled below):
  - Files are \t-delimited but values are SPACE-PADDED for readability -> .strip() every field.
  - First line is the header, prefixed with '#'. A SECOND '# Updated ...' line follows. Skip all '#' lines.
  - NULL is a single '-'.
  - satcat.Type packs a primary code + attached-object codes in one tab field separated by spaces;
    take the first whitespace token. Leading 'P' (P/PX/PH/PP/PXA) = payload.
  - satcat.Satcat is usually the zero-padded NORAD number, but can be a code (NNA/NSO/...) -> NULL then.
  - Owner/Manufacturer/State hold an OrgCode that joins to orgs.Code (NOT orgs.UCode). orgs.Code is
    time-phased; orgs.UCode is the unified entity key -> collapse rows sharing a UCode into one org.
  - Dates use VagueDate format ('1957 Oct  4', '2018 Feb 22', '1991 Jan', '2021', trailing '?').

Default scope: satcat rows whose primary Type starts with 'P' (payloads). Optionally LDate year >= a cutoff.

License: CC-BY-4.0.
Citation: McDowell, J, 2020: General Catalog of Artificial Space Objects, https://planet4589.org/space/gcat
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any, Iterator

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
CACHE_DIR = KB_ROOT / "data" / "raw" / "gcat"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://planet4589.org/space/gcat/"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"

# Table -> relative URL path on the GCAT server (verified live 2026-05-28).
TABLE_URLS = {
    "orgs": "tsv/tables/orgs.tsv",
    "satcat": "tsv/cat/satcat.tsv",
    "launch": "tsv/launch/launch.tsv",
}

CITATION = (
    "McDowell, J, 2020: General Catalog of Artificial Space Objects, "
    "https://planet4589.org/space/gcat"
)
LICENSE = "CC-BY-4.0"

NULLISH = {"", "-", "?", "*"}

# orgs.Class -> our orgs.category. Class is GCAT's coarse organization class.
#   C=civil gov, D=defense, B=business, A=academic, P=private(person), N=?, E=?, O=?
ORG_CLASS_CATEGORY = {
    "C": "agency",      # civil government / space agency
    "D": "agency",      # defense (government)
    "B": "company",     # business / commercial
    "A": "university",  # academic
}

# StateCode (2-letter GCAT country/political-entity code) -> human country name.
# Covers the codes that actually appear with non-trivial volume in satcat owners.
# Anything unmapped falls through to the raw code, which is still useful.
STATE_COUNTRY = {
    "US": "United States", "SU": "Soviet Union", "RU": "Russia", "CN": "China",
    "J": "Japan", "F": "France", "UK": "United Kingdom", "GB": "United Kingdom",
    "D": "Germany", "I": "Italy", "IN": "India", "CA": "Canada", "BR": "Brazil",
    "IL": "Israel", "KR": "South Korea", "KP": "North Korea", "IR": "Iran",
    "E": "Spain", "NL": "Netherlands", "B": "Belgium", "CH": "Switzerland",
    "S": "Sweden", "N": "Norway", "DK": "Denmark", "SF": "Finland", "FI": "Finland",
    "A": "Austria", "PL": "Poland", "CZ": "Czechia", "GR": "Greece", "P": "Portugal",
    "L": "Luxembourg", "IRL": "Ireland", "AUS": "Australia", "NZ": "New Zealand",
    "ESA": "European Space Agency", "ESRO": "European Space Agency",
    "EU": "European Union", "EUME": "EUMETSAT", "INTL": "International",
    "ZA": "South Africa", "EG": "Egypt", "NG": "Nigeria", "AE": "United Arab Emirates",
    "SA": "Saudi Arabia", "TR": "Turkey", "TH": "Thailand", "ID": "Indonesia",
    "MY": "Malaysia", "SG": "Singapore", "PH": "Philippines", "VN": "Vietnam",
    "TW": "Taiwan", "PK": "Pakistan", "BD": "Bangladesh", "LK": "Sri Lanka",
    "MX": "Mexico", "AR": "Argentina", "CL": "Chile", "CO": "Colombia", "PE": "Peru",
    "VE": "Venezuela", "EC": "Ecuador", "BO": "Bolivia", "UA": "Ukraine",
    "BY": "Belarus", "KZ": "Kazakhstan", "AZ": "Azerbaijan", "AM": "Armenia",
    "GE": "Georgia", "HU": "Hungary", "RO": "Romania", "BG": "Bulgaria",
    "RS": "Serbia", "HR": "Croatia", "SI": "Slovenia", "SK": "Slovakia",
    "EE": "Estonia", "LV": "Latvia", "LT": "Lithuania", "QA": "Qatar",
    "KW": "Kuwait", "JO": "Jordan", "LB": "Lebanon", "MA": "Morocco",
    "DZ": "Algeria", "TN": "Tunisia", "KE": "Kenya", "ET": "Ethiopia",
    "AO": "Angola", "GH": "Ghana", "RW": "Rwanda", "BO2": "Bolivia",
}

# Month abbreviation -> month number, for VagueDate parsing.
_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


# --------------------------------------------------------------------------- #
# Parsing helpers
# --------------------------------------------------------------------------- #

def _clean(v: str | None) -> str:
    """Strip space-padding; map NULL-ish ('-', '', '?', '*') to ''."""
    if v is None:
        return ""
    v = v.strip()
    return "" if v in NULLISH else v


def _clean_keep(v: str | None) -> str:
    """Strip space-padding but keep '?'/'*' (used where the qualifier matters)."""
    return "" if v is None else v.strip()


def parse_vague_date(raw: str | None) -> str | None:
    """Parse a GCAT VagueDate to ISO 'YYYY-MM-DD' (or 'YYYY-MM' / 'YYYY').

    Handles: '1957 Oct  4', '2018 Feb 22', '1991 Jan', '2021', trailing '?',
    and an optional 'HHMM' time token (ignored). Returns None if no year.
    Note double-space before single-digit days, hence split() collapses whitespace.
    """
    s = _clean_keep(raw).rstrip("?").strip()
    if not s or s == "-":
        return None
    parts = s.split()
    if not parts:
        return None
    # Year
    if not re.fullmatch(r"\d{4}", parts[0]):
        return None
    year = parts[0]
    # Month
    if len(parts) >= 2:
        mon = _MONTHS.get(parts[1].lower()[:3])
        if mon is None:
            return year  # second token was not a month (e.g. a time) -> year precision
    else:
        return year
    # Day (3rd token, if a small integer; a 4-digit token is a HHMM time -> skip)
    if len(parts) >= 3 and re.fullmatch(r"\d{1,2}", parts[2]):
        day = int(parts[2])
        return f"{year}-{mon:02d}-{day:02d}"
    return f"{year}-{mon:02d}"


def parse_year(raw: str | None) -> int | None:
    iso = parse_vague_date(raw)
    if not iso:
        return None
    try:
        return int(iso[:4])
    except ValueError:
        return None


def parse_mass(raw: str | None) -> float | None:
    """Launch mass in kg. Strip whitespace; ignore '-'; tolerate stray chars."""
    s = _clean(raw)
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        m = re.search(r"[-+]?\d*\.?\d+", s)
        return float(m.group()) if m else None


def parse_norad(satcat_raw: str | None) -> int | None:
    """satcat.Satcat -> int NORAD id, or None if it is a non-numeric code (NNA/NSO/...)."""
    s = _clean(satcat_raw)
    if s and s.isdigit():
        try:
            return int(s)
        except ValueError:
            return None
    return None


def primary_type_token(type_raw: str | None) -> str:
    """First whitespace token of the packed Type field (e.g. 'P      R' -> 'P')."""
    s = _clean_keep(type_raw)
    return s.split()[0] if s.split() else ""


def is_payload(type_raw: str | None) -> bool:
    """True if the primary class is a payload (P / PX / PH / PP / PXA ...)."""
    return primary_type_token(type_raw).startswith("P")


def map_spacecraft_type(
    type_raw: str, primary_body: str, mass_kg: float | None, name: str, oporbit: str
) -> str:
    """Refine the canonical spacecraft_type from Type + OpOrbit + Primary + Name + Mass.

    Schema enum: satellite | lander | rover | probe | cubesat | crewed | station.
    Heuristics per the scout spec; default 'satellite'.
    """
    n = name.lower()
    body = (primary_body or "").strip().lower()

    # Crewed vehicles / stations (best-effort by well-known name tokens).
    if any(k in n for k in ("space station", "iss ", "salyut", "skylab", "mir ", "tiangong", "gateway")):
        return "station"
    if any(k in n for k in ("crew dragon", "starliner", "soyuz", "shenzhou", "orion", "apollo cm", "gemini", "vostok", "voskhod", "mercury ")):
        return "crewed"

    # Off-Earth surface/flyby craft.
    if body and body not in ("earth", "-", ""):
        if "rover" in n:
            return "rover"
        if "lander" in n or "lunar module" in n:
            return "lander"
        return "probe"

    # Earth-orbit small payloads -> cubesat when small.
    if mass_kg is not None and mass_kg < 10:
        return "cubesat"
    if "cubesat" in n or re.search(r"\b\d+u\b", n):  # '3U', '6U' form factor in the name
        return "cubesat"

    return "satellite"


def map_status(status_raw: str | None) -> str:
    """satcat.Status first letter -> canonical status.

    O* = in orbit / active. Reentered/decayed (R, D*) = completed. L = landed/docked
    (treat as completed for our purposes). Default 'completed'.
    """
    s = _clean_keep(status_raw).upper()
    if not s or s == "-":
        return "active"  # blank usually means currently on-orbit with no end event recorded
    first = s[0]
    if first == "O":
        return "active"
    # R (reentered), D (decayed/deep-space-arrived), L (landed/docked), AR, DK, DSO ...
    return "completed"


def map_launch_status(launch_code: str | None) -> str:
    """launch.LaunchCode (2 chars: orbit-class + outcome) -> mission status.

    2nd char: S=success, F=fail, U=unknown, E=pad explosion. Partial success shown
    as 'OS80'/'OF40' (take leading letter pair). Returns active|completed|failed.
    """
    s = _clean(launch_code).upper()
    if len(s) < 2:
        return "completed"
    outcome = s[1]
    if outcome == "S":
        return "completed"
    if outcome in ("F", "E"):
        return "failed"
    return "completed"


# --------------------------------------------------------------------------- #
# Download + stream-parse
# --------------------------------------------------------------------------- #

@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=2, max=60))
def _download(client: httpx.Client, url: str, dest: Path) -> None:
    """Stream a large TSV to disk with a generous timeout."""
    with client.stream("GET", url, headers={"User-Agent": USER_AGENT}, timeout=120.0) as r:
        r.raise_for_status()
        with dest.open("wb") as fh:
            for chunk in r.iter_bytes(chunk_size=1 << 16):
                fh.write(chunk)


def fetch_table(client: httpx.Client, table: str, use_cache: bool = True) -> Path:
    """Download `table` to data/raw/gcat/<table>.tsv (cached). Returns the local path."""
    cache_path = CACHE_DIR / f"{table}.tsv"
    if use_cache and cache_path.exists() and cache_path.stat().st_size > 0:
        return cache_path
    url = BASE_URL + TABLE_URLS[table]
    print(f"[gcat] downloading {table} <- {url}", file=sys.stderr)
    _download(client, url, cache_path)
    return cache_path


def iter_rows(path: Path) -> Iterator[dict[str, str]]:
    """Yield each data row of a GCAT TSV as a dict keyed by (stripped) header names.

    - Header is the first line, prefixed '#'. Strip the '#'.
    - Skip every other line that starts with '#' (the '# Updated ...' line and any comments).
    - Split on '\t', then .strip() each value. Pad short rows with '' so missing
      trailing columns don't raise.
    """
    with path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
        header_line = fh.readline()
        if not header_line:
            return
        header = [h.strip() for h in header_line.lstrip("#").rstrip("\n").split("\t")]
        # csv reader over the remaining lines handles embedded quirks; delimiter is tab.
        reader = csv.reader(_skip_comments(fh), delimiter="\t", quoting=csv.QUOTE_NONE)
        ncols = len(header)
        for fields in reader:
            if not fields:
                continue
            if len(fields) < ncols:
                fields = fields + [""] * (ncols - len(fields))
            yield {header[i]: fields[i].strip() for i in range(ncols)}


def _skip_comments(fh: io.TextIOBase) -> Iterator[str]:
    for line in fh:
        if line.startswith("#"):
            continue
        yield line


# --------------------------------------------------------------------------- #
# DB helpers (match nasa_techport.py / usaspending.py conventions)
# --------------------------------------------------------------------------- #

def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", ("gcat",))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        ("gcat", BASE_URL, LICENSE, CITATION),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_org(conn: sqlite3.Connection, name: str, category: str = "company",
                country: str | None = None, founded_year: int | None = None) -> int | None:
    """Dedupe by canonical_name; blank -> None. Fills country/founded_year if missing."""
    name = (name or "").strip()
    if not name:
        return None
    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        org_id = row[0]
        # Backfill country / founded_year if we now have them and they were empty.
        conn.execute(
            "UPDATE orgs SET country = COALESCE(country, ?), founded_year = COALESCE(founded_year, ?) "
            "WHERE id = ?",
            (country, founded_year, org_id),
        )
        return org_id
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category, country, founded_year) VALUES (?, ?, ?, ?)",
        (name, category, country, founded_year),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _record_provenance(conn: sqlite3.Connection, table: str, entity_id: int,
                       source_id: int, field_name: str | None = None,
                       field_value: str | None = None) -> None:
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
        "VALUES (?, ?, ?, ?, ?, datetime('now'))",
        (table, entity_id, source_id, field_name, field_value),
    )


def _add_alias(conn: sqlite3.Connection, table: str, entity_id: int,
               alias: str, alias_type: str) -> None:
    alias = (alias or "").strip()
    if not alias:
        return
    try:
        conn.execute(
            "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) VALUES (?, ?, ?, ?)",
            (table, entity_id, alias, alias_type),
        )
    except sqlite3.IntegrityError:
        pass


# --------------------------------------------------------------------------- #
# Org spine (Code -> UCode -> canonical org)
# --------------------------------------------------------------------------- #

class OrgSpine:
    """Resolves a GCAT OrgCode to a canonical orgs.id, building/caching as it goes.

    GCAT orgs.Code is time-phased (SPX, SPXES, SPXS ...); orgs.UCode is the unified
    entity key. We collapse all rows sharing a UCode into ONE canonical org, picking
    the most general/current Name (preferring the row where Code == UCode). Every Code
    and ShortName becomes an alias of that canonical org.

    CAUTION: UCode is not always the obvious string (Planet Labs Code=PLABS/PLAN ->
    UCode=COSMOG). Always go Code -> UCode -> canonical, never assume Code == UCode.
    """

    def __init__(self, conn: sqlite3.Connection, source_id: int) -> None:
        self.conn = conn
        self.source_id = source_id
        # raw GCAT rows
        self.rows_by_code: dict[str, dict[str, str]] = {}
        self.code_to_ucode: dict[str, str] = {}
        self.rows_by_ucode: dict[str, list[dict[str, str]]] = {}
        # resolution caches
        self._ucode_to_orgid: dict[str, int] = {}
        self.orgs_inserted = 0

    def load(self, orgs_path: Path) -> None:
        """Read orgs.tsv into the in-memory maps (no DB writes yet)."""
        for r in iter_rows(orgs_path):
            code = _clean(r.get("Code"))
            if not code:
                continue
            ucode = _clean(r.get("UCode")) or code
            self.rows_by_code[code] = r
            self.code_to_ucode[code] = ucode
            self.rows_by_ucode.setdefault(ucode, []).append(r)
        print(f"[gcat] orgs loaded: {len(self.rows_by_code)} codes, "
              f"{len(self.rows_by_ucode)} unified entities", file=sys.stderr)

    @staticmethod
    def _org_name(row: dict[str, str]) -> str:
        """Pick the best human name for an org row: EName (English) > Name > ShortEName > ShortName > Code."""
        for key in ("EName", "Name", "ShortEName", "ShortName", "Code"):
            v = _clean(row.get(key))
            if v:
                return v
        return _clean(row.get("Code")) or "Unknown"

    def _canonical_row(self, ucode: str) -> dict[str, str]:
        """Among rows sharing a UCode, pick the canonical one (Code == UCode if present,
        else the one with the latest TStart, else the first)."""
        group = self.rows_by_ucode.get(ucode, [])
        if not group:
            return {}
        for r in group:
            if _clean(r.get("Code")) == ucode:
                return r
        # latest TStart
        def _tstart(r: dict[str, str]) -> int:
            return parse_year(r.get("TStart")) or 0
        return sorted(group, key=_tstart)[-1]

    def _category_for(self, row: dict[str, str]) -> str:
        cls = _clean(row.get("Class")).upper()[:1]
        return ORG_CLASS_CATEGORY.get(cls, "company")

    def _country_for(self, row: dict[str, str]) -> str | None:
        sc = _clean(row.get("StateCode"))
        if not sc:
            return None
        return STATE_COUNTRY.get(sc, sc)

    def resolve(self, code: str | None) -> int | None:
        """OrgCode -> canonical orgs.id (creating the canonical org on first sight)."""
        code = _clean(code)
        if not code:
            return None
        ucode = self.code_to_ucode.get(code, code)

        if ucode in self._ucode_to_orgid:
            org_id = self._ucode_to_orgid[ucode]
        else:
            canon = self._canonical_row(ucode) or self.rows_by_code.get(code, {})
            name = self._org_name(canon) if canon else code
            category = self._category_for(canon) if canon else "company"
            country = self._country_for(canon) if canon else None
            founded = parse_year(canon.get("TStart")) if canon else None

            before = self.conn.execute(
                "SELECT id FROM orgs WHERE canonical_name = ?", (name,)
            ).fetchone()
            org_id = _upsert_org(self.conn, name, category, country, founded)
            if org_id is None:
                return None
            self._ucode_to_orgid[ucode] = org_id

            if before is None:
                # Newly created by us -> record provenance + aliases for every Code/ShortName.
                self.orgs_inserted += 1
                _record_provenance(self.conn, "orgs", org_id, self.source_id, None, name)
                for r in self.rows_by_ucode.get(ucode, [canon] if canon else []):
                    for akey, atype in (("Code", "gcat-orgcode"),
                                        ("ShortName", "abbreviation"),
                                        ("ShortEName", "abbreviation"),
                                        ("Name", "former-name"),
                                        ("EName", "localization")):
                        aval = _clean(r.get(akey))
                        if aval and aval != name:
                            _add_alias(self.conn, "orgs", org_id, aval, atype)
                _add_alias(self.conn, "orgs", org_id, ucode, "gcat-ucode")

        # Ensure THIS specific code is aliased even if we hit the cache.
        _add_alias(self.conn, "orgs", org_id, code, "gcat-orgcode")
        return org_id


# --------------------------------------------------------------------------- #
# Launch map (Launch_Tag -> launch metadata, for mission enrichment)
# --------------------------------------------------------------------------- #

def load_launch_map(launch_path: Path) -> dict[str, dict[str, str]]:
    """Launch_Tag -> {date, status, dest, agency, name} for resolving missions."""
    out: dict[str, dict[str, str]] = {}
    for r in iter_rows(launch_path):
        tag = _clean(r.get("Launch_Tag"))
        if not tag:
            continue
        out[tag] = {
            "date": parse_vague_date(r.get("Launch_Date")) or "",
            "status": map_launch_status(r.get("LaunchCode")),
            "dest": _clean(r.get("Dest")),
            "agency": _clean(r.get("Agency")),
            "mission": _clean(r.get("Mission")) or _clean(r.get("Flight")),
        }
    print(f"[gcat] launch map: {len(out)} launches", file=sys.stderr)
    return out


def _upsert_mission_for_launch(conn: sqlite3.Connection, source_id: int, spine: OrgSpine,
                               launch_tag: str, lc: dict[str, str]) -> int | None:
    """Create/lookup a missions row for a launch group. canonical_name = launch tag
    (or the GCAT Mission/Flight name when present). Idempotent by canonical_name."""
    name = lc.get("mission") or launch_tag
    if not name:
        return None
    cur = conn.execute("SELECT id FROM missions WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    operator_id = spine.resolve(lc.get("agency"))
    if row:
        mission_id = row[0]
        conn.execute(
            "UPDATE missions SET operator_org_id = COALESCE(operator_org_id, ?), "
            "launch_date = COALESCE(launch_date, ?), status = COALESCE(status, ?), "
            "destination = COALESCE(destination, ?) WHERE id = ?",
            (operator_id, lc.get("date") or None, lc.get("status") or None,
             lc.get("dest") or None, mission_id),
        )
        return mission_id
    cur = conn.execute(
        "INSERT INTO missions (canonical_name, operator_org_id, launch_date, status, destination) "
        "VALUES (?, ?, ?, ?, ?)",
        (name, operator_id, lc.get("date") or None, lc.get("status") or None, lc.get("dest") or None),
    )
    mission_id = cur.lastrowid
    _record_provenance(conn, "missions", mission_id, source_id, None, name)  # type: ignore[arg-type]
    if launch_tag != name:
        _add_alias(conn, "missions", mission_id, launch_tag, "gcat-launch-tag")  # type: ignore[arg-type]
    return mission_id  # type: ignore[return-value]


# --------------------------------------------------------------------------- #
# Spacecraft upsert
# --------------------------------------------------------------------------- #

def _upsert_spacecraft(conn: sqlite3.Connection, source_id: int, row: dict[str, str],
                       spine: OrgSpine, launch_map: dict[str, dict[str, str]],
                       link_missions: bool) -> tuple[int | None, bool]:
    """Map one satcat payload row to a spacecraft row + provenance + aliases.

    Returns (spacecraft_id, created?). UNIQUE key in schema is (canonical_name, mission_id);
    we also dedupe opportunistically on JCAT alias / norad_id / cospar_id.
    """
    name = _clean(row.get("Name")) or _clean(row.get("PLName"))
    jcat = _clean(row.get("JCAT"))
    if not name:
        name = jcat or _clean(row.get("Piece"))
    if not name:
        return None, False

    norad_id = parse_norad(row.get("Satcat"))
    cospar_id = _clean(row.get("Piece")) or None
    mass_kg = parse_mass(row.get("Mass"))
    mass_flag = _clean_keep(row.get("MassFlag"))
    launch_date = parse_vague_date(row.get("LDate"))
    status = map_status(row.get("Status"))
    sc_type = map_spacecraft_type(
        row.get("Type", ""), _clean(row.get("Primary")), mass_kg, name, _clean(row.get("OpOrbit"))
    )

    owner_id = spine.resolve(row.get("Owner")) or spine.resolve(row.get("State"))
    builder_id = spine.resolve(row.get("Manufacturer"))

    # Optional mission linkage via Launch_Tag.
    mission_id: int | None = None
    launch_tag = _clean(row.get("Launch_Tag"))
    if link_missions and launch_tag and launch_tag in launch_map:
        mission_id = _upsert_mission_for_launch(conn, source_id, spine, launch_tag, launch_map[launch_tag])

    # Dedupe: prefer JCAT alias (GCAT's stable PK), then (canonical_name, mission_id).
    existing_id: int | None = None
    if jcat:
        hit = conn.execute(
            "SELECT entity_id FROM aliases WHERE entity_table = 'spacecraft' AND alias = ?",
            (f"JCAT:{jcat}",),
        ).fetchone()
        if hit:
            existing_id = hit[0]
    if existing_id is None:
        hit = conn.execute(
            "SELECT id FROM spacecraft WHERE canonical_name = ? AND mission_id IS ?",
            (name, mission_id),
        ).fetchone()
        if hit:
            existing_id = hit[0]

    fields = (
        norad_id, cospar_id, mission_id, builder_id, owner_id, sc_type, mass_kg, launch_date, status,
    )
    created = False
    if existing_id is not None:
        sc_id = existing_id
        conn.execute(
            "UPDATE spacecraft SET norad_id=COALESCE(norad_id, ?), cospar_id=COALESCE(cospar_id, ?), "
            "mission_id=COALESCE(mission_id, ?), builder_org_id=COALESCE(builder_org_id, ?), "
            "operator_org_id=COALESCE(operator_org_id, ?), spacecraft_type=?, "
            "mass_kg=COALESCE(mass_kg, ?), launch_date=COALESCE(launch_date, ?), status=? WHERE id=?",
            fields + (sc_id,),
        )
    else:
        try:
            cur = conn.execute(
                "INSERT INTO spacecraft (canonical_name, norad_id, cospar_id, mission_id, "
                "builder_org_id, operator_org_id, spacecraft_type, mass_kg, launch_date, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (name,) + fields,
            )
            sc_id = cur.lastrowid  # type: ignore[assignment]
            created = True
        except sqlite3.IntegrityError:
            # UNIQUE(canonical_name, mission_id) race / duplicate -> fetch and update.
            hit = conn.execute(
                "SELECT id FROM spacecraft WHERE canonical_name = ? AND mission_id IS ?",
                (name, mission_id),
            ).fetchone()
            if not hit:
                raise
            sc_id = hit[0]
            conn.execute(
                "UPDATE spacecraft SET norad_id=COALESCE(norad_id, ?), cospar_id=COALESCE(cospar_id, ?), "
                "builder_org_id=COALESCE(builder_org_id, ?), operator_org_id=COALESCE(operator_org_id, ?), "
                "spacecraft_type=?, mass_kg=COALESCE(mass_kg, ?), launch_date=COALESCE(launch_date, ?), "
                "status=? WHERE id=?",
                (norad_id, cospar_id, builder_id, owner_id, sc_type, mass_kg, launch_date, status, sc_id),
            )

    # Provenance: whole row, plus the mass-estimate flag if present.
    _record_provenance(conn, "spacecraft", sc_id, source_id, None, name)  # type: ignore[arg-type]
    if mass_flag == "?" and mass_kg is not None:
        _record_provenance(conn, "spacecraft", sc_id, source_id, "mass_kg",
                           f"{mass_kg} (estimated; GCAT MassFlag=?)")

    # Aliases: JCAT (stable PK), pre-launch name, comma-delimited AltNames.
    if jcat:
        _add_alias(conn, "spacecraft", sc_id, f"JCAT:{jcat}", "gcat-jcat")  # type: ignore[arg-type]
    plname = _clean(row.get("PLName"))
    if plname and plname != name:
        _add_alias(conn, "spacecraft", sc_id, plname, "former-name")  # type: ignore[arg-type]
    for alt in _clean(row.get("AltNames")).split(","):
        alt = alt.strip()
        if alt and alt != name:
            _add_alias(conn, "spacecraft", sc_id, alt, "informal")  # type: ignore[arg-type]

    return sc_id, created  # type: ignore[return-value]


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #

def ingest(limit: int | None = None, year_from: int | None = 2000,
           link_missions: bool = True, use_cache: bool = True) -> dict[str, int]:
    """Ingest GCAT payloads into the KB.

    Args:
        limit:        stop after inserting/updating this many spacecraft (None = all).
        year_from:    only ingest payloads launched in this year or later (None = all eras).
                      Default 2000 matches the KB's modern-economy focus; set None for the
                      full historical catalog.
        link_missions: also create/enrich a missions row per launch group (uses launch.tsv).
        use_cache:    reuse already-downloaded TSVs in data/raw/gcat/ when present.

    Returns: stats dict { fetched, inserted, updated, orgs, missions, errors }.
    """
    stats = {"fetched": 0, "inserted": 0, "updated": 0, "orgs": 0, "missions": 0, "errors": 0}

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")  # another writer (TechPort) may hold the lock
    source_id = _ensure_source_row(conn)
    conn.commit()

    try:
        with httpx.Client(http2=True) as client:
            # 1) Download tables (cached).
            orgs_path = fetch_table(client, "orgs", use_cache=use_cache)
            satcat_path = fetch_table(client, "satcat", use_cache=use_cache)
            launch_path = None
            if link_missions:
                try:
                    launch_path = fetch_table(client, "launch", use_cache=use_cache)
                except Exception as exc:  # launch is enrichment only; degrade gracefully
                    print(f"[gcat] launch.tsv unavailable ({exc}); skipping mission linkage",
                          file=sys.stderr)
                    link_missions = False

        # 2) Build the org spine first (Code -> UCode -> canonical).
        spine = OrgSpine(conn, source_id)
        spine.load(orgs_path)

        launch_map: dict[str, dict[str, str]] = {}
        if link_missions and launch_path is not None:
            launch_map = load_launch_map(launch_path)

        # 3) Stream satcat payloads.
        n_seen = 0
        for row in iter_rows(satcat_path):
            if not is_payload(row.get("Type")):
                continue
            if year_from is not None:
                ly = parse_year(row.get("LDate"))
                if ly is None or ly < year_from:
                    continue

            stats["fetched"] += 1
            try:
                sc_id, created = _upsert_spacecraft(
                    conn, source_id, row, spine, launch_map, link_missions
                )
                if sc_id is None:
                    continue
                if created:
                    stats["inserted"] += 1
                else:
                    stats["updated"] += 1
            except Exception as exc:
                stats["errors"] += 1
                if stats["errors"] <= 20:
                    print(f"[gcat] row error (JCAT={row.get('JCAT')}): {exc}", file=sys.stderr)

            n_seen += 1
            if n_seen % 2000 == 0:
                conn.commit()
                print(f"[gcat] {n_seen} payloads processed "
                      f"({stats['inserted']} new, {stats['updated']} updated)", file=sys.stderr)

            if limit is not None and (stats["inserted"] + stats["updated"]) >= limit:
                break

        stats["orgs"] = spine.orgs_inserted
        stats["missions"] = conn.execute(
            "SELECT COUNT(*) FROM missions m JOIN provenance p "
            "ON p.entity_table = 'missions' AND p.entity_id = m.id AND p.source_id = ?",
            (source_id,),
        ).fetchone()[0]

        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
            ("gcat.last_ingest", json.dumps(stats)),
        )
        conn.commit()
    finally:
        conn.close()

    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest McDowell's GCAT into space-kb")
    parser.add_argument("--limit", type=int, default=None,
                        help="Max spacecraft to insert/update (None = all payloads in scope)")
    parser.add_argument("--year-from", type=int, default=2000,
                        help="Only payloads launched >= this year (default 2000; 0 = all eras)")
    parser.add_argument("--no-missions", action="store_true",
                        help="Skip launch.tsv mission linkage (faster; orgs+spacecraft only)")
    parser.add_argument("--no-cache", action="store_true",
                        help="Force re-download of TSVs even if cached")
    args = parser.parse_args()

    yf: int | None = None if args.year_from == 0 else args.year_from
    result = ingest(
        limit=args.limit,
        year_from=yf,
        link_missions=not args.no_missions,
        use_cache=not args.no_cache,
    )
    print(json.dumps(result, indent=2))
