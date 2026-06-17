"""The Space Devs — Launch Library 2 (LL2) ingester.

Pulls the modern launch corpus (net >= 2015) from the Launch Library 2 REST API and
maps it onto the space-kb canonical schema. LL2 is the open, Patreon-backed launch
database behind spacelaunchnow / Next Spaceflight.

LL2 is LAUNCH-centric; our `missions` table is MISSION-centric. One launch maps to one
`missions` row (rideshares/constellations are kept at launch altitude — we do NOT explode
into per-satellite rows; LL2 carries no NORAD/COSPAR anyway). The same agency recurs inline
across launches (as launch_service_provider, mission.agencies[], manufacturer[]); we dedupe
by LL2 agency id -> one `orgs` row, cached for the run and persisted in `provenance`.

A small standalone /spacecraft/ catalog (crewed capsules / spaceplanes / stations) is pulled
into the `spacecraft` table and linked to missions via shared launch ids when possible.

API contract (verified 2026-05-28):
    GET /2.3.0/launches/?net__gte=2015-01-01&mode=detailed&limit=100&ordering=net  (follow `next`)
    GET /2.3.0/spacecraft/?mode=detailed&limit=100
    Envelope: {count, next, previous, results:[...]}.  mode=detailed inlines agency / rocket /
    mission(+orbit,+agencies) / pad(+country,+location) / program[] so no per-entity follow-ups.

Endpoints (2.3.0) are PLURAL: /launches/, /pads/, /astronauts/, /programs/. /spacecraft/ and
/agencies/ are unchanged. The 2.2.0 singular /launch/ etc. return 404 on 2.3.0.

PROD ll.thespacedevs.com is rate-limited to 15 req/hr/IP (HTTP 429 on exceed; no X-RateLimit-*
headers — poll the free, uncounted GET /2.3.0/api-throttle/). DEV mirror lldev.thespacedevs.com
is effectively unthrottled but STALE/PARTIAL (build/iterate there; authoritative pull from PROD).

License: The Space Devs / Launch Library 2 — free to use, attribution requested; software Apache-2.0.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
CACHE_DIR = KB_ROOT / "data" / "raw" / "launchlibrary2"
CACHE_DIR.mkdir(parents=True, exist_ok=True)

SOURCE_KEY = "launchlibrary2"
USER_AGENT = "space-kb/0.1 (research; contact: research-contact@example.com)"

# Production = source of truth (15 req/hr/IP). Dev mirror = unthrottled but stale/partial.
PROD_BASE = "https://ll.thespacedevs.com/2.3.0/"
DEV_BASE = "https://lldev.thespacedevs.com/2.3.0/"

MAX_PAGE = 100  # LL2 silently caps page size at 100 (requesting more is ignored).
# Pace between live (cache-miss) requests. PROD enforces 15/hr regardless; this just keeps us polite.
PROD_DELAY = 2.0
DEV_DELAY = 1.0

# ---------------------------------------------------------------------------
# Enum maps (per scout spec).
# ---------------------------------------------------------------------------

# launch.status.id -> missions.status (planned | active | completed | failed | cancelled).
LAUNCH_STATUS_MAP = {
    1: "planned",    # Go
    2: "planned",    # TBD
    3: "completed",  # Launch Successful
    4: "failed",     # Launch Failure
    5: "planned",    # On Hold
    6: "active",     # In Flight
    7: "failed",     # Partial Failure
    8: "planned",    # TBC (To Be Confirmed)
    9: "active",     # Payload Deployed
}
# Statuses where the `net` is only a rough placeholder (don't trust the exact date).
_TENTATIVE_STATUS_IDS = {2, 8, 5}

# spacecraft.status.name -> spacecraft.status.
SPACECRAFT_STATUS_MAP = {
    "Active": "active",
    "Retired": "completed",
    "Destroyed": "failed",
    "Single Use": "completed",
    "Under construction": "planned",
}

# spacecraft_config.type.name -> spacecraft_type (satellite|lander|rover|probe|cubesat|crewed|station).
SPACECRAFT_TYPE_MAP = {
    "Capsule": "crewed",
    "Spaceplane": "crewed",
    "Space Station": "station",
}

# LL2 agency.type.name -> orgs.category (prime|startup|company|agency|university|lab|nonprofit).
# 'Commercial' is coarse (lumps primes/startups/Big Tech); refined below via _COMPANY_SEED_*.
AGENCY_CATEGORY_MAP = {
    "Government": "agency",
    "Commercial": "company",
    "Multinational": "agency",
    "Educational": "university",
    "Private": "company",
}

# config.yaml company_seed buckets used to refine the coarse 'Commercial' LL2 type.
# (Hard-coded here to avoid importing config; orchestrator may replace with a config read.)
_COMPANY_SEED_PRIME = {
    "lockheed martin", "northrop grumman", "boeing", "rtx", "raytheon",
    "l3harris", "bae systems", "united launch alliance", "ula",
}
_COMPANY_SEED_STARTUP = {
    "rocket lab", "firefly aerospace", "firefly", "stoke space", "relativity space",
    "abl", "astra", "intuitive machines", "astrobotic", "ispace", "astrolab",
    "lunar outpost", "icon", "astroport", "anduril", "true anomaly", "k2 space",
    "apex", "slingshot aerospace", "privateer", "turion space", "astroscale",
    "orbit fab", "clearspace", "transastra", "interlune", "astroforge", "karman+",
}

# launch.mission.type string -> KB domain (config.yaml scope.domains values).
# Refined by program[].type.name and mission/program name keywords in _derive_domain.
MISSION_TYPE_DOMAIN = {
    "Communications": "leo_constellations",
    "Earth Science": "civil_space",
    "Earth Observation": "civil_space",
    "Planetary Science": "deep_space",
    "Astrophysics": "deep_space",
    "Heliophysics": "deep_space",
    "Robotic Exploration": "deep_space",
    "Human Exploration": "civil_space",
    "Tourism": "commercial_space",
    "Resupply": "civil_space",
    "Government/Top Secret": "defense_space",
    "Unknown": None,
}
# program[].type.name -> KB domain (strong signal, overrides mission.type when present).
PROGRAM_TYPE_DOMAIN = {
    "Communication Constellation": "leo_constellations",
    "Navigation Constellation": "leo_constellations",
    "Human Spaceflight": "civil_space",
    "Exploration": "deep_space",
    "Earth Observation": "civil_space",
    "Technology": "commercial_space",
    "Education": "civil_space",
    "Unknown": None,
}
_LUNAR_KEYWORDS = ("artemis", "moon", "lunar", "clps", "ilrs", "gateway")


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

@retry(stop=stop_after_attempt(4), wait=wait_exponential(min=2, max=60))
def _fetch_json(client: httpx.Client, url: str, api_key: str | None = None) -> dict[str, Any]:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Token {api_key}"
    r = client.get(url, headers=headers, timeout=60.0)
    # Surface throttling clearly so callers/tenacity can back off (429 carries Retry-After).
    if r.status_code == 429:
        retry_after = r.headers.get("Retry-After", "?")
        raise httpx.HTTPStatusError(
            f"LL2 throttled (429); Retry-After={retry_after}. Body: {r.text[:200]}",
            request=r.request,
            response=r,
        )
    r.raise_for_status()
    return r.json()


def _cache_path(kind: str, page: int) -> Path:
    return CACHE_DIR / f"{kind}_p{page:04d}.json"


def _fetch_page(
    client: httpx.Client,
    url: str,
    kind: str,
    page: int,
    api_key: str | None,
    use_cache: bool,
    delay: float,
) -> dict[str, Any]:
    """Fetch one paginated envelope, with disk cache. `kind` namespaces the cache file."""
    cache_path = _cache_path(kind, page)
    if use_cache and cache_path.exists():
        return json.loads(cache_path.read_text())
    data = _fetch_json(client, url, api_key=api_key)
    cache_path.write_text(json.dumps(data))
    if delay:
        time.sleep(delay)  # only sleep on a real network hit
    return data


def check_throttle(client: httpx.Client, base: str, api_key: str | None = None) -> dict[str, Any]:
    """GET /api-throttle/ (free, uncounted). Returns the live limit / current_use info."""
    return _fetch_json(client, base.rstrip("/") + "/api-throttle/", api_key=api_key)


# ---------------------------------------------------------------------------
# SQLite helpers
# ---------------------------------------------------------------------------

def _ensure_source_row(conn: sqlite3.Connection) -> int:
    cur = conn.execute("SELECT id FROM sources WHERE source_name = ?", (SOURCE_KEY,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO sources (source_name, source_url, accessed_at, license, notes) "
        "VALUES (?, ?, datetime('now'), ?, ?)",
        (
            SOURCE_KEY,
            PROD_BASE,
            "The Space Devs / Launch Library 2 (free, attribution requested)",
            "15 req/hr free tier; dev mirror lldev.thespacedevs.com (stale subset)",
        ),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _add_provenance(
    conn: sqlite3.Connection,
    entity_table: str,
    entity_id: int,
    source_id: int,
    field_name: str | None = None,
    field_value: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO provenance (entity_table, entity_id, source_id, field_name, field_value, captured_at) "
        "VALUES (?, ?, ?, ?, ?, datetime('now'))",
        (entity_table, entity_id, source_id, field_name, field_value),
    )


def _add_alias(
    conn: sqlite3.Connection,
    entity_table: str,
    entity_id: int,
    alias: str | None,
    alias_type: str,
) -> None:
    alias = (alias or "").strip()
    if not alias:
        return
    # UNIQUE(entity_table, alias) — first writer wins; ignore dup aliases across runs/entities.
    conn.execute(
        "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) VALUES (?, ?, ?, ?)",
        (entity_table, entity_id, alias, alias_type),
    )


def _refine_company_category(name: str, default: str) -> str:
    n = (name or "").strip().lower()
    if n in _COMPANY_SEED_PRIME:
        return "prime"
    if n in _COMPANY_SEED_STARTUP:
        return "startup"
    return default


def _agency_category(agency: dict[str, Any]) -> str:
    type_name = ((agency.get("type") or {}).get("name")) or ""
    base = AGENCY_CATEGORY_MAP.get(type_name, "company")
    if type_name in ("Commercial", "Private"):
        base = _refine_company_category(agency.get("name") or "", base)
    return base


def _agency_country(agency: dict[str, Any]) -> str | None:
    countries = agency.get("country") or []
    if isinstance(countries, list) and countries:
        c0 = countries[0]
        if isinstance(c0, dict):
            return c0.get("alpha_2_code") or c0.get("name")
        if isinstance(c0, str):
            return c0
    return None


def _wiki_title(wiki_url: str | None) -> str | None:
    """Extract the page title from a wikipedia URL for later Wikidata QID resolution."""
    if not wiki_url:
        return None
    m = re.search(r"/wiki/([^?#]+)", wiki_url)
    if not m:
        return None
    return m.group(1).replace("_", " ").strip() or None


def _upsert_org(
    conn: sqlite3.Connection,
    name: str,
    category: str = "company",
    *,
    source_id: int | None = None,
    ll2_agency_id: int | None = None,
    country: str | None = None,
    founded_year: int | None = None,
    website: str | None = None,
    description: str | None = None,
    wiki_url: str | None = None,
    org_cache: dict[int, int] | None = None,
) -> int | None:
    """Dedupe by canonical_name; enrich missing columns on revisit. Blank name -> None.

    When `ll2_agency_id` is provided we cache name resolution by LL2 agency id for the run
    and persist the mapping in provenance ('launchlibrary2:agency:<id>'). The same agency
    recurs inline many times across launches; this keeps it a single orgs row (the moat).
    """
    name = (name or "").strip()
    if not name:
        return None

    if org_cache is not None and ll2_agency_id is not None and ll2_agency_id in org_cache:
        return org_cache[ll2_agency_id]

    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        org_id = row[0]
        # Backfill any columns we now know but were previously blank (idempotent enrichment).
        conn.execute(
            "UPDATE orgs SET "
            "category = COALESCE(NULLIF(category, ''), ?), "
            "country = COALESCE(NULLIF(country, ''), ?), "
            "founded_year = COALESCE(founded_year, ?), "
            "website = COALESCE(NULLIF(website, ''), ?), "
            "description = COALESCE(NULLIF(description, ''), ?) "
            "WHERE id = ?",
            (category, country, founded_year, website, description, org_id),
        )
    else:
        cur = conn.execute(
            "INSERT INTO orgs (canonical_name, category, country, founded_year, website, description) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (name, category, country, founded_year, website, description),
        )
        org_id = cur.lastrowid  # type: ignore[assignment]
        if source_id is not None:
            _add_provenance(conn, "orgs", org_id, source_id)

    if source_id is not None and ll2_agency_id is not None:
        _add_provenance(
            conn, "orgs", org_id, source_id,
            field_name="launchlibrary2_id",
            field_value=f"launchlibrary2:agency:{ll2_agency_id}",
        )
    if source_id is not None:
        wt = _wiki_title(wiki_url)
        if wt:
            _add_alias(conn, "orgs", org_id, wiki_url, "wikipedia_url")

    if org_cache is not None and ll2_agency_id is not None:
        org_cache[ll2_agency_id] = org_id
    return org_id


def _resolve_agency(
    conn: sqlite3.Connection,
    agency: dict[str, Any] | None,
    source_id: int,
    org_cache: dict[int, int],
) -> int | None:
    """Upsert an org from an embedded LL2 agency object, returning its KB id."""
    if not agency or not isinstance(agency, dict):
        return None
    name = (agency.get("name") or "").strip()
    if not name:
        return None
    return _upsert_org(
        conn,
        name,
        category=_agency_category(agency),
        source_id=source_id,
        ll2_agency_id=agency.get("id"),
        country=_agency_country(agency),
        founded_year=agency.get("founding_year"),
        website=agency.get("info_url"),
        description=agency.get("description"),
        wiki_url=agency.get("wiki_url"),
        org_cache=org_cache,
    )


# ---------------------------------------------------------------------------
# Field mapping: launch -> missions row
# ---------------------------------------------------------------------------

def _derive_domain(mission: dict[str, Any] | None, programs: list[dict[str, Any]], name: str) -> str | None:
    """Map LL2 mission.type + program[].type + name keywords -> KB domain."""
    blob = (name or "").lower()
    if mission:
        blob += " " + (mission.get("name") or "").lower()
        blob += " " + (mission.get("description") or "").lower()
    for p in programs:
        blob += " " + (p.get("name") or "").lower()

    # Lunar overrides everything when the name/program clearly says so.
    if any(k in blob for k in _LUNAR_KEYWORDS):
        return "lunar"

    # Program type is the cleanest signal.
    for p in programs:
        pt = (p.get("type") or {}).get("name")
        if pt and PROGRAM_TYPE_DOMAIN.get(pt):
            return PROGRAM_TYPE_DOMAIN[pt]

    if mission:
        mt = mission.get("type")
        if mt and MISSION_TYPE_DOMAIN.get(mt):
            return MISSION_TYPE_DOMAIN[mt]

    return None


def _derive_destination(mission: dict[str, Any] | None, pad: dict[str, Any] | None) -> str | None:
    """orbit.abbrev/name as primary; enrich with pad site context."""
    orbit_part = None
    if mission:
        orbit = mission.get("orbit") or {}
        orbit_part = orbit.get("abbrev") or orbit.get("name")

    site_part = None
    if pad:
        loc = (pad.get("location") or {}).get("name")
        country = (pad.get("country") or {})
        country_name = country.get("name") if isinstance(country, dict) else None
        site_part = loc or country_name

    if orbit_part and site_part:
        return f"{orbit_part} ({site_part})"
    return orbit_part or site_part


def _build_summary(launch: dict[str, Any], mission: dict[str, Any] | None, programs: list[dict[str, Any]]) -> str:
    parts: list[str] = []
    if mission and mission.get("description"):
        parts.append(mission["description"].strip())
    rocket_cfg = ((launch.get("rocket") or {}).get("configuration") or {})
    rocket_name = rocket_cfg.get("name")
    prog_names = [p.get("name") for p in programs if p.get("name")]
    tail_bits = []
    if prog_names:
        tail_bits.append("Program(s): " + ", ".join(prog_names))
    if rocket_name:
        tail_bits.append(f"Rocket: {rocket_name}")
    if tail_bits:
        parts.append(" | ".join(tail_bits))
    return "\n\n".join(parts).strip()


def _mission_name(launch: dict[str, Any], mission: dict[str, Any] | None) -> str:
    """mission.name preferred; fall back to launch.name (pure test flights have no mission)."""
    if mission and (mission.get("name") or "").strip():
        return mission["name"].strip()
    return (launch.get("name") or "").strip()


def _launch_date(launch: dict[str, Any], status_id: int | None) -> str | None:
    """Store the date portion of launch.net. For TBD/TBC/On-Hold the net is a rough placeholder."""
    net = launch.get("net")
    if not net:
        return None
    date_part = net.split("T", 1)[0]
    return date_part or None


def _upsert_mission(
    conn: sqlite3.Connection,
    launch: dict[str, Any],
    source_id: int,
    org_cache: dict[int, int],
) -> int | None:
    """Map one LL2 launch -> one missions row (idempotent upsert)."""
    mission = launch.get("mission") if isinstance(launch.get("mission"), dict) else None
    programs = [p for p in (launch.get("program") or []) if isinstance(p, dict)]

    canonical_name = _mission_name(launch, mission)
    if not canonical_name:
        return None

    status_obj = launch.get("status") or {}
    status_id = status_obj.get("id")
    status = LAUNCH_STATUS_MAP.get(status_id, "planned")
    launch_date = _launch_date(launch, status_id)
    destination = _derive_destination(mission, launch.get("pad"))
    domain = _derive_domain(mission, programs, canonical_name)
    summary = _build_summary(launch, mission, programs)

    operator_org_id = _resolve_agency(conn, launch.get("launch_service_provider"), source_id, org_cache)
    # Also resolve mission.agencies[] and manufacturer[] so the orgs graph is complete (deduped by id).
    if mission:
        for ag in (mission.get("agencies") or []):
            _resolve_agency(conn, ag, source_id, org_cache)
    for fam in (((launch.get("rocket") or {}).get("configuration") or {}).get("families") or []):
        for mfr in (fam.get("manufacturer") or []):
            _resolve_agency(conn, mfr, source_id, org_cache)

    fields = (operator_org_id, launch_date, status, destination, domain, summary)

    cur = conn.execute("SELECT id FROM missions WHERE canonical_name = ?", (canonical_name,))
    existing = cur.fetchone()
    if existing:
        mission_db_id = existing[0]
        conn.execute(
            "UPDATE missions SET operator_org_id=?, launch_date=?, status=?, destination=?, "
            "domain=?, summary=? WHERE id=?",
            fields + (mission_db_id,),
        )
    else:
        cur = conn.execute(
            "INSERT INTO missions (canonical_name, operator_org_id, launch_date, status, destination, "
            "domain, summary) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (canonical_name,) + fields,
        )
        mission_db_id = cur.lastrowid  # type: ignore[assignment]

    # Whole-row provenance + LL2 id mappings.
    _add_provenance(conn, "missions", mission_db_id, source_id)
    launch_uuid = launch.get("id")
    if launch_uuid:
        _add_provenance(
            conn, "missions", mission_db_id, source_id,
            field_name="launchlibrary2_id", field_value=f"launchlibrary2:launch:{launch_uuid}",
        )
    if mission and mission.get("id") is not None:
        _add_provenance(
            conn, "missions", mission_db_id, source_id,
            field_name="launchlibrary2_id", field_value=f"launchlibrary2:mission:{mission['id']}",
        )

    # Aliases: slug / intl designator / mission name / program names.
    _add_alias(conn, "missions", mission_db_id, launch.get("slug"), "slug")
    _add_alias(conn, "missions", mission_db_id, launch.get("launch_designator"), "intl_designator")
    if mission and mission.get("name") and mission["name"].strip() != canonical_name:
        _add_alias(conn, "missions", mission_db_id, mission["name"], "mission_name")
    for p in programs:
        _add_alias(conn, "missions", mission_db_id, p.get("name"), "program")

    return mission_db_id


# ---------------------------------------------------------------------------
# Field mapping: spacecraft -> spacecraft row
# ---------------------------------------------------------------------------

def _find_mission_for_launch_uuid(conn: sqlite3.Connection, launch_uuid: str) -> int | None:
    """Resolve a missions row id from a launch UUID via the provenance id-mapping rows."""
    if not launch_uuid:
        return None
    cur = conn.execute(
        "SELECT entity_id FROM provenance "
        "WHERE entity_table='missions' AND field_name='launchlibrary2_id' AND field_value=? LIMIT 1",
        (f"launchlibrary2:launch:{launch_uuid}",),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _spacecraft_first_launch_uuid(sc: dict[str, Any]) -> str | None:
    """Best-effort: pull a launch UUID from the spacecraft's flight list (shape varies by mode)."""
    flights = sc.get("flights") or []
    for fl in flights:
        if not isinstance(fl, dict):
            continue
        launch = fl.get("launch")
        if isinstance(launch, dict) and launch.get("id"):
            return launch["id"]
        if isinstance(launch, str) and launch:
            # Sometimes a URL; extract trailing UUID.
            m = re.search(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", launch)
            if m:
                return m.group(1)
    return None


def _upsert_spacecraft(
    conn: sqlite3.Connection,
    sc: dict[str, Any],
    source_id: int,
    org_cache: dict[int, int],
) -> int | None:
    """Map one LL2 spacecraft -> one spacecraft row (crewed capsules / spaceplanes / stations)."""
    name = (sc.get("name") or "").strip()
    if not name:
        return None

    config = sc.get("spacecraft_config") or {}
    sc_type = SPACECRAFT_TYPE_MAP.get((config.get("type") or {}).get("name"), "crewed")
    status = SPACECRAFT_STATUS_MAP.get((sc.get("status") or {}).get("name"))
    builder_org_id = _resolve_agency(conn, config.get("agency"), source_id, org_cache)

    # Link to a missions row via a shared launch, when LL2 gives us a flight launch id.
    launch_uuid = _spacecraft_first_launch_uuid(sc)
    mission_id = _find_mission_for_launch_uuid(conn, launch_uuid) if launch_uuid else None

    # NOTE: LL2 carries NO norad_id/cospar_id on spacecraft -> leave NULL (fill from Space-Track/Wikidata).
    # UNIQUE(canonical_name, mission_id): dedupe on that pair.
    cur = conn.execute(
        "SELECT id FROM spacecraft WHERE canonical_name = ? AND mission_id IS ?",
        (name, mission_id),
    )
    existing = cur.fetchone()
    fields = (mission_id, builder_org_id, sc_type, status)
    if existing:
        sc_db_id = existing[0]
        conn.execute(
            "UPDATE spacecraft SET mission_id=?, builder_org_id=?, spacecraft_type=?, status=? WHERE id=?",
            fields + (sc_db_id,),
        )
    else:
        cur = conn.execute(
            "INSERT INTO spacecraft (canonical_name, mission_id, builder_org_id, spacecraft_type, status) "
            "VALUES (?, ?, ?, ?, ?)",
            (name,) + fields,
        )
        sc_db_id = cur.lastrowid  # type: ignore[assignment]

    _add_provenance(conn, "spacecraft", sc_db_id, source_id)
    if sc.get("id") is not None:
        _add_provenance(
            conn, "spacecraft", sc_db_id, source_id,
            field_name="launchlibrary2_id", field_value=f"launchlibrary2:spacecraft:{sc['id']}",
        )
    _add_alias(conn, "spacecraft", sc_db_id, sc.get("serial_number"), "serial_number")
    return sc_db_id


# ---------------------------------------------------------------------------
# Walks
# ---------------------------------------------------------------------------

def _walk(
    client: httpx.Client,
    base: str,
    path_qs: str,
    kind: str,
    api_key: str | None,
    use_cache: bool,
    delay: float,
    max_pages: int | None,
) -> Any:
    """Generator yielding result records across the paginated envelope (follows `next`)."""
    url: str | None = base.rstrip("/") + "/" + path_qs
    page = 0
    while url is not None:
        if max_pages is not None and page >= max_pages:
            break
        data = _fetch_page(client, url, kind, page, api_key, use_cache, delay)
        results = data.get("results", []) or []
        for rec in results:
            yield rec
        url = data.get("next")
        page += 1


def _scope_launch_qs(date_from: str, date_to: str | None) -> str:
    qs = f"launches/?net__gte={date_from}&mode=detailed&limit={MAX_PAGE}&ordering=net"
    if date_to:
        qs += f"&net__lte={date_to}"
    return qs


# ---------------------------------------------------------------------------
# ingest()
# ---------------------------------------------------------------------------

def ingest(
    limit: int | None = None,
    *,
    use_dev: bool = False,
    api_key: str | None = None,
    date_from: str = "2015-01-01",
    date_to: str | None = None,
    use_cache: bool = True,
    include_spacecraft: bool = True,
    max_pages: int | None = None,
) -> dict[str, int]:
    """Pull the LL2 launch corpus (and spacecraft catalog) into space-kb.

    Args:
        limit: stop after this many launch records (None = all in scope). Also caps spacecraft.
        use_dev: hit the unthrottled dev mirror (STALE/PARTIAL — build/test only, never for committed numbers).
        api_key: optional LL2 paid key (sent as `Authorization: Token <key>`), raises the prod limit.
        date_from / date_to: net window. date_to=None keeps far-future placeholders as status='planned'.
        use_cache: read cached page envelopes from data/raw/launchlibrary2/ when present.
        include_spacecraft: also walk /spacecraft/ into the spacecraft table.
        max_pages: hard cap on pages per walk (rate-budget guard; None = unlimited).

    Returns: stats dict { fetched, inserted, errors, ... }.
    """
    base = DEV_BASE if use_dev else PROD_BASE
    delay = DEV_DELAY if use_dev else PROD_DELAY
    stats = {
        "fetched": 0,
        "inserted": 0,
        "errors": 0,
        "missions_inserted": 0,
        "spacecraft_inserted": 0,
        "orgs_seen": 0,
    }

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")  # another writer (TechPort) may hold the lock
    source_id = _ensure_source_row(conn)
    conn.commit()

    org_cache: dict[int, int] = {}  # LL2 agency id -> KB orgs.id (per-run dedupe; the moat)

    print(
        f"[{SOURCE_KEY}] base={'DEV(stale)' if use_dev else 'PROD'} "
        f"window net>={date_from} net<={date_to or 'open'} cache={use_cache}",
        file=sys.stderr,
    )
    try:
        with httpx.Client(http2=True) as client:
            if not use_dev:
                try:
                    thr = check_throttle(client, base, api_key=api_key)  # free, uncounted
                    print(
                        f"[{SOURCE_KEY}] throttle: limit={thr.get('your_request_limit')} "
                        f"current_use={thr.get('current_use')} next_use_secs={thr.get('next_use_secs')} "
                        f"ident={thr.get('ident')}",
                        file=sys.stderr,
                    )
                except Exception as exc:  # non-fatal; just informational
                    print(f"[{SOURCE_KEY}] throttle check failed (non-fatal): {exc}", file=sys.stderr)

            # ---- Launch walk -> missions ----
            launch_qs = _scope_launch_qs(date_from, date_to)
            try:
                for i, launch in enumerate(
                    _walk(client, base, launch_qs, "launches", api_key, use_cache, delay, max_pages),
                    start=1,
                ):
                    if limit is not None and stats["fetched"] >= limit:
                        break
                    stats["fetched"] += 1
                    try:
                        mid = _upsert_mission(conn, launch, source_id, org_cache)
                        if mid is not None:
                            stats["inserted"] += 1
                            stats["missions_inserted"] += 1
                    except Exception as exc:
                        stats["errors"] += 1
                        print(f"[{SOURCE_KEY}] mission error on launch {launch.get('id')}: {exc}", file=sys.stderr)
                    if i % 100 == 0:
                        conn.commit()
                        print(f"[{SOURCE_KEY}] launches: {i} fetched, {stats['missions_inserted']} missions", file=sys.stderr)
            except Exception as exc:
                # Degrade gracefully (e.g. 429 budget exhausted): keep what we committed, record + continue.
                stats["errors"] += 1
                print(f"[{SOURCE_KEY}] launch walk aborted: {exc}", file=sys.stderr)
            conn.commit()

            # ---- Spacecraft walk -> spacecraft (small catalog) ----
            if include_spacecraft:
                sc_qs = f"spacecraft/?mode=detailed&limit={MAX_PAGE}"
                try:
                    for j, sc in enumerate(
                        _walk(client, base, sc_qs, "spacecraft", api_key, use_cache, delay, max_pages),
                        start=1,
                    ):
                        if limit is not None and stats["spacecraft_inserted"] >= limit:
                            break
                        stats["fetched"] += 1
                        try:
                            scid = _upsert_spacecraft(conn, sc, source_id, org_cache)
                            if scid is not None:
                                stats["inserted"] += 1
                                stats["spacecraft_inserted"] += 1
                        except Exception as exc:
                            stats["errors"] += 1
                            print(f"[{SOURCE_KEY}] spacecraft error on {sc.get('id')}: {exc}", file=sys.stderr)
                        if j % 100 == 0:
                            conn.commit()
                            print(f"[{SOURCE_KEY}] spacecraft: {j} fetched, {stats['spacecraft_inserted']} rows", file=sys.stderr)
                except Exception as exc:
                    stats["errors"] += 1
                    print(f"[{SOURCE_KEY}] spacecraft walk aborted: {exc}", file=sys.stderr)
                conn.commit()
    finally:
        stats["orgs_seen"] = len(org_cache)
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
            (f"{SOURCE_KEY}.last_ingest", json.dumps(stats)),
        )
        # Meta catalogue note: LL2 'program' is an array with no KB table — recorded for downstream use.
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
            (
                f"{SOURCE_KEY}.programs",
                json.dumps({
                    "note": "LL2 launch.program[] has no KB table; program names stored in missions.summary "
                            "and aliases(alias_type='program'). program.type.name feeds missions.domain.",
                }),
            ),
        )
        conn.commit()
        conn.close()

    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest The Space Devs / Launch Library 2 into space-kb")
    parser.add_argument("--limit", type=int, default=None, help="Max launch records to ingest (also caps spacecraft)")
    parser.add_argument("--dev", action="store_true", help="Use the unthrottled DEV mirror (STALE/PARTIAL — build/test only)")
    parser.add_argument("--api-key", type=str, default=None, help="Optional LL2 paid API key (Authorization: Token ...)")
    parser.add_argument("--date-from", type=str, default="2015-01-01", help="net__gte (YYYY-MM-DD)")
    parser.add_argument("--date-to", type=str, default=None, help="net__lte (YYYY-MM-DD); omit to keep future placeholders")
    parser.add_argument("--no-cache", action="store_true", help="Ignore cached page envelopes; always hit the network")
    parser.add_argument("--no-spacecraft", action="store_true", help="Skip the /spacecraft/ walk")
    parser.add_argument("--max-pages", type=int, default=None, help="Hard cap on pages per walk (rate-budget guard)")
    args = parser.parse_args()
    result = ingest(
        limit=args.limit,
        use_dev=args.dev,
        api_key=args.api_key,
        date_from=args.date_from,
        date_to=args.date_to,
        use_cache=not args.no_cache,
        include_spacecraft=not args.no_spacecraft,
        max_pages=args.max_pages,
    )
    print(json.dumps(result, indent=2))
