"""Canonical-entity seed loader.

Loads the curated company/agency seed list from config.yaml into the orgs table
with proper category tags. Also seeds a baseline set of canonical missions
(Artemis, Chang'e, Mars Sample Return, etc.) and capabilities.

The point: have something to entity-resolve *against*. Without seeded canonical
rows, fuzzy matching from ingested data has no anchor.

Mirrors the pattern from ai-trajectory-kb's sources/seed.py where Semantic-Scholar
exact-ID lookups were used to anchor canonical AI papers.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import yaml

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
CONFIG_PATH = KB_ROOT / "config.yaml"

# Curated canonical missions — the public spine of the modern space economy.
# Each tuple: (canonical_name, operator, launch_date, status, destination, domain, summary)
SEED_MISSIONS: list[tuple[str, str, str | None, str, str, str, str]] = [
    # NASA Artemis program
    ("Artemis I", "NASA", "2022-11-16", "completed", "Moon", "civil", "Uncrewed Orion test flight around the Moon"),
    ("Artemis II", "NASA", "2026-04", "planned", "Moon", "civil", "First crewed Orion flight around the Moon"),
    ("Artemis III", "NASA", "2027", "planned", "Moon", "civil", "Originally crewed lunar landing; per 2026 posture rescoped to LEO docking test"),
    ("Artemis IV", "NASA", "2028", "planned", "Moon", "civil", "Crewed lunar south-pole surface mission with Gateway docking"),
    ("Lunar Gateway", "NASA", "2027", "planned", "Moon/Cislunar", "civil", "Cislunar space station in NRHO orbit"),
    # NASA CLPS landers
    ("IM-1 Odysseus", "Intuitive Machines", "2024-02-15", "completed", "Moon", "commercial", "First commercial lunar landing"),
    ("IM-2", "Intuitive Machines", "2025-02-26", "completed", "Moon", "commercial", "CLPS south pole mission"),
    ("Peregrine Mission One", "Astrobotic Technology", "2024-01-08", "failed", "Moon", "commercial", "CLPS lander; failed to reach Moon"),
    ("Blue Ghost Mission 1", "Firefly Aerospace", "2025-01-15", "completed", "Moon", "commercial", "CLPS Mare Crisium lander"),
    ("VIPER", "NASA", "2026", "planned", "Moon", "civil", "Volatiles Investigating Polar Exploration Rover; PSR water ice"),
    # China lunar program
    ("Chang'e-5", "CNSA", "2020-11-23", "completed", "Moon", "civil", "Sample return from Oceanus Procellarum"),
    ("Chang'e-6", "CNSA", "2024-05-03", "completed", "Moon", "civil", "First far-side sample return"),
    ("Chang'e-7", "CNSA", "2026-09", "planned", "Moon", "civil", "Lunar south pole resource survey"),
    ("Chang'e-8", "CNSA", "2028", "planned", "Moon", "civil", "ILRS resource utilization tech demo"),
    ("ILRS", "CNSA", "2035", "planned", "Moon", "civil", "International Lunar Research Station with Roscosmos"),
    # India lunar
    ("Chandrayaan-3", "ISRO", "2023-07-14", "completed", "Moon", "civil", "First south-pole soft landing; confirmed water ice signatures"),
    ("Chandrayaan-4", "ISRO", "2027", "planned", "Moon", "civil", "Lunar sample return"),
    # Mars
    ("Perseverance", "NASA", "2020-07-30", "active", "Mars", "civil", "Jezero Crater astrobiology rover with Ingenuity helicopter"),
    ("Mars Sample Return", "NASA/ESA", "2030", "planned", "Mars", "civil", "Retrieve Perseverance-cached samples"),
    ("Tianwen-1", "CNSA", "2020-07-23", "completed", "Mars", "civil", "First Chinese Mars orbiter+lander+rover"),
    ("Tianwen-3", "CNSA", "2028", "planned", "Mars", "civil", "Mars sample return"),
    # Commercial / satellite
    ("Starlink", "SpaceX", "2019-05-23", "active", "LEO", "commercial", "Megaconstellation, 6000+ satellites"),
    ("Project Kuiper", "Amazon", "2025-04", "active", "LEO", "commercial", "Amazon broadband constellation"),
    # Defense / cislunar
    ("Cislunar Highway Patrol", "USSF/AFRL", "2025-03", "active", "Cislunar", "defense", "USSF cislunar SDA tech demo"),
]

# Capability taxonomy seed (categories from config.yaml's capability_seed_tags).
SEED_CAPABILITIES: list[tuple[str, str, str]] = [
    ("PSR perception", "autonomy", "Computer vision under permanently shadowed region lighting"),
    ("cryo gripper", "robotics", "Grippers rated for -240°C operation in vacuum"),
    ("regolith excavation", "ISRU", "Mining and handling of lunar/Martian regolith"),
    ("in-orbit servicing", "operations", "Satellite refueling, repair, life extension"),
    ("satellite servicing", "operations", "On-orbit maintenance and life extension of satellites"),
    ("space domain awareness", "defense", "Tracking of objects, threats, and activity in space"),
    ("rendezvous and proximity operations", "autonomy", "Autonomous spacecraft approach and station-keeping"),
    ("ISRU electrolysis", "ISRU", "Electrolysis of lunar/Martian water into LH2 + LOX"),
    ("in-space manufacturing", "manufacturing", "Production of structures/materials in microgravity"),
    ("optical inter-satellite link", "comms", "Free-space optical links between satellites"),
    ("deep-space optical comms", "comms", "DSOC-class lasercom for outer-planet missions"),
    ("propellant depot", "infrastructure", "Cryogenic propellant storage and transfer in space"),
    ("asteroid prospecting", "ISRU", "Autonomous evaluation of asteroid resource composition"),
    ("lunar lander", "transportation", "Cargo or crewed lander for lunar surface"),
    ("lunar rover", "robotics", "Surface mobility platform for the Moon"),
    ("free-flyer", "robotics", "Microgravity-rated autonomous spacecraft (Astrobee-class)"),
    ("fission surface power", "power", "Surface nuclear reactor for off-world bases (NASA FSP)"),
    ("RTG", "power", "Radioisotope thermoelectric generator"),
    ("TRISO fuel", "power", "Tri-structural isotropic fuel for microreactors"),
    ("hopper", "robotics", "Spring/thruster-based jumping locomotion for low-g"),
    ("tendon-driven climbing", "robotics", "ReachBot-class extendable-boom robotics"),
    ("gecko adhesive", "robotics", "Dry van-der-Waals adhesion grippers (vacuum-rated)"),
    ("tethered rover", "robotics", "Cable-anchored rappel rover for crater descent"),
    ("VLA model space-adapted", "autonomy", "Vision-Language-Action models for unstructured space ops"),
]


def _upsert_org(conn: sqlite3.Connection, name: str, category: str, country: str | None = None) -> int:
    cur = conn.execute("SELECT id FROM orgs WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        conn.execute("UPDATE orgs SET category = ?, country = COALESCE(?, country) WHERE id = ?", (category, country, row[0]))
        return row[0]
    cur = conn.execute(
        "INSERT INTO orgs (canonical_name, category, country) VALUES (?, ?, ?)",
        (name, category, country),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_mission(conn: sqlite3.Connection, name: str, operator: str, launch_date: str | None,
                    status: str, destination: str, domain: str, summary: str) -> int:
    operator_id = _upsert_org(conn, operator, "agency" if operator in ("NASA", "ESA", "JAXA", "ISRO", "CNSA", "Roscosmos") else "company")
    cur = conn.execute("SELECT id FROM missions WHERE canonical_name = ?", (name,))
    row = cur.fetchone()
    if row:
        conn.execute(
            "UPDATE missions SET operator_org_id=?, launch_date=?, status=?, destination=?, domain=?, summary=? WHERE id=?",
            (operator_id, launch_date, status, destination, domain, summary, row[0]),
        )
        return row[0]
    cur = conn.execute(
        "INSERT INTO missions (canonical_name, operator_org_id, launch_date, status, destination, domain, summary) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (name, operator_id, launch_date, status, destination, domain, summary),
    )
    return cur.lastrowid  # type: ignore[return-value]


def _upsert_capability(conn: sqlite3.Connection, tag: str, category: str, description: str) -> int:
    cur = conn.execute("SELECT id FROM capabilities WHERE tag = ?", (tag,))
    row = cur.fetchone()
    if row:
        conn.execute("UPDATE capabilities SET category=?, description=? WHERE id=?", (category, description, row[0]))
        return row[0]
    cur = conn.execute("INSERT INTO capabilities (tag, category, description) VALUES (?, ?, ?)",
                       (tag, category, description))
    return cur.lastrowid  # type: ignore[return-value]


def ingest() -> dict[str, int]:
    """Seed canonical entities from config.yaml + this module's curated lists."""
    config = yaml.safe_load(CONFIG_PATH.read_text())
    stats = {"orgs": 0, "missions": 0, "capabilities": 0}

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")  # wait up to 60s if another writer holds the lock

    # Orgs from config.yaml company_seed
    for category_group, names in config.get("company_seed", {}).items():
        # Map category groups to canonical org categories.
        category = {
            "primes": "prime",
            "launch": "company",
            "lunar": "startup",
            "defense_autonomy": "startup",
            "satcom": "company",
            "servicing": "startup",
            "isru": "startup",
            "agencies": "agency",
            "defense": "agency",
        }.get(category_group, "company")
        for name in names:
            # Strip parenthetical disambiguators (e.g., "Starlink (SpaceX)" -> "Starlink").
            clean = name.split("(")[0].strip()
            _upsert_org(conn, clean, category)
            stats["orgs"] += 1

    # Missions
    for m in SEED_MISSIONS:
        _upsert_mission(conn, *m)
        stats["missions"] += 1

    # Capabilities
    for c in SEED_CAPABILITIES:
        _upsert_capability(conn, *c)
        stats["capabilities"] += 1

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("seed.last_run", json.dumps(stats)),
    )
    conn.commit()
    conn.close()
    return stats


if __name__ == "__main__":
    result = ingest()
    print(json.dumps(result, indent=2), file=sys.stderr)
