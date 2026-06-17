"""Capability tagging — the "what does each org actually do" graph.

Scans contract titles + abstracts (and papers) for capability keywords, then links
the recipient org to the matched capability in org_capabilities, with the contract as
evidence. This turns unstructured award text into a structured capability graph —
the thing that powers "show me every org with demonstrated PSR-perception capability"
queries.

v0 uses keyword/synonym matching (deterministic, $0, fast). A later pass can use an
LLM for fuzzier extraction, but keyword matching gives high-precision anchors first —
same philosophy as ai-trajectory-kb (curate the spine before adding fuzzy recall).

Run after ingest + before the analytical queries depend on org_capabilities.
"""

from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "kb.sqlite"

# Synonym expansion per canonical capability tag. The tag itself is always included.
# Keys must match capabilities.tag exactly (seeded by sources/seed.py).
CAPABILITY_SYNONYMS: dict[str, list[str]] = {
    "PSR perception": ["permanently shadowed", "shadowed region perception", "dark crater vision", "low-light lunar"],
    "cryo gripper": ["cryogenic gripper", "cryo-rated gripper", "cold gripper"],
    "regolith excavation": ["regolith excavation", "regolith mining", "lunar excavation", "regolith handling", "regolith drilling"],
    "in-orbit servicing": ["in-orbit servicing", "on-orbit servicing", "orbital servicing", "OOS"],
    "satellite servicing": ["satellite servicing", "satellite refueling", "satellite life extension", "spacecraft servicing"],
    "space domain awareness": ["space domain awareness", "space situational awareness", "SDA", "space surveillance", "orbital tracking"],
    "rendezvous and proximity operations": ["rendezvous and proximity", "proximity operations", "RPO", "autonomous rendezvous", "docking"],
    "ISRU electrolysis": ["water electrolysis", "propellant production", "oxygen production", "ISRU", "in-situ resource"],
    "in-space manufacturing": ["in-space manufacturing", "on-orbit manufacturing", "in-space assembly", "orbital manufacturing", "additive manufacturing in space"],
    "optical inter-satellite link": ["optical inter-satellite", "inter-satellite link", "laser crosslink", "optical crosslink"],
    "deep-space optical comms": ["deep space optical", "deep-space lasercom", "DSOC", "optical communications"],
    "propellant depot": ["propellant depot", "propellant transfer", "cryogenic fluid management", "orbital refueling", "fuel depot"],
    "asteroid prospecting": ["asteroid prospecting", "asteroid mining", "asteroid resource", "near-earth object resource"],
    "lunar lander": ["lunar lander", "moon lander", "lunar descent", "CLPS lander"],
    "lunar rover": ["lunar rover", "moon rover", "lunar surface mobility", "pressurized rover"],
    "free-flyer": ["free-flyer", "free-flying robot", "Astrobee", "intravehicular robot"],
    "fission surface power": ["fission surface power", "surface nuclear power", "lunar reactor", "FSP", "kilopower"],
    "RTG": ["radioisotope thermoelectric", "RTG", "radioisotope power"],
    "TRISO fuel": ["TRISO", "tri-structural isotropic", "accident-tolerant fuel"],
    "hopper": ["hopping robot", "ballistic hopper", "jumping robot", "hopper spacecraft"],
    "tendon-driven climbing": ["tendon-driven", "tendon-actuated", "extendable boom robot", "ReachBot", "climbing manipulator"],
    "gecko adhesive": ["gecko adhesive", "dry adhesive", "van der waals gripper", "microspine"],
    "tethered rover": ["tethered rover", "rappelling rover", "cable-anchored", "crater descent"],
    "VLA model space-adapted": ["vision-language-action", "VLA model", "foundation model for robotics", "robot policy learning"],
}


def _compile_patterns() -> dict[str, re.Pattern]:
    """Build one case-insensitive regex per capability that matches any synonym."""
    patterns = {}
    for tag, synonyms in CAPABILITY_SYNONYMS.items():
        terms = [re.escape(tag)] + [re.escape(s) for s in synonyms]
        # Word-boundary-ish: allow the term anywhere but not as a substring of a longer word
        # for short acronyms (SDA, RTG, OOS, RPO, FSP). For multi-word terms, plain search is fine.
        alternation = "|".join(terms)
        patterns[tag] = re.compile(rf"(?<![A-Za-z])(?:{alternation})(?![A-Za-z])", re.IGNORECASE)
    return patterns


def tag(conn: sqlite3.Connection) -> dict[str, int]:
    """Scan contracts + papers, link orgs to capabilities via org_capabilities."""
    patterns = _compile_patterns()

    # Map capability tag -> capabilities.id
    cap_ids = {row[1]: row[0] for row in conn.execute("SELECT id, tag FROM capabilities").fetchall()}

    stats = {"contracts_scanned": 0, "links_created": 0, "capability_hits": 0}

    # Clear prior auto-generated links (idempotent re-runs).
    conn.execute("DELETE FROM org_capabilities")

    # Scan contracts with a known recipient org.
    rows = conn.execute(
        "SELECT id, recipient_org_id, title, abstract FROM contracts WHERE recipient_org_id IS NOT NULL"
    ).fetchall()

    # (org_id, capability_id) -> hit count, to compute confidence
    link_counts: dict[tuple[int, int], int] = {}

    for contract_id, org_id, title, abstract in rows:
        stats["contracts_scanned"] += 1
        text = f"{title or ''} {abstract or ''}"
        for cap_tag, pattern in patterns.items():
            if pattern.search(text):
                stats["capability_hits"] += 1
                key = (org_id, cap_ids[cap_tag])
                link_counts[key] = link_counts.get(key, 0) + 1

    # Insert aggregated links with confidence = min(1.0, hits/3).
    for (org_id, cap_id), hits in link_counts.items():
        confidence = min(1.0, hits / 3.0)
        conn.execute(
            "INSERT OR REPLACE INTO org_capabilities (org_id, capability_id, confidence) VALUES (?, ?, ?)",
            (org_id, cap_id, confidence),
        )
        stats["links_created"] += 1

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("capability_tag.last_run", json.dumps(stats)),
    )
    conn.commit()
    return stats


def main() -> int:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA busy_timeout = 60000")
    stats = tag(conn)
    conn.close()
    print(json.dumps(stats, indent=2), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
