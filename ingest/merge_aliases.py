"""Entity-resolution alias merge.

USAspending returns SAM-registered legal names in ALL CAPS ("SPACE EXPLORATION
TECHNOLOGIES CORP"); TechPort uses center names; the brand is "SpaceX". This module
reads structure/aliases.yaml and merges all alias org rows into their canonical org,
repointing contracts and provenance, then recording the alias in the aliases table.

This is the moat work: without it, "SpaceX" appears as 4 different orgs and no query
sees the full picture. Same lesson as ai-trajectory-kb — curate the entity resolution,
don't rely on fuzzy match alone.

Run AFTER ingest, BEFORE capability tagging (so capability links attach to the merged
canonical org, not a soon-to-be-deleted duplicate).
"""

from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path

import yaml

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
ALIASES_PATH = KB_ROOT / "structure" / "aliases.yaml"


# Legal-entity suffixes that vary freely across sources ("Corp." / "Corporation" /
# "Inc" / "LLC") and must not block a match. Stripped, not mapped, so all forms collapse.
# Deliberately EXCLUDES "company"/"co"/"holdings": those are brand-significant (e.g.
# "Air Company" is a distinct firm, not "Air") and stripping them collapsed unrelated
# orgs onto bare acronyms. Only unambiguous legal-form tokens belong here.
_LEGAL_SUFFIX = re.compile(
    r"\b(?:corporation|corp|incorporated|inc|llc|l\.?l\.?c|ltd|limited|"
    r"lp|llp|plc|gmbh|ag|nv|bv|spa|srl|pty)\b",
    re.IGNORECASE,
)


def _normalize(name: str) -> str:
    """Normalize an org name to a match key.

    Exact case-fold equality was too brittle: 'SPACE EXPLORATION TECHNOLOGIES CORP.'
    (trailing period), 'Space Exploration Technologies Corporation' (full suffix), and
    the curated alias 'Space Exploration Technologies' all denote one entity but never
    matched. Normalization collapses them: lowercase, drop parenthetical facility tags
    ('(Seattle)'), strip legal suffixes, reduce to alnum tokens. Bounded to the curated
    alias/canonical set in merge(), so this resolves known entities — it is NOT global
    fuzzy clustering and will not silently fuse unrelated orgs.
    """
    n = (name or "").lower()
    n = re.sub(r"\([^)]*\)", " ", n)        # parenthetical facility tags
    n = _LEGAL_SUFFIX.sub(" ", n)           # legal-entity suffixes
    n = re.sub(r"[^a-z0-9]+", " ", n)       # punctuation/symbols -> space
    return re.sub(r"\s+", " ", n).strip()


def _build_norm_index(conn: sqlite3.Connection) -> dict[str, list[int]]:
    """Map normalized-name -> [org ids]. Built once; lookups are O(1) per key."""
    idx: dict[str, list[int]] = {}
    for oid, name in conn.execute("SELECT id, canonical_name FROM orgs").fetchall():
        idx.setdefault(_normalize(name), []).append(oid)
    return idx


def _ensure_canonical(conn: sqlite3.Connection, name: str,
                      norm_index: dict[str, list[int]]) -> int:
    ids = norm_index.get(_normalize(name), [])
    if ids:
        return ids[0]
    cur = conn.execute("INSERT INTO orgs (canonical_name, category) VALUES (?, ?)", (name, "company"))
    new_id = cur.lastrowid  # type: ignore[assignment]
    norm_index.setdefault(_normalize(name), []).append(new_id)
    return new_id  # type: ignore[return-value]


def _org_fk_columns(conn: sqlite3.Connection) -> list[tuple[str, str]]:
    """Discover every (table, column) that has a FOREIGN KEY referencing orgs.

    Schema-driven so a new table that references orgs (e.g. the day we added
    spacecraft/missions/people) is repointed automatically — otherwise a forgotten
    repoint leaves a dangling reference and DELETE orgs fails the FK constraint.
    """
    cols: list[tuple[str, str]] = []
    tables = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'"
    ).fetchall()]
    for table in tables:
        for fk in conn.execute(f"PRAGMA foreign_key_list({table})").fetchall():
            # PRAGMA foreign_key_list columns: id, seq, table, from, to, ...
            if fk[2] == "orgs":
                cols.append((table, fk[3]))
    return cols


def _merge_org(conn: sqlite3.Connection, keep_id: int, drop_id: int,
               fk_columns: list[tuple[str, str]]) -> None:
    """Repoint all references from drop_id to keep_id, then delete drop_id."""
    if keep_id == drop_id:
        return
    # Repoint every FK column that references orgs (contracts, missions, spacecraft,
    # people, org_capabilities, instruments, regulations — discovered from the schema).
    for table, column in fk_columns:
        # OR IGNORE: a table with a UNIQUE constraint involving the org column
        # (org_capabilities UNIQUE(org_id, capability_id)) collides when the canonical
        # org already holds the equivalent row. Repoint what moves cleanly, then drop the
        # leftovers still pointing at drop_id — by definition redundant duplicate links.
        # Tables with no such constraint never collide, so the DELETE is a no-op there.
        conn.execute(f"UPDATE OR IGNORE {table} SET {column} = ? WHERE {column} = ?", (keep_id, drop_id))
        conn.execute(f"DELETE FROM {table} WHERE {column} = ?", (drop_id,))
    # Repoint provenance rows that point at the org entity (polymorphic, not a real FK).
    conn.execute(
        "UPDATE provenance SET entity_id = ? WHERE entity_table = 'orgs' AND entity_id = ?",
        (keep_id, drop_id),
    )
    # If the canonical org lacks a wikidata_qid but the dropped one has it, inherit.
    drop_qid = conn.execute("SELECT wikidata_qid FROM orgs WHERE id = ?", (drop_id,)).fetchone()
    if drop_qid and drop_qid[0]:
        keep_qid = conn.execute("SELECT wikidata_qid FROM orgs WHERE id = ?", (keep_id,)).fetchone()
        if not (keep_qid and keep_qid[0]):
            conn.execute("UPDATE orgs SET wikidata_qid = ? WHERE id = ?", (drop_qid[0], keep_id))
    # Delete the duplicate
    conn.execute("DELETE FROM orgs WHERE id = ?", (drop_id,))


def merge(conn: sqlite3.Connection) -> dict[str, int]:
    aliases = yaml.safe_load(ALIASES_PATH.read_text())
    stats = {"canonical_orgs": 0, "merged": 0, "aliases_recorded": 0}

    fk_columns = _org_fk_columns(conn)
    norm_index = _build_norm_index(conn)

    org_aliases = aliases.get("orgs", {})
    for canonical_name, alias_list in org_aliases.items():
        keep_id = _ensure_canonical(conn, canonical_name, norm_index)
        stats["canonical_orgs"] += 1

        for alias in alias_list:
            # Record the alias for future lookups.
            try:
                conn.execute(
                    "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) "
                    "VALUES ('orgs', ?, ?, ?)",
                    (keep_id, alias, "manual"),
                )
                stats["aliases_recorded"] += 1
            except sqlite3.IntegrityError:
                pass

        # Merge every org whose normalized name matches the canonical name OR any alias.
        # Including the canonical name absorbs facility/suffix variants of the brand itself
        # (e.g. "SpaceX (Seattle)" -> "SpaceX). Dedup keys so we don't re-scan the same set.
        match_keys = {_normalize(canonical_name)} | {_normalize(a) for a in alias_list}
        for key in match_keys:
            for dup_id in list(norm_index.get(key, [])):
                if dup_id != keep_id:
                    _merge_org(conn, keep_id, dup_id, fk_columns)
                    stats["merged"] += 1

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("merge_aliases.last_run", json.dumps(stats)),
    )
    conn.commit()
    return stats


def _prettiest_name(names: list[str]) -> str:
    """Pick the best display name in a cluster: prefer a form with lowercase letters
    (SBIR serves SAM legal names in ALL CAPS — the brand form is nicer), then shortest,
    then alphabetical. Tie-broken deterministically so runs are reproducible."""
    return sorted(names, key=lambda n: (0 if any(c.islower() for c in n) else 1, len(n), n))[0]


def auto_merge(conn: sqlite3.Connection, log_path: Path) -> dict[str, int]:
    """Cluster ALL orgs by normalized name and merge each cluster into its best-connected
    member. This generalizes the curated alias merge to the whole table: SBIR uppercase
    legal names, trailing-period / suffix / facility variants all collapse. Conservative —
    it merges only on normalized-EXACT equality (not fuzzy), so blast radius is bounded;
    every merge is written to log_path for review and is reversible from the snapshot.

    Canonical pick per cluster: Wikidata-anchored row first, then most contract $, then
    most contracts, then lowest id. The keeper is renamed to the prettiest variant.
    """
    from collections import defaultdict

    fk_columns = _org_fk_columns(conn)

    # Precompute per-org contract connectivity in one pass (avoids N subqueries).
    conn_stats: dict[int, tuple[int, float]] = {}
    for oid, n, total in conn.execute(
        "SELECT recipient_org_id, count(*), coalesce(sum(amount_usd), 0) "
        "FROM contracts WHERE recipient_org_id IS NOT NULL GROUP BY recipient_org_id"
    ).fetchall():
        conn_stats[oid] = (n, total)

    clusters: dict[str, list[tuple[int, str, str | None]]] = defaultdict(list)
    for oid, name, qid in conn.execute("SELECT id, canonical_name, wikidata_qid FROM orgs").fetchall():
        key = _normalize(name)
        if key:
            clusters[key].append((oid, name, qid))

    stats = {"clusters": 0, "merged": 0, "skipped_short": 0}
    log_lines: list[str] = []
    skip_lines: list[str] = []
    for key, members in sorted(clusters.items()):
        if len(members) < 2:
            continue
        # Acronym guard: a bare short token (no space, <5 chars) like "air"/"ics"/"ares"
        # collides too easily across unrelated firms once suffixes are stripped. Leave
        # these for manual curation rather than risk a false fuse.
        if " " not in key and len(key) < 5:
            stats["skipped_short"] += len(members) - 1
            skip_lines.append(f"[{key}] SKIP " + " | ".join(f"{m[0]}:{m[1]!r}" for m in members))
            continue
        stats["clusters"] += 1
        # Score: (has wikidata, total $, #contracts, prefer lower id) — highest wins.
        def score(m: tuple[int, str, str | None]) -> tuple:
            n, total = conn_stats.get(m[0], (0, 0.0))
            return (1 if m[2] else 0, total, n, -m[0])
        ranked = sorted(members, key=score, reverse=True)
        keep_id, keep_name, _ = ranked[0]
        names = [m[1] for m in members]
        drops = [m for m in ranked[1:]]

        log_lines.append(
            f"[{key}] KEEP {keep_id} <= " + " | ".join(f"{m[0]}:{m[1]!r}" for m in drops)
        )
        for oid, name, _ in drops:
            conn.execute(
                "INSERT OR IGNORE INTO aliases (entity_table, entity_id, alias, alias_type) "
                "VALUES ('orgs', ?, ?, 'auto')",
                (keep_id, name),
            )
            _merge_org(conn, keep_id, oid, fk_columns)
            stats["merged"] += 1

        # Rename keeper to the prettiest variant (safe: dups already deleted; name not unique).
        pretty = _prettiest_name(names)
        if pretty != keep_name:
            conn.execute("UPDATE orgs SET canonical_name = ? WHERE id = ?", (pretty, keep_id))

    log_path.write_text(
        "\n".join(log_lines)
        + "\n\n# ---- SKIPPED (short acronym keys, left for manual curation) ----\n"
        + "\n".join(skip_lines) + "\n"
    )
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value, updated_at) VALUES (?, ?, datetime('now'))",
        ("merge_aliases.auto_last_run", json.dumps(stats)),
    )
    conn.commit()
    return stats


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Entity-resolution alias merge")
    parser.add_argument("--auto", action="store_true",
                        help="After the curated merge, auto-merge ALL normalized-name "
                             "duplicate org clusters (logged to data/raw/auto_merge.log)")
    args = parser.parse_args()

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 60000")
    stats = merge(conn)
    print(json.dumps({"curated": stats}, indent=2), file=sys.stderr)
    if args.auto:
        auto_stats = auto_merge(conn, KB_ROOT / "data" / "raw" / "auto_merge.log")
        print(json.dumps({"auto": auto_stats}, indent=2), file=sys.stderr)
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
