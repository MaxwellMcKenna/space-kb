"""kb CLI — search/sql/stats/build for the space-kb.

Mirrors ai-trajectory-kb's `kb` command surface.

Subcommands:
    kb search "<query>"     — FTS5 search across all kinds
    kb sql "<sql>"          — raw SQL passthrough
    kb stats                — corpus stats
    kb schema               — print schema
    kb build                — rebuild FTS index from canonical tables
    kb ingest <source>      — run a source ingester (techport | sbir)
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "kb.sqlite"


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def cmd_search(args: argparse.Namespace) -> int:
    sql = (
        "SELECT kind, title, date, substr(body, 1, 200) AS snippet "
        "FROM fts_docs WHERE fts_docs MATCH ? "
        + (f"AND kind = '{args.kind}' " if args.kind else "")
        + "ORDER BY rank LIMIT ?"
    )
    rows = _conn().execute(sql, (args.query, args.limit)).fetchall()
    for r in rows:
        print(f"[{r['kind']:<10}] {r['date'] or '----':<10}  {r['title']}")
        if args.verbose:
            print(f"    {r['snippet']}")
    print(f"\n({len(rows)} results)", file=sys.stderr)
    return 0


def cmd_sql(args: argparse.Namespace) -> int:
    conn = _conn()
    cur = conn.execute(args.sql)
    rows = cur.fetchall()
    if not rows:
        print("(no rows)", file=sys.stderr)
        return 0
    cols = rows[0].keys()
    print(" | ".join(cols))
    print("-" * 80)
    for r in rows:
        print(" | ".join(str(r[c]) if r[c] is not None else "" for c in cols))
    print(f"\n({len(rows)} rows)", file=sys.stderr)
    return 0


def cmd_stats(_: argparse.Namespace) -> int:
    conn = _conn()
    tables = [
        "orgs", "missions", "spacecraft", "instruments", "contracts",
        "people", "papers", "regulations", "capabilities", "sources", "provenance",
    ]
    print(f"{'table':<14} count")
    print("-" * 30)
    for t in tables:
        n = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        print(f"{t:<14} {n:>8,}")
    n = conn.execute("SELECT COUNT(*) FROM fts_docs").fetchone()[0]
    print(f"{'fts_docs':<14} {n:>8,}")
    print()
    for k, v in conn.execute("SELECT key, value FROM meta").fetchall():
        print(f"  {k}: {v}")
    return 0


def cmd_schema(_: argparse.Namespace) -> int:
    rows = _conn().execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
        "AND name NOT LIKE 'fts_docs_%' ORDER BY name"
    ).fetchall()
    for r in rows:
        print(f"\n-- {r['name']}\n{r['sql']};")
    return 0


def cmd_build(_: argparse.Namespace) -> int:
    from ingest.index import rebuild
    conn = sqlite3.connect(DB_PATH)
    stats = rebuild(conn)
    conn.close()
    print(json.dumps(stats, indent=2))
    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    if args.source == "techport":
        from sources.nasa_techport import ingest
        result = ingest(limit=args.limit)
    elif args.source == "sbir":
        from sources.sbir_gov import ingest  # type: ignore[no-redef]
        result = ingest(limit=args.limit)
    else:
        print(f"unknown source: {args.source}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="kb", description="space-kb CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("search", help="FTS5 search")
    p.add_argument("query")
    p.add_argument("--kind", help="filter to a doc kind")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("-v", "--verbose", action="store_true")
    p.set_defaults(func=cmd_search)

    p = sub.add_parser("sql", help="raw SQL")
    p.add_argument("sql")
    p.set_defaults(func=cmd_sql)

    p = sub.add_parser("stats", help="corpus stats")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("schema", help="print schema")
    p.set_defaults(func=cmd_schema)

    p = sub.add_parser("build", help="rebuild FTS index")
    p.set_defaults(func=cmd_build)

    p = sub.add_parser("ingest", help="run a source ingester")
    p.add_argument("source", choices=["techport", "sbir"])
    p.add_argument("--limit", type=int, default=None)
    p.set_defaults(func=cmd_ingest)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
