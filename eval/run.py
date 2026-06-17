"""FTS5 recall eval harness.

Runs queries.yaml against fts_docs and reports per-query recall + overall %.
The point is to catch regressions when a new ingester lands or when the FTS
config changes.

Usage:
    uv run python -m eval.run

Mirrors ai-trajectory-kb's eval pattern.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import yaml

KB_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = KB_ROOT / "data" / "kb.sqlite"
QUERIES_PATH = KB_ROOT / "eval" / "queries.yaml"
TOP_N = 20


def _search(conn: sqlite3.Connection, query: str, kind: str | None) -> list[tuple[str, str]]:
    # FTS5 treats apostrophes inside unquoted terms as syntax. Quote any term
    # containing one. Simple rule: if the whole query has an apostrophe but no
    # double quotes already, wrap as a phrase.
    # FTS5 tokenizer treats apostrophes, hyphens, and other punctuation specially.
    # Strategy: quote any whitespace-separated term containing ' or - that isn't
    # already a boolean operator or already quoted.
    BOOLEAN_OPS = {"AND", "OR", "NOT", "NEAR"}
    parts = []
    for token in query.split():
        if token in BOOLEAN_OPS or token.startswith('"'):
            parts.append(token)
        elif "'" in token or "-" in token:
            parts.append(f'"{token}"')
        else:
            parts.append(token)
    safe = " ".join(parts)

    sql = "SELECT kind, title FROM fts_docs WHERE fts_docs MATCH ?"
    args: list[object] = [safe]
    if kind:
        sql += " AND kind = ?"
        args.append(kind)
    sql += " ORDER BY rank LIMIT ?"
    args.append(TOP_N)
    try:
        return [(r[0], r[1]) for r in conn.execute(sql, args).fetchall()]
    except sqlite3.OperationalError as exc:
        print(f"  [fts error on '{query}': {exc}]", file=sys.stderr)
        return []


def run() -> int:
    queries = yaml.safe_load(QUERIES_PATH.read_text()).get("queries", [])
    conn = sqlite3.connect(DB_PATH)

    total_expected = 0
    total_found = 0
    print(f"{'query':<50}  {'recall':>10}")
    print("-" * 70)
    for q in queries:
        query_str = q["q"]
        kind = q.get("kind")
        expects = q.get("expects", [])
        results = _search(conn, query_str, kind)
        result_titles = [t for _, t in results]
        hits = sum(
            1 for e in expects
            if any(e.lower() in t.lower() for t in result_titles)
        )
        total_expected += len(expects)
        total_found += hits
        recall = hits / len(expects) if expects else 0.0
        marker = "OK " if recall >= 1.0 else "PARTIAL" if recall > 0 else "FAIL"
        label = f"{kind+' / ' if kind else ''}{query_str}"
        print(f"{label[:48]:<50}  {hits}/{len(expects)}  {recall:>5.0%}  [{marker}]")

    print("-" * 70)
    overall = total_found / total_expected if total_expected else 0.0
    print(f"{'OVERALL':<50}  {total_found}/{total_expected}  {overall:>5.0%}")
    conn.close()
    return 0 if overall >= 0.5 else 1


if __name__ == "__main__":
    raise SystemExit(run())
