"""Apply SQL files in migrations/ in order.

Pending files run in one transaction, so a bad file does not leave a partial
schema. CREATE INDEX CONCURRENTLY cannot live in these files.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import psycopg

log = logging.getLogger("tomato.migrate")

# Stable lock id so two processes do not apply the same file at once.
_LOCK_ID = 746001


def migrations_dir() -> Path:
    override = os.environ.get("MIGRATIONS_DIR")
    if override:
        return Path(override)
    return Path(__file__).resolve().parent.parent / "migrations"


def split_sql(script: str) -> list[str]:
    """Split a script on semicolons that are not inside strings or comments."""
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(script)
    while i < n:
        ch = script[i]
        nxt = script[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and script[i] != "\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (script[i] == "*" and script[i + 1] == "/"):
                i += 1
            i = min(i + 2, n)
            continue
        if ch == "'":
            buf.append(ch)
            i += 1
            while i < n:
                buf.append(script[i])
                if script[i] == "'":
                    if i + 1 < n and script[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "$":
            j = i + 1
            while j < n and (script[j].isalnum() or script[j] == "_"):
                j += 1
            if j < n and script[j] == "$":
                tag = script[i : j + 1]
                end = script.find(tag, j + 1)
                if end == -1:
                    buf.append(script[i:])
                    break
                buf.append(script[i : end + len(tag)])
                i = end + len(tag)
                continue
        if ch == ";":
            text = "".join(buf).strip()
            if text:
                statements.append(text)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def apply_migrations(
    database_url: str | None = None,
    directory: Path | None = None,
) -> list[str]:
    """Apply unrecorded SQL files. Returns the filenames applied this call."""
    database_url = database_url or os.environ["DATABASE_URL"]
    directory = directory or migrations_dir()
    if not directory.is_dir():
        raise FileNotFoundError(f"migrations directory not found: {directory}")

    applied: list[str] = []
    with psycopg.connect(database_url, connect_timeout=5) as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK_ID,)).fetchone()
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version text PRIMARY KEY,
                    applied_at timestamptz NOT NULL DEFAULT now()
                )
                """
            )
            done = {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}
            for path in sorted(directory.glob("*.sql")):
                if path.name in done:
                    continue
                script = path.read_text(encoding="utf-8-sig")
                for statement in split_sql(script):
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (path.name,),
                )
                applied.append(path.name)

    if applied:
        log.info("applied migrations: %s", ", ".join(applied))
    else:
        log.info("migrations up to date")
    return applied
