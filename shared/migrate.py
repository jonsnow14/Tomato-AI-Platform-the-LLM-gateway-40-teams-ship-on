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
    """Return the directory of *.sql files. MIGRATIONS_DIR overrides the repo migrations/
    folder. An empty value does not override.

    Used by: apply_migrations when the caller does not pass a directory. Tests pass tmp_path
    instead and do not use this default.
    Changing this: points startup at the wrong SQL files, or at none. Processes call apply_migrations
    with the default before they listen.
    Test: `uv run pytest tests/test_migrate.py`.
    """
    override = os.environ.get("MIGRATIONS_DIR")
    if override:
        return Path(override)
    return Path(__file__).resolve().parent.parent / "migrations"


def split_sql(script: str) -> list[str]:
    """Split a SQL script on semicolons that are outside comments, quotes, and dollar
    quotes. Placeholders such as $1 stay intact.

    Used by: apply_migrations for every pending file, and tests/test_migrate.py for the splitter
    cases.
    Changing this: breaks migration apply. A split inside a string runs a partial statement, and
    dropping a real semicolon glues two statements into one.
    Test: `uv run pytest tests/test_migrate.py::test_split_sql_handles_comments_strings_and_dollar_quotes tests/test_migrate.py::test_split_sql_keeps_placeholder_dollars tests/test_migrate.py::test_empty_and_comment_scripts_have_no_statements`.
    """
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
    """Apply each unrecorded *.sql file in order, in one transaction, under advisory lock
    746001. Return the filenames applied this call.

    Used by: serve, idle_until_signal, and worker.main at startup, and the database fixtures in
    tests/test_migrate.py, tests/test_gateway_contract.py, and tests/test_routing.py.
    Changing this: changes the schema every process sees. A failed file rolls the whole transaction
    back, including schema_migrations. CREATE INDEX CONCURRENTLY cannot live in these
    files.
    Test: `uv run pytest tests/test_migrate.py::test_empty_migration_applies_once tests/test_migrate.py::test_failed_migration_rolls_back`.
    """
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
