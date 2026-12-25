import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from psycopg import sql

from shared.migrate import apply_migrations, split_sql


def test_split_sql_handles_comments_strings_and_dollar_quotes() -> None:
    script = """
    -- leading comment
    SELECT 1;
    SELECT 'a;b';
    SELECT $$ semi; here $$;
    /* block ; comment */
    SELECT $tag$semi;colon$tag$
    """
    assert split_sql(script) == [
        "SELECT 1",
        "SELECT 'a;b'",
        "SELECT $$ semi; here $$",
        "SELECT $tag$semi;colon$tag$",
    ]


def test_split_sql_keeps_placeholder_dollars() -> None:
    assert split_sql("SELECT $1;") == ["SELECT $1"]


def test_empty_and_comment_scripts_have_no_statements() -> None:
    assert split_sql("") == []
    assert split_sql("-- nothing to do\n") == []


def _with_database(url: str, name: str) -> str:
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


@pytest.fixture()
def database_url() -> Iterator[str]:
    base = os.environ.get("DATABASE_URL", "")
    if not base:
        pytest.skip("DATABASE_URL is not set")
    name = "tomato_test_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    try:
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


def test_empty_migration_applies_once(database_url: str, tmp_path: Path) -> None:
    (tmp_path / "0001_empty.sql").write_text("-- phase 0\n", encoding="utf-8")
    first = apply_migrations(database_url, tmp_path)
    second = apply_migrations(database_url, tmp_path)
    assert first == ["0001_empty.sql"]
    assert second == []
    with psycopg.connect(database_url) as conn:
        rows = conn.execute("SELECT version FROM schema_migrations ORDER BY version").fetchall()
    assert rows == [("0001_empty.sql",)]


def test_failed_migration_rolls_back(database_url: str, tmp_path: Path) -> None:
    (tmp_path / "0001_ok.sql").write_text(
        "CREATE TABLE phase0_probe (id int);\n",
        encoding="utf-8",
    )
    (tmp_path / "0002_bad.sql").write_text("NOT VALID SQL;\n", encoding="utf-8")
    with pytest.raises(psycopg.Error):
        apply_migrations(database_url, tmp_path)
    with psycopg.connect(database_url) as conn:
        probe = conn.execute("SELECT to_regclass('public.phase0_probe')").fetchone()
        recorded = conn.execute("SELECT to_regclass('public.schema_migrations')").fetchone()
    assert probe == (None,)
    assert recorded == (None,)
