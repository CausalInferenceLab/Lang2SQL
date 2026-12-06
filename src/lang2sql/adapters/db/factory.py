"""build_explorer — turn a connection string into the right ExplorerPort.

The setup workflow (or an environment variable) supplies one URL and this
factory routes it. Cloudflare D1 has its own HTTP adapter; everything else with
a normal SQLAlchemy URL goes through the generic SQLAlchemy explorer.

    d1://<account_id>/<database_id>      → D1Explorer        (token from env)
    postgresql+psycopg://user:…/db       → SqlAlchemyExplorer
    bigquery://project/dataset           → SqlAlchemyExplorer
    snowflake://user:…@account/db        → SqlAlchemyExplorer
    mysql+pymysql://…  /  duckdb:///…    → SqlAlchemyExplorer
"""

from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import urlsplit

from ...core.ports.explorer import ExplorerPort
from .d1_explorer import D1Explorer
from .sqlalchemy_explorer import SqlAlchemyExplorer


def build_explorer(
    connection: str,
    *,
    schema: str | None = None,
    extras: dict | None = None,
    allow_write: bool = False,
) -> ExplorerPort:
    """Route a connection string to the matching explorer adapter.

    ``schema`` is forwarded to the SQLAlchemy explorer (ignored by D1, which is
    schema-less SQLite). ``extras`` carries per-adapter secrets that don't
    belong in the URL — currently ``d1_token`` for the D1 HTTP API. Raises
    ``ValueError`` on an empty/unparseable string.
    """
    connection = canonicalize_connection(connection)
    if not connection:
        raise ValueError("empty connection string")

    scheme = urlsplit(connection).scheme.lower()
    if not scheme:
        raise ValueError(f"connection string has no scheme: {connection!r}")

    extras = extras or {}

    if scheme == "d1":
        parts = urlsplit(connection)
        account_id = parts.netloc
        database_id = parts.path.lstrip("/")
        if not account_id or not database_id:
            raise ValueError("d1 URL must be d1://<account_id>/<database_id>")
        return D1Explorer(
            account_id=account_id,
            database_id=database_id,
            token=extras.get("d1_token"),
        )

    # Normalize bare postgresql:// → postgresql+psycopg:// (psycopg3 is installed).
    if scheme == "postgresql":
        connection = "postgresql+psycopg" + connection[len("postgresql") :]

    if scheme == "oracle":
        connection = "oracle+oracledb" + connection[len("oracle") :]

    # Anything else is assumed to be a SQLAlchemy URL (driver loaded lazily).
    return SqlAlchemyExplorer(connection, schema=schema, allow_write=allow_write)


def canonicalize_connection(connection: str) -> str:
    """Freeze relative file-backed URLs before identity or execution uses them."""

    value = connection.strip()
    if not value:
        return ""
    scheme = urlsplit(value).scheme.lower()
    if scheme == "postgresql":
        value = "postgresql+psycopg" + value[len("postgresql") :]
        scheme = "postgresql+psycopg"
    if scheme.split("+", 1)[0] not in {"sqlite", "duckdb"}:
        return value
    from sqlalchemy.engine import make_url

    url = make_url(value)
    database = url.database
    if not database or database == ":memory:":
        return url.render_as_string(hide_password=False)
    path = Path(database).expanduser()
    if not path.is_absolute():
        path = path.resolve(strict=False)
    return url.set(database=str(path)).render_as_string(hide_password=False)


def explorer_from_env(*, allow_write: bool = False) -> ExplorerPort | None:
    """Build an explorer from environment, or ``None`` if nothing is configured.

    Precedence: an explicit ``LANG2SQL_DB_URL`` wins; otherwise a pair of
    ``CLOUDFLARE_D1_ACCOUNT_ID`` + ``CLOUDFLARE_D1_DATABASE_ID`` selects D1.
    """
    url = os.environ.get("LANG2SQL_DB_URL")
    if url:
        schema = os.environ.get("LANG2SQL_DB_SCHEMA") or None
        return build_explorer(url, schema=schema, allow_write=allow_write)

    account = os.environ.get("CLOUDFLARE_D1_ACCOUNT_ID")
    database = os.environ.get("CLOUDFLARE_D1_DATABASE_ID")
    if account and database:
        return build_explorer(f"d1://{account}/{database}")

    return None
