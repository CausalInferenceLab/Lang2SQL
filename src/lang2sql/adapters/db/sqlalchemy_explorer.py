"""Generic SQLAlchemy explorer — one adapter, many engines.

A single :class:`ExplorerPort` implementation that connects to anything
SQLAlchemy speaks (PostgreSQL, MySQL, Snowflake, BigQuery, DuckDB, SQLite, …)
purely from a connection URL. This is the "사용성" win: adding a new warehouse is
``pip install <driver>`` + a DSN, not a new adapter class.

The engine is created lazily on first use so constructing the explorer (and
routing to it in the factory) never imports a driver that isn't installed.
Blocking DB calls run in a worker thread to keep the async event loop free.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import threading
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ...core.ports.explorer import (
    Column,
    DataAccessError,
    ForeignKey,
    QueryCancelledError,
    QueryRows,
    QueryTimedOutError,
    QueryTimeoutUnsupportedError,
    Table,
)

logger = logging.getLogger(__name__)

_ORACLE_ACCESS_ERRORS = frozenset({942, 1031, 41900})
_SQLITE_PROGRESS_OPCODES = 1000


@contextmanager
def _sqlite_deadline(conn, timeout_seconds):
    """Bound SQLite VM execution and remove the handler before returning to the pool.

    This does not bound connection acquisition, lock waits, or blocking user
    functions that do not yield to the SQLite VM.
    """
    if timeout_seconds is None:
        yield
        return
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("SQL deadline must be a finite positive number")
    from sqlalchemy.exc import DBAPIError

    raw = conn.connection.driver_connection
    deadline = time.monotonic() + timeout_seconds
    expired = False

    def check_deadline():
        nonlocal expired
        expired = time.monotonic() >= deadline
        return int(expired)

    raw.set_progress_handler(check_deadline, _SQLITE_PROGRESS_OPCODES)
    try:
        yield
    except DBAPIError as exc:
        if expired:
            raise TimeoutError(
                f"SQLite query exceeded execution deadline ({timeout_seconds}s)"
            ) from exc
        raise
    finally:
        raw.set_progress_handler(None, 0)


class _InterruptCancellationController:
    """Coordinate a deadline with a DBAPI connection exposing interrupt()."""

    def __init__(self, timeout_seconds: float) -> None:
        self._timeout_seconds = timeout_seconds
        self._lock = threading.Lock()
        self._connection: Any | None = None
        self._timer: threading.Timer | None = None
        self._reason = ""
        self._finished = False

    @property
    def reason(self) -> str:
        with self._lock:
            return self._reason

    def register(self, connection: Any) -> None:
        with self._lock:
            if self._finished:
                raise QueryCancelledError("query cancelled before execution")
            self._connection = connection
            if self._reason:
                connection.interrupt()
                raise QueryCancelledError("query cancelled before execution")
            timer = threading.Timer(self._timeout_seconds, self._timeout)
            timer.daemon = True
            self._timer = timer
            timer.start()

    def cancel(self) -> None:
        self._interrupt("cancelled")

    def _timeout(self) -> None:
        self._interrupt("timeout")

    def _interrupt(self, reason: str) -> None:
        connection: Any | None
        with self._lock:
            if self._finished or self._reason:
                return
            self._reason = reason
            connection = self._connection
        if connection is not None:
            connection.interrupt()

    def finish(self) -> None:
        timer: threading.Timer | None
        with self._lock:
            self._finished = True
            self._connection = None
            timer = self._timer
            self._timer = None
        if timer is not None:
            timer.cancel()
            if timer is not threading.current_thread():
                timer.join(timeout=0.25)


class SqlAlchemyExplorer:
    """ExplorerPort over a SQLAlchemy Engine, built from a connection URL."""

    def __init__(
        self, url: str, *, schema: str | None = None, allow_write: bool = False
    ) -> None:
        self.url = url
        self._schema = schema
        self._engine: Any = None  # created lazily
        self._allow_write = allow_write
        self._engine_lock = threading.RLock()

    @property
    def dialect(self) -> str:
        """SQL dialect hint without importing a driver or opening a connection."""
        from sqlalchemy.engine import make_url

        return make_url(self.url).get_backend_name()

    async def oracle_metric(self, contract, *, stamp=None, sql=None, params=None):
        from .oracle_view import inspect_or_query

        if self.dialect != "oracle":
            raise ValueError("The confirmed view requires an Oracle connection")
        return await asyncio.to_thread(
            lambda: inspect_or_query(self._get_engine(), contract, stamp, sql, params)
        )

    @property
    def schema(self) -> str | None:
        return self._schema

    def _get_engine(self) -> Any:
        with self._engine_lock:
            if self._engine is not None:
                return self._engine
            import sqlite3

            from sqlalchemy import create_engine  # imported here = lazy driver load
            from sqlalchemy.engine import make_url

            url = make_url(self.url)
            backend = url.get_backend_name()
            if backend in {"sqlite", "duckdb"} and url.database not in {
                None,
                "",
                ":memory:",
            }:
                database = Path(str(url.database))
                if not database.is_file():
                    # A typo must not create and then trust an empty database.
                    raise FileNotFoundError(
                        f"{backend} database file does not exist: {database}"
                    )
                if backend == "sqlite":
                    sqlite_uri = database.resolve().as_uri() + (
                        "?mode=rw" if self._allow_write else "?mode=ro"
                    )
                    # A governed analytics connection must never create or
                    # mutate the user's SQLite file, even if a future caller
                    # accidentally bypasses the SELECT-only safety layer.
                    self._engine = create_engine(
                        "sqlite://",
                        creator=lambda: sqlite3.connect(
                            sqlite_uri,
                            uri=True,
                            check_same_thread=False,
                        ),
                    )
                else:
                    self._engine = create_engine(
                        self.url,
                        connect_args={
                            "read_only": not self._allow_write,
                            "config": {
                                "enable_external_access": "false",
                                "autoinstall_known_extensions": "false",
                                "autoload_known_extensions": "false",
                                "allow_community_extensions": "false",
                                "lock_configuration": "true",
                            },
                        },
                    )
            else:
                self._engine = create_engine(self.url)
            return self._engine

    def close(self) -> None:
        """Dispose pooled connections and make a later use start fresh."""

        with self._engine_lock:
            engine = self._engine
            self._engine = None
        if engine is not None:
            engine.dispose()

    # --- ExplorerPort ----------------------------------------------------

    async def list_tables(self) -> list[Table]:
        return await asyncio.to_thread(self._list_tables_sync)

    async def describe_table(self, name: str) -> Table:
        return await asyncio.to_thread(self._describe_table_sync, name)

    async def sample_rows(self, name: str, limit: int = 5) -> list[dict]:
        return await asyncio.to_thread(self._sample_rows_sync, name, limit)

    def _sample_rows_sync(self, name: str, limit: int) -> list[dict]:
        preparer = self._get_engine().dialect.identifier_preparer
        qname = preparer.quote(name)
        if self._schema:
            qname = f"{preparer.quote_schema(self._schema)}.{qname}"
        return self._execute_raw_sync(f"SELECT * FROM {qname}", limit)

    async def execute(
        self,
        sql: str,
        limit: int = 1000,
        *,
        timeout_seconds: float | None = None,
        parameters: dict[str, object] | None = None,
    ) -> list[dict]:
        if timeout_seconds is None:
            if self.dialect not in {"sqlite", "duckdb"}:
                return await asyncio.to_thread(
                    self._execute_raw_sync, sql, int(limit), parameters=parameters
                )
            timeout_seconds = 30.0
        timeout_seconds = float(timeout_seconds)
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite positive number")
        from sqlalchemy.engine import make_url

        backend = make_url(self.url).get_backend_name()
        if backend not in {"sqlite", "duckdb"}:
            # A generic SQLAlchemy option cannot prove server-side statement
            # cancellation. Each dialect needs a verified implementation.
            raise QueryTimeoutUnsupportedError(
                "statement timeout is currently verified only for SQLite and DuckDB"
            )
        if backend == "duckdb" and make_url(self.url).database == ":memory:":
            raise QueryTimeoutUnsupportedError(
                "governed DuckDB execution requires an existing file-backed database"
            )
        controller = _InterruptCancellationController(timeout_seconds)

        async def worker_outcome() -> tuple[list[dict] | None, Exception | None]:
            try:
                return (
                    await asyncio.to_thread(
                        self._execute_sync,
                        sql,
                        int(limit),
                        controller,
                        parameters or {},
                    ),
                    None,
                )
            except Exception as exc:
                # Shield logs an inner task exception as soon as its outer
                # waiter is cancelled. Return typed failures as values so the
                # cancellation cleanup path can consume them without orphan
                # warnings, then re-raise below on the normal path.
                return None, exc

        worker = asyncio.create_task(worker_outcome())
        try:
            rows, error = await asyncio.shield(worker)
            if error is not None:
                raise error
            assert rows is not None
            return rows
        except asyncio.CancelledError as cancelled:
            controller.cancel()
            current = asyncio.current_task()
            if current is not None:
                cancelling = getattr(current, "cancelling", lambda: 0)
                uncancel = getattr(current, "uncancel", lambda: None)
                while cancelling():
                    uncancel()
            while True:
                try:
                    await asyncio.shield(worker)
                    break
                except asyncio.CancelledError:
                    # A second caller cancellation must not orphan the DB
                    # worker. Clear it temporarily, finish cleanup, then
                    # re-raise the original cancellation below.
                    controller.cancel()
                    if current is not None:
                        cancelling = getattr(current, "cancelling", lambda: 0)
                        uncancel = getattr(current, "uncancel", lambda: None)
                        while cancelling():
                            uncancel()
                    continue
            raise cancelled

    async def catalog_metadata(self) -> dict[str, Any]:
        """Return declared PK/FK/unique facts for semantic onboarding.

        This is an optional concrete capability rather than a new core port:
        older/custom explorers remain valid and simply produce a catalog with
        no automatically trusted relationships.
        """

        return await asyncio.to_thread(self._catalog_metadata_sync)

    def quote_identifier(self, name: str) -> str:
        """Quote one DB-provided identifier using the active SQL dialect."""

        return self._get_engine().dialect.identifier_preparer.quote(name)

    def governed_execution_supported(self) -> bool:
        from sqlalchemy.engine import make_url

        url = make_url(self.url)
        if url.get_backend_name() == "sqlite":
            return bool(
                url.database in {None, "", ":memory:"}
                or Path(str(url.database)).is_file()
            )
        return bool(
            url.get_backend_name() == "duckdb"
            and url.database not in {None, "", ":memory:"}
            and Path(str(url.database)).is_file()
        )

    @property
    def supports_query_timeout(self) -> bool:
        return self.dialect in {"sqlite", "duckdb"}

    @property
    def query_timeout_scope(self) -> str:
        return {"sqlite": "sqlite_vm", "duckdb": "driver_interrupt"}.get(
            self.dialect, "unsupported"
        )

    async def execute_with_timeout(
        self, sql: str, limit: int, timeout_seconds: float
    ) -> list[dict]:
        if self.dialect == "duckdb":
            return await self.execute(sql, limit, timeout_seconds=timeout_seconds)
        if not self.supports_query_timeout:
            raise NotImplementedError(
                "Native query deadlines are currently supported for SQLite only"
            )
        return await asyncio.to_thread(
            self._execute_raw_sync, sql, int(limit), timeout_seconds
        )

    # --- sync workers ----------------------------------------------------

    def _list_tables_sync(self) -> list[Table]:
        from sqlalchemy import inspect

        engine = self._get_engine()
        engine.dispose()  # flush stale pool connections so schema changes are visible
        insp = inspect(engine)
        default = insp.default_schema_name
        effective = self._schema or default
        # Omit schema when it's the connection default so SQL stays unqualified.
        display_schema = (
            "" if (not self._schema or self._schema == default) else effective
        )
        return [
            Table(name=name, schema=display_schema, kind=kind)
            for kind, names in (
                ("table", insp.get_table_names(schema=self._schema)),
                ("view", insp.get_view_names(schema=self._schema)),
            )
            for name in sorted(names)
        ]

    def _describe_table_sync(self, name: str) -> Table:
        from sqlalchemy import inspect
        from sqlalchemy.exc import NoSuchTableError

        insp = inspect(self._get_engine())
        schema = self._schema
        table_name = (
            name[len(schema) + 1 :]
            if schema and name.lower().startswith(schema.lower() + ".")
            else name
        )
        if self.dialect == "duckdb":
            from sqlalchemy import text

            statement = text(
                "SELECT table_name, column_name, data_type, is_nullable, comment "
                "FROM duckdb_columns() WHERE database_name = current_database() "
                "AND schema_name = :schema AND lower(table_name) = lower(:name) "
                "ORDER BY column_index"
            )
            effective_schema = schema or insp.default_schema_name or "main"
            with self._get_engine().connect() as conn:
                rows = (
                    conn.execute(
                        statement, {"schema": effective_schema, "name": table_name}
                    )
                    .mappings()
                    .all()
                )
                if not rows and table_name != name:
                    rows = (
                        conn.execute(
                            statement, {"schema": effective_schema, "name": name}
                        )
                        .mappings()
                        .all()
                    )
            if not rows:
                raise NoSuchTableError(name)
            actual = rows[0]["table_name"]
            is_view = actual in insp.get_view_names(schema=schema)
            facts = (
                {}
                if is_view
                else self._duckdb_catalog_metadata_sync(insp, actual)["tables"][actual]
            )
            return Table(
                name=actual,
                schema=schema or "",
                kind="view" if is_view else "table",
                columns=[
                    Column(
                        name=r["column_name"],
                        type=r["data_type"],
                        nullable=r["is_nullable"],
                        description=r["comment"] or "",
                    )
                    for r in rows
                ],
                primary_key=facts.get("primary_key", []),
                foreign_keys=[ForeignKey(**fk) for fk in facts.get("foreign_keys", [])],
            )
        if self.dialect == "oracle":
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_$#]*", table_name):
                table_name = table_name.upper()
            table_name = self._get_engine().dialect.normalize_name(table_name)
        try:
            columns = insp.get_columns(table_name, schema=schema)
        except NoSuchTableError:
            if table_name == name:
                raise
            # An identifier can also literally start with the schema prefix.
            table_name = name
            columns = insp.get_columns(table_name, schema=schema)
        name = table_name
        reflected_name = name
        if self.dialect == "sqlite":
            objects = insp.get_table_names(schema=schema) + insp.get_view_names(
                schema=schema
            )
            reflected_name = next(
                (item for item in objects if item.lower() == name.lower()), name
            )
        kind = (
            "view" if reflected_name in insp.get_view_names(schema=schema) else "table"
        )
        cols = [
            Column(
                name=c["name"],
                type=str(c["type"]),
                nullable=bool(c.get("nullable", True)),
                description=c.get("comment") or "",
            )
            for c in columns
        ]
        primary_key: list[str] = []
        foreign_keys: list[ForeignKey] = []
        if kind == "table":
            try:
                primary_key = (
                    insp.get_pk_constraint(reflected_name, schema=self._schema).get(
                        "constrained_columns"
                    )
                    or []
                )
                foreign_keys = [
                    ForeignKey(
                        columns=fk["constrained_columns"],
                        referred_table=fk["referred_table"],
                        referred_columns=fk["referred_columns"],
                        referred_schema=fk.get("referred_schema") or "",
                    )
                    for fk in insp.get_foreign_keys(reflected_name, schema=self._schema)
                ]
            except NotImplementedError as exc:
                logger.warning(
                    "constraint reflection unsupported table=%s dialect=%s error=%s: %s",
                    name,
                    self.dialect,
                    type(exc).__name__,
                    exc,
                )
        return Table(
            name=name,
            schema=self._schema or "",
            columns=cols,
            kind=kind,
            primary_key=primary_key,
            foreign_keys=foreign_keys,
        )

    def _execute_raw_sync(
        self, sql: str, limit: int, timeout_seconds=None, *, parameters=None
    ) -> list[dict]:
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError

        with (
            self._get_engine().connect() as conn,
            _sqlite_deadline(conn, timeout_seconds),
        ):
            try:
                result = conn.execute(text(sql), parameters or {})
            except DBAPIError as exc:
                code = (
                    getattr(exc.orig.args[0], "code", None)
                    if exc.orig is not None and exc.orig.args
                    else None
                )
                if self.dialect == "oracle" and code in _ORACLE_ACCESS_ERRORS:
                    # ORA-00942 deliberately does not distinguish a missing table
                    # from one hidden by privileges. Do not assert either cause.
                    raise DataAccessError(
                        f"ORA-{code:05d}: requested table is unavailable to this account "
                        "(missing table or insufficient privileges)"
                    ) from exc
                raise
            return _finish_statement(conn, result, limit, self._allow_write)

    def _catalog_metadata_sync(self) -> dict[str, Any]:
        from sqlalchemy import inspect
        from sqlalchemy.engine import make_url

        engine = self._get_engine()
        insp = inspect(engine)
        if make_url(self.url).get_backend_name() == "duckdb":
            return self._duckdb_catalog_metadata_sync(insp)
        tables: dict[str, Any] = {}
        for name in insp.get_table_names(schema=self._schema):
            pk = insp.get_pk_constraint(name, schema=self._schema) or {}
            foreign_keys = insp.get_foreign_keys(name, schema=self._schema) or []
            try:
                unique_constraints = (
                    insp.get_unique_constraints(name, schema=self._schema) or []
                )
            except NotImplementedError:
                unique_constraints = []
            tables[name] = {
                "primary_key": list(pk.get("constrained_columns") or []),
                "foreign_keys": [
                    {
                        "columns": list(item.get("constrained_columns") or []),
                        "referred_schema": item.get("referred_schema") or "",
                        "referred_table": item.get("referred_table") or "",
                        "referred_columns": list(item.get("referred_columns") or []),
                    }
                    for item in foreign_keys
                ],
                "unique": [
                    list(item.get("column_names") or []) for item in unique_constraints
                ],
            }
        return {"tables": tables}

    def _duckdb_catalog_metadata_sync(
        self, inspector: Any, name: str | None = None
    ) -> dict[str, Any]:
        """Read DuckDB's native constraint catalog.

        ``duckdb-engine`` currently omits declared primary keys during
        SQLAlchemy reflection.  Semantic onboarding must not silently lose
        those identity facts, so this adapter uses DuckDB's documented catalog
        table function while preserving the same backend-neutral result shape.
        """

        from sqlalchemy import text

        default_schema = inspector.default_schema_name or "main"
        effective_schema = self._schema or default_schema
        table_names = (
            [name]
            if name is not None
            else inspector.get_table_names(schema=self._schema)
        )
        tables: dict[str, Any] = {
            name: {"primary_key": [], "foreign_keys": [], "unique": []}
            for name in table_names
        }
        params = {"schema_name": effective_schema}
        table_filter = ""
        if name is not None:
            table_filter = " AND table_name = :table_name"
            params["table_name"] = name
        statement = text(
            "SELECT table_name, constraint_type, constraint_column_names, "
            "referenced_table, referenced_column_names "
            "FROM duckdb_constraints() "
            "WHERE database_name = current_database() AND schema_name = :schema_name"
            + table_filter
            + " ORDER BY table_name, constraint_index"
        )
        with self._get_engine().connect() as connection:
            rows = connection.execute(statement, params).mappings()
            for row in rows:
                table_name = str(row["table_name"])
                target = tables.get(table_name)
                if target is None:
                    # Respect the inspector's selected table/schema boundary.
                    continue
                columns = list(row["constraint_column_names"] or [])
                constraint_type = str(row["constraint_type"])
                if constraint_type == "PRIMARY KEY":
                    target["primary_key"] = columns
                elif constraint_type == "UNIQUE":
                    target["unique"].append(columns)
                elif constraint_type == "FOREIGN KEY":
                    target["foreign_keys"].append(
                        {
                            "columns": columns,
                            # DuckDB currently exposes the referenced table but
                            # not a distinct referenced-schema field here.
                            "referred_schema": "",
                            "referred_table": str(row["referenced_table"] or ""),
                            "referred_columns": list(
                                row["referenced_column_names"] or []
                            ),
                        }
                    )
        return {"tables": tables}

    def _execute_sync(
        self,
        sql: str,
        limit: int,
        controller: _InterruptCancellationController,
        parameters: dict[str, object],
    ) -> list[dict]:
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError

        try:
            with self._get_engine().connect() as conn:
                raw = conn.connection.driver_connection
                if not callable(getattr(raw, "interrupt", None)):
                    raise QueryTimeoutUnsupportedError(
                        "database driver does not expose interrupt()"
                    )
                controller.register(raw)
                result = None
                try:
                    result = conn.execute(text(sql), parameters)
                    return _finish_statement(conn, result, limit, self._allow_write)
                finally:
                    if result is not None:
                        result.close()
        except DBAPIError as exc:
            original = getattr(exc, "orig", None)
            if controller.reason == "timeout":
                raise QueryTimedOutError(
                    "database statement deadline exceeded"
                ) from None
            if controller.reason == "cancelled":
                raise QueryCancelledError("database statement cancelled") from None
            if getattr(original, "sqlite_errorcode", None) == 9:
                raise QueryCancelledError("SQLite statement interrupted") from None
            raise
        finally:
            controller.finish()


def _finish_statement(conn, result, limit, allow_write):
    if not result.returns_rows:
        affected = result.rowcount
        result.close()
        if allow_write:
            conn.commit()
            return [{"rows_affected": affected}] if affected >= 0 else []
        return []

    duplicates = [name for name, count in Counter(result.keys()).items() if count > 1]
    if duplicates:
        raise ValueError(
            "Duplicate result columns would discard values; use unique column aliases: "
            + ", ".join(duplicates)
        )
    rows = result.mappings().fetchmany(limit)
    output = QueryRows((dict(r) for r in rows), columns=result.keys())
    result.close()
    if allow_write:
        conn.commit()
    return output
