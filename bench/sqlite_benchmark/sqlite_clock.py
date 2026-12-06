"""Supply the evaluation instant for SQLite's current-time expressions."""

from __future__ import annotations

import sqlite3
from functools import partial

SQLITE_UTC_DATETIME = "2026-12-06 00:00:00"
# The suffix sets SQLite's UTC flag, just as its built-in 'now' value does.
_UTC_INPUT = SQLITE_UTC_DATETIME + "Z"


def _clock_keyword(value):
    # SQLite treats these arguments as NUL-terminated, ASCII-case-insensitive text.
    if isinstance(value, bytes):
        value = value.partition(b"\0")[0].decode("ascii", errors="replace")
    elif isinstance(value, str):
        value = value.partition("\0")[0]
    else:
        return None
    return value.lower()


def _date_function(builtins, name, *values):
    args = list(values)
    if name == "timediff":
        for i, value in enumerate(args):
            if _clock_keyword(value) in {"now", "subsec", "subsecond"}:
                args[i] = _UTC_INPUT
    else:
        # strftime's first argument is its format. With no format SQLite returns NULL.
        i = int(name == "strftime")
        if len(args) == i:
            args.append(_UTC_INPUT)
        elif len(args) > i:
            keyword = _clock_keyword(args[i])
            if keyword == "now":
                args[i] = _UTC_INPUT
            elif keyword in {"subsec", "subsecond"}:
                args.insert(i, _UTC_INPUT)
    placeholders = ",".join("?" for _ in args)
    # Only the names registered below can reach this private SQLite connection.
    return builtins.execute(f"SELECT {name}({placeholders})", args).fetchone()[0]


class BenchmarkConnection(sqlite3.Connection):
    """Own a private connection for native date parsing, formatting and modifiers."""

    _date_builtins: sqlite3.Connection | None = None

    def install_clock(self):
        builtins = self._date_builtins = sqlite3.connect(
            ":memory:", check_same_thread=False
        )
        for name in (
            "date",
            "time",
            "datetime",
            "julianday",
            "unixepoch",
            "strftime",
            "timediff",
        ):
            arity = 2 if name == "timediff" else -1
            self.create_function(
                name, arity, partial(_date_function, builtins, name), deterministic=True
            )
        self.create_function(
            "current_timestamp", 0, lambda: SQLITE_UTC_DATETIME, deterministic=True
        )
        self.create_function(
            "current_date", 0, lambda: SQLITE_UTC_DATETIME[:10], deterministic=True
        )
        self.create_function(
            "current_time", 0, lambda: SQLITE_UTC_DATETIME[11:], deterministic=True
        )

    def close(self):
        try:
            super().close()
        finally:
            if self._date_builtins is not None:
                self._date_builtins.close()
                self._date_builtins = None
