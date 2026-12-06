"""Durable case records and ordered events for one benchmark run."""

from __future__ import annotations

import json
import sqlite3
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from typing import final


class BudgetExhausted(RuntimeError):
    """All provider requests allocated to this case have been reserved."""


_SCHEMA_VERSION = 1
_CREATE = """
BEGIN IMMEDIATE;
CREATE TABLE run (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    settings TEXT NOT NULL,
    max_calls INTEGER NOT NULL
);
CREATE TABLE cases (
    case_key TEXT PRIMARY KEY NOT NULL,
    position INTEGER UNIQUE NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'running', 'finished', 'interrupted')),
    reserved_calls INTEGER NOT NULL DEFAULT 0,
    result TEXT
);
CREATE TABLE events (
    seq INTEGER PRIMARY KEY,
    case_key TEXT NOT NULL REFERENCES cases(case_key),
    time TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    kind TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX events_by_case ON events(case_key, seq);
"""


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)


def _check_schema(db: sqlite3.Connection) -> None:
    if db.execute("PRAGMA user_version").fetchone()[0] != _SCHEMA_VERSION:
        raise ValueError("Unsupported or incomplete benchmark run database")


def _results(db: sqlite3.Connection) -> dict[str, dict]:
    rows = db.execute(
        "SELECT case_key, result FROM cases WHERE result IS NOT NULL ORDER BY position"
    )
    return {key: json.loads(result) for key, result in rows}


def _reader(output: Path) -> sqlite3.Connection:
    path = (output / "run.sqlite3").resolve()
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


@contextmanager
def lock_output(output: Path):
    """Prevent generation and rescoring from writing to the same run at once."""
    # A separate connection holds the writer slot across event commits.
    # SQLite releases it if the process exits. Readers use run.sqlite3.
    with closing(sqlite3.connect(output / ".writer.sqlite", timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if "locked" in str(error):
                raise RuntimeError("This benchmark run already has a writer") from error
            raise
        yield


def read_run(output: Path) -> tuple[dict, dict[str, dict]]:
    """Read provenance and the terminal case results without opening a writer."""
    with closing(_reader(output)) as db:
        db.execute("BEGIN")
        _check_schema(db)
        settings = db.execute("SELECT settings FROM run WHERE id = 1").fetchone()
        if settings is None:
            raise ValueError("Run settings are missing")
        return json.loads(settings[0]), _results(db)


def read_trace(output: Path, case_key: str) -> list[dict]:
    with closing(_reader(output)) as db:
        db.execute("BEGIN")
        _check_schema(db)
        if not db.execute(
            "SELECT 1 FROM cases WHERE case_key = ?", (case_key,)
        ).fetchone():
            raise KeyError(case_key)
        rows = db.execute(
            "SELECT seq, time, kind, payload FROM events WHERE case_key = ? ORDER BY seq",
            (case_key,),
        )
        return [
            {"seq": seq, "time": time, "kind": kind, "payload": json.loads(payload)}
            for seq, time, kind, payload in rows
        ]


@final
class RunStore:
    def __init__(
        self,
        output: Path,
        settings: dict,
        case_keys: list[str],
        max_calls: int,
        resume: bool,
    ):
        if not case_keys or len(set(case_keys)) != len(case_keys) or max_calls < 1:
            raise ValueError("Expected unique case keys and a positive API budget")
        self.output = output
        self.settings = _json(settings)
        self.case_keys = list(case_keys)
        self.max_calls = max_calls
        self.resume = resume
        self._db: sqlite3.Connection
        self._resources: ExitStack

    def __enter__(self) -> RunStore:
        path = self.output / "run.sqlite3"
        if self.resume:
            if not path.is_file():
                raise ValueError(f"Cannot resume a missing run: {path}")
        else:
            self.output.mkdir(mode=0o700, parents=True, exist_ok=False)

        with ExitStack() as resources:
            resources.enter_context(lock_output(self.output))
            self._db = resources.enter_context(closing(sqlite3.connect(path)))
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA foreign_keys=ON")
            with self._db:
                if self.resume:
                    self._restore()
                else:
                    self._db.executescript(_CREATE)
                    self._db.execute(
                        "INSERT INTO run VALUES (1, ?, ?)",
                        (self.settings, self.max_calls),
                    )
                    self._db.executemany(
                        "INSERT INTO cases(position, case_key) VALUES (?, ?)",
                        enumerate(self.case_keys),
                    )
                    self._db.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
            self._resources = resources.pop_all()
        return self

    def __exit__(self, *args) -> None:
        self._resources.close()

    def _restore(self) -> None:
        _check_schema(self._db)
        saved = self._db.execute(
            "SELECT settings, max_calls FROM run WHERE id = 1"
        ).fetchone()
        keys = [
            key
            for (key,) in self._db.execute(
                "SELECT case_key FROM cases ORDER BY position"
            )
        ]
        if saved != (self.settings, self.max_calls) or keys != self.case_keys:
            raise ValueError("Resume requires the original settings, budget and cases")
        running = self._db.execute(
            "SELECT case_key, reserved_calls FROM cases WHERE state = 'running'"
        ).fetchall()
        for key, count in running:
            case = CaseRecord(self, key)
            if count:
                result = {
                    "status": "interrupted",
                    "error": "process_interrupted",
                    "reserved_calls": count,
                }
                case._event("case_interrupted", result)
                self._db.execute(
                    "UPDATE cases SET state = 'interrupted', result = ? WHERE case_key = ?",
                    (_json(result), key),
                )
            else:
                case._event("case_requeued", {"reserved_calls": 0})
                self._db.execute(
                    "UPDATE cases SET state = 'pending' WHERE case_key = ?", (key,)
                )

    def pending(self) -> list[str]:
        return [
            key
            for (key,) in self._db.execute(
                "SELECT case_key FROM cases WHERE state = 'pending' ORDER BY position"
            )
        ]

    def start(self, key: str) -> CaseRecord:
        with self._db:
            row = self._db.execute(
                "UPDATE cases SET state = 'running' WHERE case_key = ? AND state = 'pending'",
                (key,),
            )
            if row.rowcount != 1:
                raise ValueError(f"Case is not pending: {key}")
            case = CaseRecord(self, key)
            case._event("case_started", {})
        return case

    def results(self) -> dict[str, dict]:
        return _results(self._db)


class CaseRecord:
    def __init__(self, store: RunStore, key: str):
        self._db = store._db
        self.max_calls = store.max_calls
        self.key = key

    def _event(self, kind: str, payload: dict) -> None:
        row = self._db.execute(
            "INSERT INTO events(case_key, kind, payload) SELECT case_key, ?, ? FROM cases "
            "WHERE case_key = ? AND state = 'running'",
            (kind, _json(payload), self.key),
        )
        if row.rowcount != 1:
            raise ValueError(f"Case is not running: {self.key}")

    def event(self, kind: str, **payload) -> None:
        with self._db:
            self._event(kind, payload)

    def reserve(self, request: dict) -> int:
        """Commit a request slot *before* sending it to the provider."""
        with self._db:
            row = self._db.execute(
                "SELECT reserved_calls, state FROM cases WHERE case_key = ?",
                (self.key,),
            ).fetchone()
            if row is None or row[1] != "running":
                raise ValueError(f"Case is not running: {self.key}")
            attempt = row[0] + 1
            if attempt > self.max_calls:
                raise BudgetExhausted(f"Model request budget exhausted: {self.key}")
            self._db.execute(
                "UPDATE cases SET reserved_calls = ? WHERE case_key = ?",
                (attempt, self.key),
            )
            self._event("api_request", {"attempt": attempt, "request": request})
        return attempt

    def finish(self, result: dict) -> None:
        outcome = {"status": result["status"]}
        outcome.update(
            (key, result[key]) for key in ("sql", "reason", "error") if key in result
        )
        with self._db:
            self._event("case_finished", outcome)
            self._db.execute(
                "UPDATE cases SET state = 'finished', result = ? WHERE case_key = ?",
                (_json(result), self.key),
            )
