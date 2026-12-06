"""Extract the final submission and grade it against the frozen SQLite benchmarks."""

from __future__ import annotations

import ast
import csv
import json
import math
import os
import re
import sqlite3
import tempfile
import time
from collections import Counter
from contextlib import closing, contextmanager
from pathlib import Path

from .dataset import Case, Suite
from .sqlite_clock import BenchmarkConnection

# Keep SQL comments, strings and quoted identifiers opaque when finding top-level tokens.
_TOKENS = re.compile(
    r"""\s+|--[^\n]*|/\*[\s\S]*?(?:\*/|\Z)|'(?:''|[^'])*'|"(?:""|[^"])*"|"""
    r"""`(?:``|[^`])*`|\[[^\]]*\]|[A-Za-z_][A-Za-z_0-9$]*|.""",
    re.DOTALL,
)
_FENCE = re.compile(r"[ \t]*(`{3,}|~{3,})([^\r\n]*)")
_DATASETS = {"bird": "bird_dev_sqlite", "spider": "spider2_lite_sqlite"}


def final_sql(answer: str) -> str:
    """Return one SELECT/WITH submission. SQLite checks schema and SQL syntax at execution."""
    if not isinstance(answer, str) or not answer.strip():
        raise ValueError("Missing final SQL")
    lines = answer.strip().splitlines(keepends=True)
    fences = [
        (i, match)
        for i, line in enumerate(lines)
        if (match := _FENCE.fullmatch(line.rstrip("\r\n")))
    ]
    if fences:
        if len(fences) != 2:
            raise ValueError("Expected exactly one SQL fence")
        (first, opener), (last, closer) = fences
        if (
            opener[2].strip().lower() != "sql"
            or closer[2].strip()
            or closer[1][0] != opener[1][0]
            or len(closer[1]) < len(opener[1])
        ):
            raise ValueError("Expected one fenced SQL block")
        sql = "".join(lines[first + 1 : last]).strip()
    else:
        sql = answer.strip()

    depth = 0
    command = None
    ended = False
    for match in _TOKENS.finditer(sql):
        token = match[0]
        if token.isspace() or token.startswith(("--", "/*")):
            continue
        if ended:
            raise ValueError("Multiple statements or text after SQL")
        word = token.upper()
        if command is None:
            if word not in {"SELECT", "WITH"}:
                raise ValueError("Expected a read-only SELECT or WITH query")
            command = word
        elif (
            command == "WITH"
            and depth == 0
            and word in {"SELECT", "DELETE", "UPDATE", "INSERT", "REPLACE"}
        ):
            if word != "SELECT":
                raise ValueError("WITH must end in a SELECT")
            command = word
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif token == ";":
            ended = True
    if command != "SELECT" or depth != 0:
        raise ValueError("Incomplete SELECT or WITH query")
    return sql


# SQLAlchemy's SQLite inspector uses these PRAGMAs, including the table-valued forms.
_METADATA_PRAGMAS = {
    "database_list",
    "foreign_key_list",
    "index_info",
    "index_list",
    "index_xinfo",
    "table_info",
    "table_list",
    "table_xinfo",
    "collation_list",
    "function_list",
}


def _authorize(action, name, argument, database, trigger):
    if action in {sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH}:
        return sqlite3.SQLITE_DENY
    if (
        action == sqlite3.SQLITE_PRAGMA
        and name.lower() not in _METADATA_PRAGMAS
        and argument is not None
    ):
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def read_connection(db: Path, deadline: float) -> sqlite3.Connection:
    """Read the hashed database file, ignoring external WAL and rollback journals."""
    uri = Path(db).resolve().as_uri() + "?mode=ro&immutable=1"
    conn = sqlite3.connect(
        uri,
        uri=True,
        timeout=max(0, deadline - time.monotonic()),
        check_same_thread=False,
        factory=BenchmarkConnection,
    )
    try:
        conn.install_clock()
        conn.execute("PRAGMA query_only=ON")
        conn.set_authorizer(_authorize)
        conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    except BaseException:
        conn.close()
        raise
    return conn


def _query(
    db: Path, sql: str, timeout: float, limit: int
) -> tuple[list[str], list[tuple]]:
    sql = final_sql(sql)
    deadline = time.monotonic() + timeout
    with closing(read_connection(db, deadline)) as conn:
        cursor = conn.execute(sql)
        if cursor.description is None:
            raise ValueError("SQL did not return a result table")
        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchmany(limit + 1)
        if len(rows) > limit:
            raise ValueError("Final result exceeds row limit")
        if time.monotonic() >= deadline:
            raise ValueError("SQL timed out")
        return columns, rows


@contextmanager
def _atomic_file(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", dir=path.parent, delete=False, encoding="utf-8", newline=""
    ) as stream:
        temporary = Path(stream.name)
        try:
            yield stream
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _save_json(path: Path, value: dict) -> None:
    with _atomic_file(path) as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
        stream.write("\n")


def _spider_functions(evaluator: Path):
    import pandas as pd

    # load_suite validates evaluate.py's SHA-256. Load only the two pure official
    # functions so scoring local CSVs needs no BigQuery credentials or clients.
    names = {"compare_multi_pandas_table", "compare_pandas_table"}
    tree = ast.parse(evaluator.read_bytes(), filename=str(evaluator))
    body = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in names
    ]
    if {node.name for node in body} != names or len(body) != len(names):
        raise ValueError("Spider evaluator functions missing")
    namespace = {"pd": pd, "math": math}
    exec(
        compile(ast.Module(body=body, type_ignores=[]), str(evaluator), "exec"),
        namespace,
    )
    return namespace["compare_pandas_table"], namespace["compare_multi_pandas_table"]


def _reference_result(suite: Suite, case: Case, timeout: float, limit: int):
    if case.key.startswith("bird:"):
        return set(_query(case.db_path, suite.bird_gold[case.key], timeout, limit)[1])

    import pandas as pd

    paths = suite.spider_gold[case.key]
    if not paths:
        raise ValueError("No Spider reference CSV")
    return [pd.read_csv(path) for path in paths]


def _spider_score(suite, case, reference, prediction, csv_path, compare):
    import pandas as pd

    columns, rows = prediction
    with _atomic_file(csv_path) as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)
    predicted = pd.read_csv(csv_path)
    rule = suite.spider_config[case.key]
    conditions, order = rule.get("condition_cols"), rule.get("ignore_order", False)
    # The official exec_result path selects the single-table comparator only for
    # an exact basename. A lone lettered alternative still uses the multi-table comparator.
    if suite.spider_gold[case.key][0].name == csv_path.name:
        return int(compare[0](predicted, reference[0], conditions, order))
    return int(compare[1](predicted, reference, conditions, order))


def _grade(suite, case, result, runtime, csv_path, compare):
    status = result.get("status", "pending")
    if status in {"pending", "interrupted", "failed"}:
        return {
            "status": status,
            "correct": 0 if status == "failed" else None,
            "detail": result.get("error") or result.get("reason"),
        }
    if status != "predicted":
        raise ValueError(f"Unsupported submission status: {status!r}")

    timeout = runtime["sql_timeout_seconds"]
    limit = runtime["final_result_row_limit"]
    if not case.db_path.is_file():
        return {
            "status": "evaluation_error",
            "correct": None,
            "detail": f"Missing database: {case.db_path.name}",
        }
    try:
        reference = _reference_result(suite, case, timeout, limit)
    except (OSError, ValueError, sqlite3.Error, KeyError) as error:
        return {
            "status": "evaluation_error",
            "correct": None,
            "detail": f"Reference: {error}",
        }
    try:
        prediction = _query(case.db_path, result.get("sql"), timeout, limit)
    except (ValueError, sqlite3.Error, OverflowError) as error:
        return {"status": "invalid_prediction", "correct": 0, "detail": str(error)}

    if csv_path is None:
        correct = int(set(prediction[1]) == reference)
    else:
        try:
            correct = _spider_score(
                suite, case, reference, prediction, csv_path, compare
            )
        except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
            return {
                "status": "evaluation_error",
                "correct": None,
                "detail": f"Spider scorer: {error}",
            }
    return {
        "status": "correct" if correct else "incorrect",
        "correct": correct,
        "rows": len(prediction[1]),
    }


def _aggregate(grades: list[dict]) -> dict:
    planned = len(grades)
    scored = sum(grade["correct"] is not None for grade in grades)
    correct = sum(grade["correct"] == 1 for grade in grades)
    return {
        "planned": planned,
        "scored": scored,
        "correct": correct,
        "accuracy": correct / planned if planned and scored == planned else None,
        "status_counts": dict(
            sorted(Counter(grade["status"] for grade in grades).items())
        ),
    }


def score_suite(suite: Suite, results: dict, evaluation: dict, output: Path) -> dict:
    """Re-execute saved predictions and atomically publish scores for the fixed selection."""
    case_keys = [case.key for case in suite.cases]
    if len(set(case_keys)) != len(case_keys) or results.keys() - set(case_keys):
        raise ValueError("Submission IDs differ from the selected suite")
    counts = Counter(key.split(":", 1)[0] for key in case_keys)
    if counts.keys() - _DATASETS.keys():
        raise ValueError("Unrecognized benchmark")
    expected = evaluation.get("scoring", {}).get("denominator")
    if expected and (
        any(
            counts[name] != expected[manifest_key]
            for name, manifest_key in _DATASETS.items()
        )
        or len(case_keys) != expected["overall"]
    ):
        raise ValueError("Suite size differs from the fixed denominator")
    runtime = evaluation["runtime"]
    if runtime["sql_timeout_seconds"] <= 0 or runtime["final_result_row_limit"] < 1:
        raise ValueError("SQL limits must be positive")

    compare = _spider_functions(suite.spider_evaluator) if counts["spider"] else None
    grades = {}
    for case in suite.cases:
        dataset, ident = case.key.split(":", 1)
        csv_path = (
            output / "spider-results" / f"{ident}.csv" if dataset == "spider" else None
        )
        grade = _grade(
            suite, case, results.get(case.key, {}), runtime, csv_path, compare
        )
        if csv_path and grade["status"] not in {"correct", "incorrect"}:
            csv_path.unlink(missing_ok=True)
        grades[case.key] = {"dataset": dataset, "difficulty": case.difficulty, **grade}
    datasets = {
        name: _aggregate([g for g in grades.values() if g["dataset"] == name])
        for name in _DATASETS
    }
    difficulties = sorted(
        {c.difficulty for c in suite.cases if c.key.startswith("bird:")}
    )
    overall = _aggregate(list(grades.values()))
    summary = {
        "complete": overall["scored"] == overall["planned"],
        "overall": overall,
        "datasets": datasets,
        "bird_by_difficulty": {
            level: _aggregate(
                [
                    g
                    for g in grades.values()
                    if g["dataset"] == "bird" and g["difficulty"] == level
                ]
            )
            for level in difficulties
        },
    }
    _save_json(output / "grades.json", grades)
    _save_json(output / "summary.json", summary)
    return summary
