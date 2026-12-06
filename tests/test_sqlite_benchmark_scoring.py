import csv
import json
import sqlite3
import time
from contextlib import closing

import pytest

from bench.sqlite_benchmark.dataset import Case, Suite
from bench.sqlite_benchmark.scoring import final_sql, read_connection, score_suite


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("SELECT 'a;b';", "SELECT 'a;b'"),
        (
            "The query is below.\n```sql\nSELECT * FROM orders\n```\nIt lists all orders.",
            "SELECT * FROM orders",
        ),
        (
            "WITH x AS (SELECT 2 AS n) SELECT n FROM x",
            "WITH x AS (SELECT 2 AS n) SELECT n FROM x",
        ),
        ("SELECT 1 /* ; */", "SELECT 1 /* ; */"),
    ],
)
def test_extract_single_query(answer, expected):
    assert final_sql(answer).rstrip(";").strip() == expected


@pytest.mark.parametrize(
    "answer",
    [
        "",
        "There are 25 results.",
        "Here is the answer: SELECT 25.",
        "SELECT 1; SELECT 2",
        "```sql\nSELECT 1\n```\n```sql\nSELECT 2\n```",
        "```sql\nSELECT 1; SELECT 2\n```",
        "```python\nprint(25)\n```",
        "DROP TABLE orders",
        "WITH ids AS (SELECT 1) DELETE FROM orders WHERE n IN (SELECT * FROM ids)",
    ],
)
def test_reject_ambiguous_or_non_query_answers(answer):
    with pytest.raises(ValueError):
        final_sql(answer)


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "orders with spaces.sqlite"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE orders(n INTEGER)")
        connection.executemany("INSERT INTO orders VALUES (?)", [(1,), (1,), (2,)])
        connection.commit()
    return path


def test_read_connection_allows_query_and_denies_writes(database, tmp_path):
    additional = tmp_path / "other.sqlite"
    with closing(read_connection(database, time.monotonic() + 10)) as connection:
        assert connection.execute("SELECT count(*) FROM orders").fetchone() == (3,)
        for statement in ("DELETE FROM orders", "CREATE TEMP TABLE extra(n INTEGER)"):
            with pytest.raises(sqlite3.DatabaseError):
                connection.execute(statement)
        with pytest.raises(sqlite3.DatabaseError):
            connection.execute("ATTACH DATABASE ? AS extra", (str(additional),))
    assert not additional.exists()


def test_read_connection_interrupts_query_after_deadline(database):
    with closing(read_connection(database, time.monotonic() - 1)) as connection:
        with pytest.raises(sqlite3.OperationalError):
            connection.execute(
                "WITH RECURSIVE xs(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM xs WHERE n<100000) "
                "SELECT sum(n) FROM xs"
            ).fetchone()


def test_read_connection_sees_only_the_pinned_database_file(database):
    query = "SELECT count(*) FROM orders"
    with closing(sqlite3.connect(database)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("INSERT INTO orders VALUES (99)")
        writer.commit()
        with closing(sqlite3.connect(database)) as current:
            assert current.execute(query).fetchone() == (4,)
        with closing(read_connection(database, time.monotonic() + 10)) as pinned:
            assert pinned.execute(query).fetchone() == (3,)


def test_read_connections_share_the_frozen_utc_clock(database):
    sql = """
        SELECT CURRENT_TIMESTAMP, CURRENT_DATE, CURRENT_TIME, date(), time(), datetime(),
               datetime('nOw', '+2 hours'), strftime('%H:%M:%S'), strftime('%d %H', 'NOW'),
               julianday() = julianday('2026-12-06 00:00:00')
    """
    expected = (
        "2026-12-06 00:00:00",
        "2026-12-06",
        "00:00:00",
        "2026-12-06",
        "00:00:00",
        "2026-12-06 00:00:00",
        "2026-12-06 02:00:00",
        "00:00:00",
        "06 00",
        1,
    )
    for _ in range(2):
        with closing(read_connection(database, time.monotonic() + 10)) as connection:
            assert connection.execute(sql).fetchone() == expected


def test_clock_functions_preserve_explicit_row_values_and_nulls(database):
    query = """
        WITH dates(value) AS (VALUES ('2000-02-29 17:01:02'), (NULL), ('Now'))
        SELECT datetime(value), date(value, '+1 day'), time(value), strftime('now', value)
        FROM dates
    """
    with closing(read_connection(database, time.monotonic() + 10)) as connection:
        assert connection.execute(query).fetchall() == [
            ("2000-02-29 17:01:02", "2000-03-01", "17:01:02", "now"),
            (None, None, None, None),
            ("2026-12-06 00:00:00", "2026-12-07", "00:00:00", "now"),
        ]
        assert connection.execute(
            "SELECT strftime(), julianday(NULL), date('invalid')"
        ).fetchone() == (
            None,
            None,
            None,
        )
        assert connection.execute(
            "SELECT datetime(?), datetime(?)", (b"NoW", "NOW\0ignored")
        ).fetchone() == ("2026-12-06 00:00:00", "2026-12-06 00:00:00")


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="Requires POSIX TZ support")
def test_utc_modifier_recognizes_the_frozen_instant_as_utc(database, monkeypatch):
    # In a non-UTC process, applying 'utc' to a timezone-free literal shifts the value.
    try:
        with monkeypatch.context() as environment:
            environment.setenv("TZ", "EST5")
            time.tzset()
            with closing(
                read_connection(database, time.monotonic() + 10)
            ) as connection:
                assert connection.execute(
                    "SELECT datetime('now', 'utc')"
                ).fetchone() == ("2026-12-06 00:00:00",)
    finally:
        time.tzset()


def test_frozen_clock_can_read_databases_with_date_expression_indexes(database):
    with closing(sqlite3.connect(database)) as setup:
        setup.execute("CREATE TABLE sales(sold_at TEXT)")
        setup.execute("CREATE INDEX sales_date ON sales(date(sold_at))")
        setup.execute("INSERT INTO sales VALUES ('2021-05-29 08:31')")
        setup.commit()
    with closing(read_connection(database, time.monotonic() + 10)) as connection:
        assert connection.execute(
            "SELECT sold_at FROM sales WHERE date(sold_at)='2021-05-29'"
        ).fetchall() == [("2021-05-29 08:31",)]


@pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 43), reason="SQLite 3.43 added timediff"
)
def test_frozen_clock_preserves_timediff_and_subsecond_semantics(database):
    with closing(read_connection(database, time.monotonic() + 10)) as connection:
        assert connection.execute(
            "SELECT timediff('now', '2026-12-05'), timediff('2026-12-05', 'NOW'), "
            "unixepoch('subsec'), unixepoch(NULL), datetime('SUBSECOND'), "
            "unixepoch('2000-01-01', 'subsec')"
        ).fetchone() == (
            "+0000-00-01 00:00:00.000",
            "-0000-00-01 00:00:00.000",
            1796515200.0,
            None,
            "2026-12-06 00:00:00.000",
            946684800.0,
        )
        with pytest.raises(sqlite3.OperationalError):
            connection.execute("SELECT timediff('now')")


@pytest.fixture
def suite(tmp_path, database):
    pytest.importorskip(
        "pandas", reason="Install the benchmark extra to test Spider scoring"
    )
    bird_one = Case("bird:1", database, "List order numbers", "simple")
    bird_two = Case("bird:2", database, "Sum order numbers", "moderate")
    spider = Case("spider:local001", database, "Count orders")
    gold = tmp_path / "local001.csv"
    gold.write_text("total\n3\n", encoding="utf-8")
    evaluator = tmp_path / "evaluate.py"
    # Stand-ins exercise the scorer's interface without a downloaded Spider2 checkout.
    evaluator.write_text(
        "def compare_pandas_table(pred, gold, condition_cols=None, ignore_order=False):\n"
        "    return int(pred.equals(gold))\n\n"
        "def compare_multi_pandas_table(pred, multi_gold, multi_condition_cols=None, multi_ignore_order=False):\n"
        "    return int(any(compare_pandas_table(pred, gold) for gold in multi_gold))\n",
        encoding="utf-8",
    )
    return Suite(
        cases=[bird_one, bird_two, spider],
        bird_gold={
            bird_one.key: "SELECT n FROM orders",
            bird_two.key: "SELECT sum(n) FROM orders",
        },
        spider_gold={spider.key: [gold]},
        spider_config={spider.key: {"condition_cols": [], "ignore_order": False}},
        spider_evaluator=evaluator,
    )


@pytest.fixture
def evaluation():
    return {
        "runtime": {"sql_timeout_seconds": 3, "final_result_row_limit": 100},
        "scoring": {
            "denominator": {
                "bird_dev_sqlite": 2,
                "spider2_lite_sqlite": 1,
                "overall": 3,
            }
        },
    }


def test_score_saved_predictions_and_csv(suite, evaluation, tmp_path):
    bird_one, bird_two, spider = suite.cases
    results = {
        bird_one.key: {
            "status": "predicted",
            "sql": "SELECT DISTINCT n FROM orders ORDER BY n DESC",
        },
        bird_two.key: {
            "status": "predicted",
            "sql": "SELECT missing_column FROM orders",
        },
        spider.key: {
            "status": "predicted",
            "sql": "SELECT count(*) AS total FROM orders",
        },
    }
    output = tmp_path / "scores"
    summary = score_suite(suite, results, evaluation, output)
    assert summary["complete"]
    assert summary["overall"]["correct"] == 2
    assert summary["overall"]["accuracy"] == pytest.approx(2 / 3)
    assert summary["datasets"]["bird"]["accuracy"] == 0.5
    assert summary["datasets"]["spider"]["accuracy"] == 1
    assert summary["bird_by_difficulty"]["simple"]["correct"] == 1
    assert summary["bird_by_difficulty"]["moderate"]["correct"] == 0
    assert json.loads((output / "summary.json").read_text()) == summary
    grades = json.loads((output / "grades.json").read_text())
    assert grades[bird_two.key]["status"] == "invalid_prediction"
    assert grades[bird_two.key]["correct"] == 0
    with (output / "spider-results/local001.csv").open(newline="") as handle:
        assert list(csv.reader(handle)) == [["total"], ["3"]]


def test_missing_and_interrupted_cases_keep_fixed_denominator(
    suite, evaluation, tmp_path
):
    bird_one, _, spider = suite.cases
    results = {
        bird_one.key: {"status": "failed", "error": "missing final SQL"},
        spider.key: {"status": "interrupted"},
    }
    summary = score_suite(suite, results, evaluation, tmp_path / "partial")
    assert not summary["complete"]
    assert summary["overall"]["planned"] == 3
    assert summary["overall"]["status_counts"] == {
        "failed": 1,
        "pending": 1,
        "interrupted": 1,
    }
    assert summary["overall"]["scored"] == 1
    assert summary["datasets"]["bird"]["planned"] == 2
    assert summary["datasets"]["spider"]["planned"] == 1
    assert summary["overall"]["accuracy"] is None


def test_broken_reference_leaves_accuracy_unpublished(suite, evaluation, tmp_path):
    bird_one, bird_two, spider = suite.cases
    suite.bird_gold[bird_one.key] = "SELECT unknown_column FROM orders"
    results = {
        bird_one.key: {"status": "predicted", "sql": "SELECT 1"},
        bird_two.key: {"status": "predicted", "sql": "SELECT sum(n) FROM orders"},
        spider.key: {
            "status": "predicted",
            "sql": "SELECT count(*) AS total FROM orders",
        },
    }
    summary = score_suite(suite, results, evaluation, tmp_path / "broken")
    assert not summary["complete"]
    assert summary["overall"]["accuracy"] is None
    assert summary["overall"]["status_counts"] == {"evaluation_error": 1, "correct": 2}


def test_zero_rows_preserve_csv_header_and_match_alternative(
    suite, evaluation, tmp_path
):
    spider = suite.cases[-1]
    first = tmp_path / "local001_a.csv"
    second = tmp_path / "local001_b.csv"
    first.write_text("n\n99\n", encoding="utf-8")
    second.write_text("n\n", encoding="utf-8")
    suite.spider_gold[spider.key] = [first, second]
    output = tmp_path / "alternatives"
    summary = score_suite(
        suite,
        {spider.key: {"status": "predicted", "sql": "SELECT n FROM orders WHERE n<0"}},
        evaluation,
        output,
    )
    assert summary["datasets"]["spider"]["correct"] == 1
    with (output / "spider-results/local001.csv").open(newline="") as handle:
        assert list(csv.reader(handle)) == [["n"]]


def test_truncating_a_prediction_cannot_produce_a_match(suite, evaluation, tmp_path):
    bird_one = suite.cases[0]
    suite.bird_gold[bird_one.key] = "SELECT 1"
    evaluation["runtime"]["final_result_row_limit"] = 1
    results = {
        bird_one.key: {"status": "predicted", "sql": "SELECT n FROM orders ORDER BY n"}
    }
    summary = score_suite(suite, results, evaluation, tmp_path / "overflow")
    assert summary["datasets"]["bird"]["correct"] == 0
    assert summary["overall"]["status_counts"]["invalid_prediction"] == 1
