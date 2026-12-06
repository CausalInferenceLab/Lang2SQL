"""Offline fixture for the benchmark's public inputs and hash-pinned references."""

import hashlib
import json

import pytest

from bench.sqlite_benchmark.dataset import load_suite

SPIDER = "spider2-lite"
GOLD = f"{SPIDER}/evaluation_suite/gold"


@pytest.fixture
def manifest(tmp_path):
    def put(relative, contents):
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        data = contents.encode("utf-8")
        path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    bird = {"question_id": 7, "db_id": "books", "difficulty": "simple"}
    bird_row = {
        **bird,
        "question": "How many books were lent?",
        "evidence": "A borrowing has a loan date.",
        "SQL": "SELECT private_bird_reference FROM reference_table",
    }
    spider = {"instance_id": "local001", "db": "city", "external_knowledge": "km.md"}
    prompt = {"question": "Find the longest route.", **spider}
    case_document = put(f"{SPIDER}/resource/documents/km.md", "Distances use km.")
    config = {"instance_id": "local001", "condition_cols": [], "ignore_order": True}
    return {
        "case_count": 2,
        "evaluation": {
            "runtime": {"sqlite_utc_datetime": "2026-12-06 00:00:00"},
            "scoring": {
                "denominator": {
                    "bird_dev_sqlite": 1,
                    "spider2_lite_sqlite": 1,
                    "overall": 2,
                }
            },
            "final_answer_instruction": "Return one SQL query.",
        },
        "bird_dev_sqlite": {
            "cases": [bird],
            "sha256": put("bird/dev.json", json.dumps([bird_row])),
            "database_sha256": {"books": put("bird/databases/books.sqlite", "books")},
        },
        "spider2_lite_sqlite": {
            "cases": [{**spider, "document_sha256": case_document}],
            "question_file_sha256": put(
                f"{SPIDER}/spider2-lite.jsonl", json.dumps(prompt)
            ),
            "database_sha256": {"city": put("spider-databases/city.sqlite", "city")},
            "gold_config_sha256": put(
                f"{GOLD}/spider2lite_eval.jsonl", json.dumps(config)
            ),
            "evaluator_sha256": put(
                f"{SPIDER}/evaluation_suite/evaluate.py", "# pinned script"
            ),
            "gold_sha256": {
                "local001_a.csv": put(
                    f"{GOLD}/exec_result/local001_a.csv", "col\nprivate_csv_value\n"
                )
            },
        },
    }


def test_case_prompts_contain_only_official_inputs(tmp_path, manifest):
    suite = load_suite(manifest, tmp_path)
    cases = {case.key: case for case in suite.cases}
    assert set(cases) == {"bird:7", "spider:local001"}
    assert "How many books were lent?" in cases["bird:7"].prompt
    assert "A borrowing has a loan date." in cases["bird:7"].prompt
    assert "Find the longest route." in cases["spider:local001"].prompt
    assert "Distances use km." in cases["spider:local001"].prompt
    for case in cases.values():
        assert "Return one SQL query." in case.prompt
        assert "private_" not in case.prompt
    assert (
        suite.bird_gold["bird:7"]
        == "SELECT private_bird_reference FROM reference_table"
    )
    assert suite.spider_gold["spider:local001"] == [
        tmp_path / GOLD / "exec_result/local001_a.csv"
    ]


@pytest.mark.parametrize(
    "file",
    [
        "bird/dev.json",
        "bird/databases/books.sqlite",
        f"{SPIDER}/spider2-lite.jsonl",
        "spider-databases/city.sqlite",
        f"{SPIDER}/resource/documents/km.md",
        f"{SPIDER}/evaluation_suite/evaluate.py",
        f"{GOLD}/spider2lite_eval.jsonl",
        f"{GOLD}/exec_result/local001_a.csv",
        f"{GOLD}/exec_result/local001_b.csv",
    ],
)
def test_drift_stops_before_cases_are_used(tmp_path, manifest, file):
    path = tmp_path / file
    if path.exists():
        # Keep JSON/CSV syntactically valid so the check must detect byte drift.
        path.write_bytes(path.read_bytes() + b"\n")
    else:
        path.write_text("col\nunpinned valid alternative\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_suite(manifest, tmp_path)


@pytest.mark.parametrize("dataset", ["bird_dev_sqlite", "spider2_lite_sqlite"])
def test_duplicate_selected_id_is_rejected(tmp_path, manifest, dataset):
    # The counts agree with the list length. The duplicate ID itself is invalid.
    manifest[dataset]["cases"] *= 2
    manifest["evaluation"]["scoring"]["denominator"][dataset] = 2
    manifest["evaluation"]["scoring"]["denominator"]["overall"] = 3
    manifest["case_count"] = 3
    with pytest.raises(ValueError):
        load_suite(manifest, tmp_path)


def test_selected_difficulty_matches_verified_annotation(tmp_path, manifest):
    manifest["bird_dev_sqlite"]["cases"][0]["difficulty"] = "challenging"
    with pytest.raises(ValueError):
        load_suite(manifest, tmp_path)


def test_load_rejects_clock_drift(tmp_path, manifest):
    manifest["evaluation"]["runtime"]["sqlite_utc_datetime"] = "2027-01-01 00:00:00"
    with pytest.raises(ValueError, match="SQLite evaluation clock"):
        load_suite(manifest, tmp_path)
