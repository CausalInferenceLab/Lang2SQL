"""Rebuild the inputs for judging existing SQLite benchmark submissions."""

import argparse
import csv
import hashlib
import io
import json
import math
import os
import sys
import time
from functools import cache
from pathlib import Path

# This independent experiment uses the pinned evaluator checkout for data verification
# and the same read-only SQL execution used to produce the original results.
EVALUATOR = "99d0bda27590cd1bd8660dc218844d0cc491baa8"
RUN_FILES = {
    "374": ("249cf17ef79563f6cf3b1c6d65fe218409ce876d", 100),
    "376": ("5393807c9b799a6ad252c8d722b477fe55a8ffe5", 100),
    "378": ("63ec756bbf41ad7dcf66646b153fd03f66b57477", 50),
}
TIE_QUERY = """
WITH ratings AS (
    SELECT player_api_id, overall_rating FROM Player_Attributes
    WHERE SUBSTR(date, 1, 4) = '2010'
)
SELECT DISTINCT player_api_id, overall_rating
FROM ratings
WHERE overall_rating = (SELECT MAX(overall_rating) FROM ratings)
ORDER BY player_api_id
""".strip()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def json_cell(value):
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, bytes):
        return {"bytes_hex": value.hex()}
    return value


def table(columns, rows):
    return {
        "columns": columns,
        "rows": [[json_cell(value) for value in row] for row in rows],
    }


def observed_table(path):
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        return table(next(reader), list(reader))


def verified_table(columns, rows, expected):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(columns)
    writer.writerows(rows)
    actual = {
        "columns": list(columns),
        "row_count": len(rows),
        "csv_sha256": digest(stream.getvalue().encode()),
    }
    if actual != expected:
        raise ValueError("Reconstructed query result differs from the published result")
    return table(columns, rows)


def prepare(evaluator, data, exports):
    from subprocess import check_output

    revision = check_output(
        ["git", "-C", str(evaluator), "rev-parse", "HEAD"], text=True
    ).strip()
    if revision != EVALUATOR:
        raise ValueError(f"Expected evaluator checkout at {EVALUATOR}")
    sys.path.insert(0, str(evaluator.resolve()))
    from bench.sqlite_benchmark.dataset import load_suite
    from bench.sqlite_benchmark.scoring import _query

    os.environ["TZ"] = "UTC"
    time.tzset()
    manifest_bytes = (evaluator / "bench/sqlite-comparison-50x2.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    suite = load_suite(manifest, data)
    cases = {case.key: case for case in suite.cases}
    instruction = manifest["evaluation"]["final_answer_instruction"]
    runtime = manifest["evaluation"]["runtime"]

    @cache
    def query(case_id, sql):
        return _query(
            cases[case_id].db_path,
            sql,
            runtime["sql_timeout_seconds"],
            runtime["final_result_row_limit"],
        )

    records = []
    sources = {}
    for run, (git_blob, expected_cases) in RUN_FILES.items():
        raw = (exports / run / "submissions.json").read_bytes()
        if hashlib.sha1(f"blob {len(raw)}\0".encode() + raw).hexdigest() != git_blob:
            raise ValueError(
                f"PR #{run} submissions differ from the published snapshot"
            )
        export = json.loads(raw)
        run_cases = cases.keys() if run != "378" else suite.bird_gold.keys()
        if (
            export["format_version"] != 1
            or not export["summary"]["complete"]
            or export["cases"].keys() != run_cases
            or len(run_cases) != expected_cases
        ):
            raise ValueError(f"Incomplete or incompatible experiment #{run}")
        sources[run] = {
            "evaluator_commit": export["settings"]["evaluator_commit"],
            "product_commit": export["settings"]["product_commit"],
            "manifest_sha256": export["settings"]["manifest_sha256"],
            "submissions_sha256": digest(raw),
        }
        for case_id, entry in sorted(export["cases"].items()):
            case = cases[case_id]
            prompt = case.prompt.removesuffix("\n\n" + instruction)
            if prompt == case.prompt:
                raise ValueError(f"Could not identify original prompt for {case_id}")
            status = entry["grade"]["status"]
            submission = entry["submission"]
            state = None
            if sql := submission.get("sql"):
                try:
                    output = verified_table(
                        *query(case_id, sql), entry["submission_result"]
                    )
                    if case_id in suite.bird_gold:
                        gold_sql = suite.bird_gold[case_id]
                        reference = {
                            "sql": gold_sql,
                            "result": verified_table(
                                *query(case_id, gold_sql), entry["reference_result"]
                            ),
                        }
                    else:
                        reference = {
                            "accepted_results": [
                                observed_table(path)
                                for path in suite.spider_gold[case_id]
                            ]
                        }
                except ValueError as error:
                    raise ValueError(f"PR #{run}, {case_id}: {error}") from error
                state = {
                    "question_and_official_context": prompt,
                    "submission": {"sql": sql, "result": output},
                    "official_reference": reference,
                }
                if case_id == "bird:1034":
                    state["verified_database_evidence"] = {
                        "sql": TIE_QUERY,
                        "result": table(*query(case_id, TIE_QUERY)),
                    }
            records.append(
                {
                    "run": run,
                    "case_id": case_id,
                    "ex": entry["grade"]["correct"],
                    "submission_status": status,
                    "state": state,
                }
            )
    return {
        "sources": sources,
        "dataset_manifest_sha256": digest(manifest_bytes),
        "cases": records,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evaluator", type=Path, required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--exports", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bundle = prepare(args.evaluator, args.data, args.exports)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(
            bundle, output, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        )
    print(
        f"Prepared {sum(row['state'] is not None for row in bundle['cases'])}/{len(bundle['cases'])} submissions"
    )


if __name__ == "__main__":
    main()
