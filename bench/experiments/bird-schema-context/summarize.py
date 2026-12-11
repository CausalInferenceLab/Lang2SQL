"""Summarize the public result file without DB access or model calls."""

import argparse
import json
from collections import Counter, defaultdict
from itertools import product
from pathlib import Path


def mark(row, judge):
    if judge == "ex":
        return row["ex"]
    if row["submission_status"] == "failed":
        return 0
    label = row["judgments"].get(judge, {}).get("verdict")
    return {"correct": 1, "incorrect": 0, None: None}[label]


def summary(result):
    config = result["settings"]["sources"]["generation"]["experiment"]
    arms = config["arms"]
    ids = config["question_ids"]
    repeats = config["repetitions"]
    matched = defaultdict(list)
    unique = set()
    for row in result["cases"]:
        arm, repeat = row["run"].split("/")
        key = (arm, int(repeat), row["case_id"])
        if key in unique:
            raise ValueError(f"Duplicate observation: {key}")
        unique.add(key)
        matched[arm].append(row)
        matched[arm, row["case_id"]].append(row)
    if unique != set(product(arms, range(1, repeats + 1), ids)):
        raise ValueError("Results do not match the configured schedule")
    by_arm = {}
    marks = ("ex", "llm", "jev")
    for arm in arms:
        rows = matched[arm]
        counts = {}
        for judge in marks:
            ratings = Counter(mark(row, judge) for row in rows)
            counts[judge] = {"correct": ratings[1], "unjudged": ratings[None]}
        traces = [row["trace_summary"] for row in matched[arm, "bird:1520"]]
        by_arm[arm] = {
            "planned": len(rows),
            "sql_submitted": sum(row["submission_status"] != "failed" for row in rows),
            "model_requests": sum(row["trace_summary"]["requests"] for row in rows),
            "scores": counts,
            "by_case": {
                key: {
                    judge: sum(mark(row, judge) == 1 for row in matched[arm, key])
                    for judge in marks
                }
                for key in ids
            },
            "yearmonth_explored": sum(row["yearmonth_explored"] for row in traces),
            "yearmonth_used": sum(row["yearmonth_in_final_sql"] for row in traces),
        }
    return by_arm


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    print(json.dumps(summary(json.loads(args.results.read_bytes())), indent=2))


if __name__ == "__main__":
    main()
