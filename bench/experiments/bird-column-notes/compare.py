"""Compare the BIRD cases in two run directories without publishing model text."""

import argparse
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from bird_notes import load_notes
from prepare import CSV_DIGEST


@dataclass
class NoteResult:
    content: str
    columns: set[tuple[str, str]]


def description_columns(content, tables, catalog):
    """Match a full dictionary note in its formatted table/column section."""
    found = set()
    for table in tables:
        header = re.search(rf"(?m)^{re.escape(table)}(?: \(view\))?\n(?=- )", content)
        if not header:
            continue
        columns = content[header.end() :].split("\nSample rows:", 1)[0] + "\n"
        for column, note in catalog.get(table, {}).items():
            pattern = rf"(?m)^- {re.escape(column)}: [^\n]*? — {re.escape(note)}\n"
            if re.search(pattern, columns):
                found.add((table, column))
    return found


def inspect_case(conn, key, catalog, tool_specs):
    events = conn.execute(
        "SELECT kind, payload FROM events WHERE case_key=? ORDER BY seq", (key,)
    )
    metrics = Counter()
    details = []
    note_results = {}
    awaiting_next_request = set()
    delivered = set()
    first = None
    for kind, raw in events:
        payload = json.loads(raw)
        if kind == "tool_call" and payload["name"] == "explore_schema":
            args = payload["arguments"]
            tables = args.get("tables") or (
                [args["table"]] if args.get("table") else []
            )
            if tables:
                details.append(tables)
        if kind == "tool_result" and payload["name"] == "explore_schema":
            metrics["schema_calls"] += 1
            metrics["schema_errors"] += int(payload["is_error"])
            content = payload["content"]
            columns = description_columns(
                content, payload["tables_with_columns"], catalog
            )
            if columns:
                note_results[payload["call_id"]] = NoteResult(content, columns)
                awaiting_next_request.add(payload["call_id"])
        if kind == "api_request":
            request = payload["request"]
            if first is None:
                first = request
            if request.get("tools") != tool_specs:
                raise ValueError(f"Different tool specs: {key}")
            metrics["api_requests"] += 1
            for msg in request["messages"]:
                call_id = msg.get("tool_call_id")
                if (
                    call_id in awaiting_next_request
                    and note_results[call_id].content == msg["content"]
                ):
                    delivered.add(call_id)
            awaiting_next_request.clear()
        if kind == "model_response":
            metrics["input_tokens"] += payload["usage"]["prompt_tokens"]
            metrics["output_tokens"] += payload["usage"]["completion_tokens"]
        if kind == "seed_column_notes":
            metrics["seeded_columns"] = payload["columns"]
    metrics["detail_calls"] = len(details)
    metrics["note_result_calls"] = len(note_results)
    metrics["note_delivered_calls"] = len(delivered)
    row = dict(metrics)
    if key == "bird:523":
        row["table_arguments"] = details
        row["received_set_language_note"] = any(
            ("set_translations", "language") in note_results[i].columns
            for i in delivered
        )
    return first, row


def compare(baseline, candidate, manifest, archive):
    catalog = load_notes(archive, CSV_DIGEST)
    cases = json.loads(manifest.read_bytes())["bird_dev_sqlite"]["cases"]
    grades = [
        json.loads((run / "grades.json").read_bytes()) for run in (baseline, candidate)
    ]
    expected_keys = {f"bird:{case['question_id']}" for case in cases}
    for arm in grades:
        if {key for key in arm if key.startswith("bird:")} != expected_keys:
            raise ValueError("BIRD case IDs differ from the manifest")
    rows = {}
    tool_specs = None
    for arm, directory, scores in zip(
        ("baseline", "candidate"), (baseline, candidate), grades
    ):
        uri = (directory / "run.sqlite3").resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            for case in cases:
                key = f"bird:{case['question_id']}"
                if tool_specs is None:
                    (payload,) = conn.execute(
                        "SELECT payload FROM events WHERE case_key=? AND kind='api_request' ORDER BY seq LIMIT 1",
                        (key,),
                    ).fetchone()
                    tool_specs = json.loads(payload)["request"]["tools"]
                first, counts = inspect_case(
                    conn, key, catalog[case["db_id"]], tool_specs
                )
                if first is None:
                    raise ValueError(f"Missing first request: {key}")
                row = rows.setdefault(key, {"difficulty": case["difficulty"]})
                if arm == "baseline":
                    row["_first"] = first
                else:
                    row["same_first_request"] = row.pop("_first") == first
                row[arm] = {**counts, "status": scores[key]["status"]}
                if scores[key]["status"] == "failed":
                    row[arm]["reason"] = scores[key]["detail"]
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "manifest", "archive"):
        parser.add_argument(name, type=Path)
    result = compare(**vars(parser.parse_args()))
    print(json.dumps(result, ensure_ascii=False, indent=2))
