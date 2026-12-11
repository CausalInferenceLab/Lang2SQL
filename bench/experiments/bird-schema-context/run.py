"""Run the same BIRD cases with three placements of authored schema descriptions."""

import argparse
import asyncio
import hashlib
import json
import os
import random
import re
import sys
import tempfile
import time
from contextvars import ContextVar
from dataclasses import replace
from pathlib import Path
from subprocess import check_output
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
EVALUATOR_SHA = "45922168eaf34515600a067d4a062cd64e54fdde"
PRODUCT_SHA = "9047b954761bd9fd0ccbba1e063e9d886e7d0a3f"
JUDGE_SHA = "0cd13eefffd34d52069a32eee2f5d48b5af7f8f6"
IDS = ("bird:2", "bird:317", "bird:398", "bird:446", "bird:897", "bird:1520")
ARMS = ("baseline", "lookup", "early")
REPETITIONS = 3
SEED = 1520
HEADING = "Supplemental schema descriptions"
TREATMENT = ContextVar("schema_description_treatment", default=("baseline", {}))


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def describe(notes, tables):
    sections = []
    for table in tables:
        note = notes.get(table)
        if not note:
            continue
        lines = [f"{table}: {note['summary']}"]
        lines.extend(
            f"- {col}: {text}" for col, text in note.get("columns", {}).items()
        )
        sections.append("\n".join(lines))
    return "\n\n".join(sections)


class DescribedTools:
    def __init__(self, registry, notes):
        self.registry = registry
        self.notes = notes

    def specs(self):
        return self.registry.specs()

    async def dispatch(self, name, args, ctx, call_id):
        result = await self.registry.dispatch(name, args, ctx, call_id)
        if name == "explore_schema" and not result.is_error:
            details = describe(self.notes, result.tables_with_columns)
            if details:
                result = replace(
                    result, content=f"{result.content}\n\n{HEADING}\n{details}"
                )
        return result


def checkout(path, expected):
    actual = check_output(
        ["git", "-C", str(path), "rev-parse", "HEAD"], text=True
    ).strip()
    if actual != expected:
        raise ValueError(f"Expected {expected}, found {actual}")


def schedule(cases):
    rng = random.Random(SEED)
    for repetition in range(1, REPETITIONS + 1):
        order = list(cases)
        rng.shuffle(order)
        for case in order:
            arms = list(ARMS)
            rng.shuffle(arms)
            for arm in arms:
                yield f"{arm}/{repetition}/{case.key}", (arm, case)


async def produce(args, settings, cases, notes, transport=None):
    from bench.sqlite_benchmark import worker
    from bench.sqlite_benchmark.storage import RunStore
    from lang2sql.harness import loop

    original_prompt = loop.build_system_prompt
    original_tracer = worker._TracedTools
    jobs = dict(schedule(cases))

    async def system_prompt(ctx):
        prompt = await original_prompt(ctx)
        arm, db_notes = TREATMENT.get()
        if arm == "early":
            content = describe(db_notes, sorted(db_notes))
            prompt = replace(
                prompt, content=f"{prompt.content}\n\n## {HEADING}\n{content}"
            )
        return prompt

    def traced(registry, record):
        arm, db_notes = TREATMENT.get()
        if arm != "baseline":
            registry = DescribedTools(registry, db_notes)
        return original_tracer(registry, record)

    evaluation = settings["evaluation"]
    budget = evaluation["api_call_budget"]["per_case"]
    with (
        patch.object(loop, "build_system_prompt", system_prompt),
        patch.object(worker, "_TracedTools", traced),
        RunStore(args.run, settings, list(jobs), budget, args.resume) as store,
    ):
        pending = iter(store.pending())

        async def consume():
            for key in pending:
                arm, case = jobs[key]
                token = TREATMENT.set((arm, notes[case.db_path.stem]))
                try:
                    record = store.start(key)
                    result = await worker.run_case(
                        case, evaluation, record, transport=transport
                    )
                    record.finish(result)
                    print(f"{key} {result['status']}", flush=True)
                finally:
                    TREATMENT.reset(token)

        count = evaluation["runtime"]["max_concurrent_cases"]
        tasks = [asyncio.create_task(consume()) for _ in range(count)]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


def inspection(events, sql):
    inspections = [
        list(
            e["payload"].get("arguments", {}).get("tables")
            or [e["payload"].get("arguments", {}).get("table")]
        )
        for e in events
        if e["kind"] == "tool_call" and e["payload"]["name"] == "explore_schema"
    ]
    observed = {
        event["payload"]["model"]
        for event in events
        if event["kind"] == "model_response"
    }
    return {
        "requests": sum(e["kind"] == "api_request" for e in events),
        "response_models": sorted(observed),
        "first_schema_tables": [name for name in inspections[0] if name]
        if inspections
        else [],
        "yearmonth_explored": any("yearmonth" in tables for tables in inspections),
        "yearmonth_in_final_sql": bool(
            re.search(r"\byearmonth\b", sql or "", re.IGNORECASE)
        ),
    }


def export(args, settings, suite, cases, judge_dir):
    from bench.sqlite_benchmark.scoring import _grade, _query
    from bench.sqlite_benchmark.storage import read_run, read_trace

    sys.path.insert(0, str(judge_dir))
    from prepare import table

    saved, outputs = read_run(args.run)
    if saved != settings or outputs.keys() != dict(schedule(cases)).keys():
        raise ValueError("The run does not contain the complete planned schedule")
    case_rows = []
    instruction = settings["evaluation"]["final_answer_instruction"]
    runtime = settings["evaluation"]["runtime"]
    limits = runtime["sql_timeout_seconds"], runtime["final_result_row_limit"]
    for slot, (arm, case) in schedule(cases):
        raw = outputs[slot]
        ex = _grade(suite, case, raw, runtime, None, None)
        if ex["correct"] not in (0, 1):
            raise ValueError(f"Unresolved EX decision for {slot}: {ex['status']}")
        sql = raw.get("sql")
        context = None
        if sql:
            gold = suite.bird_gold[case.key]
            question = case.prompt.removesuffix("\n\n" + instruction)
            if question == case.prompt:
                raise ValueError(f"Missing submission instruction for {case.key}")
            result = (
                {"execution_status": "invalid_prediction"}
                if ex["status"] == "invalid_prediction"
                else table(*_query(case.db_path, sql, *limits))
            )
            context = {
                "question_and_official_context": question,
                "submission": {"sql": sql, "result": result},
                "official_reference": {
                    "sql": gold,
                    "result": table(*_query(case.db_path, gold, *limits)),
                },
            }
        case_rows.append(
            {
                "run": f"{arm}/{slot.split('/')[1]}",
                "case_id": case.key,
                "ex": ex["correct"],
                "submission_status": ex["status"],
                "failure_reason": raw.get("reason") if not sql else None,
                "trace_summary": inspection(read_trace(args.run, slot), sql),
                "state": context,
            }
        )
    with args.output.open("x", encoding="utf-8") as out:
        json.dump(
            {
                "sources": {"generation": settings, "semantic_judge_commit": JUDGE_SHA},
                "dataset_manifest_sha256": settings["manifest_sha256"],
                "cases": case_rows,
            },
            out,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )


def check(args, settings, cases, notes):
    from bench.sqlite_benchmark.storage import read_trace

    target = next(case for case in cases if case.key == "bird:1520")
    args.resume = False

    async def transport(payload):
        if len(payload["messages"]) == 2:
            message = {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "check",
                        "type": "function",
                        "function": {
                            "name": "explore_schema",
                            "arguments": '{"table":"yearmonth"}',
                        },
                    }
                ],
            }
        else:
            message = {"role": "assistant", "content": "SELECT COUNT(*) FROM yearmonth"}
        return {
            "id": "offline",
            "model": payload["model"],
            "choices": [
                {
                    "message": message,
                    "finish_reason": "tool_calls"
                    if "tool_calls" in message
                    else "stop",
                }
            ],
        }

    with tempfile.TemporaryDirectory() as directory:
        args.run = Path(directory) / "check"
        asyncio.run(produce(args, settings, [target], notes, transport))
        for arm in ARMS:
            trace = read_trace(args.run, f"{arm}/1/{target.key}")
            requests = [
                e["payload"]["request"] for e in trace if e["kind"] == "api_request"
            ]
            assert requests[0]["messages"][1]["content"] == target.prompt
            assert (HEADING in requests[0]["messages"][0]["content"]) == (
                arm == "early"
            )
            returned = [
                m["content"] for m in requests[1]["messages"] if m["role"] == "tool"
            ]
            assert any(HEADING in text for text in returned) == (arm != "baseline")
            assert trace[-1]["payload"]["status"] == "predicted"
    print("All three context paths verified without an API request.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("check", "run", "export"))
    for arg in ("evaluator", "product", "judge", "data", "notes-archive"):
        parser.add_argument("--" + arg, required=True, type=Path)
    parser.add_argument("--run", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.mode in {"run", "export"} and not args.run:
        parser.error("--run is required for this mode")
    if args.mode == "export" and not args.output:
        parser.error("--output is required for export")
    checkout(args.evaluator, EVALUATOR_SHA)
    checkout(args.judge, JUDGE_SHA)
    sys.path.insert(0, str(args.evaluator.resolve()))

    from bench.sqlite_benchmark.bird_notes import load_notes
    from bench.sqlite_benchmark.dataset import load_suite
    from bench.sqlite_benchmark.versioning import bind_product, build_settings

    manifest_path = args.evaluator / "bench/bird-column-notes.json"
    manifest = json.loads(manifest_path.read_bytes())
    os.environ["TZ"] = "UTC"
    time.tzset()
    os.environ["BIRD_DESCRIPTION_ZIP"] = str(args.notes_archive.resolve())
    os.environ.pop("LANG2SQL_QDRANT_URL", None)
    settings = build_settings(manifest_path, manifest, args.product, PRODUCT_SHA)
    settings["experiment"] = {
        "notes_sha256": sha256(HERE / "notes.json"),
        "script_sha256": sha256(Path(__file__)),
        "question_ids": list(IDS),
        "arms": list(ARMS),
        "repetitions": REPETITIONS,
        "ordering_seed": SEED,
    }
    suite = load_suite(manifest, args.data)
    cases = [case for case in suite.cases if case.key in IDS]
    if len(cases) != len(IDS):
        raise ValueError("The public six-case selection does not match the BIRD suite")
    notes = json.loads((HERE / "notes.json").read_bytes())
    load_notes(
        os.environ["BIRD_DESCRIPTION_ZIP"],
        settings["evaluation"]["bird_description_csv_sha256"],
    )
    bind_product(args.product)
    if args.mode == "check":
        check(args, settings, cases, notes)
    elif args.mode == "run":
        asyncio.run(produce(args, settings, cases, notes))
    else:
        export(args, settings, suite, cases, args.judge.resolve())


if __name__ == "__main__":
    main()
