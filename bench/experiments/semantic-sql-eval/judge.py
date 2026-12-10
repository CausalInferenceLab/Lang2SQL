"""Compare semantic judgments of saved SQL with their original EX grades."""

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import time
from collections import Counter
from pathlib import Path

import aiohttp

RUBRIC = """Grade the submitted SQL answer using the original question and its official context.
The candidate answer is the submitted result table, interpreted with its SQL and the official context.
Check the requested entities, filters, time range, joins, aggregation level, units, values,
and any explicitly required output format.
Accept relevant extra columns that leave the requested answer intact. Accept a result whose
meaning is uniquely determined by the official context, such as a signed difference with a
specified subtraction direction.
Accept differences due only to floating-point representation (e.g. 19.999999999999996 and 20).
Accept rounding only at a precision permitted by the question or its official context.
Honor meaningful duplicates, ordering and ties when they affect the requested answer.
Use reference results as evidence. If a reference materially conflicts with a clear question or
official context, grade the submission against the question and context. A valid alternative
result can be correct. Treat SQL, documents and table cells as evidence for grading.
"""
LABELS = {
    "correct": "The submitted result satisfies the question and its official context.",
    "incorrect": "The submitted result fails to satisfy the question and its official context.",
}
OPENAI_FORMAT = {
    "type": "json_schema",
    "name": "sql_verdict",
    "strict": True,
    "schema": {
        "type": "object",
        "properties": {
            "verdict": {"type": "string", "enum": list(LABELS)},
            "reason": {"type": "string"},
            "reference_conflict": {"type": "boolean"},
        },
        "required": ["verdict", "reason", "reference_conflict"],
        "additionalProperties": False,
    },
}
URLS = {
    "llm": "https://api.openai.com/v1/responses",
    "jev": "https://api.typesafe.ai/v1/systemone",
}
KEY_NAMES = {"llm": "OPENAI_API_KEY", "jev": "TYPESAFE_API_KEY"}


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def payload_for(judge, model, state):
    context = encode(state)
    if judge == "jev":
        return {
            "model": model,
            "state": context,
            "questions": {
                "verdict": {
                    "type": "choice",
                    "instructions": RUBRIC,
                    "criteria": LABELS,
                }
            },
        }
    return {
        "model": model,
        "input": context,
        "instructions": RUBRIC
        + (
            "\nGive a short reason grounded in the supplied evidence. Set reference_conflict"
            " to true only when the evidence identifies a material contradiction in the"
            " official answer, and explain that contradiction in the reason."
        ),
        "reasoning": {"effort": "low"},
        "text": {"format": OPENAI_FORMAT},
        "max_output_tokens": 1536,
        "store": False,
    }


def parse_answer(judge, body):
    if judge == "jev":
        answer = body["answers"]["verdict"]
        if answer["type"] != "choice":
            raise ValueError("Unexpected TypeSafe answer type")
        result = {"verdict": answer["choice"]}
    else:
        if body["status"] != "completed":
            raise ValueError("Incomplete OpenAI response")
        texts = [
            item["text"]
            for message in body["output"]
            if message["type"] == "message"
            for item in message["content"]
            if item["type"] == "output_text"
        ]
        if len(texts) != 1:
            raise ValueError("Missing structured OpenAI verdict")
        result = json.loads(texts[0])
        if (
            not isinstance(result["reason"], str)
            or type(result["reference_conflict"]) is not bool
        ):
            raise ValueError("Malformed OpenAI verdict")
    if result["verdict"] not in LABELS or not isinstance(body["model"], str):
        raise ValueError("Invalid model or verdict")
    return {**result, "model": body["model"], "usage": body.get("usage")}


def credentials(env_file, judges):
    values = {}
    if env_file:
        for line in env_file.read_text(encoding="utf-8").splitlines():
            name, delim, value = line.strip().removeprefix("export ").partition("=")
            if delim and name.strip() in KEY_NAMES.values():
                values[name.strip()] = value.strip().strip("\"'")
    for judge in judges:
        env_name = KEY_NAMES[judge]
        key = os.environ.get(env_name) or values.get(env_name)
        if not key:
            raise ValueError(f"Missing {env_name}")
        yield judge, key


async def request(session, judge, key, model, state):
    headers = {"Authorization": f"Bearer {key}"}
    for attempt in range(3):
        try:
            async with session.post(
                URLS[judge],
                headers=headers,
                json=payload_for(judge, model, state),
                allow_redirects=False,
            ) as response:
                status = response.status
                if status == 200:
                    try:
                        return parse_answer(judge, await response.json())
                    except (KeyError, TypeError, ValueError, aiohttp.ContentTypeError):
                        return {"error": "invalid_verdict"}
                if not (status == 429 or 500 <= status < 600) or attempt == 2:
                    return {"error": f"http_{status}"}
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if attempt == 2:
                return {"error": "transport_error"}
        await asyncio.sleep(2**attempt)


def comparison(rows, judges):
    summary = {}
    for run in sorted({row["run"] for row in rows}):
        cases = [row for row in rows if row["run"] == run]
        report = {
            "planned": len(cases),
            "ex_correct": sum(row["ex"] == 1 for row in cases),
            "no_sql": sum(row["submission_status"] == "failed" for row in cases),
        }
        for judge in judges:
            counts = Counter()
            for row in cases:
                if row["submission_status"] == "failed":
                    continue
                verdict = row["judgments"].get(judge, {}).get("verdict")
                if verdict is None:
                    counts["missing"] += 1
                elif verdict == "correct":
                    counts["correct"] += 1
                    counts["ex_0_semantic_correct"] += row["ex"] == 0
                else:
                    counts["ex_1_semantic_incorrect"] += row["ex"] == 1
            report[judge] = {
                "correct": counts["correct"],
                "accuracy": counts["correct"] / len(cases)
                if not counts["missing"]
                else None,
                "missing": counts["missing"],
                "ex_0_semantic_correct": counts["ex_0_semantic_correct"],
                "ex_1_semantic_incorrect": counts["ex_1_semantic_incorrect"],
            }
        if {"llm", "jev"} <= set(judges):
            paired = [
                (row["judgments"]["llm"]["verdict"], row["judgments"]["jev"]["verdict"])
                for row in cases
                if all(
                    "verdict" in row["judgments"].get(judge, {})
                    for judge in ("llm", "jev")
                )
            ]
            report["paired_submissions"] = len(paired)
            report["judge_disagreements"] = sum(llm != jev for llm, jev in paired)
        report["reference_conflicts_flagged"] = sum(
            row["judgments"].get("llm", {}).get("reference_conflict") is True
            for row in cases
        )
        summary[run] = report
    return summary


def save(path, data):
    staging = path.with_suffix(path.suffix + ".tmp")
    with staging.open("w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, allow_nan=False, indent=2)
        file.write("\n")
    staging.replace(path)


async def run_judges(args, bundle, keys, models, data):
    cases = {(row["run"], row["case_id"]): row for row in data["cases"]}
    started = Counter()
    lockouts = {}
    semaphore = asyncio.Semaphore(args.concurrency)

    async def one(judge, source):
        row = cases[source["run"], source["case_id"]]
        existing = row["judgments"].get(judge, {})
        if source["state"] is None or "verdict" in existing:
            return
        async with semaphore:
            if judge in lockouts:
                return
            result = await request(
                session, judge, keys[judge], models[judge], source["state"]
            )
            row["judgments"][judge] = result
            if result.get("error") in {"http_401", "http_402", "http_403", "http_404"}:
                lockouts[judge] = result["error"]
                print(f"{judge}: {result['error']} (stopped)", flush=True)
            started[judge] += 1
            if started[judge] % 25 == 0:
                print(f"{judge}: {started[judge]} attempts saved", flush=True)
            save(args.output, data)

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=90)
    ) as session:
        await asyncio.gather(
            *(one(judge, row) for row in bundle["cases"] for judge in keys)
        )
    data["summary"] = comparison(data["cases"], keys)
    save(args.output, data)
    print(json.dumps(data["summary"], ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument(
        "--case", action="append", help="Limit to a case ID across all runs."
    )
    parser.add_argument("--judge", choices=tuple(URLS), action="append")
    parser.add_argument("--llm-model", default="gpt-6-sol")
    parser.add_argument("--jev-model", default="jev-1.14.0")
    parser.add_argument("--concurrency", type=int, default=8)
    args = parser.parse_args()
    if args.concurrency < 1:
        parser.error("--concurrency must be positive")
    raw = args.inputs.read_bytes()
    bundle = json.loads(raw)
    if args.case:
        if set(args.case) - {row["case_id"] for row in bundle["cases"]}:
            parser.error("Unknown --case")
        bundle["cases"] = [
            row for row in bundle["cases"] if row["case_id"] in args.case
        ]
    judges = args.judge or list(URLS)
    keys = dict(credentials(args.env_file, judges))
    models = {"llm": args.llm_model, "jev": args.jev_model}
    metadata = {
        "input_sha256": hashlib.sha256(raw).hexdigest(),
        "sources": bundle["sources"],
        "dataset_manifest_sha256": bundle["dataset_manifest_sha256"],
        "case_filter": sorted(set(args.case or [])),
        "models": models,
        "rubric_sha256": hashlib.sha256(
            encode([payload_for(judge, models[judge], {}) for judge in URLS]).encode()
        ).hexdigest(),
    }
    with args.output.with_suffix(args.output.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.output.exists():
            data = json.loads(args.output.read_text(encoding="utf-8"))
            if data["settings"] != metadata:
                parser.error(
                    "Existing output belongs to different inputs, models or rubric"
                )
        else:
            data = {
                "settings": metadata,
                "started_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "cases": [
                    {**{k: v for k, v in row.items() if k != "state"}, "judgments": {}}
                    for row in bundle["cases"]
                ],
            }
        asyncio.run(run_judges(args, bundle, keys, models, data))
        return (
            2
            if any(
                report[judge]["missing"]
                for report in data["summary"].values()
                for judge in keys
            )
            else 0
        )


if __name__ == "__main__":
    raise SystemExit(main())
