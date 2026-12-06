"""Run a pinned evaluator against an independently selected product checkout."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

from .dataset import load_suite
from .scoring import score_suite
from .storage import RunStore, lock_output, read_run, read_trace
from .versioning import bind_product, build_settings, verify_rescore

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "bench" / "sqlite-comparison-50x2.json"


def arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "run", "score", "trace"):
        cmd = commands.add_parser(name)
        if name != "trace":
            cmd.add_argument("--manifest", type=Path, default=MANIFEST)
            cmd.add_argument("--data-dir", type=Path, required=True)
        if name in ("check", "run"):
            cmd.add_argument("--product-root", type=Path, default=ROOT)
            cmd.add_argument(
                "--product-commit",
                help="Full target SHA; defaults to manifest baseline",
            )
        if name != "check":
            cmd.add_argument("--output", type=Path, required=True)
        if name == "check":
            cmd.add_argument("--show-input", metavar="DATASET:ID")
        if name == "run":
            cmd.add_argument("--resume", action="store_true")
        if name == "trace":
            cmd.add_argument("--case", required=True, metavar="DATASET:ID")
    return parser.parse_args(argv)


def show(value):
    print(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False))


async def generate(store, cases, evaluation, *, transport=None):
    # Import after bind_product so that the product under test owns every tool.
    from .worker import run_case

    remaining = iter(store.pending())
    by_key = {case.key: case for case in cases}

    async def process():
        for key in remaining:
            record = store.start(key)
            result = await run_case(
                by_key[key], evaluation, record, transport=transport
            )
            record.finish(result)
            print(f"{key} {result['status']}", file=sys.stderr, flush=True)

    count = evaluation["runtime"]["max_concurrent_cases"]
    if count < 1:
        raise ValueError("max_concurrent_cases must be positive")
    tasks = [asyncio.create_task(process()) for _ in range(count)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def main(argv=None):
    args = arguments(argv)
    if args.command == "trace":
        for event in read_trace(args.output, args.case):
            print(json.dumps(event, ensure_ascii=False))
        return 0

    # SQLite delegates the localtime/utc modifiers to the host C library.
    # Configure the CLI process before opening case connections or starting workers.
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    elif time.timezone or time.daylight:
        raise ValueError(
            "Run the evaluator in UTC to reproduce SQLite timezone conversions"
        )

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    evaluation = manifest["evaluation"]
    if args.command == "score":
        with lock_output(args.output):
            settings, results = read_run(args.output)
            verify_rescore(settings, args.manifest)
            suite = load_suite(manifest, args.data_dir)
            summary = score_suite(suite, results, evaluation, args.output)
    else:
        target = args.product_commit or manifest["baseline"]["commit"]
        settings = build_settings(
            args.manifest,
            manifest,
            args.product_root,
            target,
            require_clean=args.command == "run",
        )
        suite = load_suite(manifest, args.data_dir)
        if args.command == "check":
            if args.show_input:
                case = next((c for c in suite.cases if c.key == args.show_input), None)
                if case is None:
                    raise ValueError(f"Unknown case: {args.show_input}")
                print(case.prompt)
            else:
                show(
                    {
                        "evaluator": settings["evaluator_commit"],
                        "product": target,
                        "verified_cases": len(suite.cases),
                        "model_api_calls": 0,
                    }
                )
            return 0
        if not os.environ.get(evaluation["api_key_env"], "").strip():
            raise ValueError(f"Live run requires {evaluation['api_key_env']}")
        bind_product(args.product_root)
        keys = [case.key for case in suite.cases]
        limit = evaluation["api_call_budget"]
        if len(keys) * limit["per_case"] != limit["total"]:
            raise ValueError("Case count and API budget do not match the protocol")
        with RunStore(
            args.output, settings, keys, limit["per_case"], args.resume
        ) as store:
            asyncio.run(generate(store, suite.cases, evaluation))
            summary = score_suite(suite, store.results(), evaluation, args.output)

    show(summary)
    return 0 if summary["complete"] else 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        sys.exit(f"benchmark: {exc}")
