"""Resolve the frozen BIRD and Spider releases into model inputs and scoring data."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

from .sqlite_clock import SQLITE_UTC_DATETIME


@dataclass(frozen=True)
class Case:
    key: str
    db_path: Path
    prompt: str
    difficulty: str | None = None


@dataclass(frozen=True)
class Suite:
    cases: list[Case]
    bird_gold: dict[str, str]
    spider_gold: dict[str, list[Path]]
    spider_config: dict[str, dict]
    spider_evaluator: Path


def _verify(path: Path, expected: str) -> None:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
    if hasher.hexdigest() != expected:
        raise ValueError(f"SHA-256 mismatch: {path}")


def _index(rows, field: str) -> dict:
    indexed = {}
    for row in rows:
        key = row[field]
        if key in indexed:
            raise ValueError(f"Duplicate {field}: {key}")
        indexed[key] = row
    return indexed


def _basename(name: str) -> str:
    if not isinstance(name, str) or not name or Path(name).name != name or name == "..":
        raise ValueError(f"Invalid source filename: {name!r}")
    return name


def _verify_databases(root: Path, dataset: dict, field: str) -> dict[str, Path]:
    selected = {entry[field] for entry in dataset["cases"]}
    digests = dataset["database_sha256"]
    if selected != set(digests):
        raise ValueError("Selected database IDs differ from the pinned database list")
    paths = {}
    for db in sorted(selected):
        path = root / (_basename(db) + ".sqlite")
        _verify(path, digests[db])
        paths[db] = path.resolve()
    return paths


def _text(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing {field}")
    return value


def _prompt(question: str, attachment: str, instruction: str) -> str:
    parts = [_text(question, "question")]
    if attachment:
        parts.append(attachment)
    parts.append(instruction)
    return "\n\n".join(parts)


def _load_bird(dataset: dict, directory: Path, instruction: str):
    source = directory / "dev.json"
    _verify(source, dataset["sha256"])
    questions = _index(json.loads(source.read_bytes()), "question_id")
    databases = _verify_databases(directory / "databases", dataset, "db_id")

    cases, gold = [], {}
    for qid, entry in _index(dataset["cases"], "question_id").items():
        row = questions.get(qid)
        if type(qid) is not int or row is None:
            raise ValueError(f"Invalid BIRD question ID: {qid}")
        if any(entry[field] != row[field] for field in ("db_id", "difficulty")):
            raise ValueError(f"BIRD metadata mismatch: {qid}")
        evidence = row["evidence"]
        if evidence is not None and not isinstance(evidence, str):
            raise ValueError(f"Invalid BIRD evidence: {qid}")
        attachment = (
            f"[BIRD evidence]\n{evidence}" if evidence and evidence.strip() else ""
        )
        key = f"bird:{qid}"
        cases.append(
            Case(
                key,
                databases[row["db_id"]],
                _prompt(row["question"], attachment, instruction),
                row["difficulty"],
            )
        )
        gold[key] = _text(row["SQL"], f"BIRD reference SQL for {qid}")
    return cases, gold


def _load_spider(dataset: dict, data_dir: Path, instruction: str):
    root = data_dir / "spider2-lite"
    source = root / "spider2-lite.jsonl"
    suite = root / "evaluation_suite"
    evaluator = suite / "evaluate.py"
    config = suite / "gold" / "spider2lite_eval.jsonl"
    gold_dir = suite / "gold" / "exec_result"
    _verify(source, dataset["question_file_sha256"])
    _verify(config, dataset["gold_config_sha256"])
    _verify(evaluator, dataset["evaluator_sha256"])
    questions = _index(map(json.loads, source.read_bytes().splitlines()), "instance_id")
    standards = _index(map(json.loads, config.read_bytes().splitlines()), "instance_id")
    databases = _verify_databases(data_dir / "spider-databases", dataset, "db")

    cases, gold, rules = [], {}, {}
    gold_hashes = dataset["gold_sha256"]
    seen_gold = set()
    for instance, entry in _index(dataset["cases"], "instance_id").items():
        row = questions.get(instance)
        if (
            row is None
            or instance not in standards
            or not re.fullmatch(r"local[0-9]+", instance)
        ):
            raise ValueError(f"Missing Spider question or scoring rule: {instance}")
        if any(entry[field] != row[field] for field in ("db", "external_knowledge")):
            raise ValueError(f"Spider metadata mismatch: {instance}")
        attachment = ""
        document = row["external_knowledge"]
        if document:
            path = root / "resource" / "documents" / _basename(document)
            _verify(path, entry["document_sha256"])
            attachment = (
                f"[Reference document: {document}]\n{path.read_bytes().decode('utf-8')}"
            )
        elif entry["document_sha256"] is not None:
            raise ValueError(f"Unexpected Spider document digest: {instance}")

        key = f"spider:{instance}"
        cases.append(
            Case(
                key,
                databases[row["db"]],
                _prompt(row["question"], attachment, instruction),
            )
        )
        # The official scorer prefers an exact basename, then ordered lettered alternatives.
        pattern = re.compile(re.escape(instance) + r"(?:_[a-z])?\.csv")
        files = sorted(
            p for p in gold_dir.glob(instance + "*.csv") if pattern.fullmatch(p.name)
        )
        if not files:
            raise ValueError(f"No Spider reference CSV for {instance}")
        for path in files:
            if path.name not in gold_hashes:
                raise ValueError(f"Unpinned Spider reference CSV: {path.name}")
            _verify(path, gold_hashes[path.name])
            seen_gold.add(path.name)
        exact = gold_dir / f"{instance}.csv"
        gold[key] = [exact] if exact in files else files
        rules[key] = standards[instance]
    if seen_gold != set(gold_hashes):
        raise ValueError("Spider reference CSV files differ from the pinned list")
    return cases, gold, rules, evaluator


def load_suite(manifest: dict, data_dir: Path) -> Suite:
    """Validate every selected source before returning a model-visible Case."""
    evaluation = manifest["evaluation"]
    if evaluation.get("runtime", {}).get("sqlite_utc_datetime") != SQLITE_UTC_DATETIME:
        raise ValueError(
            f"The SQLite evaluation clock must be fixed at {SQLITE_UTC_DATETIME} UTC"
        )
    expected = evaluation["scoring"]["denominator"]
    for name in ("bird_dev_sqlite", "spider2_lite_sqlite"):
        if len(manifest[name]["cases"]) != expected[name]:
            raise ValueError(f"Wrong number of selected cases: {name}")
    total = expected["bird_dev_sqlite"] + expected["spider2_lite_sqlite"]
    if total != manifest["case_count"] or total != expected["overall"]:
        raise ValueError("Case count differs from the declared denominator")
    instruction = _text(
        evaluation["final_answer_instruction"], "final answer instruction"
    )
    bird, bird_gold = _load_bird(
        manifest["bird_dev_sqlite"], data_dir / "bird", instruction
    )
    spider, spider_gold, config, evaluator = _load_spider(
        manifest["spider2_lite_sqlite"], data_dir, instruction
    )
    return Suite(bird + spider, bird_gold, spider_gold, config, evaluator)
