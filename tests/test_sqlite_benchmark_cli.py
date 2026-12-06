"""Exercise the four benchmark commands with one offline submission."""

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

from bench.sqlite_benchmark import __main__ as cli
from bench.sqlite_benchmark.dataset import Case, Suite
from bench.sqlite_benchmark.provider import BenchmarkLLM
from bench.sqlite_benchmark.storage import RunStore, read_run


def test_check_run_trace_and_offline_rescore(tmp_path, monkeypatch, capsys):
    manifest = json.loads(cli.MANIFEST.read_bytes())
    evaluation = manifest["evaluation"]
    evaluation["api_call_budget"]["total"] = evaluation["api_call_budget"]["per_case"]
    evaluation["scoring"]["denominator"] = {
        "bird_dev_sqlite": 1,
        "spider2_lite_sqlite": 0,
        "overall": 1,
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    db = tmp_path / "numbers.sqlite"
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("CREATE TABLE numbers(n INTEGER)")
    case = Case("bird:7", db, "Which number follows six?", "simple")
    suite = Suite([case], {case.key: "SELECT 7"}, {}, {}, tmp_path / "unused.py")
    monkeypatch.setattr(cli, "load_suite", lambda manifest, data_dir: suite)

    # The selected product differs from the evaluator's default checkout and baseline SHA.
    product = Path(__file__).resolve().parents[1]
    target = "b" * 40
    settings = {"product_commit": target, "evaluator_commit": "a" * 40}
    monkeypatch.setattr(cli, "ROOT", tmp_path / "evaluator")
    monkeypatch.setattr(sys, "path", list(sys.path))

    build = Mock(return_value=settings)
    monkeypatch.setattr(cli, "build_settings", build)
    bind = Mock(wraps=cli.bind_product)
    monkeypatch.setattr(cli, "bind_product", bind)
    common = ["--manifest", str(manifest_path), "--data-dir", str(tmp_path)]
    selected = ["--product-root", str(product), "--product-commit", target]
    monkeypatch.delenv(evaluation["api_key_env"], raising=False)
    assert cli.main(["check", *common, *selected, "--show-input", case.key]) == 0
    assert capsys.readouterr().out.strip() == case.prompt
    build.assert_called_once_with(
        manifest_path, manifest, product, target, require_clean=False
    )
    bind.assert_not_called()

    async def offline_response(self, payload):
        assert payload["messages"][-1]["content"] == case.prompt
        return {
            "model": evaluation["model"],
            "choices": [
                {
                    "message": {"role": "assistant", "content": "SELECT 7"},
                    "finish_reason": "stop",
                }
            ],
        }, None

    monkeypatch.setattr(BenchmarkLLM, "_post", offline_response)
    monkeypatch.setenv(evaluation["api_key_env"], "offline-fixture")
    output = tmp_path / "run"
    destination = ["--output", str(output)]
    assert cli.main(["run", *common, *selected, *destination]) == 0
    build.assert_called_with(
        manifest_path, manifest, product, target, require_clean=True
    )
    bind.assert_called_once_with(product)
    assert json.loads(capsys.readouterr().out)["overall"]["correct"] == 1
    saved_settings, results = read_run(output)
    assert saved_settings == settings
    assert results[case.key]["sql"] == "SELECT 7"

    monkeypatch.delenv(evaluation["api_key_env"])
    assert cli.main(["trace", *destination, "--case", case.key]) == 0
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert sum(event["kind"] == "api_request" for event in events) == 1
    assert events[-1]["payload"] == {"status": "predicted", "sql": "SELECT 7"}

    verify = Mock()
    monkeypatch.setattr(cli, "verify_rescore", verify)
    (output / "summary.json").unlink()
    assert cli.main(["score", *common, *destination]) == 0
    verify.assert_called_once_with(settings, manifest_path)
    rescored = json.loads(capsys.readouterr().out)
    assert rescored == json.loads((output / "summary.json").read_bytes())
    assert rescored["overall"]["accuracy"] == 1.0

    partial = tmp_path / "unfinished"
    with RunStore(partial, settings, [case.key], 8, resume=False):
        pass
    assert cli.main(["score", *common, "--output", str(partial)]) == 2
    assert json.loads(capsys.readouterr().out)["overall"]["accuracy"] is None
    bind.assert_called_once_with(product)
