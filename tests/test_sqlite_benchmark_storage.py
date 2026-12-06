import subprocess
import sys
from pathlib import Path

import pytest

from bench.sqlite_benchmark.storage import (
    BudgetExhausted,
    RunStore,
    lock_output,
    read_run,
    read_trace,
)


@pytest.mark.parametrize(
    "result",
    [
        {"status": "predicted", "sql": "SELECT 1"},
        {"status": "failed", "reason": "no_final_answer"},
    ],
)
def test_budget_and_terminal_record_are_durable(tmp_path, result):
    output = tmp_path / "run"
    settings = {"runner": "a", "target": "b"}
    case_key = "bird:7"
    with RunStore(output, settings, [case_key], 2, False) as store:
        case = store.start(case_key)
        # Serialization failure must not reserve a paid request.
        with pytest.raises(TypeError):
            case.reserve({"invalid": object()})
        assert case.reserve({"role": "user"}) == 1
        case.event("tool_result", name="run_sql", tool_call_id="call-1")
        assert case.reserve({"role": "tool"}) == 2
        with pytest.raises(BudgetExhausted):
            case.reserve({"role": "tool"})
        case.finish(result)
        with pytest.raises(ValueError, match="not running"):
            case.finish({"status": "failed"})
        assert read_run(output) == (settings, {case_key: result})
        with (
            pytest.raises(RuntimeError, match="already has a writer"),
            lock_output(output),
        ):
            pass
    with lock_output(output):
        events = read_trace(output, case_key)
        assert [event["kind"] for event in events] == [
            "case_started",
            "api_request",
            "tool_result",
            "api_request",
            "case_finished",
        ]
        assert [event["seq"] for event in events] == sorted(
            event["seq"] for event in events
        )
        assert events[3]["payload"] == {"attempt": 2, "request": {"role": "tool"}}
        assert events[-1]["payload"] == result
    with RunStore(output, settings, [case_key], 2, True) as store:
        assert store.pending() == []
        assert store.results() == {case_key: result}


def test_resume_after_process_exit_preserves_paid_slots(tmp_path):
    output = tmp_path / "run"
    keys = ["bird:1", "spider:local001", "bird:2", "bird:3"]
    script = """
import os
from pathlib import Path
import sys
from bench.sqlite_benchmark.storage import RunStore

with RunStore(Path(sys.argv[1]), {}, sys.argv[2:], 8, False) as store:
    store.start(sys.argv[2]).reserve({"model": "test"})
    store.start(sys.argv[3])
    store.start(sys.argv[4]).finish({"status": "predicted"})
    os._exit(23)
"""
    run = subprocess.run(
        [sys.executable, "-c", script, str(output), *keys],
        cwd=Path(__file__).resolve().parents[1],
        check=False,
    )
    assert run.returncode == 23
    with RunStore(output, {}, keys, 8, True) as store:
        assert store.pending() == ["spider:local001", "bird:3"]
        assert store.results() == {
            "bird:1": {
                "status": "interrupted",
                "error": "process_interrupted",
                "reserved_calls": 1,
            },
            "bird:2": {"status": "predicted"},
        }
        with pytest.raises(ValueError, match="not pending"):
            store.start("bird:1")
        assert store.start("spider:local001").reserve({}) == 1
    assert read_trace(output, "bird:1")[-1]["kind"] == "case_interrupted"
    assert read_trace(output, "spider:local001")[1]["kind"] == "case_requeued"


def test_resume_rejects_unrelated_or_changed_inputs(tmp_path):
    output = tmp_path / "run"
    with (
        pytest.raises(ValueError, match="missing run"),
        RunStore(output, {}, ["x"], 1, True),
    ):
        pass
    with RunStore(output, {"target": "a"}, ["x", "y"], 8, False) as store:
        store.start("x").reserve({})
    with pytest.raises(FileExistsError), RunStore(output, {}, ["x"], 1, False):
        pass
    for settings, keys, limit in [
        ({"target": "b"}, ["x", "y"], 8),
        ({"target": "a"}, ["y", "x"], 8),
        ({"target": "a"}, ["x", "y"], 9),
    ]:
        with (
            pytest.raises(ValueError, match="original settings"),
            RunStore(output, settings, keys, limit, True),
        ):
            pass
    assert read_run(output) == ({"target": "a"}, {})
    assert [event["kind"] for event in read_trace(output, "x")] == [
        "case_started",
        "api_request",
    ]
