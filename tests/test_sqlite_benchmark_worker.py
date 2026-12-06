"""Offline product-loop tests with a real read-only SQLite explorer and run ledger."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from bench.sqlite_benchmark.dataset import Case
from bench.sqlite_benchmark.provider import FatalProviderError
from bench.sqlite_benchmark.storage import RunStore, read_trace
from bench.sqlite_benchmark.worker import run_case


@pytest.fixture
def evaluation():
    path = Path(__file__).parents[1] / "bench/sqlite-comparison-50x2.json"
    return json.loads(path.read_text())["evaluation"]


@pytest.fixture
def case(tmp_path):
    db = tmp_path / "orders.sqlite"
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.executescript(
            "CREATE TABLE orders(id INTEGER); INSERT INTO orders VALUES (3), (4)"
        )
    return Case("bird:1", db, "How many orders?\nEvidence: Count one per row.")


def tool(call_id, name, **args):
    return {
        "role": "assistant",
        "tool_calls": [
            {
                "id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
        ],
    }


def response(payload, message):
    return {
        "id": "offline",
        "model": payload["model"],
        "choices": [
            {
                "message": message,
                "finish_reason": "tool_calls" if "tool_calls" in message else "stop",
            }
        ],
    }


@pytest.mark.asyncio
async def test_product_loop_dispatch_and_submission(
    tmp_path, case, evaluation, monkeypatch
):
    monkeypatch.setenv("OKF_BUNDLE_DIR", str(tmp_path / "external"))
    monkeypatch.setenv("LANG2SQL_QDRANT_URL", "https://example.invalid/")
    # Only explicitly supplied document content is available to the agent.
    private = tmp_path / "private.txt"
    private.write_text("local reference text that should never be in an API request")
    submit = "SELECT COUNT(*) FROM orders"
    final = f"Final answer\n```sql\n{submit}\n```"
    messages = iter(
        [
            tool("doc", "ingest_doc", ref=str(private)),
            tool("schema", "explore_schema", tables=["orders"]),
            tool("run", "run_sql", sql="SELECT id FROM orders"),
            {"role": "assistant", "content": final},
        ]
    )

    async def scripted(payload):
        assert private.read_text() not in json.dumps(payload)
        return response(payload, next(messages))

    output = tmp_path / "run"
    with RunStore(output, {}, [case.key], 8, resume=False) as run:
        result = await run_case(
            case, evaluation, run.start(case.key), transport=scripted
        )
    assert result == {"status": "predicted", "answer": final, "sql": submit}
    events = read_trace(output, case.key)
    requests = [e["payload"]["request"] for e in events if e["kind"] == "api_request"]
    first = requests[0]
    assert [m["role"] for m in first["messages"]] == ["system", "user"]
    assert first["messages"][1]["content"] == case.prompt
    assert [t["function"]["name"] for t in first["tools"]] == evaluation[
        "tool_binding"
    ]["advertised_names"]
    outputs = [e["payload"] for e in events if e["kind"] == "tool_result"]
    assert [(r["call_id"], r["is_error"]) for r in outputs] == [
        ("doc", True),
        ("schema", False),
        ("run", False),
    ]
    assert events[-1]["kind"] == "transcript"
    assert events[-1]["payload"]["messages"][-1]["content"] == final


@pytest.mark.asyncio
async def test_ask_user_is_never_a_final_submission(tmp_path, case, evaluation):
    async def ask(payload):
        return response(
            payload, tool("ask", "ask_user", question="```sql\nSELECT 1\n```")
        )

    with RunStore(tmp_path / "run", {}, [case.key], 8, resume=False) as run:
        result = await run_case(case, evaluation, run.start(case.key), transport=ask)
    assert result["reason"] == "no_final_answer"
    assert "sql" not in result


@pytest.mark.asyncio
async def test_recovery_propagates_fatal_provider_failure(tmp_path, case, evaluation):
    async def recover(payload):
        reply = response(
            payload, {"role": "assistant", "content": "SELECT id FROM orders"}
        )
        if "tool_choice" in payload:
            reply["model"] = "different-model"
        return reply

    with RunStore(tmp_path / "run", {}, [case.key], 8, resume=False) as run:
        with pytest.raises(FatalProviderError):
            await run_case(case, evaluation, run.start(case.key), transport=recover)


@pytest.mark.asyncio
async def test_product_binding_drift_prevents_first_request(tmp_path, case, evaluation):
    evaluation["tool_binding"]["advertised_names"].reverse()

    async def unexpected(payload):
        pytest.fail("A request was sent with a different tool binding")

    with RunStore(tmp_path / "run", {}, [case.key], 8, resume=False) as run:
        with pytest.raises(RuntimeError, match="tool bindings"):
            await run_case(case, evaluation, run.start(case.key), transport=unexpected)
