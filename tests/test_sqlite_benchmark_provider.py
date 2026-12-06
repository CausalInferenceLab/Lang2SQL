import asyncio
from unittest.mock import AsyncMock

import pytest

from bench.sqlite_benchmark import provider
from bench.sqlite_benchmark.provider import (
    BenchmarkLLM,
    FatalProviderError,
    ProviderRequestError,
)
from bench.sqlite_benchmark.storage import BudgetExhausted
from lang2sql.core.types import Message, Role, ToolSpec

CONFIG = {
    "model": "gpt-6-luna",
    "api_key_env": "OPENAI_API_KEY",
    "api_base": "https://api.openai.com/v1",
    "reasoning_effort": "none",
    "max_output_tokens_per_call": 4096,
    "runtime": {"transport_retries": 1, "api_timeout_seconds": 120},
}

RESPONSE = {
    "id": "completion-1",
    "system_fingerprint": "fixture-fingerprint",
    "model": CONFIG["model"],
    "choices": [
        {
            "message": {"role": "assistant", "content": "SELECT 1"},
            "finish_reason": "stop",
        }
    ],
    "usage": {"total_tokens": 20},
}


class Record:
    def __init__(self, cap=8):
        self.requests = []
        self.events = []
        self.cap = cap

    def reserve(self, payload):
        if len(self.requests) >= self.cap:
            raise BudgetExhausted("api_call_budget")
        self.requests.append(payload)
        return len(self.requests)

    def event(self, kind, **data):
        self.events.append((kind, data))


@pytest.mark.asyncio
async def test_required_tool_and_retries_share_one_ledger(monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    record = Record()
    transport = AsyncMock(side_effect=[TimeoutError("detail"), RESPONSE])
    llm = BenchmarkLLM(CONFIG, record, transport=transport)
    tool = ToolSpec("lookup", "table lookup")
    answer = await llm.complete_with_required_tool(
        [Message(Role.USER, "query")], [tool], "lookup"
    )
    assert answer is llm.last_completion
    assert answer.content == "SELECT 1"
    assert transport.await_count == 2
    assert record.requests[0] == record.requests[1]
    assert record.requests[0] == {
        "model": "gpt-6-luna",
        "reasoning_effort": "none",
        "max_completion_tokens": 4096,
        "messages": [{"role": "user", "content": "query"}],
        "tool_choice": {"type": "function", "function": {"name": "lookup"}},
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "lookup",
                    "description": "table lookup",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
        ],
    }
    (kind, error), (kind2, success) = record.events
    assert (kind, error["attempt"], error["reason"]) == ("model_error", 1, "timeout")
    assert success["system_fingerprint"] == RESPONSE["system_fingerprint"]
    assert (kind2, success["attempt"], success["usage"]) == (
        "model_response",
        2,
        RESPONSE["usage"],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", [TimeoutError(), provider._HTTPError(429, "request-8")]
)
async def test_eighth_transport_failure_keeps_its_cause_when_retry_is_unavailable(
    failure,
):
    record = Record(cap=8)
    transport = AsyncMock(side_effect=[RESPONSE] * 7 + [failure])
    llm = BenchmarkLLM(CONFIG, record, transport)
    for _ in range(7):
        await llm.complete([])
    for _ in range(2):
        with pytest.raises(ProviderRequestError):
            await llm.complete([])
    assert isinstance(llm.failure, ProviderRequestError)
    assert len(record.requests) == transport.await_count == 8


@pytest.mark.asyncio
async def test_eight_successes_exhaust_the_budget_for_a_new_model_request():
    record = Record(cap=8)
    transport = AsyncMock(return_value=RESPONSE)
    llm = BenchmarkLLM(CONFIG, record, transport)
    for _ in range(8):
        await llm.complete([])
    with pytest.raises(BudgetExhausted):
        await llm.complete([])
    assert isinstance(llm.failure, BudgetExhausted)
    assert len(record.requests) == transport.await_count == 8


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response,reason",
    [
        ({**RESPONSE, "model": "unexpected-model"}, "response_model_mismatch"),
        (
            {"model": "gpt-6-luna", "secret": "provider-debug-value"},
            "invalid_provider_response",
        ),
        ({**RESPONSE, "choices": [{"message": {}}]}, "invalid_provider_response"),
    ],
)
async def test_invalid_response_stops_auxiliary_requests(response, reason):
    record = Record()
    transport = AsyncMock(return_value=response)
    llm = BenchmarkLLM(CONFIG, record, transport)
    for _ in range(2):
        with pytest.raises(FatalProviderError, match=reason):
            await llm.complete([])
    assert "provider-debug-value" not in repr(record.events)
    assert transport.await_count == 1


def test_missing_key_fails_before_reserving_a_request(monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    record = Record()
    with pytest.raises(FatalProviderError, match="missing_openai_api_key"):
        BenchmarkLLM(CONFIG, record)
    assert not record.requests


class MockHTTP:
    """aiohttp 세션과 응답의 비동기 컨텍스트 관리자."""

    def __init__(self, status):
        self.status = status
        self.headers = {"x-request-id": "request-1"}
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    def post(self, url, **kwargs):
        self.sent.append((url, kwargs))
        return self

    async def json(self, **kwargs):
        return RESPONSE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,attempts,error",
    [
        (200, 1, None),
        (401, 1, FatalProviderError),
        (429, 2, ProviderRequestError),
        (503, 1, ProviderRequestError),
    ],
)
async def test_http_status_retry_policy_and_private_headers(
    monkeypatch, status, attempts, error
):
    record = Record()
    http = MockHTTP(status)
    monkeypatch.setattr(provider.aiohttp, "ClientSession", lambda: http)
    monkeypatch.setenv("OPENAI_API_KEY", "provider-unit-test-secret")
    llm = BenchmarkLLM(CONFIG, record)
    if error:
        with pytest.raises(error, match=f"http_{status}"):
            await llm.complete([])
        assert type(llm.failure) is error
    else:
        await llm.complete([])
    assert len(http.sent) == len(record.requests) == attempts
    url, request = http.sent[0]
    assert url == "https://api.openai.com/v1/chat/completions"
    assert request["headers"] == {"Authorization": "Bearer provider-unit-test-secret"}
    assert request["allow_redirects"] is False
    assert record.events[-1][1]["request_id"] == "request-1"
    assert "provider-unit-test-secret" not in repr((record.requests, record.events))


@pytest.mark.asyncio
async def test_case_cancellation_stops_outstanding_request():
    started = asyncio.Event()
    ended = asyncio.Event()

    async def transport(payload):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            ended.set()

    record = Record()
    llm = BenchmarkLLM(CONFIG, record, transport)
    task = asyncio.create_task(llm.complete([]))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert ended.is_set()
    assert len(record.requests) == 1
    assert record.events[-1][1]["reason"] == "cancelled"
