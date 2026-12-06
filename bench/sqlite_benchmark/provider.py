"""문항별 호출 예산과 기록을 적용하는 OpenAI Chat Completions 어댑터."""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import aiohttp

from lang2sql.adapters.llm.openai_ import (
    _decode_completion,
    _encode_message,
    _encode_tool,
)
from lang2sql.core.types import Completion, Message, ToolSpec

from .storage import BudgetExhausted


class ProviderRequestError(RuntimeError):
    """공급자가 모델 응답을 반환하지 못했다."""


class FatalProviderError(ProviderRequestError):
    """실측을 계속하려면 인증, 요청 설정 또는 공급자 응답 형식을 확인해야 한다."""


class _HTTPError(Exception):
    def __init__(self, status: int, request_id: str | None) -> None:
        self.status = status
        self.request_id = request_id


Transport = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class BenchmarkLLM:
    def __init__(self, evaluation: dict, record, transport: Transport | None = None):
        self.model = evaluation["model"]
        self.evaluation = evaluation
        self.record = record
        self.transport = transport
        self.failure: ProviderRequestError | BudgetExhausted | None = None
        self.last_completion: Completion | None = None
        self._key = None
        if transport is None:
            if evaluation["api_base"] != "https://api.openai.com/v1":
                raise FatalProviderError("unexpected_openai_api_base")
            self._key = os.environ.get(evaluation["api_key_env"], "").strip()
            if not self._key:
                raise FatalProviderError("missing_openai_api_key")

    async def complete(
        self, messages: Sequence[Message], tools: Sequence[ToolSpec] = ()
    ) -> Completion:
        return await self._complete(messages, tools)

    async def complete_with_required_tool(
        self, messages: Sequence[Message], tools: Sequence[ToolSpec], tool_name: str
    ) -> Completion:
        return await self._complete(messages, tools, required_tool=tool_name)

    async def _complete(self, messages, tools, required_tool=None) -> Completion:
        if self.failure is not None:
            raise self.failure

        payload = {
            "model": self.model,
            "messages": [_encode_message(message) for message in messages],
            "reasoning_effort": self.evaluation["reasoning_effort"],
            "max_completion_tokens": self.evaluation["max_output_tokens_per_call"],
        }
        if tools:
            payload["tools"] = [_encode_tool(tool) for tool in tools]
        if required_tool is not None:
            payload["tool_choice"] = {
                "type": "function",
                "function": {"name": required_tool},
            }

        try:
            self.last_completion = await self._send(payload)
            return self.last_completion
        except (BudgetExhausted, ProviderRequestError) as exc:
            # 보조 도구가 예외를 처리해도 문항의 종료 사유와 호출 상한을 보존한다.
            self.failure = exc
            raise

    async def _send(self, payload: dict) -> Completion:
        runtime = self.evaluation["runtime"]
        retries = runtime["transport_retries"]
        retry_error = None
        for retry in range(retries + 1):
            try:
                attempt = self.record.reserve(payload)
            except BudgetExhausted:
                if retry_error is not None:
                    # The last allotted request failed before the model replied.
                    raise retry_error from None
                raise
            start = time.monotonic()
            request_id = None
            raw = None
            try:
                raw, request_id = await asyncio.wait_for(
                    self._post(payload), timeout=runtime["api_timeout_seconds"]
                )
                completion = self._decode(raw)
            except asyncio.CancelledError:
                self.record.event("model_error", attempt=attempt, reason="cancelled")
                raise
            except (
                aiohttp.ClientConnectionError,
                aiohttp.ClientPayloadError,
                OSError,
                asyncio.TimeoutError,
            ) as exc:
                reason = (
                    "timeout"
                    if isinstance(exc, (TimeoutError, asyncio.TimeoutError))
                    else "connection_error"
                )
                error = ProviderRequestError(reason)
                retryable = True
            except _HTTPError as exc:
                request_id = exc.request_id
                reason = f"http_{exc.status}"
                retryable = exc.status == 429
                if retryable or exc.status >= 500:
                    error = ProviderRequestError(reason)
                else:
                    error = FatalProviderError(reason)
            except FatalProviderError as exc:
                error = exc
                retryable = False
            else:
                self.record.event(
                    "model_response",
                    attempt=attempt,
                    model=raw["model"],
                    request_id=request_id,
                    completion_id=raw.get("id"),
                    system_fingerprint=raw.get("system_fingerprint"),
                    usage=raw.get("usage"),
                    message=raw["choices"][0]["message"],
                    finish_reason=completion.finish_reason,
                    elapsed_seconds=time.monotonic() - start,
                )
                return completion
            self.record.event(
                "model_error",
                attempt=attempt,
                reason=str(error),
                request_id=request_id,
                model=raw.get("model") if isinstance(raw, dict) else None,
                elapsed_seconds=time.monotonic() - start,
            )
            if not retryable or retry == retries:
                raise error from None
            retry_error = error
        raise ValueError("transport_retries must be non-negative")

    async def _post(self, payload: dict) -> tuple[dict, str | None]:
        if self.transport is not None:
            return await self.transport(payload), None
        headers = {"Authorization": f"Bearer {self._key}"}
        async with aiohttp.ClientSession() as session:
            async with session.post(
                self.evaluation["api_base"] + "/chat/completions",
                json=payload,
                headers=headers,
                allow_redirects=False,
            ) as response:
                request_id = response.headers.get("x-request-id")
                if response.status != 200:
                    raise _HTTPError(response.status, request_id)
                try:
                    return await response.json(content_type=None), request_id
                except (ValueError, UnicodeError):
                    raise FatalProviderError("invalid_provider_json") from None

    def _decode(self, raw: dict) -> Completion:
        if not isinstance(raw, dict) or "model" not in raw:
            raise FatalProviderError("invalid_provider_response")
        if raw["model"] != self.model:
            raise FatalProviderError("response_model_mismatch")
        try:
            message = raw["choices"][0]["message"]
            if (
                not isinstance(message, dict)
                or message.get("role", "assistant") != "assistant"
                or not {"content", "tool_calls", "refusal"}.intersection(message)
            ):
                raise ValueError("missing assistant message")
            return _decode_completion(raw)
        except (
            RuntimeError,
            IndexError,
            KeyError,
            TypeError,
            ValueError,
            AttributeError,
        ):
            # 제품 디코더의 예외 메시지에 들어갈 수 있는 원본 응답은 기록하지 않는다.
            raise FatalProviderError("invalid_provider_response") from None
