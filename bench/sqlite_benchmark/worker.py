"""Run one isolated case through the selected Lang2SQL product checkout."""

from __future__ import annotations

import asyncio
import time
from dataclasses import asdict
from pathlib import Path

from cryptography.fernet import Fernet
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from lang2sql.adapters.db.sqlalchemy_explorer import SqlAlchemyExplorer
from lang2sql.adapters.storage.sqlite_store import SqliteStore
from lang2sql.core.identity import Identity
from lang2sql.harness.loop import agent_loop
from lang2sql.ingestion import FileSource
from lang2sql.tenancy.concierge import ContextConcierge
from lang2sql.tenancy.encrypted_secrets import EncryptedSecrets

from .dataset import Case
from .provider import BenchmarkLLM, Transport
from .scoring import final_sql, read_connection
from .storage import BudgetExhausted, CaseRecord


class _ReadOnlyExplorer(SqlAlchemyExplorer):
    def __init__(self, db: Path, sql_timeout: float, case_deadline: float):
        # A connection creator binds this explorer to exactly one case database.
        # The neutral URL also keeps the product's optional Qdrant binding off.
        super().__init__("sqlite://")
        self._engine = create_engine(
            "sqlite://",
            poolclass=NullPool,
            creator=lambda: read_connection(
                db, min(case_deadline, time.monotonic() + sql_timeout)
            ),
        )


class _InlineDocumentSource(FileSource):
    async def fetch(self, ref: str, blob: bytes | None = None):
        if blob is None:
            raise ValueError("Benchmark documents require inline content.")
        return await super().fetch(ref, blob)


class _TracedTools:
    def __init__(self, registry, record: CaseRecord):
        self.registry = registry
        self.record = record

    def specs(self):
        return self.registry.specs()

    async def dispatch(self, name, args, ctx, call_id):
        self.record.event("tool_call", name=name, call_id=call_id, arguments=args)
        started = time.monotonic()
        result = await self.registry.dispatch(name, args, ctx, call_id)
        self.record.event(
            "tool_result",
            name=name,
            elapsed_seconds=time.monotonic() - started,
            **asdict(result),
        )
        return result


async def run_case(
    case: Case,
    evaluation: dict,
    record: CaseRecord,
    *,
    transport: Transport | None = None,
) -> dict:
    runtime = evaluation["runtime"]
    deadline = time.monotonic() + runtime["case_timeout_seconds"]
    llm = BenchmarkLLM(evaluation, record, transport)
    store = SqliteStore(":memory:")
    explorer = _ReadOnlyExplorer(case.db_path, runtime["sql_timeout_seconds"], deadline)
    ctx = None
    answer = None
    try:
        concierge = ContextConcierge(
            store=store,
            llm=llm,
            explorer=explorer,
            max_turns=evaluation["api_call_budget"]["per_case"],
            secrets=EncryptedSecrets(store, key=Fernet.generate_key()),
        )
        concierge._source = _InlineDocumentSource()
        identity = Identity(
            user_id="benchmark", guild_id=case.key, channel_id="benchmark"
        )

        async def generate():
            nonlocal ctx
            ctx = await concierge.build_context(identity)
            ctx.okf_bundle_dir = None
            if ctx.session.history() or store.kv_list_prefix(identity.kv_scope, ""):
                raise RuntimeError(
                    "Benchmark case did not start with an empty session and store."
                )
            names = [tool.name for tool in ctx.tools.specs()]
            if names != evaluation["tool_binding"]["advertised_names"]:
                raise RuntimeError(
                    f"Product tool bindings differ from the manifest: {names}"
                )
            ctx.tools = _TracedTools(ctx.tools, record)
            return await agent_loop(ctx, case.prompt, extract_final_sql=final_sql)

        answer = await asyncio.wait_for(
            generate(), timeout=max(0, deadline - time.monotonic())
        )

        # The product can convert errors from auxiliary or forced schema calls
        # into text. A provider failure still invalidates this run.
        if llm.failure is not None:
            raise llm.failure
        if answer == "(reached max turns without a final answer)":
            raise BudgetExhausted()
        if answer.startswith("(SQL withheld:"):
            return {"status": "failed", "answer": answer, "reason": "sql_withheld"}

        # A tool such as ask_user can end the product loop with arbitrary text.
        # Only the model's final completion can be a benchmark submission.
        final = llm.last_completion
        if final is None or final.tool_calls or final.content != answer:
            return {"status": "failed", "answer": answer, "reason": "no_final_answer"}
        try:
            sql = final_sql(answer)
        except ValueError as error:
            return {"status": "failed", "answer": answer, "reason": str(error)}
        return {"status": "predicted", "answer": answer, "sql": sql}
    except BudgetExhausted:
        return {"status": "failed", "answer": answer, "reason": "call_budget_exhausted"}
    except asyncio.TimeoutError:
        return {"status": "failed", "answer": answer, "reason": "case_timeout"}
    finally:
        try:
            if ctx is not None:
                record.event(
                    "transcript", messages=[asdict(m) for m in ctx.session.history()]
                )
        finally:
            explorer.close()
            store.close()
