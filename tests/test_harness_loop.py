"""Agent loop and natural-language frontend regression tests."""

from __future__ import annotations

import asyncio
import json
import re

import pytest

from lang2sql.adapters.db.postgres_explorer import PostgresExplorer
from lang2sql.adapters.llm.fake import FakeLLM
from lang2sql.adapters.llm.openai_ import OpenAILLM
from lang2sql.core.identity import Identity
from lang2sql.core.ports.explorer import Table
from lang2sql.core.types import Completion, Role, ToolCall
from lang2sql.frontends.cli import app
from lang2sql.frontends.discord.commands import CommandHandlers
from lang2sql.harness.context import HarnessContext
from lang2sql.harness.loop import agent_loop
from lang2sql.harness.session import Session
from lang2sql.harness.tool_registry import ToolRegistry
from lang2sql.tenancy.concierge import ContextConcierge
from lang2sql.tools.explore_schema import ExploreSchema
from lang2sql.tools.ping import Ping
from lang2sql.tools.ask_user import AskUser


def _ctx() -> HarnessContext:
    identity = Identity(user_id="tester")
    return HarnessContext(
        identity=identity,
        llm=FakeLLM(),
        tools=ToolRegistry([Ping()]),
        session=Session(identity=identity),
    )


def test_loop_runs_tool_then_answers():
    ctx = _ctx()
    answer = asyncio.run(agent_loop(ctx, "hello"))
    assert "pong" in answer  # tool ran and its result reached the final answer


def test_transcript_shape():
    ctx = _ctx()
    asyncio.run(agent_loop(ctx, "hello"))
    roles = [m.role for m in ctx.session.history()]
    # user → assistant(tool_call) → tool → assistant(final)
    assert roles == [Role.USER, Role.ASSISTANT, Role.TOOL, Role.ASSISTANT]


def test_tool_call_id_is_stamped():
    ctx = _ctx()
    asyncio.run(agent_loop(ctx, "hello"))
    tool_msgs = [m for m in ctx.session.history() if m.role == Role.TOOL]
    assert tool_msgs and tool_msgs[0].tool_call_id


def test_schema_batch_uses_the_catalog_from_the_system_prompt():
    class CountingExplorer(PostgresExplorer):
        catalog_reads = 0

        async def list_tables(self):
            self.catalog_reads += 1
            return await super().list_tables()

    class SchemaLLM:
        async def complete(self, messages, tools=()):
            if messages[-1].role == Role.TOOL:
                assert "- amount: numeric" in messages[-1].content
                assert "- email: text" in messages[-1].content
                return Completion(content="Found both tables.")
            assert "## Known tables\npublic.orders, public.users" in messages[0].content
            return Completion(
                tool_calls=[
                    ToolCall(
                        id="schema",
                        name="explore_schema",
                        arguments={"tables": ["public.orders", "public.users"]},
                    )
                ]
            )

    ctx = _ctx()
    explorer = CountingExplorer("postgresql://ignored")
    ctx.explorer = explorer
    ctx.llm = SchemaLLM()
    ctx.tools = ToolRegistry([ExploreSchema()])

    assert asyncio.run(agent_loop(ctx, "Show the schema for orders and users.")) == (
        "Found both tables."
    )
    assert explorer.catalog_reads == 1


class _AskThenActLLM:
    def __init__(self, *, sibling: bool = False) -> None:
        self.calls = 0
        self.sibling = sibling

    async def complete(self, messages, tools=()):
        self.calls += 1
        if self.calls == 1:
            calls = [
                ToolCall(
                    id="ask-1",
                    name="ask_user",
                    arguments={"question": "Which amount?"},
                )
            ]
            if self.sibling:
                calls.append(ToolCall(id="ping-1", name="ping", arguments={}))
            return Completion(tool_calls=calls)
        return Completion(tool_calls=[ToolCall(id="ping-2", name="ping", arguments={})])


def _ask_ctx(llm: _AskThenActLLM) -> HarnessContext:
    identity = Identity(user_id="tester")
    return HarnessContext(
        identity=identity,
        llm=llm,
        tools=ToolRegistry([AskUser(), Ping()]),
        session=Session(identity=identity),
    )


def test_ask_user_suspends_until_the_next_real_user_turn():
    llm = _AskThenActLLM()
    ctx = _ask_ctx(llm)

    answer = asyncio.run(agent_loop(ctx, "ambiguous request"))

    assert answer == "❓ Awaiting user: Which amount?"
    assert llm.calls == 1
    assert [message.role for message in ctx.session.history()] == [
        Role.USER,
        Role.ASSISTANT,
        Role.TOOL,
    ]


def test_ask_user_with_a_sibling_blocks_every_tool_without_dispatch():
    llm = _AskThenActLLM(sibling=True)
    ctx = _ask_ctx(llm)

    answer = asyncio.run(agent_loop(ctx, "ambiguous request"))

    assert answer.startswith("BLOCKED (ask_user_must_be_single_call)")
    assert llm.calls == 1
    tool_messages = [
        message for message in ctx.session.history() if message.role == Role.TOOL
    ]
    assert [message.name for message in tool_messages] == ["ask_user", "ping"]
    assert all(message.content == answer for message in tool_messages)


def test_scope_chain_orders_narrow_to_wide():
    ident = Identity(user_id="u", guild_id="g", channel_id="c", thread_id="t")
    levels = [s.level.value for s in ident.scope_chain()]
    assert levels == ["thread", "team", "org", "builtin"]


class RecordingExplorer(PostgresExplorer):
    def __init__(self):
        super().__init__("postgresql://ignored")
        self.described = []
        self.executed = []

    async def describe_table(self, name):
        self.described.append(name)
        return await super().describe_table(name)

    async def execute(self, sql, limit=1000):
        self.executed.append(sql)
        return [{"amount": 10}]


class ScriptedOpenAI(OpenAILLM):
    """Record the actual API payload without sending requests."""

    def __init__(self, *replies):
        super().__init__(api_key="test")
        self.requests = []
        self.replies = replies

    def _post(self, payload):
        self.requests.append(payload)
        assert len(self.requests) <= len(self.replies), "Unexpected model request"
        content, calls = self.replies[len(self.requests) - 1]
        return {
            "choices": [
                {
                    "message": {
                        "content": content,
                        "tool_calls": [
                            {
                                "id": call_id,
                                "function": {
                                    "name": name,
                                    "arguments": json.dumps(args),
                                },
                            }
                            for call_id, name, args in calls
                        ],
                    }
                }
            ]
        }


def _calls(*calls):
    return "", calls


def _answer(text):
    return text, ()


_FORCED = {"type": "function", "function": {"name": "explore_schema"}}
_SQL = "SELECT amount FROM orders"
_STALE_SQL = "SELECT guessed_amount FROM orders"
_EXECUTE = ("sql", "run_sql", {"sql": _STALE_SQL})
_SCHEMA = ("columns", "explore_schema", {"tables": ["public.orders"]})


def _context_for(llm, *, max_turns=8):
    concierge = ContextConcierge(
        llm=llm, explorer=RecordingExplorer(), max_turns=max_turns
    )
    return asyncio.run(concierge.build_context(Identity(user_id="analyst")))


def _choices(llm):
    return [request.get("tool_choice") for request in llm.requests]


def _tool_results(request):
    return {
        message["tool_call_id"]: message["content"]
        for message in request["messages"]
        if message["role"] == "tool"
    }


def test_run_sql_waits_for_columns_before_executing():
    llm = ScriptedOpenAI(
        _calls(_EXECUTE),
        _calls(_SCHEMA),
        _calls(("rewritten", "run_sql", {"sql": _SQL})),
        _answer("Order totals are available."),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == (
        "Order totals are available."
    )
    assert _choices(llm) == [None, _FORCED, None, None]
    assert "SQL withheld" in _tool_results(llm.requests[1])["sql"]
    assert "- amount: numeric" in _tool_results(llm.requests[2])["columns"]
    assert len(ctx.explorer.executed) == 1
    assert _SQL in ctx.explorer.executed[0]
    assert "guessed_amount" not in ctx.explorer.executed[0]


@pytest.mark.parametrize(
    "output", ["{sql}", "```sql\n{sql}\n```", "**최종 SQL:**\n```sql\n{sql}\n```"]
)
def test_final_sql_is_withheld_until_the_model_has_columns(output):
    draft = output.format(sql=_STALE_SQL)
    revised = output.format(sql=_SQL)
    llm = ScriptedOpenAI(
        _answer(draft),
        _calls(_SCHEMA),
        _answer(revised),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Write the order amounts query")) == revised
    assert _choices(llm) == [None, _FORCED, None]
    assert llm.requests[1]["messages"][-1] == {"role": "assistant", "content": draft}
    assert not any(_STALE_SQL in message.content for message in ctx.session.history())
    schema = [
        tool["function"]["parameters"]
        for request in llm.requests
        for tool in request["tools"]
        if tool["function"]["name"] == "explore_schema"
    ]
    original, recovery, restored = schema
    assert "required" not in original and "table" in original["properties"]
    assert recovery["required"] == ["tables"]
    assert recovery["properties"]["tables"]["minItems"] == 1
    assert "table" not in recovery["properties"]
    assert original == restored


def test_evaluator_uses_its_sql_output_contract():
    def extract_sql(answer):
        blocks = re.findall(r"```sql\s*(.*?)```", answer, re.I | re.S)
        if len(blocks) != 1:
            raise ValueError("Expected one SQL block")
        return blocks[0].strip()

    initial = f"Final query:\n```sql\n{_STALE_SQL}\n```"
    revised = f"Final query:\n```sql\n{_SQL}\n```"
    llm = ScriptedOpenAI(
        _answer(initial),
        _calls(_SCHEMA),
        _answer("The orders table is available."),
        _answer(revised),
    )
    ctx = _context_for(llm)

    assert (
        asyncio.run(agent_loop(ctx, "Write SQL", extract_final_sql=extract_sql))
        == revised
    )
    assert _choices(llm) == [None, _FORCED, None, None]
    assert not any(
        message.content == "The orders table is available."
        for message in ctx.session.history()
    )


@pytest.mark.parametrize("schema_first", [True, False])
def test_schema_and_sql_in_the_same_response_use_the_same_model_context(schema_first):
    batch = [_SCHEMA, _EXECUTE] if schema_first else [_EXECUTE, _SCHEMA]
    llm = ScriptedOpenAI((_STALE_SQL, batch), _answer(_SQL))
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert _choices(llm) == [None, None]
    assert ctx.explorer.executed == []
    results = _tool_results(llm.requests[1])
    assert list(results) == [call[0] for call in batch]
    assert "- amount: numeric" in results["columns"]
    assert "SQL withheld" in results["sql"]
    ctx.session.compress()
    assert [message.content for message in ctx.session.history()] == [
        "Show order amounts",
        _SQL,
    ]


def test_recovery_rejects_list_only_legacy_and_empty_calls_and_uses_partial_success():
    llm = ScriptedOpenAI(
        _calls(("list", "explore_schema", {})),
        _answer(_STALE_SQL),
        _calls(("recovery-list", "explore_schema", {})),
        _calls(("legacy", "explore_schema", {"table": "orders"})),
        _calls(("empty", "explore_schema", {"tables": []})),
        _calls(("failed", "explore_schema", {"tables": ["missing"]})),
        _calls(("partial", "explore_schema", {"tables": ["missing", "public.orders"]})),
        _answer(_SQL),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert _choices(llm) == [None, None, *([_FORCED] * 5), None]
    list_result, draft = llm.requests[2]["messages"][-2:]
    assert list_result["tool_call_id"] == "list"
    assert draft == {"role": "assistant", "content": _STALE_SQL}
    results = _tool_results(llm.requests[-1])
    assert results["list"] == "Tables:\n- public.orders\n- public.users"
    assert all(
        "non-empty" in results[key] for key in ("recovery-list", "legacy", "empty")
    )
    assert "unknown table: missing" in results["failed"]
    assert "unknown table: missing" in results["partial"]
    assert "- amount: numeric" in results["partial"]
    assert ctx.explorer.described == ["missing", "missing", "public.orders"]


@pytest.mark.parametrize(
    ("tables", "reason"),
    [
        (["missing"], "no table columns obtained"),
        (["orders"], "rewritten final answer"),
    ],
)
def test_recovery_respects_existing_turn_budget(tables, reason):
    llm = ScriptedOpenAI(
        _answer(_STALE_SQL), _calls(("retry", "explore_schema", {"tables": tables}))
    )
    ctx = _context_for(llm, max_turns=2)
    answer = asyncio.run(agent_loop(ctx, "Show order amounts"))

    assert reason in answer
    assert _STALE_SQL not in answer
    assert _choices(llm) == [None, _FORCED]
    assert ctx.session.history()[-1].content == answer


def test_legacy_adapter_returns_reason_when_required_tool_choice_is_unavailable():
    class LegacyLLM:
        async def complete(self, messages, tools=()):
            assert messages[-1].role == Role.USER
            return Completion(content=_STALE_SQL)

    ctx = _context_for(LegacyLLM())
    answer = asyncio.run(agent_loop(ctx, "Show order amounts"))

    assert "model adapter cannot require schema lookup" in answer
    assert ctx.session.history()[-1].content == answer


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT (SELECT amount FROM orders)",
        "/* order totals */ WITH amounts AS NOT MATERIALIZED "
        '(SELECT amount FROM "orders") SELECT * FROM amounts',
    ],
)
def test_nested_table_sources_trigger_recovery(sql):
    llm = ScriptedOpenAI(
        _calls(("draft", "run_sql", {"sql": sql})), _calls(_SCHEMA), _answer(_SQL)
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert _choices(llm) == [None, _FORCED, None]
    assert ctx.explorer.executed == []


def test_schema_response_without_columns_requires_recovery():
    class EmptyTableExplorer(RecordingExplorer):
        async def describe_table(self, name):
            if name == "empty":
                return Table(name="empty")
            return await super().describe_table(name)

    llm = ScriptedOpenAI(
        _calls(("empty", "explore_schema", {"table": "empty"})),
        _answer(_STALE_SQL),
        _calls(_SCHEMA),
        _answer(_SQL),
    )
    ctx = _context_for(llm)
    ctx.explorer = EmptyTableExplorer()

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert "(no columns)" in _tool_results(llm.requests[1])["empty"]
    assert _choices(llm) == [None, None, _FORCED, None]


def test_prompt_with_actual_columns_allows_sql_on_the_first_call():
    llm = ScriptedOpenAI(_calls(("sql", "run_sql", {"sql": _SQL})), _answer(_SQL))
    ctx = _context_for(llm)
    ctx.store.kv_set(ctx.identity.kv_scope, "schema_relationships", '["orders"]')

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert _choices(llm) == [None, None]
    assert "- amount" in llm.requests[0]["messages"][0]["content"]
    assert len(ctx.explorer.executed) == 1


def test_prompt_guides_the_next_model_call_after_run_sql():
    question = "Show order amounts."
    answer = "Here are the order amounts."
    llm = ScriptedOpenAI(
        _calls(_SCHEMA),
        _calls(("sql", "run_sql", {"sql": _SQL})),
        _answer(answer),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, question)) == answer

    _, _, after_sql = llm.requests
    system, user, *_ = after_sql["messages"]
    assert "compare the original question, the executed SQL" in system["content"]
    assert "distinguishing a zero aggregate from no returned rows" in system["content"]
    assert "correct it and run the query again" in system["content"]
    assert user == {"role": "user", "content": question}
    result = _tool_results(after_sql)["sql"]
    assert "row(s):" in result
    assert f"SQL: {ctx.explorer.executed[0]}" in result


def test_column_results_are_scoped_to_the_current_user_turn():
    llm = ScriptedOpenAI(
        _calls(_SCHEMA),
        _answer(_SQL),
        _answer(_STALE_SQL),
        _calls(("next-turn-columns", "explore_schema", {"tables": ["orders"]})),
        _answer(_SQL),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Show order amounts")) == _SQL
    assert asyncio.run(agent_loop(ctx, "Show order amounts again")) == _SQL
    assert _choices(llm) == [None, None, None, _FORCED, None]


@pytest.mark.parametrize(
    "answer",
    [
        "Hello. How can I help?",
        "Which definition of revenue should I use?",
        f"For example, you can write:\n```sql\n{_SQL}\n```",
        "Select a date from the list.",
        "SELECT 'FROM orders' AS example",
        "SELECT EXTRACT(YEAR FROM CURRENT_DATE)",
        "SELECT 42 IS DISTINCT FROM 7",
        "SELECT * FROM (SELECT 42 AS amount)",
    ],
)
def test_general_answers_remain_automatic(answer):
    llm = ScriptedOpenAI(_answer(answer))
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Help me understand my options")) == answer
    assert _choices(llm) == [None]


def test_run_sql_allows_queries_without_table_sources():
    sql = "SELECT EXTRACT(YEAR FROM CURRENT_DATE)"
    llm = ScriptedOpenAI(
        _calls(("current-year", "run_sql", {"sql": sql})), _answer("Current year.")
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Read the current year")) == "Current year."
    assert _choices(llm) == [None, None]
    assert len(ctx.explorer.executed) == 1
    assert sql in ctx.explorer.executed[0]


def test_term_custom_and_enrich_keep_their_existing_calls():
    llm = ScriptedOpenAI(
        _calls(
            (
                "term",
                "term_custom",
                {
                    "term": "net revenue",
                    "definition": "Exclude refunds",
                    "layer": "user",
                },
            ),
            ("enrich", "enrich_schema", {}),
        ),
        _answer('{"columns": {"orders.amount": "Order total"}, "relationships": []}'),
        _answer("Saved the definition."),
    )
    ctx = _context_for(llm)

    assert asyncio.run(agent_loop(ctx, "Save net revenue and enrich the schema.")) == (
        "Saved the definition."
    )
    assert _choices(llm) == [None, None, None]
    assert "tools" not in llm.requests[1]
    assert "Exclude refunds" in _tool_results(llm.requests[2])["term"]
    assert "orders.amount: Order total" in _tool_results(llm.requests[2])["enrich"]


def test_cli_and_discord_natural_language_use_schema_recovery(monkeypatch, capsys):
    cli_model = ScriptedOpenAI(_answer(_STALE_SQL), _calls(_SCHEMA), _answer(_SQL))
    cli_concierge = ContextConcierge(llm=cli_model, explorer=RecordingExplorer())
    monkeypatch.setattr(app, "ContextConcierge", lambda: cli_concierge)
    assert app.main(["Show", "order", "amounts"]) == 0
    assert capsys.readouterr().out == f"{_SQL}\n"
    assert _choices(cli_model) == [None, _FORCED, None]
    assert cli_model.requests[0]["messages"][-1]["content"] == "Show order amounts"

    discord_model = ScriptedOpenAI(_answer(_STALE_SQL), _calls(_SCHEMA), _answer(_SQL))
    concierge = ContextConcierge(llm=discord_model, explorer=RecordingExplorer())
    identity = Identity(
        user_id="tester", guild_id="shop", channel_id="analytics", is_admin=True
    )

    async def run_discord():
        response = await CommandHandlers(concierge).query(
            identity, "Show order amounts"
        )
        session = await concierge.store.load(identity.session_key())
        return response, session

    response, session = asyncio.run(run_discord())
    assert response.text == _SQL
    assert _choices(discord_model) == [None, _FORCED, None]
    assert [message.content for message in session.history()] == [
        "Show order amounts",
        _SQL,
    ]
