"""agent_loop — the turn engine.

One call per user message: build the system prompt, then iterate
LLM → tool calls → LLM until the model returns a final answer (no tool calls)
or ``max_turns`` is hit. Tool failures come back as tool messages so the model
can recover rather than crashing the loop.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import Callable

from ..core.ports.llm import RequiredToolLLMPort
from ..core.types import Message, Role, ToolCall, ToolResult, ToolSpec
from .context import HarnessContext
from .sql_candidate import is_database_query, sql_from_answer
from .system_prompt import build_system_prompt

_SCHEMA_TOOL = "explore_schema"
_SQL_WITHHELD = (
    "SQL withheld because no table columns were provided to the model. "
    "Use column information from explore_schema before rewriting the query."
)
_NEEDS_SCHEMA = (
    "Call explore_schema with a non-empty tables list to obtain the missing columns."
)
_REWRITE_SQL = (
    "A previous SQL query was withheld. Use the columns in the schema results to "
    "rewrite the query before running it or returning it as the final answer."
)


def _recovery_specs(specs: list[ToolSpec], schema: ToolSpec) -> list[ToolSpec]:
    tables_parameter = schema.parameters["properties"]["tables"]
    schema_for_recovery = replace(
        schema,
        description="Return the columns for one or more relevant tables.",
        parameters={
            "type": "object",
            "properties": {
                "tables": {
                    **tables_parameter,
                    "description": "Names of tables needed to rewrite the query.",
                }
            },
            "required": ["tables"],
            "additionalProperties": False,
        },
    )
    return [schema_for_recovery if spec is schema else spec for spec in specs]


logger = logging.getLogger(__name__)


async def agent_loop(
    ctx: HarnessContext,
    user_text: str,
    *,
    extract_final_sql: Callable[[str], str] | None = None,
) -> str:
    """Run one user turn.

    Evaluators can supply their final SQL parser to apply the same output
    contract before scoring. The parser raises ValueError for other answers.
    """
    ctx.semantic_result_ready = False
    ctx.semantic_result_message = ""
    ctx.semantic_result_headers = ()
    ctx.semantic_result_rows = []
    ctx.semantic_result_stamp = ()
    if ctx.semantic_query is not None:
        attention = ctx.semantic_query.bind_question(user_text)
        _ = ctx.semantic_query.spec
        ctx.semantic_attention_state = (
            "candidate_schema_too_large"
            if ctx.semantic_query.schema_blocker
            else attention.state
        )
        ctx.semantic_attention_message = (
            ctx.semantic_query.schema_blocker
            if ctx.semantic_query.schema_blocker
            else attention.message
        )
        ctx.semantic_table_ids = attention.table_ids
    ctx.session.add(Message(role=Role.USER, content=user_text))
    if ctx.semantic_attention_state and ctx.semantic_attention_state != "ready":
        return (
            "NEEDS CLARIFICATION (semantic_candidate_scope): "
            + ctx.semantic_attention_message
        )

    if (
        ctx.explorer is not None
        and ctx.semantic_query is None
        and not any(tool.name == "search_schema" for tool in ctx.tools.specs())
    ):
        ctx = replace(ctx, known_tables=await ctx.explorer.list_tables())
    system = await build_system_prompt(ctx)
    specs = ctx.tools.specs()
    schema_spec = next((spec for spec in specs if spec.name == _SCHEMA_TOOL), None)
    tables_with_columns = system.tables_with_columns
    sql_withheld = False
    deferred_answer: tuple[int, Message] | None = None
    failure: str | None = None

    for turn in range(ctx.max_turns):
        logger.info(
            "llm request scope=%s turn=%d", ctx.identity.session_key(), turn + 1
        )
        # Every tool call in this response was authored with the same context.
        model_has_columns = bool(tables_with_columns)
        needs_recovery = sql_withheld and not model_has_columns
        prompt = system.content
        if sql_withheld:
            prompt += "\n\n" + (
                f"{_SQL_WITHHELD} {_NEEDS_SCHEMA}" if needs_recovery else _REWRITE_SQL
            )
        history = ctx.session.history()
        if deferred_answer is not None:
            # Keep the rejected draft available to the model for schema selection.
            index, draft = deferred_answer
            history.insert(index, draft)
        messages = [Message(role=Role.SYSTEM, content=prompt), *history]

        try:
            if needs_recovery:
                if schema_spec is None or ctx.explorer is None:
                    failure = "schema lookup is unavailable"
                    break
                if not isinstance(ctx.llm, RequiredToolLLMPort):
                    failure = "the model adapter cannot require schema lookup"
                    break
                completion = await ctx.llm.complete_with_required_tool(
                    messages, _recovery_specs(specs, schema_spec), _SCHEMA_TOOL
                )
            else:
                completion = await ctx.llm.complete(messages, specs)
        except Exception as exc:
            if not sql_withheld:
                raise
            step = "schema lookup" if needs_recovery else "SQL rewrite"
            failure = f"model request failed during {step}: {type(exc).__name__}"
            break
        logger.info(
            "llm response scope=%s turn=%d tool_calls=%d",
            ctx.identity.session_key(),
            turn + 1,
            len(completion.tool_calls),
        )

        assistant = Message(
            role=Role.ASSISTANT,
            content="" if needs_recovery else completion.content,
            tool_calls=completion.tool_calls,
        )
        if not completion.tool_calls:
            if needs_recovery:
                continue
            if not model_has_columns and is_database_query(
                sql_from_answer(completion.content, extract_final_sql)
            ):
                sql_withheld = True
                deferred_answer = (len(history), assistant)
                continue
            if sql_withheld and (
                completion.finish_reason == "length"
                or not completion.content.strip()
                or (
                    extract_final_sql is not None
                    and sql_from_answer(completion.content, extract_final_sql) is None
                )
            ):
                continue
            ctx.session.add(assistant)
            return completion.content

        ctx.session.add(assistant)
        ask_calls = [call for call in completion.tool_calls if call.name == "ask_user"]
        if ask_calls:
            # Clarification is a suspension boundary.  A model must never ask
            # the human and then keep acting in the same user turn, nor hide a
            # sibling side effect beside the question.
            if len(completion.tool_calls) != 1 or len(ask_calls) != 1:
                content = (
                    "BLOCKED (ask_user_must_be_single_call): clarification "
                    "cannot be combined with another tool call."
                )
                for emitted_call in completion.tool_calls:
                    ctx.session.add(
                        Message(
                            role=Role.TOOL,
                            content=content,
                            tool_call_id=emitted_call.id,
                            name=emitted_call.name,
                        )
                    )
                return content
            call = ask_calls[0]
            result = await ctx.tools.dispatch(call.name, call.arguments, ctx, call.id)
            ctx.session.add(
                Message(
                    role=Role.TOOL,
                    content=result.content,
                    tool_call_id=result.call_id,
                    name=call.name,
                )
            )
            return result.content

        semantic_calls = [
            call for call in completion.tool_calls if call.name == "semantic_query"
        ]
        if semantic_calls:
            # Governed query output is authoritative. Never feed DB-derived
            # labels back into another model turn, and never execute sibling
            # tool calls that could turn a label into an indirect side effect.
            if len(completion.tool_calls) != 1 or len(semantic_calls) != 1:
                content = (
                    "BLOCKED (semantic_query_must_be_single_call): governed data "
                    "queries cannot be combined with another tool call."
                )
                for emitted_call in completion.tool_calls:
                    ctx.session.add(
                        Message(
                            role=Role.TOOL,
                            content=content,
                            tool_call_id=emitted_call.id,
                            name=emitted_call.name,
                        )
                    )
                return content
            call = semantic_calls[0]
            result = await ctx.tools.dispatch(call.name, call.arguments, ctx, call.id)
            ctx.session.add(
                Message(
                    role=Role.TOOL,
                    content=result.content,
                    tool_call_id=result.call_id,
                    name=call.name,
                )
            )
            return result.content

        for index, call in enumerate(completion.tool_calls):
            if needs_recovery and (
                call.name != _SCHEMA_TOOL
                or not isinstance(call.arguments, dict)
                or call.arguments.keys() != {"tables"}
            ):
                result = ToolResult(
                    call_id=call.id, content=_NEEDS_SCHEMA, is_error=True
                )
            elif (
                not model_has_columns
                and call.name == "run_sql"
                and ctx.explorer is not None
                and isinstance(call.arguments, dict)
                and is_database_query(call.arguments.get("sql"))
            ):
                sql_withheld = True
                # Keep the candidate in the tool call, outside the persisted reply.
                assistant.content = ""
                result = ToolResult(
                    call_id=call.id, content=_SQL_WITHHELD, is_error=True
                )
            else:
                result = await ctx.tools.dispatch(
                    call.name, call.arguments, ctx, call.id
                )
            if result.stop_turn:
                return _finish_tool_turn(
                    ctx, completion.tool_calls[index:], call.id, result.content
                )
            tables_with_columns.update(result.tables_with_columns)
            ctx.session.add(
                Message(
                    role=Role.TOOL,
                    content=result.content,
                    tool_call_id=result.call_id,
                    name=call.name,
                )
            )

    if not sql_withheld:
        return "(reached max turns without a final answer)"
    if failure is None:
        failure = (
            "reached max turns before receiving a rewritten final answer"
            if tables_with_columns
            else "no table columns obtained before reaching max turns"
        )
    answer = f"(SQL withheld: {failure})"
    ctx.session.add(Message(role=Role.ASSISTANT, content=answer))
    return answer


def _finish_tool_turn(
    ctx: HarnessContext, pending: list[ToolCall], call_id: str, content: str
) -> str:
    """Resolve every outstanding tool ID before returning control to the user."""
    for call in pending:
        ctx.session.add(
            Message(
                role=Role.TOOL,
                name=call.name,
                tool_call_id=call.id,
                content=(
                    content
                    if call.id == call_id
                    else "Not executed: this turn has stopped."
                ),
            )
        )
    ctx.session.add(Message(role=Role.ASSISTANT, content=content))
    logger.info(
        "tool stopped turn scope=%s call_id=%s", ctx.identity.session_key(), call_id
    )
    return content
