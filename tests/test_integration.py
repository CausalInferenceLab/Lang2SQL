"""Week-2 integration: the ContextConcierge wires a working agent.

Exercises the assembled stack (tools + safety + scope resolver + explorer stub
+ sqlite) without network, using the offline FakeLLM. Locks in that the six V1
tools are registered and that run_sql/define_metric behave through the live
HarnessContext.
"""

from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing

import pytest

from lang2sql.adapters.db.d1_explorer import D1Explorer
from lang2sql.adapters.db.postgres_explorer import PostgresExplorer
from lang2sql.core.identity import Identity
from lang2sql.core.ports.explorer import Column, Table
from lang2sql.core.ports.safety import SafetyContext, Verdict
from lang2sql.tenancy.concierge import ContextConcierge
from lang2sql.tools.run_sql import RunSQL
from lang2sql.tools.semantic_federation import SemanticFederationTool


def _ctx():
    concierge = ContextConcierge()
    ident = Identity(user_id="u1", guild_id="g1", channel_id="c-mkt")
    return ident, asyncio.run(concierge.build_context(ident))


def test_v1_tools_registered():
    _, ctx = _ctx()
    names = {s.name for s in ctx.tools.specs()}
    assert names == {
        "calendar_interval_sql",
        "fixed_decimal_sql",
        "integer_ratio_sql",
        "run_sql",
        "explore_schema",
        "enrich_schema",
        "term_custom",
        "org_setup",
        "ask_user",
        "remember",
        "ingest_doc",
        "confirm_ingest",
    }


def test_run_sql_metadata_stub_fails_closed_without_statement_timeout():
    _, ctx = _ctx()
    res = asyncio.run(RunSQL().run({"sql": "SELECT * FROM orders", "limit": 10}, ctx))
    assert res.is_error
    assert "query_timeout_unsupported" in res.content


def test_run_sql_blocks_ddl():
    _, ctx = _ctx()
    res = asyncio.run(RunSQL().run({"sql": "DROP TABLE users"}, ctx))
    assert res.is_error and "BLOCKED" in res.content


def test_run_sql_tolerates_bad_limit():
    _, ctx = _ctx()
    res = asyncio.run(RunSQL().run({"sql": "SELECT 1", "limit": "demo"}, ctx))
    # A malformed limit still cannot crash the tool, but the metadata-only
    # adapter must fail closed before execution because it cannot cancel SQL.
    assert res.is_error
    assert "query_timeout_unsupported" in res.content


def test_explore_schema_batch_preserves_column_details_and_partial_results():
    _, ctx = _ctx()

    async def explore(args):
        return await ctx.tools.dispatch("explore_schema", args, ctx, "schema")

    listed = asyncio.run(explore({}))
    single = asyncio.run(explore({"table": "orders"}))
    batch = asyncio.run(
        explore({"tables": ["public.orders", "missing", "orders", " users "]})
    )
    assert listed.content == "Tables:\n- public.orders\n- public.users"
    assert listed.tables_with_columns == ()
    assert not single.is_error
    assert single.tables_with_columns == ("public.orders",)
    assert batch.is_error
    assert batch.tables_with_columns == ("public.orders", "public.users")
    assert batch.content.startswith(single.content + "\n\n")
    assert batch.content.count("public.orders\n") == 1
    assert "missing: KeyError: 'unknown table: missing'" in batch.content
    assert "public.users\n" in batch.content


def test_explore_schema_d1_batch_reports_missing_table_and_preserves_columns():
    _, ctx = _ctx()
    with closing(sqlite3.connect(":memory:", check_same_thread=False)) as conn:
        conn.execute("CREATE TABLE orders (amount INTEGER NOT NULL)")
        conn.row_factory = sqlite3.Row

        def transport(sql, params):
            rows = [dict(row) for row in conn.execute(sql, params)]
            return {"success": True, "result": [{"results": rows}]}

        ctx.explorer = D1Explorer("acct", "db", transport=transport)
        result = asyncio.run(
            ctx.tools.dispatch(
                "explore_schema", {"tables": ["missing", "orders"]}, ctx, "schema"
            )
        )

    assert result.is_error
    assert result.tables_with_columns == ("orders",)
    assert "missing: KeyError: 'unknown table: missing'" in result.content
    assert "orders\n- amount: INTEGER NOT NULL" in result.content


def test_explore_schema_batch_preserves_qualified_names_and_rejects_ambiguity():
    class MultiSchemaExplorer(PostgresExplorer):
        tables = {
            "sales.orders": Table("orders", "sales", [Column("sold_at", "date")]),
            "archive.orders": Table(
                "orders", "archive", [Column("archived_at", "date")]
            ),
        }

        async def list_tables(self):
            return list(self.tables.values())

        async def describe_table(self, name):
            return self.tables["sales.orders" if name == "orders" else name]

    _, ctx = _ctx()
    ctx.explorer = MultiSchemaExplorer("postgresql://ignored")

    result = asyncio.run(
        ctx.tools.dispatch(
            "explore_schema",
            {"tables": ["sales.orders", "orders", "archive.orders"]},
            ctx,
            "schema",
        )
    )

    assert result.is_error
    assert result.tables_with_columns == ("sales.orders", "archive.orders")
    assert result.content.split("\n\n") == [
        "sales.orders\n- sold_at: date\nSample rows: (0 rows)",
        "orders: ambiguous table. Include its schema name.",
        "archive.orders\n- archived_at: date\nSample rows: (0 rows)",
    ]


@pytest.mark.parametrize(
    "args",
    [
        {"tables": []},
        {"tables": "orders"},
        {"tables": ["orders", " "]},
        {"tables": ["orders"], "table": "users"},
    ],
)
def test_explore_schema_rejects_invalid_batch_input(args):
    _, ctx = _ctx()
    result = asyncio.run(ctx.tools.dispatch("explore_schema", args, ctx, "schema"))
    assert result.is_error
    assert result.tables_with_columns == ()


def test_term_custom_is_scope_local():
    from lang2sql.tools.semantic_federation import _render_effective

    ident, ctx = _ctx()
    asyncio.run(
        SemanticFederationTool().run(
            {"term": "active_user", "definition": "30d login", "layer": "team"}, ctx
        )
    )
    rendered = _render_effective(
        ctx.store, ident.kv_scope, ident.effective_channel_id, ident.user_id
    )
    assert "active_user" in rendered
    # a different channel does not see this channel-level definition
    other_rendered = _render_effective(ctx.store, ident.kv_scope, "c-fin", "u1")
    assert "active_user" not in other_rendered


def test_term_custom_emits_audit_event():
    concierge = ContextConcierge()
    ident = Identity(user_id="u1", guild_id="g1", channel_id="c-mkt", is_admin=True)
    ctx = asyncio.run(concierge.build_context(ident))
    asyncio.run(
        SemanticFederationTool().run(
            {"term": "revenue", "definition": "gross revenue", "layer": "org"}, ctx
        )
    )
    events = asyncio.run(ctx.audit.query(ident.user_id))
    assert any(
        e.action == "term_custom" and e.detail.get("term") == "revenue" for e in events
    )


def test_safety_pipeline_on_context():
    _, ctx = _ctx()
    assert ctx.safety.evaluate("SELECT 1", SafetyContext()).verdict == Verdict.PASS


@pytest.mark.parametrize("count", [0, 1, 2, 3, 4])
def test_explore_schema_samples_only_distinct_requested_tables(count, monkeypatch):
    _, ctx = _ctx()
    calls = []

    async def sample(name, limit):
        calls.append((name, limit))
        if name == "users":
            raise RuntimeError("fixture")
        return [{"id": i, "note": None, "label": "x" * 81} for i in range(count)][
            :limit
        ]

    monkeypatch.setattr(ctx.explorer, "sample_rows", sample)

    def explore(args):
        return asyncio.run(ctx.tools.dispatch("explore_schema", args, ctx, "schema"))

    assert "Sample rows" not in explore({}).content
    assert calls == []
    single = explore({"table": "orders"})
    assert calls == [("orders", 3)]
    batch = explore({"tables": ["orders", "public.orders", "users"]})
    assert calls[1:] == [("orders", 3), ("users", 3)]
    assert batch.content.startswith(single.content + "\n\n")
    assert batch.tables_with_columns == ("public.orders", "public.users")
    assert not batch.is_error
    assert "Sample rows: unavailable (RuntimeError)" in batch.content
    if count:
        expected = [f"{i} | NULL | " + "x" * 79 + "…" for i in range(min(count, 3))]
        assert single.content.split("Sample rows:\n")[1].splitlines() == [
            "id | note | label",
            *expected,
        ]
    else:
        assert single.content.endswith("Sample rows: (0 rows)")
