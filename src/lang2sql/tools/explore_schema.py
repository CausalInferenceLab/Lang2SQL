"""explore_schema — let the agent discover tables/columns before writing SQL.

Read-only introspection through the :class:`ExplorerPort`. With no ``table``
arg it lists tables; with one it returns full column detail and a few sample
rows, so stored formats are visible before SQL is written.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from ..core.ports.explorer import Column, Table
from ..core.types import ToolResult, ToolSpec
from .run_sql import render_row_table

if TYPE_CHECKING:
    from ..harness.context import HarnessContext

logger = logging.getLogger(__name__)

_KV_PREFIX = "enriched_desc"
# Enough rows to show value formats; long text is cut so wide tables stay small.
_SAMPLE_ROWS = 3
_SAMPLE_VALUE_CHARS = 80


def _apply_enrichment_cache(table: Table, ctx: HarnessContext) -> Table:
    """Overlay KV-cached descriptions onto columns that lack one."""
    if ctx.store is None:
        return table
    scope = ctx.identity.kv_scope
    enriched_cols: list[Column] = []
    for col in table.columns:
        if col.description:
            enriched_cols.append(col)
            continue
        cached = ctx.store.kv_get(scope, f"{_KV_PREFIX}:{table.name}:{col.name}")
        enriched_cols.append(replace(col, description=cached or ""))
    return replace(table, columns=enriched_cols)


class ExploreSchema:
    @property
    def spec(self) -> ToolSpec:
        return ToolSpec(
            name="explore_schema",
            description="List tables and views, or describe one object's columns, primary key, foreign keys and a few sample rows. Call before writing SQL.",
            parameters={
                "type": "object",
                "properties": {
                    "table": {
                        "type": "string",
                        "description": "table name to describe; omit to list all tables",
                    },
                },
            },
        )

    async def run(self, args: dict[str, Any], ctx: HarnessContext) -> ToolResult:
        if ctx.explorer is None:
            return ToolResult(
                call_id="", content="no DB connected (use /connect)", is_error=True
            )

        table = (args.get("table") or "").strip()
        if not table:
            tables = await ctx.explorer.list_tables()
            names = (
                "\n".join(
                    f"- {t.qualified}" + (" [view]" if t.kind == "view" else "")
                    for t in tables
                )
                or "(no tables or views)"
            )
            return ToolResult(call_id="", content="Tables:\n" + names)

        t = await ctx.explorer.describe_table(table)
        t = _apply_enrichment_cache(t, ctx)
        cols = (
            "\n".join(
                f"- {c.name}: {c.type}{'' if c.nullable else ' NOT NULL'}"
                f"{(' — ' + c.description) if c.description else ''}"
                for c in t.columns
            )
            or "(no columns)"
        )
        constraints = []
        if t.primary_key:
            constraints.append("PRIMARY KEY (" + ", ".join(t.primary_key) + ")")
        for fk in t.foreign_keys:
            target = (
                fk.referred_schema + "." if fk.referred_schema else ""
            ) + fk.referred_table
            constraints.append(
                "FOREIGN KEY ("
                + ", ".join(fk.columns)
                + ") REFERENCES "
                + target
                + " ("
                + ", ".join(fk.referred_columns)
                + ")"
            )
        detail = "\n".join([f"{t.qualified} ({t.kind})", cols, *constraints])
        try:
            rows = await ctx.explorer.sample_rows(t.name, _SAMPLE_ROWS)
        except Exception as exc:
            logger.warning(
                "explore_schema sample skipped table=%s error=%s: %s",
                t.qualified,
                type(exc).__name__,
                exc,
            )
            return ToolResult(
                call_id="",
                content=f"{detail}\nSample rows unavailable ({type(exc).__name__}).",
            )
        logger.info("explore_schema sampled table=%s rows=%d", t.qualified, len(rows))
        if not rows:
            return ToolResult(call_id="", content=f"{detail}\nSample rows: (0 rows)")
        shown = [
            {
                k: (
                    v[:_SAMPLE_VALUE_CHARS] + "…"
                    if isinstance(v, str) and len(v) > _SAMPLE_VALUE_CHARS
                    else v
                )
                for k, v in r.items()
            }
            for r in rows
        ]
        return ToolResult(
            call_id="", content=f"{detail}\nSample rows: {render_row_table(shown)}"
        )
