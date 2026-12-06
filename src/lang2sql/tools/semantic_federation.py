"""SemanticFederation — 채널(팀)/전사(org)/개인(member) 계층 비즈니스 용어 사전.

계층 우선순위 (narrow → wide): user > team > org
- org    : 전사 공통 정의 (회사 전체, /org_setup이 자동 채움)
- team   : 이 채널/팀 전용 정의 (다른 채널과 충돌 없음 — 채널이 격리 경계)
- user   : 개인 오버라이드 (조용히 상위 정의를 덮어씀)

KV 키 구조 (모두 guild scope에 저장):
  cterm:{term_lower}:org              → 전사 공통
  cterm:{term_lower}:team:{ch_id}   → 채널(팀) 전용
  cterm:{term_lower}:user:{user_id}  → 개인
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from ..core.ports.audit import AuditEvent
from ..core.ports.tool import ToolPort, ToolResult, ToolSpec
from ..tools.enrich_schema import (
    _KV_PREFIX as _ENRICH_PREFIX,
    _KV_RELATIONSHIPS as _ENRICH_RELATIONSHIPS,
)

if TYPE_CHECKING:
    from ..harness.context import HarnessContext

_KV_PREFIX = "cterm"
_LAYERS = ("org", "team", "user")


def _validate_layer(
    layer_raw: str, channel_id: str, is_admin: bool, *, remove: bool = False
) -> tuple[str, str | None]:
    """layer 정규화·권한 검증. (normalized_layer, error_msg_or_None) 반환."""
    layer = layer_raw.strip().lower()
    if layer not in _LAYERS:
        return layer, f"❌ layer는 {list(_LAYERS)} 중 하나여야 합니다."
    if layer == "org" and not is_admin:
        return layer, (
            "❌ org 용어는 관리자만 삭제할 수 있습니다."
            if remove
            else "❌ org 용어 등록·수정은 관리자만 가능합니다."
        )
    if layer == "team" and not channel_id:
        return layer, (
            "❌ 채널 컨텍스트 없이 team 레이어에서 삭제할 수 없습니다."
            if remove
            else "❌ 채널 컨텍스트 없이 team 레이어에 등록할 수 없습니다."
        )
    return layer, None


_AMBIGUITY_SIGNALS: dict[str, str] = {
    r"(^|_)(created|registered|joined|signup)(_at|_date)?$": "신규/최초 가입 기준 용어",
    r"(^|_)(last|latest|recent)_(login|visit|active|seen|access)(_at|_date)?$": "활성화 기준 용어",
    r"(^|_)(first|initial)_(order|purchase|buy)(_at|_date)?$": "첫 구매 기준 용어",
    r"(^|_)(status|state|type|category|tier|grade|rank|segment)$": "상태/분류 기반 용어",
    r"(^|_)(score|point|level|rating)$": "점수/등급 기반 용어",
    r"(^|_)(is_|has_|can_).+": "boolean 조건 기반 용어",
}


def _kv_key(term: str, layer: str, entity: str) -> str:
    base = f"{_KV_PREFIX}:{term.strip().lower()}:{layer}"
    if layer == "org":
        return base
    return f"{base}:{entity.strip().lower()}"


def _parse_synonyms(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [s.strip() for s in (str(x) for x in raw if x is not None) if s.strip()]
    return [s.strip() for s in str(raw or "").split(",") if s.strip()]


@dataclass
class FedEntry:
    term: str
    layer: str  # guild | channel | member
    entity: str  # channel_id (channel layer), user_id (member layer), "" (guild layer)
    definition: str
    synonyms: list[str] = field(default_factory=list)
    inferred: bool = False
    kind: str = ""  # metric | table | rule | dimension
    applies_to: str = ""  # 관련 테이블/컬럼 (예: users, orders.amount)
    tags: list[str] = field(default_factory=list)

    oracle_view: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.synonyms, list):
            self.synonyms = _parse_synonyms(self.synonyms)
        if not isinstance(self.tags, list):
            self.tags = [t.strip() for t in str(self.tags).split(",") if t.strip()]

    def save_text(self, store, scope):
        """Text edits and imports must not silently replace a confirmed DB contract."""
        key = _kv_key(self.term, self.layer, self.entity)
        existing = store.kv_get(scope, key)
        if existing and FedEntry.from_json(existing).oracle_view:
            return False
        return store.kv_compare_replace(scope, key, existing, self.to_json())

    def to_json(self) -> str:
        return json.dumps(
            {
                "term": self.term,
                "layer": self.layer,
                "entity": self.entity,
                "definition": self.definition,
                "synonyms": self.synonyms,
                "inferred": self.inferred,
                "kind": self.kind,
                "applies_to": self.applies_to,
                "tags": self.tags,
                **({"oracle_view": self.oracle_view} if self.oracle_view else {}),
            },
            ensure_ascii=False,
        )

    @staticmethod
    def from_json(raw: str) -> FedEntry:
        d = json.loads(raw)
        return FedEntry(
            term=d["term"],
            layer=d["layer"],
            entity=d.get("entity", ""),
            definition=d["definition"],
            synonyms=d.get("synonyms", []),
            inferred=d.get("inferred", False),
            kind=d.get("kind", ""),
            applies_to=d.get("applies_to", ""),
            tags=d.get("tags", []),
            oracle_view=d.get("oracle_view"),
        )


class SemanticFederationTool(ToolPort):
    @property
    def spec(self) -> ToolSpec:
        return ToolSpec(
            name="term_custom",
            description=(
                "비즈니스 용어 사전 관리. "
                "layer=org(전사)/team(이 채널·팀)/user(개인). "
                "lookup은 narrow→wide: user > team > org. "
                "list=true로 전체 조회. remove=true로 삭제."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "term": {
                        "type": "string",
                        "description": "정식 용어명 (예: 활성고객)",
                    },
                    "definition": {
                        "type": "string",
                        "description": "DB 컨텍스트에서의 정의 (예: 최근 30일 로그인한 users)",
                    },
                    "layer": {
                        "type": "string",
                        "enum": ["org", "team", "user"],
                        "description": (
                            "용어 등록·삭제 범위. org=전사, team=현재 채널, user=본인. "
                            "등록 시 기본값은 team입니다."
                        ),
                    },
                    "synonyms": {
                        "type": "string",
                        "description": "쉼표 구분 동의어 (예: active_user,활성화고객)",
                    },
                    "kind": {
                        "type": "string",
                        "enum": ["metric", "table", "rule", "dimension"],
                        "description": "용어 종류. metric=지표, table=테이블/엔티티, rule=비즈니스 규칙, dimension=분류 기준.",
                    },
                    "applies_to": {
                        "type": "string",
                        "description": "관련 테이블 또는 컬럼 (예: users, orders.amount).",
                    },
                    "tags": {
                        "type": "string",
                        "description": "쉼표 구분 태그 (예: growth,retention).",
                    },
                    "inferred": {
                        "type": "boolean",
                        "description": "true 시 LLM 추론 임시 정의로 표시. 사용자 확인 후 재등록 권장.",
                    },
                    "scan": {
                        "type": "boolean",
                        "description": "true 시 enriched schema에서 모호 용어 후보 탐색.",
                    },
                    "remove": {
                        "type": "boolean",
                        "description": (
                            "true이면 지정한 layer의 용어만 삭제합니다. layer를 생략하면 "
                            "현재 채널과 본인의 정의를 삭제하며, 관리자라면 전사 정의도 삭제합니다."
                        ),
                    },
                    "list": {
                        "type": "boolean",
                        "description": "true 시 현재 채널 기준 유효 용어 목록 반환",
                    },
                },
            },
        )

    async def run(self, args: dict[str, Any], ctx: HarnessContext) -> ToolResult:
        if ctx.store is None:
            return ToolResult(call_id="", content="❌ KV store 미설정", is_error=True)

        scope = ctx.identity.kv_scope
        user_id = ctx.identity.user_id or "unknown"
        channel_id = ctx.identity.effective_channel_id

        if args.get("list"):
            return ToolResult(
                call_id="",
                content=_render_effective(ctx.store, scope, channel_id, user_id),
            )

        if args.get("scan"):
            return ToolResult(call_id="", content=_scan_schema(ctx.store, scope))

        term = str(args.get("term", "")).strip()
        if not term:
            return ToolResult(
                call_id="", content="❌ term 파라미터가 필요합니다.", is_error=True
            )
        if ":" in term:
            return ToolResult(
                call_id="", content="❌ term에 ':'를 사용할 수 없습니다.", is_error=True
            )

        layer_entities = {"org": "", "team": channel_id, "user": user_id}
        if args.get("remove"):
            requested_layer = None
            if "layer" in args:
                requested_layer, err = _validate_layer(
                    str(args["layer"]), channel_id, ctx.identity.is_admin, remove=True
                )
                if err:
                    return ToolResult(call_id="", content=err, is_error=True)
                layers: tuple[str, ...] = (requested_layer,)
            else:
                layers = _LAYERS if ctx.identity.is_admin else ("team", "user")

            deleted_tags: list[str] = []
            for layer in layers:
                entity = layer_entities[layer]
                key = _kv_key(term, layer, entity)
                if ctx.store.kv_delete(scope, key):
                    deleted_tags.append(_layer_tag(layer, entity))
            if not deleted_tags:
                if requested_layer is not None:
                    tag = _layer_tag(requested_layer, layer_entities[requested_layer])
                    return ToolResult(
                        call_id="",
                        content=f"⚠️ **{term}** [{tag}] — 등록된 정의가 없습니다.",
                    )
                if not ctx.identity.is_admin:
                    guild_k = _kv_key(term, "org", "")
                    if ctx.store.kv_get(scope, guild_k) is not None:
                        return ToolResult(
                            call_id="",
                            content=f"⚠️ **{term}** — 전사(org) 항목이 존재하지만 관리자만 삭제할 수 있습니다.",
                            is_error=True,
                        )
                return ToolResult(
                    call_id="", content=f"⚠️ **{term}** — 등록된 정의가 없습니다."
                )
            if ctx.audit is not None:
                await ctx.audit.record(
                    AuditEvent(
                        actor=user_id,
                        action="term_custom_remove",
                        scope=scope,
                        detail={"term": term, "layers": deleted_tags},
                    )
                )
            return ToolResult(
                call_id="", content=f"🗑️ **{term}** [{', '.join(deleted_tags)}] 삭제"
            )

        layer, err = _validate_layer(
            str(args.get("layer", "team")), channel_id, ctx.identity.is_admin
        )
        if err:
            return ToolResult(call_id="", content=err, is_error=True)

        entity = layer_entities[layer]
        key = _kv_key(term, layer, entity)

        definition = str(args.get("definition", "")).strip()
        if not definition:
            return ToolResult(
                call_id="",
                content="❌ definition 파라미터가 필요합니다.",
                is_error=True,
            )

        synonyms = _parse_synonyms(args.get("synonyms"))
        inferred = bool(args.get("inferred", False))
        kind = str(args.get("kind", "")).strip().lower()
        applies_to = str(args.get("applies_to", "")).strip()
        tags = [t.strip() for t in str(args.get("tags", "")).split(",") if t.strip()]

        entry = FedEntry(
            term=term,
            layer=layer,
            entity=entity,
            definition=definition,
            synonyms=synonyms,
            inferred=inferred,
            kind=kind,
            applies_to=applies_to,
            tags=tags,
        )
        if not entry.save_text(ctx.store, scope):
            return ToolResult(
                call_id="",
                is_error=True,
                content="Definition is bound or changed concurrently. Review the current entry before replacing it.",
            )
        if ctx.audit is not None:
            await ctx.audit.record(
                AuditEvent(
                    actor=user_id,
                    action="term_custom",
                    scope=scope,
                    detail={"term": term, "layer": layer},
                )
            )

        tag = _layer_tag(layer, entity)
        syn_str = f" (= {', '.join(synonyms)})" if synonyms else ""
        inferred_badge = " 🤖추론" if inferred else ""
        return ToolResult(
            call_id="",
            content=f"✅ **{term}** [{tag}]{syn_str}{inferred_badge}: {definition}",
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _layer_tag(layer: str, entity: str) -> str:
    if layer == "org":
        return "전사"
    if layer == "team":
        return f"채널:{entity}"
    return f"개인:{entity}"


# ---------------------------------------------------------------------------
# Schema scan
# ---------------------------------------------------------------------------


def _scan_schema(store: Any, scope: str) -> str:
    col_entries = store.kv_list_prefix(scope, _ENRICH_PREFIX + ":")
    if not col_entries:
        return "⚠️ enriched schema가 없습니다. 먼저 `/enrich`를 실행해 스키마를 보강하세요."

    col_map: dict[str, str] = {}
    for key, desc in col_entries:
        parts = key.split(":", 2)
        if len(parts) == 3:
            col_map[f"{parts[1]}.{parts[2]}"] = desc

    raw_rels = store.kv_get(scope, _ENRICH_RELATIONSHIPS)
    relationships: list[str] = json.loads(raw_rels) if raw_rels else []

    candidates: dict[str, list[tuple[str, str, str]]] = {}
    for col_key, desc in col_map.items():
        table, col = col_key.split(".", 1)
        for pattern, signal_type in _AMBIGUITY_SIGNALS.items():
            if re.search(pattern, col, re.IGNORECASE):
                candidates.setdefault(signal_type, []).append((table, col, desc))
                break

    if not candidates:
        return f"스키마에서 모호 용어를 암시하는 컬럼을 찾지 못했습니다. (스캔한 컬럼 수: {len(col_map)}개)"

    lines = [
        "## Business Terminology — 스키마 스캔 결과\n",
        "다음 컬럼들이 모호한 비즈니스 용어를 암시합니다.",
        "각 항목에 대해 term_custom 등록 여부를 사용자에게 확인하세요.\n",
    ]
    for signal_type, cols in candidates.items():
        lines.append(f"### {signal_type}")
        for table, col, desc in cols:
            desc_str = f" — {desc}" if desc else ""
            lines.append(f"- `{table}.{col}`{desc_str}")
        lines.append("")

    if relationships:
        lines.append("### 테이블 관계 (참고)")
        for rel in relationships:
            lines.append(f"- {rel}")
        lines.append("")

    lines.append(
        "---\n위 컬럼을 바탕으로 모호 용어 정의를 추론하고 `term_custom` 툴로 `inferred=true` 등록하거나, "
        "사용자에게 어느 범위(org/team/user)로 등록할지 확인하세요."
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# System-prompt helpers
# ---------------------------------------------------------------------------


def _load_all(store: Any, scope: str) -> dict[str, list[FedEntry]]:
    """KV에서 모든 cterm 엔트리를 {term_lower: [FedEntry]} 로 반환."""
    raw = store.kv_list_prefix(scope, _KV_PREFIX + ":")
    by_term: dict[str, list[FedEntry]] = {}
    for key, val in raw:
        # cterm:{term}:guild  or  cterm:{term}:channel:{id}  or  cterm:{term}:member:{id}
        parts = key.split(":", 3)
        if len(parts) < 3:
            continue
        layer = parts[2]
        if layer not in _LAYERS:
            continue
        try:
            entry = FedEntry.from_json(val)
        except (ValueError, KeyError):
            continue
        by_term.setdefault(parts[1], []).append(entry)
    return by_term


_KIND_SQL_HINT: dict[str, str] = {
    "metric": "집계 지표 — SELECT/HAVING 절의 집계식으로 사용",
    "rule": "비즈니스 규칙 — WHERE 절에 AND 조건으로 추가",
    "dimension": "분류 기준 — GROUP BY 또는 SELECT 컬럼으로 활용",
    "table": "테이블/엔티티 — FROM/JOIN 대상 선택 시 참고",
}
_KIND_ORDER = ["metric", "dimension", "rule", "table"]

_AMBIGUOUS_TERM_POLICY = """\
## Ambiguous Term Policy
사전에 없는 주관적/모호한 표현을 발견하면:
1. SQL을 작성하거나 실행하기 전에 사용자에게 정확한 업무 정의를 묻고 답변을 기다린다.
2. 스키마나 통상적인 관행으로 정의를 추측하지 않는다. inferred=true인 임시 정의도 확인 전에는 사용하지 않는다.
3. 사용자에게 정의와 적용 범위(org/team/user), 종류(metric/rule/dimension/table)를 확인한 후에만 term_custom으로 저장한다.
4. 사용자가 명시적으로 제공하거나 확인한 정의만 inferred=false로 저장한다. 실행 차단을 피하려고 스스로 정의를 만들어 등록하지 않는다.
5. 다음 질문에서는 저장된 범위별 정의를 확인하고 그대로 적용한다. 정의가 없으면 다시 묻는다.\
"""


def _resolve_entry(
    entries: list[FedEntry], channel_id: str, user_id: str
) -> FedEntry | None:
    """narrow→wide lookup: user > team > org. 승리 FedEntry 반환."""
    for e in entries:
        if e.layer == "user" and e.entity == user_id:
            return e
    for e in entries:
        if e.layer == "team" and e.entity == channel_id:
            return e
    for e in entries:
        if e.layer == "org":
            return e
    return None


def _tag_for(e: FedEntry) -> str:
    if e.layer == "user":
        return f"개인:{e.entity}"
    if e.layer == "team":
        return "이 채널"
    return "전사 공통"


def _tag_for_full(e: FedEntry, current_channel_id: str) -> str:
    """다른 레이어/채널 정의에 출처 레이블 반환."""
    if e.layer == "user":
        return f"개인:{e.entity}"
    if e.layer == "team":
        return "이 채널" if e.entity == current_channel_id else "다른 채널"
    return "전사 공통"


def _fmt_entry(e: FedEntry, tag: str) -> str:
    syns = ", ".join(e.synonyms)
    syn_str = f" (= {syns})" if syns else ""
    inferred_badge = " 🤖" if e.inferred else ""
    kind_badge = f" `{e.kind}`" if e.kind else ""
    return (
        f"- **{e.term}**{kind_badge} [{tag}]{syn_str}{inferred_badge}: {e.definition}"
    )


def build_prompt_section(store: Any, scope: str, channel_id: str, user_id: str) -> str:
    """kind별로 그룹화된 시멘틱 용어 섹션 + 모호 용어 지침 반환.

    정의가 하나뿐인 용어는 그대로 주입. 여러 레이어에 정의가 있는 용어는
    전부 레이블 붙여 주입 — LLM이 채널 컨텍스트를 보고 선택·질의 여부를 판단.
    """
    by_term = _load_all(store, scope)

    if not by_term:
        return _AMBIGUOUS_TERM_POLICY

    groups: dict[str, list[str]] = {}
    for term_lower in sorted(by_term):
        entries = by_term[term_lower]
        winner = _resolve_entry(entries, channel_id, user_id)
        if winner is None:
            continue

        if winner.oracle_view:
            contract = winner.oracle_view["contract"]
            groups.setdefault(
                winner.kind if winner.kind in _KIND_SQL_HINT else "", []
            ).append(
                _fmt_entry(winner, _tag_for(winner))
                + f" — confirmed Oracle view {contract['owner']}.{contract['view']}; "
                "use run_sql(metric_term, period_start, period_end) with an explicit half-open date range; never substitute free-form SQL."
            )
            continue
        others = [e for e in entries if e is not winner]
        k = winner.kind if winner.kind in _KIND_SQL_HINT else ""

        if not others:
            groups.setdefault(k, []).append(_fmt_entry(winner, _tag_for(winner)))
        else:
            # 여러 정의 존재 → 전부 주입, 이 채널 것을 ★로 표시
            lines = [f"- **{winner.term}** — 정의 여러 개 (채널 컨텍스트에 따라 판단):"]
            lines.append(f"  ★ {_tag_for(winner)}: {winner.definition}")
            for e in others:
                lines.append(f"  · {_tag_for_full(e, channel_id)}: {e.definition}")
            groups.setdefault(k, []).append("\n".join(lines))

    if not groups:
        return _AMBIGUOUS_TERM_POLICY

    parts: list[str] = [
        "## Business Terminology\n"
        "(★ = 현재 채널/사용자 기준 정의. 여러 정의가 있을 때는 문맥상 명확하면 ★ 사용,"
        " 애매하면 사용자에게 선택 요청)\n"
    ]
    for kind in _KIND_ORDER + [""]:
        lines = groups.get(kind, [])
        if not lines:
            continue
        if kind:
            parts.append(f"### {kind.capitalize()}s — {_KIND_SQL_HINT[kind]}")
        else:
            parts.append("### 기타")
        parts.extend(lines)

    return "\n".join(parts) + "\n\n" + _AMBIGUOUS_TERM_POLICY


def _render_effective(store: Any, scope: str, channel_id: str, user_id: str) -> str:
    """Discord /term_custom list 응답 — 현재 채널 기준 유효 용어 목록."""
    by_term = _load_all(store, scope)
    if not by_term:
        return "등록된 용어가 없습니다.\n`/term_custom`으로 용어를 추가하세요."

    lines = ["**Business Terminology — 현재 채널 기준 유효 정의**\n"]
    for term_lower in sorted(by_term):
        e = _resolve_entry(by_term[term_lower], channel_id, user_id)
        if e:
            lines.append(_fmt_entry(e, _tag_for(e)))
            for inherited in by_term[term_lower]:
                if inherited is not e and (
                    inherited.layer == "org"
                    or (inherited.layer == "team" and inherited.entity == channel_id)
                ):
                    lines.append("  · " + _fmt_entry(inherited, _tag_for(inherited)))

    if len(lines) == 1:
        lines.append("(이 채널에 적용되는 용어 정의가 없습니다)")
    return "\n".join(lines)
