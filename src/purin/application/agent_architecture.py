"""Read-only inspection of the agents assembled by a conversation service."""

import asyncio
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from hashlib import sha256
from time import monotonic
from typing import TYPE_CHECKING, Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from purin.agent import Tool
from purin.agent.core.activity import RequestInput
from purin.agent.tools import DEFAULT_DYNAMIC_SUBAGENT_PROMPT
from purin.agent.tools.event_query import create_event_query_tool
from purin.agent.tools.memory import create_memory_tools
from purin.agent.tools.support import SupportSession
from purin.application.agents import create_tools
from purin.config.models import ModelSettings, SubagentSettings
from purin.events.runtime.context import SUPPORT_PLAN_CHARS, TOOL_GUIDE_HEADING, TransientInput
from purin.events.runtime.memory_agent import _MAINTENANCE, MEMORY_SYSTEM_PROMPT
from purin.events.runtime.memory_diaries import today_record
from purin.events.runtime.perception_agent import (
    DAILY_INDEX_HEADING,
    PERCEPTION_SYSTEM_PROMPT,
    parse_blackboard_text,
    perception_system_prompt,
)
from purin.events.runtime.support_worker import (
    SUPPORT_SYSTEM_PROMPT,
    parse_support_startup_sections,
)
from purin.memory.frontmatter import daily_reference
from purin.memory.prompt import MEMORY_START, build_memory_prompt, memory_sections
from purin.memory.security import CURRENT_PATH, SUPPORT_PLAN_PATH, MemoryActor, redact
from purin.memory.vault import FileStamp

if TYPE_CHECKING:
    from purin.application.service import ConversationService


@dataclass(frozen=True, slots=True)
class _Role:
    id: str
    name: str
    kind: str
    description: str
    enabled: bool
    model: ModelSettings | None
    system_prompt: str
    subagent: SubagentSettings | None = None


class AgentArchitecture:
    def __init__(self, service: "ConversationService") -> None:
        self.service = service
        self._generation = uuid4().hex
        self._stamps: dict[str, dict[str, FileStamp] | None] = {}
        self._external_revision = 0
        self._check_after = 0.0
        self._check_lock = asyncio.Lock()
        cfg = service.config
        scheduler = service.scheduler
        self.roles = (
            _Role(
                "main",
                "主 Agent",
                "main",
                "处理会话和设备回复，按配置读取当前动态和支援计划，按需查阅各工作区。",
                True,
                cfg.model,
                cfg.agent.system_prompt,
            ),
            _Role(
                "perception",
                "感知 Agent",
                "perception",
                "维护日常记录与当前动态，仅写入 perception/。",
                scheduler.perception_worker is not None,
                cfg.events.perception_agent.model,
                PERCEPTION_SYSTEM_PROMPT.format(
                    max_chars=cfg.events.perception_agent.max_blackboard_chars
                ),
            ),
            _Role(
                "memory",
                "记忆 Agent",
                "memory",
                "只读复盘日常记录与支援资料，整理用户档案和长期记忆。",
                scheduler.memory_worker is not None,
                cfg.events.memory.model,
                MEMORY_SYSTEM_PROMPT,
            ),
            *(
                (
                    _Role(
                        "support",
                        "支援 Agent",
                        "support",
                        "自主发现需求，维护支援计划，通过日程和「为你」跟进。",
                        True,
                        cfg.events.support_agent.model,
                        SUPPORT_SYSTEM_PROMPT,
                    ),
                )
                if scheduler.support_worker
                else ()
            ),
            _Role(
                "subagent:dynamic",
                "动态子 Agent",
                "subagent",
                "由主 Agent 按需自由定义角色名与提示词，独立并发执行后台协助任务。",
                True,
                None,
                DEFAULT_DYNAMIC_SUBAGENT_PROMPT,
            ),
            *(
                _Role(
                    f"subagent:{s.name}",
                    s.name,
                    "subagent",
                    s.description,
                    True,
                    s.model,
                    s.agent.system_prompt,
                    s,
                )
                for s in cfg.subagents
            ),
        )

    def health(self) -> dict[str, object]:
        """返回不含用户标识和请求内容的调度器健康快照。"""
        return self.service.scheduler.health()

    async def snapshot(self, *, details: bool) -> dict[str, Any]:
        store = self.service.gateway.store
        activity = self.service.agent_activity
        scope = store.first_conversation_scope()
        # The account-only tool factory varies with the rooms available to its user.
        vaults = self.service.scheduler.memory_vaults
        user = scope[0] if scope else next(iter(vaults), None)
        if vaults:
            await self._check_files(force=details)
        requests = {role.id: activity.requests(role.id) for role in self.roles}
        revisions = tuple(items[0].id if items else None for items in requests.values())
        scopes = store.conversation_scopes()
        today = store.now_utc().astimezone(ZoneInfo(store.timezone)).date()
        vault_fp = (tuple(v.revision for v in vaults.values()), self._external_revision, today)
        support_fp = self._support_fingerprint()
        revision = sha256(
            repr((self._generation, scope, scopes, revisions, vault_fp, support_fp)).encode()
        ).hexdigest()
        agents = []
        for role in self.roles:
            row: dict[str, Any] = {"id": role.id, "runtime": activity.snapshot(role.id)}
            if details:
                history = requests[role.id]
                row.update(await self._detail(role, scope, user, history[0] if history else None))
                row["requests"] = [item.summary() for item in history]
                row["configured_prompt"] = role.system_prompt
                if role.kind == "main":
                    row.update(await self._transient_inputs(user))
                else:
                    row["blackboard"] = row["support_plan"] = None
            agents.append(row)
        result: dict[str, Any] = {
            "observed_at": store.now_utc().isoformat(), "revision": revision, "agents": agents,
        }
        if details:
            result["conversations"] = [room for _, room in scopes]
            result["default_conversation"] = scope[1] if scope else None
        return result

    async def inspect(
        self, role_id: str, *, request_id: str | None, conversation: str | None,
    ) -> dict[str, Any]:
        role = next((item for item in self.roles if item.id == role_id), None)
        if role is None:
            raise LookupError("Unknown role")
        if request_id is not None:
            requests = self.service.agent_activity.requests(role.id)
            captured = next((item for item in requests if item.id == request_id), None)
            if captured is None:
                raise LookupError("Request no longer available")
            return await self._detail(role, None, None, captured)
        store = self.service.gateway.store
        scope = store.first_conversation_scope()
        if conversation is not None:
            scope = next((s for s in store.conversation_scopes() if s[1] == conversation), None)
            if scope is None:
                raise LookupError("Unknown conversation")
        user = scope[0] if scope else next(iter(self.service.scheduler.memory_vaults), None)
        return await self._detail(role, scope, user, None)

    def _support_fingerprint(self) -> tuple[object, ...]:
        if self.service.scheduler.support_worker is None:
            return ()
        row = self.service.gateway.store._connection.execute(
            "SELECT "
            "(SELECT coalesce(sum(paused),0) FROM support_state),"
            "(SELECT coalesce(max(rowid),0) FROM schedules),"
            "(SELECT sum(revision) FROM schedules),"
            "(SELECT count(*) FROM support_candidates WHERE state IN ('pending','running')),"
            "(SELECT coalesce(max(seq),0) FROM support_signals),"
            "(SELECT coalesce(max(rowid),0) FROM user_materials),"
            "(SELECT coalesce(sum(version),0) FROM user_materials),"
            "(SELECT coalesce(sum(archived+blocked+(read_at IS NOT NULL)),0) FROM user_materials),"
            "(SELECT coalesce(max(updated_at),0) FROM user_followups),"
            "(SELECT coalesce(sum(version+blocked),0) FROM user_followups)"
        ).fetchone()
        return tuple(row) if row is not None else ()

    def _support_recorded_input(self, run_id: str | None) -> str | None:
        if not run_id or not run_id.startswith("background:"):
            return None
        raw_id = run_id.removeprefix("background:")
        if not raw_id.isdecimal():
            return None
        row = self.service.gateway.store._connection.execute(
            "SELECT json_extract(m.message,'$.text') FROM agent_run_messages m "
            "JOIN agent_runs r ON r.id=m.run_id "
            "WHERE r.id=? AND r.agent='support' AND m.seq=1",
            (int(raw_id),),
        ).fetchone()
        return str(row[0]) if row is not None and isinstance(row[0], str) else None

    async def _check_files(self, *, force: bool) -> None:
        # Writes bump vault.revision immediately. Reconcile hand edits occasionally off-loop.
        async with self._check_lock:
            if not force and monotonic() < self._check_after:
                return
            for user, vault in self.service.scheduler.memory_vaults.items():
                try:
                    stamps = await asyncio.to_thread(vault.file_stamps)
                except (OSError, ValueError):
                    stamps = None
                if self._stamps.get(user) != stamps:
                    self._stamps[user] = stamps
                    self._external_revision += 1
            self._check_after = monotonic() + 15

    async def _transient_inputs(self, user: str | None) -> dict[str, Any]:
        scheduler = self.service.scheduler
        vault = scheduler.memory_vaults.get(user) if user is not None else None
        assembler = scheduler.assembler
        perception = scheduler.perception_worker

        def preview(
            snapshot: TransientInput, path: str, active: bool, limit: int | None = None,
        ) -> dict[str, Any]:
            return {
                "enabled": vault is not None,
                "injection_enabled": active and vault is not None,
                "path": path,
                "updated_at": snapshot.updated_at.isoformat() if snapshot.updated_at else None,
                "chars": len(snapshot.body),
                "body": snapshot.body,
                "rendered": snapshot.rendered,
                "truncated": snapshot.truncated,
                "limit": limit,
            }

        current = plan = TransientInput()
        if vault is not None:
            current = await asyncio.to_thread(assembler.current_activity, vault)
            plan = await asyncio.to_thread(assembler.support_plan, vault)
        return {
            "blackboard": preview(
                current, CURRENT_PATH,
                perception is not None and perception.settings.enabled
                and user in perception.vaults,
            ),
            "support_plan": preview(
                plan, SUPPORT_PLAN_PATH,
                user is not None and assembler.support_available(user), SUPPORT_PLAN_CHARS,
            ),
        }

    def _prompt_breakdown(
        self,
        role: _Role,
        actual_prompt: str | None,
        scope: tuple[str, str] | None,
        vault_user: str | None,
        tool_guide: str = "",
    ) -> tuple[str, list[dict[str, Any]]]:
        store = self.service.gateway.store
        cfg = self.service.config
        if actual_prompt is not None and not actual_prompt.startswith(role.system_prompt):
            return actual_prompt, [{
                "id": "request", "title": "实际系统提示词", "source": "请求快照",
                "budget": None, "content": actual_prompt,
            }]
        if role.kind == "main":
            base = role.system_prompt
            sections: list[dict[str, Any]] = [{
                "id": "base", "title": "基础系统指令", "source": "agent.system_prompt",
                "budget": None, "content": base,
            }]
            if actual_prompt is not None:
                # Do not rebuild old requests from the current vault, even after compaction.
                suffix = actual_prompt[len(base):]
                if base:
                    suffix = suffix.removeprefix("\n\n")
                assembled = actual_prompt
            else:
                vault = self.service.scheduler.memory_vaults.get(vault_user) if vault_user else None
                suffix = tool_guide
                if vault is not None:
                    today = store.now_utc().astimezone(ZoneInfo(store.timezone)).date()
                    suffix += build_memory_prompt(
                        vault, self.service.scheduler.memory_prompt_budgets, today=today
                    ).text
                assembled = "\n\n".join(filter(None, (base, suffix)))
            if suffix.startswith(TOOL_GUIDE_HEADING):
                guide, marker, memory = suffix.removeprefix(TOOL_GUIDE_HEADING).partition(
                    MEMORY_START
                )
                sections.append({
                    "id": "tool-guide", "title": "工具说明",
                    "source": "主会话可用工具", "budget": None, "content": guide,
                })
                suffix = marker + memory
            if suffix:
                budgets = self.service.scheduler.memory_prompt_budgets
                sections.extend(memory_sections(suffix, budgets))
            return assembled, sections

        if role.kind == "memory":
            core = MEMORY_SYSTEM_PROMPT.strip()
            sections = [
                {
                    "id": "base",
                    "title": "记忆整理核心准则",
                    "source": "内置 MEMORY_SYSTEM_PROMPT",
                    "budget": None,
                    "content": core,
                }
            ]
            if actual_prompt is not None and actual_prompt.startswith(MEMORY_SYSTEM_PROMPT):
                runtime_tail = actual_prompt[len(MEMORY_SYSTEM_PROMPT) :].strip()
                sections.append(
                    {
                        "id": "runtime-channel",
                        "title": "运行时日期与来源规则",
                        "source": "该请求按触发渠道动态追加",
                        "budget": None,
                        "content": runtime_tail,
                    }
                )
                return actual_prompt, sections
            tz = ZoneInfo(store.timezone)
            today = store.now_utc().astimezone(tz).date()
            preview_tail = (
                f"当前本地日期：{today}\n来源：maintenance\n{_MAINTENANCE}"
            )
            sections.append(
                {
                    "id": "runtime-channel",
                    "title": "运行时日期与来源规则（动态追加）",
                    "source": "每次运行按 channel（conversation / maintenance / record:*）追加",
                    "budget": None,
                    "content": preview_tail,
                }
            )
            return f"{MEMORY_SYSTEM_PROMPT}\n{preview_tail}", sections

        if role.kind == "support":
            prompt = actual_prompt or role.system_prompt
            return prompt, [{
                "id": "support-base",
                "title": "基础提示词",
                "source": "内置 SUPPORT_SYSTEM_PROMPT",
                "budget": None,
                "content": prompt,
            }]

        if role.kind == "perception":
            max_chars = cfg.events.perception_agent.max_blackboard_chars
            budgets = cfg.events.memory.prompt_budgets
            user = scope[0] if scope else vault_user
            vault = self.service.scheduler.memory_vaults.get(user) if user is not None else None
            text = actual_prompt if actual_prompt is not None else role.system_prompt
            if actual_prompt is None and vault is not None:
                today = store.now_utc().astimezone(ZoneInfo(store.timezone)).date()
                text = perception_system_prompt(text, vault, today, budgets)
            base, heading, index = text.partition(DAILY_INDEX_HEADING)
            sections = [
                {
                    "id": "base",
                    "title": "感知归纳核心准则与输出协议",
                    "source": f"内置 PERCEPTION_SYSTEM_PROMPT（当前动态上限 {max_chars} 字）",
                    "budget": f"动态输出 ≤ {max_chars:,} 字",
                    "content": base.strip(),
                }
            ]
            if heading:
                sections.append({
                    "id": "perception-index",
                    "title": "日常记录索引",
                    "source": f"perception/ · 排除当前动态 · 上限 {budgets.max_index_entries} 条",
                    "budget": f"{len(index.encode()):,} / {budgets.max_index_bytes:,} B",
                    "content": index,
                })
            if actual_prompt is None and vault is not None:
                try:
                    raw_bb, _ = vault.read_blackboard()
                    bb_body = redact(parse_blackboard_text(raw_bb).body)
                except (OSError, ValueError):
                    bb_body = ""
                try:
                    daily_path, raw_daily = today_record(vault, today)
                    daily_body = redact(daily_reference(raw_daily).strip())
                except (OSError, ValueError):
                    daily_path, daily_body = "perception/", ""
                sections.extend(
                    [
                        {
                            "id": "continuity-blackboard",
                            "title": "输入预览 · 当前动态",
                            "source": f"{CURRENT_PATH}（每次唤醒随本批感知输入一同注入）",
                            "budget": f"{len(bb_body):,} / {max_chars:,} 字",
                            "content": bb_body,
                        },
                        {
                            "id": "continuity-daily",
                            "title": "输入预览 · 今日活动记录",
                            "source": f"{daily_path}（每次唤醒随本批感知输入一同注入）",
                            "budget": None,
                            "content": daily_body,
                        },
                    ]
                )
            return text, sections

        if role.id == "subagent:dynamic":
            base = DEFAULT_DYNAMIC_SUBAGENT_PROMPT.strip()
            sections = [
                {
                    "id": "base",
                    "title": "动态子 Agent 基础准则",
                    "source": "内置 DEFAULT_DYNAMIC_SUBAGENT_PROMPT",
                    "budget": None,
                    "content": base,
                }
            ]
            if actual_prompt is not None and actual_prompt.startswith(base):
                dynamic_tail = actual_prompt[len(base) :].strip()
                sections.append(
                    {
                        "id": "dynamic-role",
                        "title": "主 Agent 动态赋予的角色与指令",
                        "source": "该请求的委派角色和指令",
                        "budget": None,
                        "content": dynamic_tail,
                    }
                )
                return actual_prompt, sections
            preview_tail = (
                "当前委派角色：<主 Agent 按任务自定义的角色名称>\n\n"
                "角色指令：\n<主 Agent 可选传入的 system_prompt 职责与输出要求>"
            )
            sections.append(
                {
                    "id": "dynamic-role",
                    "title": "主 Agent 按需动态注入（角色名 + 自定义提示词）",
                    "source": "调用 subagent_control(action='start') 时实时拼接",
                    "budget": None,
                    "content": preview_tail,
                }
            )
            return f"{base}\n\n{preview_tail}", sections

        text = actual_prompt if actual_prompt is not None else role.system_prompt
        return text, [
            {
                "id": "base",
                "title": "子 Agent 系统提示词",
                "source": f"配置项 subagents[{role.name}].agent.system_prompt",
                "budget": None,
                "content": text,
            }
        ]

    async def _detail(
        self,
        role: _Role,
        scope: tuple[str, str] | None,
        vault_user: str | None,
        actual: RequestInput | None,
    ) -> dict[str, Any]:
        prompt = role.system_prompt
        actual_prompt: str | None = None
        if actual is not None:
            actual_prompt = prompt = actual.prompt
            tools = [asdict(tool) for tool in actual.tools]
            source = "该轮模型请求使用的系统提示词和工具定义。"
        else:
            try:
                bound, source = self._preview(role, scope, vault_user)
                tools = [asdict(tool.definition) for tool in bound]
            except (OSError, ValueError) as exc:
                tools = []
                source = f"显示基础提示词。无法从当前配置装配工具（{type(exc).__name__}）。"
        if role.kind == "support":
            support = self.service.scheduler.support_worker
            if actual is not None:
                recorded = self._support_recorded_input(actual.run_id)
                if recorded is not None:
                    assembled_prompt, prompt_sections = parse_support_startup_sections(
                        actual_prompt or role.system_prompt,
                        recorded,
                    )
                else:
                    assembled_prompt, prompt_sections = self._prompt_breakdown(
                        role, actual_prompt, scope, vault_user
                    )
            elif support is not None:
                target_user = scope[0] if scope else vault_user
                target_room = scope[1] if scope else None
                assembled_prompt, prompt_sections = await support.preview_startup(
                    target_user, target_room
                )
            else:
                assembled_prompt, prompt_sections = self._prompt_breakdown(
                    role, actual_prompt, scope, vault_user
                )
        else:
            guide = ""
            if role.kind == "main" and actual is None:
                guide = self.service.scheduler.assembler.main_tool_guide(
                    vault_user, {tool["name"] for tool in tools}
                )
            assembled_prompt, prompt_sections = await asyncio.to_thread(
                self._prompt_breakdown, role, actual_prompt, scope, vault_user, guide
            )
        model = role.model or self.service.config.model
        return {
            "name": role.name,
            "kind": role.kind,
            "description": role.description,
            "enabled": role.enabled,
            "model": model.model,
            "model_api": model.api,
            "model_source": "主模型配置"
            if role.kind == "main"
            else ("角色独立配置" if role.model else "继承主模型"),
            "system_prompt": prompt,
            "assembled_prompt": assembled_prompt,
            "prompt_sections": prompt_sections,
            "tools": tools,
            "source": source,
            "request": actual.summary() if actual else None,
        }

    def _preview(
        self,
        role: _Role,
        scope: tuple[str, str] | None,
        vault_user: str | None,
    ) -> tuple[Sequence[Tool[Any]], str]:
        service = self.service
        if role.kind == "main":
            user, room = scope if scope else (vault_user or "local", None)
            label = (
                f"按会话 {room} 装配工具"
                if room is not None
                else "尚无会话，仅预览此时可装配的工具定义"
            )
            return service.preview_conversation_tools(user, room), (
                f"{label}。工具说明随可用工具变化。"
            )
        if role.id == "subagent:dynamic":
            user = scope[0] if scope else (vault_user or "local")
            return service.preview_dynamic_subagent_tools(user), (
                "显示动态子 Agent 基础模板与默认挂载的工作区/时间/记忆工具；"
                "主 Agent 调用 subagent_control 时可按需追加自定义角色名与提示词。"
            )
        if role.subagent is not None:
            return create_tools(role.subagent.tools, base_dir=service.base_dir), (
                "委派角色的独立提示词与注册工具。"
            )
        scheduler = service.scheduler
        if role.kind == "support":
            support = scheduler.support_worker
            if not scope or not support or scope[0] not in support.vaults:
                return (), "尚无可用的支援会话。"
            stage = SupportSession(
                support.r, scope[0], scope[1], support.r.state(scope[0])["policy_epoch"]
            )
            return support.tools(stage), (
                "可查阅全部记忆，仅维护 support/，通过日程表安排工作，投递到「为你」。"
            )
        worker = scheduler.memory_worker if role.kind == "memory" else scheduler.perception_worker
        if worker is None or vault_user is None:
            return (), "当前服务未启动此角色，显示内置基础提示词。"
        tools: list[Tool[Any]] = []
        actor: MemoryActor = "memory_agent" if role.kind == "memory" else "perception_agent"
        channel = "conversation" if role.kind == "memory" else "perception"
        tools.extend(create_memory_tools(worker.vaults[vault_user], actor=actor, channel=channel))
        tools.append(create_event_query_tool(service.gateway.store, vault_user))
        if worker.tool_factory is not None:
            tools.extend(worker.tool_factory(vault_user, scope[1] if scope else None))
        source = f"显示内置提示词及账号 {vault_user} 的工具。"
        if role.kind == "memory":
            source += "此处以定时维护为例，实际规则由触发渠道决定。"
        return tools, source
