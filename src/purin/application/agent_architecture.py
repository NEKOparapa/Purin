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
from purin.agent.tools import DEFAULT_DYNAMIC_SUBAGENT_PROMPT
from purin.agent.tools.memory import create_memory_tools
from purin.agent.tools.perception import create_perception_read_tool
from purin.application.agents import create_tools
from purin.config.models import ModelSettings, SubagentSettings
from purin.events.runtime.memory_agent import _MAINTENANCE, MEMORY_SYSTEM_PROMPT
from purin.events.runtime.perception_agent import PERCEPTION_SYSTEM_PROMPT, parse_blackboard_text
from purin.memory.frontmatter import daily_reference
from purin.memory.prompt import inspect_memory_prompt
from purin.memory.security import SHARED_BLACKBOARD_PATH, MemoryActor, redact
from purin.memory.vault import FileStamp, MemoryVault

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
        self._stamps: dict[str, FileStamp] | None = None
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
                "处理会话消息，调用工具并向设备回复。",
                True,
                cfg.model,
                cfg.agent.system_prompt,
            ),
            _Role(
                "perception",
                "感知 Agent",
                "perception",
                "归纳多端感知活动，更新共享黑板和每日活动记录。",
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
                "整理会话和导入资料，按计划一起复盘日记、更新已有笔记。",
                scheduler.memory_worker is not None,
                cfg.events.memory.model,
                MEMORY_SYSTEM_PROMPT,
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

    async def snapshot(self, *, details: bool) -> dict[str, Any]:
        store = self.service.gateway.store
        activity = self.service.agent_activity
        scope = store.first_conversation_scope()
        # The account-only tool factory varies with the rooms available to its user.
        user = next(iter(self.service.scheduler.memory_vaults), None)
        rooms = store.user_conversation_ids(user) if user is not None else ()
        owner = scope[0] if scope else user
        vault = self.service.scheduler.memory_vaults.get(owner) if owner else None
        if vault is not None:
            await self._check_files(vault, force=details)
        revisions = tuple(activity.input_revision(role.id) for role in self.roles)
        today = store.now_utc().astimezone(ZoneInfo(store.timezone)).date()
        vault_fp = (vault.revision if vault else None, self._external_revision, today)
        revision = sha256(
            repr((self._generation, scope, rooms, revisions, vault_fp)).encode()
        ).hexdigest()
        agents = []
        for role in self.roles:
            row = {"id": role.id, "runtime": activity.snapshot(role.id)}
            if details:
                row.update(await self._detail(role, scope, user))
            agents.append(row)
        return {"observed_at": store.now_utc().isoformat(), "revision": revision, "agents": agents}

    async def _check_files(self, vault: MemoryVault, *, force: bool) -> None:
        # Writes bump vault.revision immediately. Reconcile hand edits occasionally off-loop.
        async with self._check_lock:
            if not force and monotonic() < self._check_after:
                return
            try:
                stamps = await asyncio.to_thread(vault.file_stamps)
            except (OSError, ValueError):
                stamps = None
            if self._stamps != stamps:
                self._stamps = stamps
                self._external_revision += 1
            self._check_after = monotonic() + 15

    def _blackboard_detail(
        self, scope: tuple[str, str] | None, vault_user: str | None
    ) -> dict[str, Any]:
        user = scope[0] if scope else vault_user
        vault = self.service.scheduler.memory_vaults.get(user) if user is not None else None
        if vault is None:
            return {
                "enabled": False,
                "path": SHARED_BLACKBOARD_PATH,
                "updated_at": None,
                "chars": 0,
                "body": "",
                "rendered": "",
            }
        try:
            raw_text, modified = vault.read_blackboard()
            parsed = parse_blackboard_text(raw_text)
        except (OSError, ValueError):
            raw_text, modified = "", None
            parsed = parse_blackboard_text("")
        body = redact(parsed.body)
        updated_at = parsed.updated_at or modified
        rendered_msg = self.service.scheduler.assembler.render_shared_blackboard(vault)
        return {
            "enabled": True,
            "path": SHARED_BLACKBOARD_PATH,
            "updated_at": updated_at.isoformat() if updated_at is not None else None,
            "chars": len(body),
            "body": body,
            "rendered": rendered_msg.text if rendered_msg is not None else "",
        }

    def _prompt_breakdown(
        self,
        role: _Role,
        actual_prompt: str | None,
        scope: tuple[str, str] | None,
        vault_user: str | None,
    ) -> tuple[str, list[dict[str, Any]]]:
        store = self.service.gateway.store
        cfg = self.service.config
        if role.kind == "main":
            base = cfg.agent.system_prompt
            sections: list[dict[str, Any]] = [
                {
                    "id": "base",
                    "title": "基础系统指令",
                    "source": "配置项 agent.system_prompt",
                    "budget": None,
                    "content": base,
                }
            ]
            user = scope[0] if scope else vault_user
            vault = self.service.scheduler.memory_vaults.get(user) if user is not None else None
            if vault is not None:
                tz = ZoneInfo(store.timezone)
                today = store.now_utc().astimezone(tz).date()
                suffix, mem_sections = inspect_memory_prompt(
                    vault, self.service.scheduler.memory_prompt_budgets, today=today
                )
                sections.extend(mem_sections)
                assembled = (
                    actual_prompt
                    if actual_prompt is not None
                    else "\n\n".join(filter(None, (base, suffix)))
                )
            else:
                assembled = actual_prompt if actual_prompt is not None else base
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
                        "source": "最近一次运行按触发渠道动态追加",
                        "budget": None,
                        "content": runtime_tail,
                    }
                )
                return actual_prompt, sections
            tz = ZoneInfo(store.timezone)
            today = store.now_utc().astimezone(tz).date()
            preview_tail = (
                f"当前本地日期：{today}\n来源：maintenance（定时维护示例）\n{_MAINTENANCE.strip()}"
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

        if role.kind == "perception":
            max_chars = cfg.events.perception_agent.max_blackboard_chars
            text = actual_prompt if actual_prompt is not None else role.system_prompt
            sections = [
                {
                    "id": "base",
                    "title": "感知归纳核心准则与输出协议",
                    "source": f"内置 PERCEPTION_SYSTEM_PROMPT（共享黑板上限 {max_chars} 字）",
                    "budget": f"黑板输出 ≤ {max_chars:,} 字",
                    "content": text.strip(),
                }
            ]
            user = scope[0] if scope else vault_user
            vault = self.service.scheduler.memory_vaults.get(user) if user is not None else None
            if vault is not None:
                tz = ZoneInfo(store.timezone)
                today = store.now_utc().astimezone(tz).date()
                daily_path = f"note/daily/{today.isoformat()}.md"
                try:
                    raw_bb, _ = vault.read_blackboard()
                    bb_body = redact(parse_blackboard_text(raw_bb).body)
                except (OSError, ValueError):
                    bb_body = ""
                try:
                    daily_body = redact(daily_reference(vault.read_text(daily_path)).strip())
                except (OSError, ValueError):
                    daily_body = ""
                sections.extend(
                    [
                        {
                            "id": "continuity-blackboard",
                            "title": "跨轮延续快照：当前共享黑板",
                            "source": f"{SHARED_BLACKBOARD_PATH}（每次唤醒随本批感知输入一同注入）",
                            "budget": f"{len(bb_body):,} / {max_chars:,} 字",
                            "content": bb_body,
                        },
                        {
                            "id": "continuity-daily",
                            "title": "跨轮延续快照：今日活动记录",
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
                        "source": "最近一次调用 subagent_control 时传入的 agent / system_prompt",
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
    ) -> dict[str, Any]:
        actual = self.service.agent_activity.last_input(role.id)
        prompt = role.system_prompt
        actual_prompt: str | None = None
        if actual is not None:
            prompt, tools = actual
            actual_prompt = prompt
            source = "最近一次模型请求实际使用的内容（跨账号和会话取最新一次）。"
        else:
            try:
                bound, source = self._preview(role, scope, vault_user)
                tools = [asdict(tool.definition) for tool in bound]
            except (OSError, ValueError) as exc:
                tools = []
                source = f"显示基础提示词。无法从当前配置装配工具（{type(exc).__name__}）。"
        assembled_prompt, prompt_sections = await asyncio.to_thread(
            self._prompt_breakdown, role, actual_prompt, scope, vault_user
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
            "blackboard": await asyncio.to_thread(self._blackboard_detail, scope, vault_user)
            if role.kind == "main"
            else None,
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
                f"由主 Agent 基础配置与账号实时长期记忆拼接组成。{label}。"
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
        worker = scheduler.memory_worker if role.kind == "memory" else scheduler.perception_worker
        if worker is None or vault_user is None:
            return (), "当前服务未启动此角色，显示内置基础提示词。"
        tools: list[Tool[Any]] = []
        actor: MemoryActor = "memory_agent" if role.kind == "memory" else "perception_agent"
        channel = "conversation" if role.kind == "memory" else "perception"
        tools.extend(create_memory_tools(worker.vaults[vault_user], actor=actor, channel=channel))
        tools.append(
            create_perception_read_tool(
                service.gateway.store,
                vault_user,
                service.config.events.perception.timezone,
            )
        )
        if worker.tool_factory is not None:
            tools.extend(worker.tool_factory(vault_user, None))
        source = f"显示内置提示词及账号 {vault_user} 未指定来源会话时的工具。"
        if role.kind == "memory":
            source += "实际运行时按来源渠道动态追加整理规则。"
        return tools, source
