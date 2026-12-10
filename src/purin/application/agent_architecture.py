"""Read-only inspection of the agents assembled by a conversation service."""

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from hashlib import sha256
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from purin.agent import Tool
from purin.agent.tools.memory import create_memory_tools
from purin.agent.tools.perception import create_perception_read_tool
from purin.application.agents import create_tools
from purin.config.models import ModelSettings, SubagentSettings
from purin.events.runtime.memory_agent import MEMORY_SYSTEM_PROMPT
from purin.events.runtime.perception_agent import PERCEPTION_SYSTEM_PROMPT, parse_blackboard_text
from purin.memory.security import SHARED_BLACKBOARD_PATH, redact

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

    def snapshot(self, *, details: bool) -> dict[str, Any]:
        store = self.service.gateway.store
        activity = self.service.agent_activity
        scope = store.first_conversation_scope()
        # The account-only tool factory varies with the rooms available to its user.
        user = next(iter(self.service.scheduler.memory_vaults), None)
        rooms = store.user_conversation_ids(user) if user is not None else ()
        revisions = tuple(activity.input_revision(role.id) for role in self.roles)
        bb_stat = self._blackboard_stat(scope[0] if scope else user)
        revision = sha256(
            repr((self._generation, scope, rooms, revisions, bb_stat)).encode()
        ).hexdigest()
        agents = []
        for role in self.roles:
            row = {"id": role.id, "runtime": activity.snapshot(role.id)}
            if details:
                row.update(self._detail(role, scope, user))
            agents.append(row)
        return {"observed_at": store.now_utc().isoformat(), "revision": revision, "agents": agents}

    def _blackboard_stat(self, user: str | None) -> tuple[int, int] | None:
        if user is None:
            return None
        vault = self.service.scheduler.memory_vaults.get(user)
        if vault is None:
            return None
        try:
            target = vault.resolve(SHARED_BLACKBOARD_PATH)
            info = target.stat()
        except (OSError, ValueError):
            return (0, 0)
        return (info.st_mtime_ns, info.st_size)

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

    def _detail(
        self,
        role: _Role,
        scope: tuple[str, str] | None,
        vault_user: str | None,
    ) -> dict[str, Any]:
        actual = self.service.agent_activity.last_input(role.id)
        prompt = role.system_prompt
        if actual is not None:
            prompt, tools = actual
            source = "最近一次模型请求实际使用的内容（跨账号和会话取最新一次）。"
        else:
            try:
                bound, source = self._preview(role, scope, vault_user)
                tools = [asdict(tool.definition) for tool in bound]
            except (OSError, ValueError) as exc:
                tools = []
                source = f"显示基础提示词。无法从当前配置装配工具（{type(exc).__name__}）。"
        model = role.model or self.service.config.model
        detail: dict[str, Any] = {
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
            "tools": tools,
            "source": source,
            "blackboard": self._blackboard_detail(scope, vault_user)
            if role.kind == "main"
            else None,
        }
        return detail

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
                f"提示词来自主 Agent 配置，运行时可按账号追加记忆。{label}。"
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
        if role.kind == "memory":
            tools.extend(create_memory_tools(worker.vaults[vault_user], actor="memory_agent"))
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
            source += "实际运行时还会追加日期与该批资料的整理规则。"
        return tools, source
