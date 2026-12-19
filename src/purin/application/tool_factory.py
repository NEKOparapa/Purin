"""按当前账号与会话组装主 Agent、动态子 Agent 和后台 Worker 的工具。"""

from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from purin.agent import Tool
from purin.agent.tools import BackgroundSubagentManager
from purin.agent.tools.calendar.calendar_query import calendar_tool
from purin.agent.tools.calendar.holidays import HolidayCalendar
from purin.agent.tools.calendar.time_query import time_tool
from purin.agent.tools.connectors import (
    ConnectorScope,
    DeviceConnectorCalls,
    connector_access_tools,
)
from purin.agent.tools.conversation.replies import user_message_tool
from purin.agent.tools.conversation.schedule import create_schedule_tools
from purin.agent.tools.devices import create_user_device_tools
from purin.agent.tools.memory import create_memory_tools
from purin.agent.tools.perception import create_perception_read_tool
from purin.agent.tools.registry import create_background_tools, create_conversation_tools
from purin.agent.tools.support import main_support_tools
from purin.agent.tools.web import create_web_tools
from purin.application.devices import DeviceService
from purin.application.paths import _path
from purin.config import AppConfig
from purin.events.runtime import RunScheduler


class ToolFactory:
    def __init__(self, config: AppConfig, scheduler: RunScheduler, *, base_dir: Path) -> None:
        self._scheduler = scheduler
        self._timezone = config.events.perception.timezone
        self._workspace = _path(config.tools.cwd, base_dir)
        self._holidays = HolidayCalendar(scheduler.store.holiday_years)
        self._web_tools = create_web_tools(config.tools.web)

    def conversation(
        self,
        devices: DeviceService,
        user: str,
        conversation: str | None,
        background: BackgroundSubagentManager,
    ) -> tuple[Tool[Any], ...]:
        scheduler = self._scheduler
        tools = create_conversation_tools(
            scheduler.store,
            conversation,
            unbound_user=user,
            timezone=self._timezone,
            workspace=self._workspace,
            vault=scheduler.memory_vaults.get(user),
            allow_character_write=lambda: scheduler.memory_character_write_allowed,
            reply_device_id=lambda: scheduler.reply_device_id,
            devices=devices.bindings,
            connectors=devices.connectors,
            web_tools=self._web_tools,
            holidays=self._holidays,
            background_tools=background.tools,
        )

        if conversation and user in scheduler.store.support.users:
            return (*tools, *main_support_tools(scheduler.store.support, user, conversation))
        return tools

    def support(
        self, devices: DeviceService, user: str, conversation: str
    ) -> tuple[Tool[Any], ...]:
        store = self._scheduler.store
        if user not in store.support.users or store.get_conversation_user(conversation) != user:
            raise ValueError("Invalid support scope")
        bindings = devices.bindings.current
        notifier = devices.bindings.notifier(store, conversation, self._workspace)
        _, write_reminder, _ = create_schedule_tools(
            store, conversation, self._timezone, notifier=notifier, device_only=True
        )
        calls = DeviceConnectorCalls(
            store,
            conversation,
            (lambda: tuple(b for b in bindings() if b.device_type != "maixcam")),
            devices.bindings.capabilities,
            lambda: None,
        )
        return (
            time_tool(store.now_utc, ZoneInfo(self._timezone)),
            calendar_tool(store.now_utc, self._holidays),
            write_reminder,
            user_message_tool(store, conversation, lambda: None, ask_only=True),
            *create_user_device_tools(
                store,
                conversation,
                devices.bindings,
                notifier=notifier,
            ),
            *connector_access_tools(
                store,
                ConnectorScope(user, conversation),
                devices.connectors,
                calls,
            ),
            *(self._web_tools if store.support.cfg.allow_web else ()),
        )

    def background(
        self, devices: DeviceService, user: str, conversation: str | None,
    ) -> tuple[Tool[Any], ...]:
        return create_background_tools(
            self._scheduler.store,
            user,
            conversation,
            timezone=self._timezone,
            workspace=self._workspace,
            devices=devices.bindings,
            connectors=devices.connectors,
            holidays=self._holidays,
            web_tools=self._web_tools,
        )

    def dynamic_subagent(self, user: str) -> tuple[Tool[Any], ...]:
        store = self._scheduler.store
        tools: list[Tool[Any]] = [
            time_tool(store.now_utc, ZoneInfo(self._timezone)),
            calendar_tool(store.now_utc, self._holidays),
            *self._web_tools,
        ]
        vault = self._scheduler.memory_vaults.get(user)
        if vault is not None:
            tools.extend(
                create_memory_tools(vault, actor="main_agent", allow_character_write=False)
            )
            tools.append(create_perception_read_tool(store, user, self._timezone))
        return tuple(tools)
