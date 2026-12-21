"""按当前账号与会话组装主 Agent、动态子 Agent 和后台 Worker 的工具。"""

from pathlib import Path
from typing import Any, Literal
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
from purin.agent.tools.memory import create_memory_read_tool
from purin.agent.tools.registry import create_background_tools, create_conversation_tools
from purin.agent.tools.web import create_web_tools
from purin.agent.workspace import Workspaces
from purin.application.agents import create_tools
from purin.application.devices import DeviceService
from purin.application.paths import _path
from purin.config import AppConfig
from purin.events.runtime import RunScheduler


class ToolFactory:
    def __init__(
        self, config: AppConfig, scheduler: RunScheduler, *, base_dir: Path, workspaces: Workspaces,
    ) -> None:
        self._scheduler = scheduler
        self._timezone = config.events.perception.timezone
        self._base_dir = _path(config.tools.cwd, base_dir)
        self._workspaces = workspaces
        self._host_tools = config.tools
        self._holidays = HolidayCalendar(scheduler.store.holiday_years)
        self._web_tools = create_web_tools(config.tools.web)
        self._support_web_tools = create_web_tools(config.tools.web, support=True)

    def conversation(
        self,
        devices: DeviceService,
        user: str,
        conversation: str | None,
        background: BackgroundSubagentManager,
        *,
        workspace: Path,
    ) -> tuple[Tool[Any], ...]:
        scheduler = self._scheduler
        return create_conversation_tools(
            scheduler.store,
            conversation,
            unbound_user=user,
            timezone=self._timezone,
            workspace=workspace,
            vault=scheduler.memory_vaults.get(user),
            reply_device_id=lambda: scheduler.reply_device_id,
            devices=devices.bindings,
            connectors=devices.connectors,
            web_tools=self._web_tools,
            holidays=self._holidays,
            background_tools=background.tools,
        )

    def support(
        self,
        user: str,
        conversation: str,
        *,
        devices: DeviceService | None = None,
    ) -> tuple[Tool[Any], ...]:
        store = self._scheduler.store
        if user not in store.support.users or store.get_conversation_user(conversation) != user:
            raise ValueError("Invalid support scope")
        connector_tools: tuple[Tool[Any], ...] = ()
        if devices is not None:
            calls = DeviceConnectorCalls(
                store,
                conversation,
                lambda: tuple(b for b in devices.bindings.current() if b.device_type != "maixcam"),
                devices.bindings.capabilities,
                lambda: None,
            )
            connector_tools = connector_access_tools(
                store,
                ConnectorScope(user, conversation),
                devices.connectors,
                calls,
            )
        return (
            time_tool(store.now_utc, ZoneInfo(self._timezone)),
            *create_tools(self._host_tools, workspace=self._workspaces.for_role(user, "support")),
            *connector_tools,
            *(self._support_web_tools if store.support.cfg.allow_web else ()),
        )

    def background(
        self, devices: DeviceService, user: str,
        *, role: Literal["memory", "perception"],
    ) -> tuple[Tool[Any], ...]:
        return create_background_tools(
            self._scheduler.store,
            user,
            role=role,
            timezone=self._timezone,
            workspace=self._base_dir,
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
            tools.append(create_memory_read_tool(vault))
        return tuple(tools)
