"""Shared agent capabilities and the account or conversation each operates on."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

from purin.agent import Tool
from purin.agent.tools.calendar.calendar_query import calendar_tool
from purin.agent.tools.calendar.holidays import HolidayCalendar
from purin.agent.tools.calendar.time_query import time_tool
from purin.agent.tools.connectors import (
    ConnectorScope,
    DeviceConnectorCalls,
    connector_access_tools,
)
from purin.agent.tools.conversation.replies import conversation_reply_tools
from purin.agent.tools.conversation.schedule import create_schedule_tools
from purin.agent.tools.conversation.scope import select_conversation
from purin.agent.tools.devices import DeviceToolBindings, create_user_device_tools
from purin.agent.tools.devices.statuses import device_statuses_tool
from purin.agent.tools.event_query import create_event_query_tool
from purin.agent.tools.memory import create_memory_read_tool
from purin.agent.tools.user_inbox import create_user_inbox_tools
from purin.events.integrations.connectors import ConnectorManager
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault

type BackgroundToolFactory = Callable[[str, str | None], tuple[Tool[Any], ...]]


@dataclass(frozen=True, slots=True)
class _SharedTools:
    store: SQLiteStore
    user: str
    timezone: str
    workspace: Path
    devices: DeviceToolBindings | None
    connectors: ConnectorManager

    def account(self, holidays: HolidayCalendar | None) -> tuple[Tool[Any], ...]:
        calendar = holidays or HolidayCalendar(self.store.holiday_years)
        return (
            time_tool(self.store.now_utc, ZoneInfo(self.timezone)),
            calendar_tool(self.store.now_utc, calendar),
        )

    def scoped(
        self, conversation: str | None, reply_device_id: Callable[[], str | None],
        *, role: Literal["main", "memory", "perception"],
    ) -> tuple[Tool[Any], ...]:
        tools: list[Tool[Any]] = []
        calls = None
        if conversation is not None:
            notifier = (
                self.devices.notifier(self.store, conversation, self.workspace)
                if self.devices is not None and role == "main"
                else None
            )
            read, write, edit = create_schedule_tools(
                self.store, conversation, self.timezone, notifier=notifier
            )
            tools.append(read)
            if role != "perception":
                tools.extend((write, edit))
            if role == "main":
                tools.extend(create_user_inbox_tools(self.store, self.user, conversation))
            if self.devices is not None:
                tools.extend(
                    create_user_device_tools(
                        self.store,
                        conversation,
                        self.devices,
                        notifier=notifier,
                    )
                )
        elif self.devices is not None:
            tools.append(device_statuses_tool(
                self.store, self.user, None, self.devices.current, self.devices.capabilities,
            ))
        if role != "perception":
            if self.devices is not None and conversation is not None:
                # On-demand camera and microphone access stays with the main Agent.
                bindings = self.devices.current
                calls = DeviceConnectorCalls(
                    self.store, conversation,
                    (lambda: tuple(b for b in bindings() if b.device_type != "maixcam"))
                    if role == "memory" else bindings,
                    self.devices.capabilities, reply_device_id,
                )
            tools.extend(connector_access_tools(
                self.store, ConnectorScope(self.user, conversation), self.connectors, calls,
            ))
        return tuple(tools)


def create_conversation_tools(
    store: SQLiteStore,
    conversation_id: str | None,
    *,
    timezone: str,
    workspace: Path,
    vault: MemoryVault | None,
    reply_device_id: Callable[[], str | None],
    devices: DeviceToolBindings | None,
    connectors: ConnectorManager,
    holidays: HolidayCalendar | None = None,
    web_tools: Sequence[Tool[Any]] = (),
    background_tools: Sequence[Tool[Any]] = (),
    unbound_user: str | None = None,
) -> tuple[Tool[Any], ...]:
    user = (
        store.get_conversation_user(conversation_id)
        if conversation_id is not None
        else unbound_user
    )
    if user is None:
        raise ValueError("An unbound conversation requires an account")
    shared = _SharedTools(
        store, user, timezone, workspace, devices, connectors,
    )
    memory_tools = (create_memory_read_tool(vault),) if vault is not None else ()
    return (
        *shared.account(holidays),
        *shared.scoped(conversation_id, reply_device_id, role="main"),
        create_event_query_tool(store, user),
        *web_tools,
        *conversation_reply_tools(
            store, conversation_id if devices is not None else None, reply_device_id
        ),
        *memory_tools, *background_tools,
    )


def create_background_tools(
    store: SQLiteStore,
    user_id: str,
    conversation_id: str | None,
    *,
    timezone: str,
    workspace: Path,
    devices: DeviceToolBindings | None,
    connectors: ConnectorManager,
    holidays: HolidayCalendar | None = None,
    web_tools: Sequence[Tool[Any]] = (),
    builtin_tools: Sequence[Tool[Any]] = (),
    role: Literal["memory", "perception"] = "memory",
) -> tuple[Tool[Any], ...]:
    """Bind fresh tools to a background run and its source conversation, when known."""
    shared = _SharedTools(store, user_id, timezone, workspace, devices, connectors)
    conversations: tuple[str, ...]
    if conversation_id is not None:
        if store.get_conversation_user(conversation_id) != user_id:
            raise ValueError("来源会话不属于当前账号")
        conversations = (conversation_id,)
    else:
        conversations = store.user_conversation_ids(user_id)

    @cache
    def tools_for(target: str | None) -> dict[str, Tool[Any]]:
        scoped_tools = shared.scoped(target, lambda: None, role=role)
        return {tool.name: tool for tool in scoped_tools}

    scoped = tools_for(conversations[0] if conversations else None)
    if len(conversations) > 1:
        account_access = tools_for(None)
        selected = [
            select_conversation(
                tool, conversations, tools_for, account_access=name in account_access,
            )
            for name, tool in scoped.items()
        ]
    else:
        selected = list(scoped.values())
    return (*shared.account(holidays), *selected, *web_tools, *builtin_tools)
