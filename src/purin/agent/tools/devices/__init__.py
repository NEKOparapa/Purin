"""账号设备查询和会话设备消息工具。"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from purin.agent import Tool
from purin.agent.tools.devices.messaging import device_messaging_tool
from purin.agent.tools.devices.statuses import device_statuses_tool
from purin.events.integrations.devices import bound_device_names

if TYPE_CHECKING:
    from pathlib import Path

    from purin.config.models import HTTPDeviceBinding
    from purin.events.core.attachments import HistoryAttachment
    from purin.events.integrations.devices import DeviceCapabilities
    from purin.events.storage.sqlite import SQLiteStore


@dataclass(frozen=True, slots=True)
class DeviceToolBindings:
    bindings: Sequence["HTTPDeviceBinding"] | Callable[[], Sequence["HTTPDeviceBinding"]]
    capabilities: "DeviceCapabilities"
    resolve_history: Callable[["SQLiteStore", str, str, str], "HistoryAttachment"]

    def current(self) -> Sequence["HTTPDeviceBinding"]:
        return self.bindings() if callable(self.bindings) else self.bindings


def create_user_device_tools(
    store: "SQLiteStore",
    conversation: str,
    devices: DeviceToolBindings,
    workspace: "Path",
    reply_device_id: Callable[[], str | None],
    *,
    include_messaging: bool = True,
) -> tuple[Tool[Any], ...]:
    user = store.get_conversation_user(conversation)
    statuses = device_statuses_tool(
        store, user, conversation, devices.current, devices.capabilities
    )
    if not include_messaging:
        return (statuses,)

    def notification_targets() -> frozenset[str]:
        return frozenset(bound_device_names(devices.current(), user, conversation))

    return (
        statuses,
        device_messaging_tool(
            store,
            user,
            conversation,
            notification_targets,
            workspace,
            devices.resolve_history,
            reply_device_id,
        ),
    )
