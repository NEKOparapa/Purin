"""账号设备查询和会话设备消息工具。"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from purin.agent import Tool
from purin.agent.tools.devices.ask import user_ask_tool
from purin.agent.tools.devices.messaging import DeviceNotifier, device_notify_tool
from purin.agent.tools.devices.statuses import device_statuses_tool
from purin.events.integrations.devices import notification_devices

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

    def notifier(
        self, store: "SQLiteStore", conversation: str, workspace: "Path"
    ) -> DeviceNotifier:
        user = store.get_conversation_user(conversation)
        return DeviceNotifier(
            store,
            user,
            conversation,
            lambda: notification_devices(self.current(), user, conversation),
            workspace,
            self.resolve_history,
        )


def create_user_device_tools(
    store: "SQLiteStore",
    conversation: str,
    devices: DeviceToolBindings,
    reply_device_id: Callable[[], str | None],
    *,
    notifier: DeviceNotifier | None,
) -> tuple[Tool[Any], ...]:
    user = store.get_conversation_user(conversation)
    statuses = device_statuses_tool(
        store, user, conversation, devices.current, devices.capabilities
    )
    if notifier is None:
        return (statuses,)

    return (
        statuses,
        device_notify_tool(notifier),
        user_ask_tool(store, user, conversation, reply_device_id),
    )
