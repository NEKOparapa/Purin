"""Account device presence and notification routing for the current conversation."""

import json
from collections.abc import Callable, Sequence

from pydantic import BaseModel, ConfigDict

from purin.agent import Tool, ToolContext, ToolResult
from purin.config.models import HTTPDeviceBinding
from purin.events.integrations.devices import (
    DeviceCapabilities,
    bound_device_names,
    notification_devices,
)
from purin.events.storage.sqlite import SQLiteStore


class DeviceStatusesRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


def device_statuses_tool(
    store: SQLiteStore,
    user: str,
    conversation: str | None,
    bindings: Callable[[], Sequence[HTTPDeviceBinding]],
    capabilities: DeviceCapabilities,
) -> Tool[DeviceStatusesRequest]:
    async def execute(_: DeviceStatusesRequest, context: ToolContext) -> ToolResult:
        current = bindings()
        names = bound_device_names(current, user)
        targets = (
            notification_devices(current, user, conversation) if conversation is not None else ()
        )
        observed = store.devices.profiles(user)
        devices = []
        for device_id, default_name in sorted(names.items()):
            profile = observed.get(device_id)
            can_notify = device_id in targets
            if profile is None and not can_notify:
                continue
            devices.append(
                {
                    "device_id": device_id,
                    "name": (profile.name if profile else None) or default_name,
                    "platform": profile.platform if profile else None,
                    "status": capabilities.presence(device_id)[0],
                    **({"sensing": state} if (state := capabilities.sensing(device_id)) else {}),
                    "can_notify": can_notify,
                }
            )
        return ToolResult(json.dumps({"devices": devices}, ensure_ascii=False))

    return Tool(
        "device_statuses",
        "列出当前账号已连接过的设备及本会话可通知的设备，返回名称、device_id、平台和在线状态。"
        "can_notify 为 true 表示该设备可接收本会话的通知，包括当前离线的设备。",
        DeviceStatusesRequest,
        execute,
    )
