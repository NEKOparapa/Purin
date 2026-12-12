"""设备接入层提供给调度器和 Agent 的共享能力。"""

from dataclasses import dataclass, field

from purin.agent.tools.devices import DeviceToolBindings
from purin.events.integrations.connectors import ConnectorManager
from purin.events.storage.scheduled_notifications import NotificationTargets


@dataclass(frozen=True, slots=True)
class DeviceService:
    """共享实时设备查询、附件解析和连接器缓存，不暴露凭据或 HTTP 请求。"""

    bindings: DeviceToolBindings
    notification_targets: NotificationTargets
    connectors: ConnectorManager = field(default_factory=ConnectorManager)
