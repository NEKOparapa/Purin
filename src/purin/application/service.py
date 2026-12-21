"""将配置中的交流接口与主会话、后台任务和事件调度连接起来。"""

import asyncio
from contextlib import AsyncExitStack
from functools import partial
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

from purin.agent import AgentRunner, Tool
from purin.agent.core.activity import AgentActivity
from purin.agent.tools import BackgroundSubagentManager, BackgroundTaskState
from purin.agent.workspace import ROLES, Workspaces
from purin.application.agent_architecture import AgentArchitecture
from purin.application.agents import (
    create_background_manager,
    create_dynamic_subagent,
    create_runner,
    create_tools,
)
from purin.application.devices import DeviceService
from purin.application.models import ConversationModel, ModelSet
from purin.application.paths import _path
from purin.application.runtime import create_scheduler
from purin.application.tool_factory import ToolFactory
from purin.config import AppConfig, ConfigError
from purin.events.core import Device, EventError
from purin.events.ingress import EventGateway
from purin.events.integrations import BackgroundEventPublisher
from purin.events.storage.sqlite import SQLiteStore
from purin.logging import get_logger

if TYPE_CHECKING:
    from purin.interfaces.admin.auth import AdminAuth
    from purin.interfaces.http import HTTPInterface

logger = get_logger(__name__)


class ConversationService:
    """共享同一调度器；每个会话拥有独立 Runner 和后台任务管理器。

    模型客户端和事件存储由调用方持有。后台结果沿启动任务时的设备回复，
    不会被后来从另一设备进入的交流改写目标。关闭后不能重启此实例。
    """

    def __init__(
        self,
        config: AppConfig,
        models: ModelSet,
        store: SQLiteStore,
        *,
        base_dir: str | Path = ".",
        admin_auth: "AdminAuth | None" = None,
    ) -> None:
        if not config.interfaces.http.enabled:
            raise ConfigError("The HTTP interface must be enabled")
        self.config = config.model_copy(deep=True)
        self._admin_auth = admin_auth
        self.agent_activity = AgentActivity(enabled=config.interfaces.http.admin.enabled)
        self.models = models
        self.api_keys = models.api_keys
        self.base_dir = Path(base_dir).resolve()
        self.gateway = EventGateway(store)
        image_cfg = self.config.events.perception.image
        if image_cfg.enabled and models.image_model is None:
            raise ConfigError("Screenshot description requires an image_model")
        self.scheduler = create_scheduler(
            config.events,
            self.gateway,
            self._make_runner,
            main_model=models.main,
            memory_model=models.memory_model,
            perception_model=models.perception_model,
            support_model=models.support_model,
            base_dir=self.base_dir,
        )
        self.http: HTTPInterface | None = None
        self._devices: DeviceService | None = None
        vaults = self.scheduler.memory_vaults
        self.workspaces = Workspaces(
            _path(config.tools.cwd, self.base_dir) / "workspaces",
            memory_roots=tuple(vault.root for vault in vaults.values()),
        )
        for user in vaults:
            for role in ROLES:
                self.workspaces.for_role(user, role)
        if self.scheduler.support_worker is not None:
            self.scheduler.support_worker.workspaces = self.workspaces
        self._tools = ToolFactory(
            self.config, self.scheduler, base_dir=self.base_dir, workspaces=self.workspaces,
        )
        self._backgrounds: dict[str, BackgroundSubagentManager] = {}
        self._stack: AsyncExitStack | None = None
        self._closed = False
        self._lock = asyncio.Lock()
        self._close_task: asyncio.Task[None] | None = None

    def _make_runner(self, conversation_id: str) -> AgentRunner:
        if self._closed:
            raise RuntimeError("Conversation service is closing")
        if self._devices is None:
            raise RuntimeError("Device service has not been initialized")
        user_id = self.gateway.store.get_conversation_user(conversation_id)
        workspace = self.workspaces.for_role(user_id, "main")
        background = self._backgrounds.get(conversation_id)
        if background is None:
            device_id = "purin:internal:" + sha256(conversation_id.encode()).hexdigest()
            try:
                device = self.gateway.store.get_device(device_id)
            except EventError:
                self.gateway.register_device(
                    Device(device_id=device_id, user_id=user_id, allowed_layers=("notification",))
                )
            else:
                if device.user_id != user_id or "notification" not in device.allowed_layers:
                    raise ValueError("Internal notification device conflicts with stored data")

            async def publish(state: BackgroundTaskState) -> None:
                endpoint = self.gateway.notification.connect(
                    device_id,
                    conversation_id,
                    source_id="background_subagent",
                    reply_device_id=self.scheduler.reply_device_id,
                )
                await BackgroundEventPublisher(endpoint)(state)

            background = create_background_manager(
                self.config,
                self.models,
                workspace=workspace,
                dynamic_tools=self._tools.dynamic_subagent(user_id),
                notification_publisher=publish,
                activity=self.agent_activity,
            )
            self._backgrounds[conversation_id] = background
        return create_runner(
            self.config,
            ConversationModel(
                self.models.main,
                lambda ref: self.gateway.store.chat_image(ref, user_id, conversation_id),
            ),
            workspace=workspace,
            additional_tools=self._tools.conversation(
                self._devices, user_id, conversation_id, background, workspace=workspace.path,
            ),
            activity=self.agent_activity.observe("main"),
        )

    def preview_dynamic_subagent_tools(self, user: str) -> tuple[Tool[Any], ...]:
        template = create_dynamic_subagent(
            self.config,
            self.models.main,
            workspace=self.workspaces.for_role(user, "main"),
            additional_tools=self._tools.dynamic_subagent(user),
        )
        return tuple(template.tools)

    def preview_conversation_tools(
        self, user: str, conversation: str | None,
    ) -> tuple[Tool[Any], ...]:
        """Bind descriptors without registering a notification device or starting a runner."""
        if self._devices is None:
            raise RuntimeError("Device service has not been initialized")
        workspace = self.workspaces.for_role(user, "main")
        background = self._backgrounds.get(conversation) if conversation is not None else None
        if background is None:
            background = create_background_manager(
                self.config,
                self.models,
                workspace=workspace,
                dynamic_tools=self._tools.dynamic_subagent(user),
            )
        return (
            *create_tools(self.config.tools, workspace=workspace),
            *self._tools.conversation(
                self._devices, user, conversation, background, workspace=workspace.path,
            ),
        )

    async def _close_backgrounds(self) -> None:
        outcomes = await asyncio.gather(
            *(manager.aclose() for manager in self._backgrounds.values()), return_exceptions=True
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                logger.error("后台任务关闭失败", extra={"error_type": type(outcome).__name__})

    async def start(self, *, listen: bool = True) -> None:
        async with self._lock:
            if self._closed:
                raise RuntimeError("Conversation service is closed")
            if self._stack is not None:
                return
            stack = AsyncExitStack()
            try:
                from purin.interfaces.http import HTTPInterface

                perception = self.config.events.perception
                self.http = HTTPInterface(
                    self.config.interfaces.http,
                    self.gateway,
                    admin_auth=self._admin_auth,
                    public_url=self.config.setup.public_url if self.config.setup else None,
                    api_keys=self.api_keys,
                    audio_settings=perception.audio,
                    image_settings=perception.image,
                    image_model=self.models.image_model,
                    retry_delay=perception.retry_delay,
                    bucket_threshold=self.config.events.perception_agent.bucket_threshold,
                    memory_vaults=self.scheduler.memory_vaults,
                    agent_architecture=(
                        AgentArchitecture(self)
                        if self.config.interfaces.http.admin.enabled
                        else None
                    ),
                    base_dir=self.base_dir,
                )
                self._devices = self.http.device_service
                self.scheduler.notification_targets = self._devices.notification_targets
                if support := self.scheduler.support_worker:
                    support.activity = self.agent_activity.observe("support")
                    support.tool_factory = partial(self._tools.support, devices=self._devices)
                if perception_worker := self.scheduler.perception_worker:
                    perception_worker.activity = self.agent_activity.observe("perception")
                    perception_worker.tool_factory = partial(
                        self._tools.background, self._devices, role="perception"
                    )
                if memory_worker := self.scheduler.memory_worker:
                    memory_worker.activity = self.agent_activity.observe("memory")
                    memory_worker.tool_factory = partial(
                        self._tools.background, self._devices, role="memory"
                    )
                # 关闭顺序：网络入口、调度器、后台任务；最后由外层关闭模型和数据库。
                stack.push_async_callback(self._close_backgrounds)
                await stack.enter_async_context(self.scheduler)
                stack.push_async_callback(self.http.aclose)
                await self.http.start(listen=listen)
            except BaseException:
                self._closed = True
                await stack.aclose()
                raise
            self._stack = stack
            logger.info("交流接口服务已启动")

    async def wait(self) -> None:
        """持续运行直到调度器退出；故障由上层捕获并退出服务上下文。"""
        await self.scheduler.wait_until_stopped()

    async def aclose(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(
                self._close(), name="purin-interfaces-close"
            )
        cancelled = False
        while not self._close_task.done():
            try:
                await asyncio.shield(self._close_task)
            except asyncio.CancelledError:
                cancelled = True
        self._close_task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _close(self) -> None:
        async with self._lock:
            self._closed = True
            if self._stack is not None:
                await self._stack.aclose()
                self._stack = None
            logger.info("交流接口服务已关闭")

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()
