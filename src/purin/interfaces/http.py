"""带设备认证的 HTTP 交流、设备采集入口和持久化输出收件箱。"""

import asyncio
import base64
import binascii
import re
import unicodedata
from collections.abc import Awaitable, Callable, Mapping
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Self

from aiohttp import web

from purin.agent import Model
from purin.agent.tools.devices import DeviceToolBindings
from purin.application.devices import DeviceService
from purin.config.models import (
    DEVICE_PLATFORM_TYPES,
    AudioPerceptionSettings,
    HTTPDeviceBinding,
    HTTPSettings,
    ImagePerceptionSettings,
)
from purin.events.asr import DeepSeekASR
from purin.events.core.salience import BUCKET_THRESHOLD
from purin.events.ingress import EventGateway
from purin.events.integrations.devices import DeviceCapabilities
from purin.events.storage.repositories.devices import DeviceIdentityConflict
from purin.interfaces.audio import AudioUploadError, AudioUploads
from purin.interfaces.desktop_window import DesktopWindowUploads
from purin.interfaces.history_files import HistoryFiles
from purin.interfaces.http_devices import HTTPDevices
from purin.interfaces.http_routes import (
    capture,
    chat_documents,
    chat_media,
    connectors,
    conversation,
    for_you,
    history,
    maixcam,
    notifications,
    pairing,
    questions,
    records,
    schedule,
    terminal_tools,
)
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError
from purin.interfaces.http_routes.common import key_transport_allowed as _key_transport_allowed
from purin.interfaces.http_routes.terminal_tools import ClaimInput as ClaimInput
from purin.interfaces.http_routes.terminal_tools import ResultInput as ResultInput
from purin.interfaces.photon import MobileGeocoder
from purin.logging import get_logger
from purin.memory import MemoryVault

if TYPE_CHECKING:
    from purin.application.agent_architecture import AgentArchitecture
    from purin.config.api_keys import APIKeyRegistry
    from purin.interfaces.admin.auth import AdminAuth

logger = get_logger(__name__)


class HTTPInterface:
    """将认证设备映射到固定用户和会话，模型运行由现有调度器负责。

    交流消息返回任务 ID，采集事件只返回入库回执。客户端在处理输出后
    显式调用 ack，断线、重启和通知结果共用同一个持久化收件箱。
    """

    def __init__(
        self,
        settings: HTTPSettings,
        gateway: EventGateway,
        *,
        api_keys: "APIKeyRegistry | None" = None,
        environ: Mapping[str, str] | None = None,
        audio_settings: AudioPerceptionSettings | None = None,
        image_settings: ImagePerceptionSettings | None = None,
        image_model: Model | None = None,
        retry_delay: float = 5.0,
        bucket_threshold: int = BUCKET_THRESHOLD,
        memory_vaults: Mapping[str, MemoryVault] | None = None,
        agent_architecture: "AgentArchitecture | None" = None,
        admin_auth: "AdminAuth | None" = None,
        public_url: str | None = None,
        base_dir: str | Path = ".",
    ) -> None:
        self.settings = settings.model_copy(deep=True)
        self.public_url = public_url
        self.pairing = pairing.PairingCodes() if self.settings.admin.enabled else None
        self._admin = None
        if self.settings.admin.enabled:
            from purin.interfaces.admin.routes import AdminPanel

            self._admin = AdminPanel(
                self.settings.admin, environ, bucket_threshold=bucket_threshold, auth=admin_auth
            )
        self.gateway = gateway
        self.agent_architecture = agent_architecture
        self.geocoder = MobileGeocoder(gateway.store, partial(gateway.wakeup, "perception"))
        self.api_keys = api_keys
        image = image_settings or ImagePerceptionSettings()
        image_directory = (
            Path(base_dir).resolve() / Path(image.storage_path).expanduser()
        ).resolve()
        vision_enabled = (
            (lambda: True)
            if image.enabled
            else (
                (lambda: api_keys.has_override("vision"))
                if api_keys is not None and image_model is not None
                else (lambda: False)
            )
        )
        vision_model = image_model if (image.enabled or api_keys is not None) else None
        vision_timeout = image.model.timeout if image.model is not None else 60
        self.desktop_windows = DesktopWindowUploads(
            gateway,
            image_directory,
            vision_model,
            timeout=vision_timeout,
            enabled=vision_enabled,
        )
        audio = audio_settings or AudioPerceptionSettings()
        self.asr_key = api_keys.provider("asr") if api_keys else audio.asr.resolve_api_key
        self.audio = AudioUploads(
            audio,
            gateway,
            base_dir=base_dir,
            api_key=self.asr_key,
            retry_delay=retry_delay,
        )
        self.chat_asr = DeepSeekASR(
            endpoint=audio.asr.endpoint,
            timeout=audio.asr.timeout,
            api_key=self.asr_key,
        )
        self.chat_media_slots = asyncio.Semaphore(4)
        self.active_captures: set[str] = set()
        self.history_files = HistoryFiles(image_directory, self.audio.directory)
        self.memory_vaults = dict(memory_vaults or {})
        self.devices = HTTPDevices(gateway.store, self.settings.devices, environ)
        self.device_capabilities = DeviceCapabilities()
        self.device_service = DeviceService(
            DeviceToolBindings(
                self.devices.active, self.device_capabilities, self.history_files.resolve,
            ),
            self.devices.notification_targets,
        )
        self.connectors = self.device_service.connectors
        self._app: web.Application | None = None
        self._runner: web.AppRunner | None = None
        self._lifecycle_lock = asyncio.Lock()
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    def authenticate(self, request: web.Request) -> HTTPDeviceBinding:
        ids = request.headers.getall("X-Device-ID", [])
        if len(ids) != 1 or len(request.headers.getall("Authorization", [])) != 1:
            raise HTTPError(401, "unauthorized")
        device_id = ids[0]
        authorization = request.headers.get("Authorization", "")
        scheme, separator, token = authorization.partition(" ")
        if not separator or scheme.lower() != "bearer":
            raise HTTPError(401, "unauthorized")
        binding = self.devices.authenticate(device_id, token)
        if binding is None:
            raise HTTPError(401, "unauthorized")
        instances = request.headers.getall("X-Device-Instance", [])
        names = request.headers.getall("X-Device-Name", [])
        platforms = request.headers.getall("X-Device-Platform", [])
        if len(instances) > 1 or len(names) > 1 or ((names or platforms) and not instances):
            raise HTTPError(400, "invalid_device_identity")
        instance = instances[0] if instances else None
        if instance is not None and not re.fullmatch(r"[a-zA-Z0-9_-]{12,96}", instance):
            raise HTTPError(400, "invalid_device_identity")
        platform = platforms[0] if platforms else None
        if len(platforms) > 1 or (platform is not None and platform not in DEVICE_PLATFORM_TYPES):
            raise HTTPError(400, "invalid_device_platform")
        name = None
        if names:
            try:
                name = base64.b64decode(names[0], validate=True).decode("utf-8").strip()
            except (ValueError, binascii.Error):
                raise HTTPError(400, "invalid_device_name") from None
            if not 1 <= len(name) <= 80 or any(unicodedata.category(c) == "Cc" for c in name):
                raise HTTPError(400, "invalid_device_name")
        try:
            rename = request.method == "POST" and request.path == "/v1/devices/self"
            if rename and name is None:
                raise HTTPError(400, "invalid_device_name")
            self.gateway.store.devices.observe(
                device_id, instance, name, platform=platform, rename=rename
            )
        except DeviceIdentityConflict:
            raise HTTPError(409, "device_id_in_use") from None
        self.device_capabilities.observe(device_id)
        return binding

    async def _set_device_profile(self, request: web.Request) -> web.Response:
        binding = self.authenticate(request)
        profile = self.gateway.store.devices.profiles(binding.user_id)[binding.device_id]
        return web.json_response(
            {"device_id": binding.device_id, "platform": profile.platform},
            headers={"Cache-Control": "no-store"},
        )

    async def _online_devices(self, request: web.Request) -> web.Response:
        binding = self.authenticate(request)
        if request.query:
            raise HTTPError(400, "invalid_query")
        profiles = self.gateway.store.devices.profiles(binding.user_id)
        items: list[dict[str, object]] = []
        for device in self.devices.active():
            if device.user_id != binding.user_id:
                continue
            status, age = self.device_capabilities.presence(device.device_id)
            if status != "online":
                continue
            profile = profiles.get(device.device_id)
            platform = profile.platform if profile else None
            name = (profile.name if profile else None) or device.display_name or device.device_id
            items.append(
                {
                    "device_id": device.device_id,
                    "name": name,
                    "device_type": device.device_type,
                    "platform": platform,
                    "last_seen_seconds": age if age is not None else 0,
                    "is_current": device.device_id == binding.device_id,
                }
            )
        items.sort(
            key=lambda row: (
                not bool(row["is_current"]),
                str(row["name"]).lower(),
                str(row["device_id"]),
            )
        )
        return web.json_response(
            {"items": items},
            headers={"Cache-Control": "private, no-store"},
        )

    def authenticate_tool(self, request: web.Request) -> HTTPDeviceBinding:
        binding = self.authenticate(request)
        if not _key_transport_allowed(request):
            raise HTTPError(403, "secure_transport_required")
        if request.query:
            raise HTTPError(400, "invalid_query")
        # A shared credential cannot prove which physical client claimed a command.
        if not self.devices.has_unique_credential(binding.device_id):
            raise HTTPError(403, "unique_device_credential_required")
        return binding

    @property
    def memory_user_id(self) -> str:
        return next(iter(self.memory_vaults), "local")

    def enrollment_scope(self) -> tuple[str, str]:
        return self.gateway.store.first_conversation_scope() or (self.memory_user_id, "main")

    def create_app(self) -> web.Application:
        """创建可交给 aiohttp runner 或测试客户端使用的应用。"""
        if not self.settings.enabled:
            raise ValueError("HTTP interface is disabled")
        if self._closed:
            raise RuntimeError("HTTP interface is closed")
        if self._app is not None:
            return self._app

        @web.middleware
        async def errors(
            request: web.Request,
            handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
        ) -> web.StreamResponse:
            try:
                return await handler(request)
            except (HTTPError, AudioUploadError) as exc:
                headers = {"WWW-Authenticate": "Bearer"} if exc.status == 401 else None
                return web.json_response({"error": exc.code}, status=exc.status, headers=headers)
            except web.HTTPException as exc:
                return web.json_response(
                    {"error": "payload_too_large" if exc.status == 413 else "http_error"},
                    status=exc.status,
                )
            except Exception as exc:
                # 不记录异常正文，第三方异常可能包含认证头、请求或模型内容。
                logger.error("HTTP 请求处理失败", extra={"error_type": type(exc).__name__})
                return web.json_response({"error": "internal_error"}, status=500)

        @web.middleware
        async def private_settings(
            request: web.Request,
            handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
        ) -> web.StreamResponse:
            response = await handler(request)
            if request.path.startswith(
                (
                    "/v1/devices/",
                    "/v1/terminal-tools/",
                    "/v1/records/",
                    "/v1/questions",
                    "/v1/connectors",
                )
            ):
                response.headers["Cache-Control"] = "private, no-store"
            return response

        middlewares = [private_settings, errors]
        if self._admin is not None:
            middlewares = [
                self._admin.auth.headers,
                private_settings,
                errors,
                self._admin.auth.authorize,
            ]
        app = web.Application(
            client_max_size=self.settings.max_body_bytes,
            middlewares=middlewares,
        )
        app[HTTP_INTERFACE] = self
        app.on_startup.append(self.desktop_windows.recover)
        app.on_startup.append(records.recover_payloads)
        app.cleanup_ctx.append(self.desktop_windows.lifetime)
        app.cleanup_ctx.append(self.audio.lifetime)
        app.cleanup_ctx.append(self.geocoder.lifetime)
        app.cleanup_ctx.append(terminal_tools.lifetime)
        app.cleanup_ctx.append(for_you.attachment_lifetime)
        app.router.add_get("/health", self._health)
        app.router.add_post("/v1/devices/self", self._set_device_profile)
        app.router.add_get("/v1/devices/online", self._online_devices)
        for table in (
            conversation.routes,
            chat_documents.routes,
            chat_media.routes,
            capture.routes,
            connectors.routes,
            terminal_tools.routes,
            maixcam.routes,
            history.routes,
            for_you.routes,
            notifications.routes,
            questions.routes,
            schedule.routes,
            pairing.routes,
            records.routes,
        ):
            app.add_routes(table)
        if self._admin is not None:
            self._admin.add_routes(app)
        self._app = app
        return app

    async def _health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    @property
    def addresses(self) -> tuple[tuple[str, int], ...]:
        """实际监听地址；端口配置为 0 时可读取系统分配的端口。"""
        if self._runner is None:
            return ()
        return tuple((str(address[0]), int(address[1])) for address in self._runner.addresses)

    @property
    def server(self) -> web.Server:
        """已完成应用启动的请求处理器，也可交给安装向导的现有监听端口。"""
        if self._runner is None or self._runner.server is None:
            raise RuntimeError("HTTP application has not started")
        return self._runner.server

    async def start(self, *, listen: bool = True) -> None:
        async with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError("HTTP interface is closed")
            if self._runner is not None:
                return
            runner = web.AppRunner(self.create_app(), access_log=None, shutdown_timeout=10)
            try:
                await runner.setup()
                if listen:
                    await web.TCPSite(runner, self.settings.host, self.settings.port).start()
            except BaseException:
                await runner.cleanup()
                raise
            self._runner = runner
            logger.info("HTTP 交流接口已启动", extra={"addresses": self.addresses})

    async def aclose(self) -> None:
        if self._close_task is None:
            self._closed = True
            self._close_task = asyncio.create_task(self._close(), name="purin-http-close")
        await asyncio.shield(self._close_task)

    async def _close(self) -> None:
        async with self._lifecycle_lock:
            if self._runner is not None:
                await self._runner.cleanup()
                self._runner = None
                logger.info("HTTP 交流接口已关闭")

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()
