"""进程级生命周期。首次安装期间只运行管理应用，启用后原位切换到交流服务。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

from aiohttp import web

from purin.application.logging import configure_app_logging
from purin.application.models import open_models
from purin.application.runtime import create_store
from purin.application.service import ConversationService
from purin.application.setup import SetupService
from purin.config import AppConfig, ConfigError, ConfigManager
from purin.config.bootstrap import password_path
from purin.interfaces.admin.auth import AdminAuth
from purin.interfaces.admin.setup import create_setup_app
from purin.logging import get_logger

logger = get_logger(__name__)


@asynccontextmanager
async def _runtime(
    config: AppConfig, base_dir: Path, auth: AdminAuth | None, *, listen: bool
) -> AsyncIterator[ConversationService]:
    with create_store(config.events, base_dir=base_dir) as store:
        async with open_models(config, base_dir=base_dir) as models:
            service = ConversationService(
                config, models, store, base_dir=base_dir, admin_auth=auth
            )
            try:
                await service.start(listen=listen)
                yield service
            finally:
                await service.aclose()


async def _setup(manager: ConfigManager, config: AppConfig, auth: AdminAuth) -> None:
    """一个监听端口、两个独立应用。每个请求在路由解析之前选择当前应用。

    即使反代复用了连接，提交后的下一个请求也会进入正式应用。新服务启动或
    保存配置失败时仅回收候选服务，保留向导、原始配置和管理员会话。
    """
    http = config.interfaces.http
    activated: asyncio.Future[ConversationService] = asyncio.get_running_loop().create_future()
    runtime = AsyncExitStack()
    current: web.Server

    async def activate(final: AppConfig) -> None:
        nonlocal current
        async with AsyncExitStack() as candidate:
            service = await candidate.enter_async_context(
                _runtime(final, manager.base_dir, auth, listen=False)
            )
            if service.http is None or service.scheduler.health()["status"] == "unavailable":
                raise ConfigError("调度器未能启动")
            server = service.http.server
            await asyncio.to_thread(manager.save, final)
            # 提交与切换之间不让出事件循环。先停止接收请求，再释放模型和数据库。
            runtime.push_async_exit(candidate.pop_all())
            current = server
            activated.set_result(service)

    async def dispatch(request: web.BaseRequest) -> web.StreamResponse:
        return await current.request_handler(request)

    setup = SetupService(config, manager.base_dir, activate)
    installer = web.AppRunner(create_setup_app(setup, auth), access_log=None)
    async with runtime, AsyncExitStack() as transport:
        transport.push_async_callback(installer.cleanup)
        await installer.setup()
        assert installer.server is not None
        current = installer.server
        listener = web.ServerRunner(
            web.Server(
                dispatch, access_log=None,
                request_factory=lambda *args: current.request_factory(*args),
            ),
            shutdown_timeout=30,
        )
        transport.push_async_callback(listener.cleanup)
        await listener.setup()
        await web.TCPSite(listener, http.host, http.port).start()
        logger.info("首次配置服务已启动", extra={"addresses": listener.addresses})
        service = await asyncio.shield(activated)
        await service.wait()


async def run_server(manager: ConfigManager) -> None:
    config = await asyncio.to_thread(manager.load)
    http = config.interfaces.http
    if not http.enabled:
        raise ConfigError("请在配置中启用 interfaces.http")
    with configure_app_logging(config, base_dir=manager.base_dir):
        auth = None
        if http.admin.enabled:
            path = (
                password_path(config, manager.base_dir)
                if config.events.database_path != ":memory:" else None
            )
            auth = await asyncio.to_thread(AdminAuth, http.admin, None, password_file=path)
        try:
            if config.setup is not None and not config.setup.completed:
                assert auth is not None
                await _setup(manager, config, auth)
            else:
                async with _runtime(config, manager.base_dir, auth, listen=True) as service:
                    await service.wait()
        except Exception as exc:
            logger.error("服务退出", extra={"error_type": type(exc).__name__})
            raise
