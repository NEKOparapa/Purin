"""首次部署的模型验证与启用流程，不依赖 HTTP 或调度器。"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from hmac import compare_digest
from pathlib import Path
from secrets import token_urlsafe
from time import monotonic
from urllib.parse import urlsplit

from pydantic import SecretStr, ValidationError

from purin.agent import AgentContext, ModelProtocolError, UserMessage
from purin.agent.core.completion import complete_text
from purin.application.models import open_model
from purin.application.paths import _memory_root
from purin.config import AppConfig, ConfigError, ModelSettings
from purin.config.api_keys import APIKeyRegistry, valid_api_key
from purin.logging import get_logger
from purin.memory import MemoryVault, content_hash
from purin.memory.security import contains_secret

logger = get_logger(__name__)
_TEST_TIMEOUT = 20
_TICKET_TTL = 15 * 60


class SetupError(Exception):
    """可直接提供给管理员的错误，不包含原始输入、凭据或供应商响应。"""

    def __init__(
        self, message: str, *, clear_inputs: bool = False, test_required: bool = False
    ) -> None:
        super().__init__(message)
        self.clear_inputs = clear_inputs
        self.test_required = test_required


@dataclass(frozen=True, slots=True)
class _TestedModel:
    model: ModelSettings
    key: SecretStr
    ticket: str = field(repr=False)
    expires: float


def _settings(api: str, base_url: str, model: str, api_key: str) -> ModelSettings:
    for value in (model, base_url):
        if contains_secret(value) or (len(api_key) >= 8 and api_key in value):
            raise SetupError("请将密钥单独填入 API Key。", clear_inputs=True)
    if len(model) > 256 or not model.isprintable() or len(base_url) > 2048:
        raise SetupError("请检查服务地址和模型名称。", clear_inputs=True)
    try:
        # 不允许自定义服务继承其他服务商的默认环境凭据或专用参数。
        settings = ModelSettings.model_validate(
            {"api": api, "model": model, "base_url": base_url, "api_key_env": None}
        )
    except ValidationError:
        raise SetupError("请检查模型协议、服务地址和模型名称。", clear_inputs=True) from None
    if not valid_api_key(api_key):
        raise SetupError("请填写有效的 API Key，不能包含空格或换行。")
    url = urlsplit(settings.base_url)
    if url.scheme != "https" and url.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise SetupError("远程模型服务需要 HTTPS，仅本机服务可以使用 HTTP。")
    return settings


async def _probe(settings: ModelSettings, key: SecretStr) -> None:
    context = AgentContext("", (UserMessage("请只回复 OK。"),), ())
    try:
        async with open_model(settings, api_key=key.get_secret_value) as client:
            await complete_text(client, context, _TEST_TIMEOUT)
    except TimeoutError:
        raise SetupError("测试连接超时，请检查服务地址和网络后重试。") from None
    except ConfigError:
        raise SetupError("模型组件不可用，请检查服务端是否安装了 openai 依赖。") from None
    except ModelProtocolError:
        raise SetupError("未收到完整的文本回复，请检查协议和模型名称。") from None
    except Exception as exc:
        messages = {
            401: "模型服务拒绝了 API Key，请检查密钥。",
            403: "无权访问该模型，请检查密钥和模型权限。",
            404: "未找到模型接口，请检查服务地址、协议和模型名称。",
            429: "模型服务限流或额度不足，请检查后重试。",
        }
        message = messages.get(getattr(exc, "status_code", 0))
        raise SetupError(message or "模型连接失败，请检查服务地址、协议和模型名称。") from None


def _save_keys(config: AppConfig, base_dir: Path, key: SecretStr) -> None:
    # 启动失败后允许换供应商、关闭后台角色；移除前一次尝试遗留的密钥。
    values = {"slot:main": key.get_secret_value()}
    if config.events.memory.enabled:
        values["slot:memory"] = key.get_secret_value()
    if config.events.perception_agent.enabled:
        values["slot:perception"] = key.get_secret_value()
    if config.events.perception.image.enabled:
        values["slot:vision"] = key.get_secret_value()
    if config.events.support_active and config.events.support_agent.mode != "observe":
        values["slot:support"] = key.get_secret_value()
    APIKeyRegistry(config, base_dir=base_dir).update_many(
        values,
        clear={"slot:memory", "slot:perception", "slot:support", "slot:vision"} - values.keys(),
    )


async def _write_preferences(
    config: AppConfig, base_dir: Path, nickname: str, character: str
) -> None:
    memory = config.events.memory
    root = _memory_root(memory.user_dirs["local"], base_dir)
    if not memory.enabled and not await asyncio.to_thread(root.exists):
        return
    vault = MemoryVault(root, timezone=config.events.perception.timezone)
    await asyncio.to_thread(vault.initialize)
    await asyncio.to_thread(vault.initialize_templates)
    # 只更新向导追加的偏好段，重试时保留模板内的沟通约定，不重复追加。
    for path, heading, text in (
        ("about-user/profile.md", "用户希望的称呼", nickname),
        ("agent-character/character.md", "自定义角色与性格", character),
    ):
        original = await asyncio.to_thread(vault.read_text, path)
        section = f"\n## {heading}\n\n"
        content = original.partition(section)[0]
        if memory.enabled and text:
            content += f"{section}{text}\n"
        if content != original:
            await vault.write(
                "save",
                path,
                actor="human_api",
                channel="setup",
                content=content,
                expected_hash=content_hash(original),
            )


class SetupService:
    """同一实例串行测试和提交，仅接受最近一次通过验证的模型和密钥。"""

    def __init__(
        self,
        config: AppConfig,
        base_dir: Path,
        activate: Callable[[AppConfig], Awaitable[None]],
    ) -> None:
        self.config = config
        self._base_dir = base_dir
        self._activate = activate
        self._tested: _TestedModel | None = None
        self._expiry: asyncio.TimerHandle | None = None
        self._lock = asyncio.Lock()

    def _clear_test(self) -> None:
        self._tested = None
        if self._expiry is not None:
            self._expiry.cancel()
            self._expiry = None

    def _check_pending(self) -> None:
        if self.config.setup is None or self.config.setup.completed:
            raise SetupError("当前实例无需初始化。")

    async def test_model(self, *, api: str, base_url: str, model: str, api_key: str) -> str:
        async with self._lock:
            self._check_pending()
            self._clear_test()
            settings = _settings(api, base_url.strip(), model.strip(), api_key)
            key = SecretStr(api_key)
            await _probe(settings, key)
            self._tested = _TestedModel(settings, key, token_urlsafe(32), monotonic() + _TICKET_TTL)
            self._expiry = asyncio.get_running_loop().call_later(_TICKET_TTL, self._clear_test)
            return self._tested.ticket

    def _verified(self, ticket: str) -> _TestedModel | None:
        tested = self._tested
        if tested and tested.expires <= monotonic():
            self._clear_test()
            return None
        if not tested or not ticket.isascii() or not compare_digest(ticket, tested.ticket):
            return None
        return tested

    def verified_model(self, ticket: str) -> str | None:
        """恢复已验证的偏好页时只展示模型 ID。"""
        tested = self._verified(ticket)
        return tested.model.model if tested else None

    async def finish(
        self,
        *,
        ticket: str,
        nickname: str,
        character: str,
        timezone: str,
        memory: bool,
        perception: bool,
        share_key: bool,
        support: bool | None = None,
        proactive: bool | None = None,
        support_perception: bool = False,
    ) -> None:
        async with self._lock:
            self._check_pending()
            tested = self._verified(ticket)
            if tested is None:
                raise SetupError(
                    "模型尚未验证或验证已过期，请重新测试连接。",
                    clear_inputs=True,
                    test_required=True,
                )
            nickname, character = nickname.strip(), character.strip()
            key = tested.key.get_secret_value()
            for value in (nickname, character, timezone):
                if "\x00" in value or contains_secret(value) or (len(key) >= 8 and key in value):
                    raise SetupError("请移除偏好中的敏感信息或无效字符。", clear_inputs=True)
            defaults = self.config.events.support_agent
            if support is None:
                support = memory and defaults.enabled
            if proactive is None:
                proactive = support and defaults.mode == "proactive"
            if (
                (support and not memory)
                or (proactive and not support)
                or (support_perception and not (perception and support))
            ):
                raise SetupError("请先开启长期记忆和支援，使用感知信息还需开启日常感知。")
            if perception and not memory:
                raise SetupError("启用自动感知需要同时启用长期记忆。")
            if memory and not share_key:
                raise SetupError("开启后台任务需要授权共用主模型密钥。")
            if len(nickname) > 64 or not nickname.isprintable() or len(character) > 2000:
                raise SetupError("称呼最多 64 个单行字符，角色与性格最多 2000 个字符。")
            if len(timezone) > 255 or not timezone.isprintable():
                raise SetupError("时区无效，请填写有效的 IANA 时区，例如 Asia/Shanghai。")
            payload = self.config.model_dump()
            payload["setup"]["completed"] = True
            payload["model"] = tested.model.model_dump()
            events = payload["events"]
            events["perception"]["timezone"] = timezone.strip()
            events["perception"]["image"]["enabled"] = perception
            events["memory"].update(enabled=memory, model=None)
            events["perception_agent"].update(enabled=perception, model=None)
            events["support_agent"].update(
                enabled=support,
                model=None,
                mode="proactive" if proactive else "prepare_only",
                allow_perception=support_perception,
            )
            if not memory:
                # 关闭记忆后不会组装档案，将当前偏好放在主 Agent 提示中。
                if nickname:
                    payload["agent"]["system_prompt"] += f"\n请称呼用户为「{nickname}」。"
                if character:
                    payload["agent"]["system_prompt"] += f"\n角色与性格偏好：{character}"
            try:
                config = AppConfig.model_validate(payload)
            except ValidationError:
                raise SetupError("时区无效，请填写有效的 IANA 时区，例如 Asia/Shanghai。") from None

            # 浏览器关闭也要等持久化和运行时切换结束，不能提前释放锁。
            task = asyncio.create_task(self._commit(config, tested.key, nickname, character))
            cancelled = False
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    cancelled = True
            task.result()
            if cancelled:
                raise asyncio.CancelledError

    async def _commit(
        self, config: AppConfig, key: SecretStr, nickname: str, character: str
    ) -> None:
        try:
            await _write_preferences(config, self._base_dir, nickname, character)
            await asyncio.to_thread(_save_keys, config, self._base_dir, key)
        except (KeyError, OSError, ValueError) as exc:
            logger.error("首次设置写入失败", extra={"error_type": type(exc).__name__})
            raise SetupError("无法保存档案或模型密钥，请检查目录权限与存储空间。") from None
        try:
            await self._activate(config)
        except Exception as exc:
            logger.error("首次启动失败", extra={"error_type": type(exc).__name__})
            raise SetupError("启动失败，请检查服务端配置与日志后重试。") from None
        self._clear_test()
        self.config = config
