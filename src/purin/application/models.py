"""按配置打开模型客户端，并统一管理凭据与关闭顺序。"""

import asyncio
import base64
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

from purin.agent import AgentContext, Model, ModelEvent, UserMessage
from purin.agent.core.balance import BalanceAwareModel
from purin.agent.core.types import ImageMessage
from purin.config.api_keys import APIKeyRegistry, subagent_slot
from purin.config.models import (
    AppConfig,
    ConfigError,
    ModelSettings,
)

if TYPE_CHECKING:
    from openai import AsyncOpenAI


class ConversationModel:
    """Resolve the current conversation's images only when assembling a provider request."""

    def __init__(self, model: Model, load_image: Callable[[str], bytes]) -> None:
        self.model = model
        self.load_image = load_image

    def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        # 30 MiB of JPEGs become 40 MiB inline, leaving space in a 48 MiB request
        # for text, tools and protocol fields. Preserve the newest visual turns first.
        remaining_bytes = 30 * 1024 * 1024
        remaining_images = 600
        messages = list(context.messages)
        for index in reversed(range(len(messages))):
            message = messages[index]
            if not isinstance(message, ImageMessage):
                continue
            if remaining_bytes and len(message.images) <= remaining_images:
                data = [self.load_image(ref) for ref in message.images]
                size = sum(map(len, data))
                if size <= remaining_bytes:
                    urls = tuple(
                        "data:image/jpeg;base64," + base64.b64encode(b).decode("ascii")
                        for b in data
                    )
                    messages[index] = replace(message, images=urls)
                    remaining_bytes -= size
                    remaining_images -= len(urls)
                    continue
            remaining_bytes = 0
            messages[index] = UserMessage(message.model_text() + "\n[较早图片保存在会话历史中]")
        return self.model.stream(replace(context, messages=tuple(messages)))


@asynccontextmanager
async def _client(settings: ModelSettings) -> AsyncIterator["AsyncOpenAI"]:
    try:
        from openai import AsyncOpenAI
    except ImportError as exc:
        raise ConfigError("请先通过 uv sync --extra openai 安装模型适配器依赖") from exc
    # 初始化系统代理和证书时可能阻塞。客户端不持有任何角色的真实密钥。
    client = await asyncio.to_thread(
        AsyncOpenAI,
        api_key="per-request",
        base_url=settings.base_url,
        timeout=settings.timeout,
        max_retries=settings.max_retries,
    )
    async with client:
        yield client


def _adapter(
    client: "AsyncOpenAI", settings: ModelSettings, api_key: Callable[[], str]
) -> Model:
    from purin.agent.providers import OpenAIChatModel, OpenAIResponsesModel

    adapter = OpenAIResponsesModel if settings.api == "responses" else OpenAIChatModel
    return adapter(client, settings.model, extra_body=settings.extra_body, api_key=api_key)


@asynccontextmanager
async def open_model(
    settings: ModelSettings, *, api_key: Callable[[], str] | None = None
) -> AsyncIterator[Model]:
    """独立打开单个模型，供首次配置验证使用。"""
    async with _client(settings) as client:
        yield _adapter(client, settings, api_key or settings.resolve_api_key)


@dataclass(frozen=True, slots=True)
class ModelSet:
    """主模型、各子 Agent 模型，以及可选的媒体、记忆和感知模型。"""

    main: Model
    subagents: Mapping[str, Model]
    image_model: Model | None = None
    api_keys: APIKeyRegistry | None = None
    memory_model: Model | None = None
    perception_model: Model | None = None
    support_model: Model | None = None


@asynccontextmanager
async def open_models(config: AppConfig, *, base_dir: str | Path = ".") -> AsyncIterator[ModelSet]:
    """打开主模型、子模型及已启用的媒体处理模型，退出时统一关闭。"""
    async with AsyncExitStack() as stack:
        keys = APIKeyRegistry(config, base_dir=base_dir)
        main_client = await stack.enter_async_context(_client(config.model))

        async def model_for(settings: ModelSettings | None, slot: str) -> Model:
            provider = keys.provider(slot)
            if not keys.can_provision:
                provider()  # 未启用后台时，仍需在启动阶段核实所有密钥。
            # 只有继承主模型的角色共享连接。每个适配器在请求时解析各自的密钥。
            client = (
                main_client
                if settings is None
                else await stack.enter_async_context(_client(settings))
            )
            resolved = settings or config.model
            return BalanceAwareModel(
                lambda key: _adapter(client, resolved, lambda: key), keys, slot
            )

        main = await model_for(None, "main")
        subagents: dict[str, Model] = {}
        for settings in config.subagents:
            subagents[settings.name] = await model_for(
                settings.model, subagent_slot(settings.name)
            )
        image_settings = config.events.perception.image
        image_model = None
        if image_settings.enabled or (keys.can_provision and image_settings.model is None):
            image_model = await model_for(image_settings.model, "vision")
        memory_model = None
        perception_model = None
        memory = config.events.memory
        if memory.enabled and memory.user_dirs:
            memory_model = await model_for(memory.model, "memory")
        perception = config.events.perception_agent
        if memory.enabled and memory.user_dirs and perception.enabled:
            perception_model = await model_for(perception.model, "perception")
        support = config.events.support_agent
        support_model = (
            await model_for(support.model, "support")
            if config.events.support_active and support.mode != "observe"
            else None
        )
        yield ModelSet(
            main=main,
            subagents=subagents,
            image_model=image_model,
            api_keys=keys,
            memory_model=memory_model,
            perception_model=perception_model,
            support_model=support_model,
        )
