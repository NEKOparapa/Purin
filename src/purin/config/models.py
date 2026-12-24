"""JSON 配置的数据结构及跨字段校验，不创建模型客户端或运行任务。"""

import json
import os
import re
from collections.abc import Mapping
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    JsonValue,
    SecretStr,
    StringConstraints,
    field_validator,
    model_validator,
)

type PositiveInt = Annotated[int, Field(gt=0)]
type NonnegativeInt = Annotated[int, Field(ge=0)]
type PositiveNumber = Annotated[float, Field(gt=0, allow_inf_nan=False)]
type NonnegativeNumber = Annotated[float, Field(ge=0, allow_inf_nan=False)]
type Nonblank = Annotated[str, StringConstraints(pattern=r"\S")]
type EnvironmentName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
type ToolName = Literal["read", "write", "edit", "exec"]


class ConfigError(ValueError):
    """配置无法加载、校验、保存或用于创建运行组件。"""


class _Settings(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
        validate_default=True,
        allow_inf_nan=False,
        hide_input_in_errors=True,
    )


class ModelSettings(_Settings):
    """模型服务配置；显式密钥优先，否则在创建客户端时读取指定环境变量。"""

    api: Literal["responses", "chat_completions"] = "responses"
    base_url: Nonblank = "https://ark.cn-beijing.volces.com/api/v3"
    model: Nonblank = "doubao-seed-2-0-lite-260428"
    api_key: SecretStr | None = Field(default=None, repr=False)
    api_key_env: Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")] | None = (
        "ARK_API_KEY"
    )
    timeout: PositiveNumber = 60
    max_retries: NonnegativeInt = 0
    extra_body: dict[str, JsonValue] = Field(default_factory=dict, repr=False)

    @field_validator("base_url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        try:
            parsed = urlsplit(value)
            valid = (
                parsed.scheme in {"http", "https"}
                and parsed.hostname
                and parsed.username is None
                and parsed.password is None
                and not parsed.query
                and not parsed.fragment
                and not any(character.isspace() for character in value)
            )
            # 显式访问端口，拒绝超出范围或无法解析的端口字符串。
            _ = parsed.port
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(
                "base_url must be an HTTP(S) URL without credentials, query or fragment"
            )
        return value

    @field_validator("api_key")
    @classmethod
    def validate_api_key(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and not value.get_secret_value().strip():
            raise ValueError("api_key must not be blank")
        return value

    @model_validator(mode="after")
    def validate_extra_body(self) -> Self:
        # JsonValue 可包含任意层级的浮点数，额外拒绝嵌套的 NaN/Infinity。
        json.dumps(self.extra_body, allow_nan=False)
        reserved = {"model", "tools", "stream"}
        if self.api == "responses":
            reserved.update(
                {
                    "input",
                    "instructions",
                    "store",
                    "include",
                    "previous_response_id",
                    "conversation",
                    "background",
                }
            )
        else:
            reserved.update({"messages", "n"})
        if reserved.intersection(self.extra_body):
            raise ValueError("extra_body must not override model protocol fields")
        return self

    def resolve_api_key(self, environ: Mapping[str, str] | None = None) -> str:
        if self.api_key is not None:
            return self.api_key.get_secret_value()
        values = os.environ if environ is None else environ
        value = values.get(self.api_key_env, "") if self.api_key_env is not None else ""
        if not value.strip():
            raise ConfigError(f"Model API key is missing; set {self.api_key_env or 'api_key'}")
        return value


class ContextSettings(_Settings):
    """主/子 Agent 可以分别选择预算与摘要策略的基础参数。"""

    enabled: bool = False
    context_window: PositiveInt = 64000
    reserve_tokens: NonnegativeInt = 4096
    keep_recent_tokens: NonnegativeInt = 8192
    max_summary_tokens: PositiveInt = 2048
    summary_input_limit: PositiveInt = 16000
    summary_timeout: PositiveNumber | None = 60

    @model_validator(mode="after")
    def validate_budget(self) -> Self:
        if self.reserve_tokens >= self.context_window:
            raise ValueError("reserve_tokens must be smaller than context_window")
        if self.keep_recent_tokens + self.max_summary_tokens >= (
            self.context_window - self.reserve_tokens
        ):
            raise ValueError("Recent context and summary budgets must leave room for fixed context")
        return self


class AgentSettings(_Settings):
    system_prompt: str = ""
    tool_timeout: PositiveNumber | None = 60
    model_timeout: PositiveNumber | None = 90

    @model_validator(mode="before")
    @classmethod
    def remove_legacy_turn_limit(cls, value: Any) -> Any:
        if isinstance(value, Mapping) and "max_turns" in value:
            return {k: v for k, v in value.items() if k != "max_turns"}
        return value


class ToolsSettings(_Settings):
    enabled: list[ToolName] = Field(default_factory=list)
    cwd: Nonblank = ".."
    shell: Nonblank | None = None
    command_timeout: PositiveNumber = 60
    max_output_bytes: PositiveInt = 50 * 1024
    max_output_lines: PositiveInt = 2000

    @field_validator("enabled")
    @classmethod
    def validate_enabled(cls, value: list[ToolName]) -> list[ToolName]:
        if len(value) != len(set(value)):
            raise ValueError("Tool names must be unique")
        return value


class WebSettings(_Settings):
    enabled: bool = True
    timeout: PositiveNumber = 45
    search_backend: Literal["default", "yandex"] = "default"

    @model_validator(mode="before")
    @classmethod
    def discard_legacy_credentials(cls, value: Any) -> Any:
        if isinstance(value, dict):
            legacy = {"api_key", "api_key_env", "base_url"}
            return {k: v for k, v in value.items() if k not in legacy}
        return value


def _default_main_tools() -> list[ToolName]:
    return ["read", "write", "edit", "exec"]


class MainToolsSettings(ToolsSettings):
    enabled: list[ToolName] = Field(default_factory=_default_main_tools)
    web: WebSettings = Field(default_factory=WebSettings)


class SubagentSettings(_Settings):
    name: Nonblank
    description: str = ""
    model: ModelSettings | None = None
    agent: AgentSettings = Field(default_factory=AgentSettings)
    tools: ToolsSettings = Field(default_factory=ToolsSettings)
    context: ContextSettings = Field(default_factory=ContextSettings)
    timeout: PositiveNumber | None = 120


class BackgroundSettings(_Settings):
    max_concurrency: PositiveInt = 4
    max_tasks: PositiveInt = 128
    max_output_bytes: PositiveInt = 50 * 1024


class DeepSeekASRSettings(_Settings):
    """DeepSeek 语音识别，使用独立于总结模型的 API 密钥。"""

    provider: Literal["deepseek"] = "deepseek"
    endpoint: Nonblank = "https://api.deepseek.com/v1/tools/asr"
    api_key: SecretStr | None = Field(default=None, repr=False)
    api_key_env: EnvironmentName | None = "DEEPSEEK_API_KEY"
    timeout: PositiveNumber = 180

    @field_validator("api_key")
    @classmethod
    def validate_secret(cls, value: SecretStr | None) -> SecretStr | None:
        return ModelSettings.validate_api_key(value)

    @field_validator("endpoint")
    @classmethod
    def validate_endpoint(cls, value: str) -> str:
        return ModelSettings.validate_url(value)

    def resolve_api_key(self, environ: Mapping[str, str] | None = None) -> str:
        values = os.environ if environ is None else environ
        value = (
            self.api_key.get_secret_value()
            if self.api_key is not None
            else values.get(self.api_key_env or "", "")
        )
        if not value:
            raise ConfigError(f"DeepSeek API key is missing; set {self.api_key_env or 'api_key'}")
        if not value.isascii() or not value.isprintable() or any(char.isspace() for char in value):
            raise ConfigError("DeepSeek requires a valid Bearer API key")
        return value


class AudioPerceptionSettings(_Settings):
    """音频感知落盘与 ASR 配置。"""

    enabled: bool = False
    storage_path: Nonblank = "../data/audio"
    max_segment_bytes: Annotated[int, Field(ge=1024, le=20 * 1024 * 1024)] = 4 * 1024 * 1024
    asr: DeepSeekASRSettings = Field(default_factory=DeepSeekASRSettings)


class ImageModelSettings(ModelSettings):
    """独立截图识别模型的接口和凭据。"""

    api_key_env: EnvironmentName | None = "VISION_API_KEY"


class ImagePerceptionSettings(_Settings):
    enabled: bool = False
    storage_path: Nonblank = "../data/screenshots"
    model: ImageModelSettings | None = None


class PerceptionSettings(_Settings):
    """设备感知时区、音频转写和窗口/应用截图识别配置。"""

    timezone: Nonblank = "Asia/Shanghai"
    retry_delay: PositiveNumber = 5
    audio: AudioPerceptionSettings = Field(default_factory=AudioPerceptionSettings)
    image: ImagePerceptionSettings = Field(default_factory=ImagePerceptionSettings)

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("timezone must be a valid IANA timezone") from exc
        return value


class MemoryPromptBudgetSettings(_Settings):
    max_character_bytes: PositiveInt = 16 * 1024
    max_about_user_bytes: PositiveInt = 16 * 1024
    max_index_bytes: PositiveInt = 12 * 1024
    max_index_entries: PositiveInt = 200


class MemorySettings(_Settings):
    enabled: bool = True
    user_dirs: dict[Nonblank, Nonblank] = Field(default_factory=dict)
    records_storage_path: Nonblank = "../data/records"
    poll_interval: PositiveNumber = 15
    max_turns: PositiveInt = 20
    model_timeout: PositiveNumber = 60
    max_batch_chars: Annotated[int, Field(ge=1024)] = 24_000
    git_snapshot_enabled: bool = False
    prompt_budgets: MemoryPromptBudgetSettings = Field(default_factory=MemoryPromptBudgetSettings)
    model: ModelSettings | None = None


class PerceptionAgentSettings(_Settings):
    """独立感知 Agent：按确定性积分桶维护当前动态与今日行为档案。"""

    enabled: bool = True
    poll_interval: PositiveNumber = 2
    debounce_seconds: NonnegativeNumber = 3
    cooldown_seconds: NonnegativeNumber = 60
    bucket_threshold: PositiveInt = 100
    routine_batch_cap: PositiveInt = 25
    max_blackboard_chars: Annotated[int, Field(ge=200, le=4000)] = 1200
    keep_active_daily_days: Annotated[int, Field(ge=1, le=30)] = 2
    model_timeout: PositiveNumber = 45
    model: ModelSettings | None = None


class SupportAgentSettings(_Settings):
    enabled: bool = True
    model: ModelSettings | None = None
    mode: Literal["observe", "prepare_only", "proactive"] = "proactive"
    poll_interval: PositiveNumber = 15
    allow_perception: bool = False
    allow_location: bool = False
    allow_web: bool = True
    wake_times: list[Annotated[str, Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]] = Field(
        default_factory=lambda: ["08:00", "20:00"], min_length=1
    )

    @field_validator("wake_times")
    @classmethod
    def validate_wake_times(cls, times: list[str]) -> list[str]:
        if len(set(times)) != len(times):
            raise ValueError("支援定时唤醒时间不能重复")
        return sorted(times)

    @model_validator(mode="before")
    @classmethod
    def discard_legacy_limits(cls, value: Any) -> Any:
        # Settings saved by previous releases include these fields even at defaults.
        if not isinstance(value, dict):
            return value
        retired = {
            "merge_seconds",
            "dialogue_delay",
            "handoff_wake_policies",
            "max_rules_per_focus",
            "max_turns",
            "model_timeout",
            "tool_timeout",
            "max_concurrency",
            "max_rules",
            "max_runs_per_day",
            "max_model_requests_per_day",
            "max_input_tokens_per_day",
            "max_main_wakes_per_day",
            "max_contacts_per_day",
            "quiet_hours",
            "min_contact_interval_s",
        }
        return {k: v for k, v in value.items() if k not in retired}


class EventSettings(_Settings):
    support_agent: SupportAgentSettings = Field(default_factory=SupportAgentSettings)
    database_path: Nonblank = "../data/events.sqlite3"
    memory: MemorySettings = Field(default_factory=MemorySettings)
    perception_agent: PerceptionAgentSettings = Field(default_factory=PerceptionAgentSettings)
    max_event_bytes: PositiveInt = 256 * 1024
    max_concurrency: PositiveInt = 4
    poll_interval: PositiveNumber = 0.1
    lease_seconds: PositiveNumber = 30
    delivery_retry_interval: PositiveNumber = 2
    delivery_timeout: PositiveNumber = 30
    perception: PerceptionSettings = Field(default_factory=PerceptionSettings)

    @property
    def support_active(self) -> bool:
        """Like perception, support needs a configured account to run."""
        return self.support_agent.enabled and self.memory.enabled and bool(self.memory.user_dirs)

    @model_validator(mode="after")
    def validate_lease(self) -> Self:
        if self.support_agent.allow_location and not self.support_agent.allow_perception:
            raise ValueError("支援位置变化需要先授权感知")
        if self.poll_interval >= self.lease_seconds / 3:
            raise ValueError("poll_interval must be less than one third of lease_seconds")
        return self


class LoggingSettings(_Settings):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    console: bool = True
    format: Literal["text", "json"] = "text"
    file: Nonblank | None = None
    max_bytes: PositiveInt = 5 * 1024 * 1024
    backup_count: NonnegativeInt = 3


type InterfaceIdentifier = Annotated[
    str, StringConstraints(min_length=1, max_length=256, pattern=r"\S")
]


def _resolve_secret(
    secret: SecretStr | None, variable: str | None, environ: Mapping[str, str] | None
) -> str:
    values = os.environ if environ is None else environ
    value = secret.get_secret_value() if secret is not None else values.get(variable or "", "")
    if not value.strip():
        raise ConfigError(
            "Interface credential is missing; set the configured environment variable"
        )
    return value


class ConversationBindingSettings(_Settings):
    """将已认证的外部设备固定映射到应用用户和会话。"""

    device_id: InterfaceIdentifier
    user_id: InterfaceIdentifier
    conversation_id: InterfaceIdentifier

    @field_validator("device_id")
    @classmethod
    def validate_device(cls, value: str) -> str:
        if value.startswith("purin:internal:"):
            raise ValueError("Device ID uses a reserved internal prefix")
        return value


type HTTPDeviceType = Literal["desktop", "mobile", "esp32", "maixcam"]

DEVICE_PLATFORM_TYPES: dict[str, HTTPDeviceType] = {
    "windows": "desktop",
    "macos": "desktop",
    "android": "mobile",
    "ios": "mobile",
    "esp32": "esp32",
    "maixcam": "maixcam",
}


class HTTPDeviceBinding(ConversationBindingSettings):
    device_type: HTTPDeviceType
    display_name: (
        Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)] | None
    ) = None

    @property
    def is_desktop(self) -> bool:
        return self.device_type == "desktop"


class HTTPDeviceSettings(HTTPDeviceBinding):
    token: SecretStr | None = Field(default=None, repr=False)
    token_env: EnvironmentName | None = None

    @model_validator(mode="after")
    def validate_credential(self) -> Self:
        if self.token is None and self.token_env is None:
            raise ValueError("HTTP device requires token or token_env")
        if self.token is not None and not self.token.get_secret_value().strip():
            raise ValueError("HTTP token must not be blank")
        return self

    def resolve_token(self, environ: Mapping[str, str] | None = None) -> str:
        value = _resolve_secret(self.token, self.token_env, environ)
        if any(character.isspace() for character in value):
            raise ConfigError("HTTP token must not contain whitespace")
        return value


class HTTPAdminSettings(_Settings):
    enabled: bool = False
    password_env: EnvironmentName = "PURIN_ADMIN_PASSWORD"


class AmapSettings(_Settings):
    api_key: SecretStr | None = Field(default=None, repr=False)
    api_key_env: EnvironmentName | None = "AMAP_WEB_SERVICE_KEY"

    def resolve_api_key(self, environ: Mapping[str, str] | None = None) -> str:
        env = os.environ if environ is None else environ
        value = self.api_key.get_secret_value() if self.api_key else env.get(self.api_key_env or "")
        if not value or not value.strip():
            raise ConfigError("Missing Amap Web Service API key")
        return value.strip()


class HTTPSettings(_Settings):
    enabled: bool = False
    host: Nonblank = "127.0.0.1"
    port: Annotated[int, Field(ge=0, le=65535)] = 8080
    max_body_bytes: Annotated[int, Field(ge=256, le=16 * 1024 * 1024)] = 65536
    admin: HTTPAdminSettings = Field(default_factory=HTTPAdminSettings)
    amap: AmapSettings = Field(default_factory=AmapSettings)
    devices: list[HTTPDeviceSettings] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_devices(self) -> Self:
        if self.admin.enabled and not self.enabled:
            raise ValueError("The admin panel requires the HTTP interface")
        ids = [item.device_id for item in self.devices]
        if len(ids) != len(set(ids)):
            raise ValueError("HTTP device IDs must be unique")
        conversations: dict[str, str] = {}
        for item in self.devices:
            if conversations.setdefault(item.conversation_id, item.user_id) != item.user_id:
                raise ValueError("A conversation cannot belong to different users")
        return self


class InterfacesSettings(_Settings):
    """交流层的传输适配器；默认不启动网络接口。"""

    http: HTTPSettings = Field(default_factory=HTTPSettings)


class SetupSettings(_Settings):
    """只有显式创建的实例才进入初始化流程。"""

    completed: bool = False
    version: Literal[1] = 1
    public_url: str | None = None

    @field_validator("version", mode="before")
    @classmethod
    def validate_version(cls, value: Any) -> Any:
        if type(value) is not int:
            raise ValueError("setup.version must be an integer")
        return value

    @field_validator("public_url")
    @classmethod
    def validate_public_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        # 先检查原文，避免 URL 规范化吞掉用户名、路径、空查询或片段。
        if not value.isprintable() or not re.fullmatch(
            r"https://(?:\[[0-9a-f:.]+\]|[^:/?#@%\\\s\[\]]+)(?::[0-9]{1,5})?/?",
            value,
            re.IGNORECASE,
        ):
            raise ValueError("public_url must be an HTTPS origin without credentials or path")
        url = HttpUrl(value)
        host = url.host or ""
        if not url.port or not host or len(host) > 253:
            raise ValueError("Invalid public_url host or port")
        if not host.startswith("[") and not all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
            for label in host.split(".")
        ):
            raise ValueError("Invalid public_url host")
        return str(url).removesuffix("/")


class AppConfig(_Settings):
    """完整应用配置；模型对象和工具执行器由运行层按此配置创建。"""

    schema_version: Literal[1] = 1
    setup: SetupSettings | None = None
    model: ModelSettings = Field(default_factory=ModelSettings)
    agent: AgentSettings = Field(default_factory=AgentSettings)
    context: ContextSettings = Field(default_factory=ContextSettings)
    tools: MainToolsSettings = Field(default_factory=MainToolsSettings)
    subagents: list[SubagentSettings] = Field(default_factory=list)
    background: BackgroundSettings = Field(default_factory=BackgroundSettings)
    events: EventSettings = Field(default_factory=EventSettings)
    logging: LoggingSettings = Field(default_factory=LoggingSettings)
    interfaces: InterfacesSettings = Field(default_factory=InterfacesSettings)

    @field_validator("schema_version", mode="before")
    @classmethod
    def validate_schema_version(cls, value: Any) -> Any:
        if type(value) is not int:
            raise ValueError("schema_version must be an integer")
        return value

    @model_validator(mode="after")
    def validate_setup(self) -> Self:
        if self.setup is not None and not self.setup.completed:
            http = self.interfaces.http
            if not http.enabled or not http.admin.enabled:
                raise ValueError("Pending setup requires both HTTP and admin to be enabled")
            if self.events.database_path == ":memory:":
                raise ValueError("Pending setup requires a persistent database path")
        return self

    @model_validator(mode="after")
    def validate_subagents(self) -> Self:
        names = [subagent.name for subagent in self.subagents]
        if len(names) != len(set(names)):
            raise ValueError("Subagent names must be unique")
        return self

    def redacted_dict(self) -> dict[str, Any]:
        """返回展示用副本；已声明的密钥由 SecretStr 遮盖，不用于持久化。"""
        return _redact_mapping(self.model_dump(mode="json"))


def _redact_mapping(value: dict[str, Any]) -> dict[str, Any]:
    hidden = {"api_key", "apikey", "authorization", "password", "secret", "token", "access_token"}

    def visit(item: Any) -> Any:
        if isinstance(item, dict):
            return {
                key: (
                    "**********"
                    if child is not None and key.lower().replace("-", "_") in hidden
                    else visit(child)
                )
                for key, child in item.items()
            }
        if isinstance(item, list):
            return [visit(child) for child in item]
        return item

    return {key: visit(item) for key, item in value.items()}
