"""服务持有的模型凭据。每项调用拥有独立密钥槽位，管理视图只公开用途和掩码，覆盖值不进入事件库。"""

import json
import logging
import os
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from functools import partial
from hashlib import sha256
from pathlib import Path
from threading import Lock

from purin.config.bootstrap import private_dir, write_private_json
from purin.config.models import AppConfig, ConfigError, DeepSeekASRSettings, ModelSettings
from purin.logging.setup import protect_secrets

type _Settings = ModelSettings | DeepSeekASRSettings


@dataclass(frozen=True, slots=True)
class APIKeyUsage:
    name: str
    group: str
    endpoint: str
    key_id: str
    model: str | None = None
    inherits_main: bool = False
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class APIKeyDetails:
    configured: bool
    masked: str | None
    source: str
    environment: str | None
    overridden: bool = False
    has_fallback: bool = False
    balance_paused: bool = False


def valid_api_key(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 4096
        and value.isascii()
        and value.isprintable()
        and " " not in value
    )


def subagent_slot(name: str) -> str:
    return "subagent-" + sha256(name.encode()).hexdigest()


def _legacy_env_key(settings: _Settings) -> str | None:
    variable = settings.api_key_env
    if not variable or settings.api_key is not None:
        return None
    if os.name == "nt":
        variable = variable.upper()
    return f"env:{variable}"


class APIKeyRegistry:
    def __init__(self, config: AppConfig, *, base_dir: str | Path = ".") -> None:
        self._lock = Lock()
        self._settings: dict[str, _Settings] = {}
        self._slot: dict[str, str] = {}
        usages: list[APIKeyUsage] = []
        http = config.interfaces.http
        self.can_provision = http.enabled and http.admin.enabled
        self._path: Path | None = None
        if config.events.database_path != ":memory:":
            self._path = private_dir(config, Path(base_dir)) / "api-keys.json"

        def bind(slot: str, settings: _Settings) -> str:
            key_id = f"slot:{slot}"
            self._slot[slot] = key_id
            self._settings[key_id] = settings
            return key_id

        def model_usage(
            slot: str,
            settings: ModelSettings | None,
            name: str,
            group: str = "模型调用",
            detail: str | None = None,
        ) -> None:
            inherits = settings is None
            resolved = config.model if settings is None else settings
            key_id = bind(slot, resolved)
            path = "responses" if resolved.api == "responses" else "chat/completions"
            usages.append(
                APIKeyUsage(
                    name,
                    group,
                    f"{resolved.base_url.rstrip('/')}/{path}",
                    key_id,
                    model=resolved.model,
                    inherits_main=inherits,
                    detail=detail,
                )
            )

        model_usage("main", config.model, "主 Agent")
        memory = config.events.memory
        if memory.enabled and memory.user_dirs:
            if config.events.perception_agent.enabled:
                model_usage("perception", config.events.perception_agent.model, "感知 Agent")
            model_usage("memory", memory.model, "记忆 Agent")
            support = config.events.support_agent
            if support.enabled and support.mode != "observe":
                model_usage("support", support.model, "支援 Agent")
        for subagent in config.subagents:
            model_usage(subagent_slot(subagent.name), subagent.model, "子 Agent · " + subagent.name)

        perception = config.events.perception
        if perception.image.enabled or http.enabled:
            vision_uses: list[str] = []
            if http.enabled:
                vision_uses.extend(("桌面截图", "空间画面"))
            elif perception.image.enabled:
                vision_uses.append("截图感知")
            model_usage(
                "vision",
                perception.image.model,
                "截图识别",
                "语音与图像",
                detail="、".join(vision_uses) if vision_uses else None,
            )
        if perception.audio.enabled or http.enabled:
            key_id = bind("asr", perception.audio.asr)
            audio_uses: list[str] = []
            if http.enabled:
                audio_uses.extend(("聊天语音", "音频附件"))
            if perception.audio.enabled:
                audio_uses.append("录音感知")
            if audio_uses:
                usages.append(
                    APIKeyUsage(
                        "语音转录",
                        "语音与图像",
                        perception.audio.asr.endpoint,
                        key_id,
                        detail="、".join(audio_uses),
                    )
                )

        self._calls = tuple(usages)
        self._values: dict[str, str] = self._load()
        protect_secrets(self._values.values())
        self._balance_path = (
            self._path.with_name("model-pauses.json") if self._path and self.can_provision else None
        )
        self._paused: frozenset[str] = frozenset()
        if self._balance_path is not None and self._balance_path.exists():
            self._paused = frozenset(json.loads(self._balance_path.read_text(encoding="utf-8")))

    def _load(self) -> dict[str, str]:
        if self._path is None:
            return {}
        try:
            saved = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        except (OSError, UnicodeError, ValueError, RecursionError):
            raise ConfigError("Cannot read saved API key settings") from None
        if not isinstance(saved, dict) or not all(
            isinstance(k, str) and valid_api_key(v) for k, v in saved.items()
        ):
            raise ConfigError("Invalid saved API key settings")

        migrated = {
            key: value
            for key, value in saved.items()
            if key.startswith("slot:") and not key.startswith("slot:web")
        }
        for key_id, settings in self._settings.items():
            if key_id in migrated:
                continue
            legacy_env = _legacy_env_key(settings)
            if legacy_env and legacy_env in saved:
                migrated[key_id] = saved[legacy_env]
        return migrated

    def _save(self, values: dict[str, str]) -> None:
        if self._path is not None:
            write_private_json(self._path, values)

    def _resolve(self, key_id: str) -> str:
        # _values is published as an immutable snapshot only after the atomic rename.
        value = self._values.get(key_id)
        return value if value is not None else self._settings[key_id].resolve_api_key()

    def provider(self, slot: str) -> Callable[[], str]:
        """每次发起请求时，从同一注册表获取该项独立的凭据。"""
        return partial(self._resolve, self._slot[slot])

    def _balance_id(self, key_id: str, key: str) -> str:
        settings = self._settings[key_id]
        if not isinstance(settings, ModelSettings) or not key:
            return ""
        endpoint = settings.base_url.rstrip("/")
        return sha256(f"{endpoint}\0{key}".encode()).hexdigest()

    def balance_paused(self, slot: str, key: str | None = None) -> bool:
        if not self._paused:
            return False
        key_id = self._slot[slot]
        if key is None:
            try:
                key = self._resolve(key_id)
            except ConfigError:
                return False
        return self._balance_id(key_id, key) in self._paused

    def _save_pauses(self, paused: frozenset[str]) -> None:
        if self._balance_path is not None:
            write_private_json(self._balance_path, dict.fromkeys(paused, 1))

    def pause_balance(self, slot: str, key: str) -> None:
        identity = self._balance_id(self._slot[slot], key)
        with self._lock:
            if not identity or identity in self._paused:
                return
            self._paused = self._paused.union((identity,))
            try:
                self._save_pauses(self._paused)
            except OSError:
                logging.getLogger(__name__).exception("无法保存余额暂停状态，当前进程仍会暂停调用")

    def resume_balance(self, key_id: str) -> None:
        with self._lock:
            identity = self._balance_id(key_id, self._resolve(key_id))
            if identity not in self._paused:
                return
            paused = self._paused.difference((identity,))
            self._save_pauses(paused)
            self._paused = paused

    def has_override(self, slot: str) -> bool:
        key_id = self._slot.get(slot)
        return key_id is not None and key_id in self._values

    def admin_overview(self) -> tuple[tuple[APIKeyUsage, ...], dict[str, APIKeyDetails]]:
        with self._lock:
            details: dict[str, APIKeyDetails] = {}
            for key_id, settings in self._settings.items():
                try:
                    fallback = settings.resolve_api_key()
                except ConfigError:
                    fallback = ""
                has_fallback = bool(fallback)
                overridden = key_id in self._values
                value = self._values[key_id] if overridden else fallback
                suffix = value[-4:] if len(value) >= 8 and valid_api_key(value) else ""
                masked = "••••" + suffix if value else None
                env = settings.api_key_env if settings.api_key is None else None
                if overridden:
                    source = "独立密钥"
                elif settings.api_key is not None and has_fallback:
                    source = "配置文件"
                elif env and has_fallback:
                    source = "环境变量"
                else:
                    source = "待设置"
                details[key_id] = APIKeyDetails(
                    configured=bool(value),
                    masked=masked,
                    source=source,
                    environment=env,
                    overridden=overridden,
                    has_fallback=has_fallback,
                    balance_paused=self._balance_id(key_id, value) in self._paused,
                )
            return self._calls, details

    def update(self, key_id: str, api_key: str) -> None:
        self.update_many({key_id: api_key})

    def update_many(
        self, values: Mapping[str, str], *, clear: Collection[str] = ()
    ) -> None:
        """首次设置的多个独立密钥必须一起生效，任意一项无效都不写入。"""
        changes = dict(values)
        removed = set(clear)
        # 重试时取消勾选的后台角色可能已停用，仍需清理前次写入的独立密钥。
        if not changes.keys() <= self._settings.keys() or removed - self._settings.keys() - {
            "slot:perception",
            "slot:memory",
            "slot:support",
            "slot:vision",
        }:
            raise KeyError("Unknown API key setting")
        if changes.keys() & removed:
            raise ValueError("Cannot set and clear the same API key")
        if not all(valid_api_key(value) for value in changes.values()):
            raise ValueError("Invalid API key")
        with self._lock:
            updated = {**self._values, **changes}
            for key_id in removed:
                updated.pop(key_id, None)
            if updated == self._values:
                return
            self._save(updated)
            protect_secrets(changes.values())
            self._values = updated

    def clear(self, key_id: str) -> None:
        if key_id not in self._settings:
            raise KeyError("Unknown API key setting")
        self.update_many({}, clear=(key_id,))
