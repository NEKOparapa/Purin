import asyncio
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from purin.config import AppConfig, ConfigError, ConfigManager, SetupSettings
from purin.config.api_keys import APIKeyRegistry
from purin.config.bootstrap import initial_config, private_dir
from purin.config.models import HTTPAdminSettings
from purin.interfaces.admin.auth import AdminAuth, save_admin_password


def test_example_matches_new_instance_defaults() -> None:
    example = Path(__file__).resolve().parents[1] / "config" / "interfaces.example.json"
    assert ConfigManager(example).load() == initial_config(public_url="https://localhost")


def test_support_defaults_and_memory_dependency() -> None:
    assert AppConfig().events.support_agent.enabled
    assert not AppConfig().events.support_active
    memory = {"user_dirs": {"local": "vault"}}
    for config in (
        initial_config(),
        AppConfig.model_validate({"events": {"memory": memory}}),
        ConfigManager(Path(__file__).parents[1] / "config/settings.example.json").load(),
    ):
        assert config.events.support_active
        support = config.events.support_agent
        assert support.mode == "proactive"
        assert support.allow_web and not (support.allow_perception or support.allow_location)
    disabled = {"memory": memory, "support_agent": {"enabled": False}}
    assert not AppConfig.model_validate({"events": disabled}).events.support_active
    no_memory = {"memory": {**memory, "enabled": False}}
    assert not AppConfig.model_validate({"events": no_memory}).events.support_active


def test_initial_config_is_explicit_and_round_trips(tmp_path: Path) -> None:
    assert AppConfig().setup is None
    manager = ConfigManager(tmp_path / "config" / "settings.json")
    cfg = initial_config(port=9010, timezone="Asia/Tokyo", public_url="https://Purin.EXAMPLE:443/")
    http = cfg.interfaces.http
    assert cfg.setup == SetupSettings(completed=False, version=1, public_url="https://purin.example")
    assert http.enabled and http.admin.enabled
    assert (http.host, http.port, http.devices) == ("127.0.0.1", 9010, [])
    assert cfg.context.enabled and not cfg.tools.enabled
    assert cfg.model.extra_body == {} and cfg.model.api_key_env is None
    assert cfg.events.perception.timezone == "Asia/Tokyo"
    assert not cfg.events.perception.image.enabled and not cfg.events.perception.audio.enabled
    assert cfg.events.memory.user_dirs == {"local": "../data/memory/local"}
    assert cfg.events.database_path == "../data/events.sqlite3"
    manager.save(cfg)
    assert manager.load() == cfg
    manager.update({"setup": {"completed": True}})
    assert manager.reload().setup == SetupSettings(completed=True, public_url="https://purin.example")


@pytest.mark.parametrize("http", [{}, {"enabled": True}])
def test_pending_setup_requires_admin_http(http: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        AppConfig.model_validate({"setup": {}, "interfaces": {"http": http}})


def test_pending_setup_requires_persistent_secrets() -> None:
    payload = initial_config().model_dump()
    payload["events"]["database_path"] = ":memory:"
    with pytest.raises(ValidationError):
        AppConfig.model_validate(payload)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://例子.测试", "https://xn--fsqu00a.xn--0zwm56d"),
        ("https://[::1]:8443/", "https://[::1]:8443"),
        ("https://127.0.0.1:8081", "https://127.0.0.1:8081"),
    ],
)
def test_public_url_is_an_origin(url: str, expected: str) -> None:
    assert SetupSettings(public_url=url).public_url == expected


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com",
        "https://",
        "https://admin:key@example.com",
        "https://example.com/path/..",
        "https://example.com?",
        "https://example.com/?token=key",
        "https://example.com#fragment",
        "https://foo..example.com",
        "https://example.com:0",
        "https://example.com:65536",
        "https://example.com\\path",
    ],
)
def test_public_url_rejects_non_origins(url: str) -> None:
    with pytest.raises(ValidationError):
        SetupSettings(public_url=url)


def test_private_settings_are_scoped_by_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = initial_config()
    root = tmp_path / "private"
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(root))
    directory = private_dir(cfg, tmp_path / "one" / "config")
    assert directory.parent == root
    assert directory != private_dir(cfg, tmp_path / "two" / "config")
    assert not directory.exists()
    monkeypatch.setenv("PURIN_SETTINGS_DIR", "relative")
    with pytest.raises(ConfigError):
        private_dir(cfg, tmp_path)


def test_setup_secrets_are_committed_together_and_can_be_cleared_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    cfg = initial_config()
    registry = APIKeyRegistry(cfg, base_dir=tmp_path)
    private = private_dir(cfg, tmp_path)
    path = private / "api-keys.json"
    keys = {"slot:main": "primary", "slot:memory": "memory", "slot:perception": "perception"}
    with pytest.raises(ValueError):
        registry.update_many({**keys, "slot:perception": "invalid key"})
    with pytest.raises(KeyError):
        registry.update_many({**keys, "slot:missing": "missing"})
    with pytest.raises(ValueError):
        registry.update_many(keys, clear=["slot:main"])
    assert not path.exists()
    registry.update_many(keys)
    assert json.loads(path.read_text()) == keys

    def fail_replace(source: Path, target: Path) -> None:
        raise OSError("simulated failure")

    with monkeypatch.context() as patch:
        patch.setattr("purin.config.bootstrap.os.replace", fail_replace)
        with pytest.raises(OSError):
            registry.update_many({"slot:main": "different"}, clear=["slot:memory"])
    assert list(private.iterdir()) == [path]
    assert registry.provider("main")() == "primary"
    assert registry.provider("memory")() == "memory"
    assert json.loads(path.read_text()) == keys

    disabled = cfg.model_dump()
    disabled["events"]["memory"]["enabled"] = False
    retry = APIKeyRegistry(AppConfig.model_validate(disabled), base_dir=tmp_path)
    retry.update_many({"slot:main": "new"}, clear=["slot:memory", "slot:perception"])
    assert json.loads(path.read_text()) == {"slot:main": "new"}


def test_password_file_is_salted_and_environment_has_precedence(tmp_path: Path) -> None:
    cfg = HTTPAdminSettings(enabled=True)
    path = tmp_path / "settings" / "admin-password.json"
    password = "my-private-admin-password"
    env_password = "preset-admin-password"
    save_admin_password(path, password)
    first = path.read_text()
    assert password not in first
    save_admin_password(path, password)
    assert path.read_text() != first
    auth = AdminAuth(cfg, {}, password_file=path)
    assert asyncio.run(auth.check_password(password))
    assert not asyncio.run(auth.check_password(env_password))
    preset = AdminAuth(cfg, {cfg.password_env: env_password}, password_file=path)
    assert asyncio.run(preset.check_password(env_password))
    assert not asyncio.run(preset.check_password(password))
    with pytest.raises(ConfigError):
        AdminAuth(cfg, {cfg.password_env: ""}, password_file=path)


def test_invalid_password_file_and_invalid_password_fail_closed(tmp_path: Path) -> None:
    cfg = HTTPAdminSettings(enabled=True)
    path = tmp_path / "admin-password.json"
    for password in ("too-short", " " * 16, "x" * 1025):
        with pytest.raises(ConfigError):
            save_admin_password(path, password)
    assert not path.exists()
    with pytest.raises(ConfigError):
        AdminAuth(cfg, {}, password_file=path)
    for data in ("bad json", "{}", '{"algorithm": "pbkdf2-sha256", "iterations": 600000}'):
        path.write_text(data, encoding="utf-8")
        with pytest.raises(ConfigError):
            AdminAuth(cfg, {}, password_file=path)
