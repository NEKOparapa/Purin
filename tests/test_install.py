import asyncio
import io
import socket
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from purin import __main__ as cli
from purin._file_lock import try_lock
from purin.application import install, server
from purin.config import AppConfig, ConfigManager
from purin.config.bootstrap import initial_config, password_path, private_dir
from purin.interfaces.admin.auth import AdminAuth

_PASSWORD = "private-operator-password"


@pytest.fixture(autouse=True)
def isolated_install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PURIN_SETTINGS_DIR", str(tmp_path / "private"))
    monkeypatch.delenv("PURIN_ADMIN_PASSWORD", raising=False)
    monkeypatch.setattr(sys, "stdin", io.StringIO())


@pytest.fixture
def port() -> str:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return str(probe.getsockname()[1])


def invoke(*args: str) -> None:
    with patch.object(sys, "argv", ["purin", *args]):
        cli.main()


def test_unattended_init_only_creates_pending_install(
    port: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", _PASSWORD)
    manager = ConfigManager("custom/site.json")
    with patch.object(cli, "serve") as serve:
        invoke(
            "--config", str(manager.path), "init", "--no-start", "--port", port,
            "--public-url", "Purin.Example:8443", "--timezone", "Asia/Tokyo",
        )
        serve.assert_not_called()
    cfg = manager.load()
    assert cfg == initial_config(
        port=int(port), public_url="https://purin.example:8443", timezone="Asia/Tokyo"
    )
    assert not password_path(cfg, manager.base_dir).exists()
    assert not manager.resolve_path(cfg.events.database_path).exists()
    proxy = (manager.base_dir / "Caddyfile").read_text(encoding="utf-8")
    assert "https://purin.example:8443" in proxy and f"reverse_proxy 127.0.0.1:{port}" in proxy
    output = capsys.readouterr().out
    assert "https://purin.example:8443/admin" in output
    assert _PASSWORD not in output + proxy + manager.path.read_text(encoding="utf-8")


def test_interactive_init_starts_and_can_resume_without_overwriting_files(
    port: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    manager = ConfigManager("config/settings.json")
    manager.base_dir.mkdir()
    caddy = manager.base_dir / "Caddyfile"
    caddy.write_text("keep existing proxy", encoding="utf-8")
    started = AsyncMock()
    monkeypatch.setattr(server, "run_server", started)
    with (
        patch.object(sys.stdin, "isatty", return_value=True),
        patch("builtins.input", side_effect=["", port, ""]),
        patch.object(install, "getpass", side_effect=[_PASSWORD, _PASSWORD]),
    ):
        invoke("init")
    started.assert_awaited_once()
    assert started.await_args is not None
    assert started.await_args.args[0].path == manager.path
    cfg = manager.load()
    assert cfg == initial_config(port=int(port), public_url="https://localhost")
    path = password_path(cfg, manager.base_dir)
    auth = AdminAuth(cfg.interfaces.http.admin, {}, password_file=path)
    assert asyncio.run(auth.check_password(_PASSWORD))
    output = capsys.readouterr().out
    assert _PASSWORD not in output + manager.path.read_text(encoding="utf-8") + path.read_text()
    assert caddy.read_text() == "keep existing proxy"
    assert f"reverse_proxy 127.0.0.1:{port}" in output
    previous = manager.path.read_bytes(), path.read_bytes()
    with pytest.raises(SystemExit, match="配置已存在"):
        invoke("init", "--config", str(manager.path), "--no-start")
    invoke("admin", "enable")
    assert (manager.path.read_bytes(), path.read_bytes()) == previous
    invoke("--config", str(manager.path))
    assert started.await_count == 2


def test_enable_admin_keeps_manual_settings_and_requires_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = ConfigManager("manual/settings.json")
    cfg = AppConfig.model_validate({
        "interfaces": {"http": {"port": 9876, "admin": {"password_env": "CUSTOM_PASSWORD"}}},
        "agent": {"system_prompt": "keep these preferences"},
    })
    manager.save(cfg)
    original = manager.path.read_bytes()
    monkeypatch.delenv("CUSTOM_PASSWORD", raising=False)
    with pytest.raises(SystemExit, match="CUSTOM_PASSWORD"):
        invoke("admin", "enable", "--config", str(manager.path))
    assert manager.load() == cfg
    monkeypatch.setenv("CUSTOM_PASSWORD", _PASSWORD)
    invoke("admin", "--config", str(manager.path), "enable")
    expected = cfg.model_dump()
    expected["interfaces"]["http"]["enabled"] = True
    expected["interfaces"]["http"]["admin"]["enabled"] = True
    assert manager.load().model_dump() == expected
    previous = manager.path.read_bytes()
    invoke("admin", "enable", "--config", str(manager.path))
    assert manager.path.read_bytes() == previous
    backup, = private_dir(cfg, manager.base_dir).glob("before-admin-*.json")
    assert backup.read_bytes() == original


def test_parallel_init_cannot_replace_credentials(port: str) -> None:
    manager = ConfigManager("config/settings.json")
    directory = private_dir(initial_config(), manager.base_dir)
    directory.mkdir(parents=True)
    with (directory / "install.lock").open("a+b") as lock:
        assert try_lock(lock)
        with pytest.raises(SystemExit, match="初始化进程"):
            invoke("init", "--no-start", "--port", port)
    assert not manager.path.exists()
    assert not list(directory.glob("*.json"))


@pytest.mark.parametrize(
    "args",
    [
        ("--port", "0"),
        ("--port", "65536"),
        ("--port", "8443", "--public-url", "https://example.org:8443"),
        ("--timezone", "No/Such_Zone"),
        ("--public-url", "http://example.com"),
        ("--public-url", "https://example.com/?token=super-private"),
    ],
)
def test_invalid_install_options_leave_no_files(args: tuple[str, str]) -> None:
    with pytest.raises(SystemExit, match="配置错误") as error:
        invoke("init", "--no-start", *args)
    assert "super-private" not in str(error.value)
    assert not Path("config").exists() and not Path("private").exists()


def test_refuses_missing_config_existing_database_or_occupied_port() -> None:
    with pytest.raises(SystemExit, match="init"):
        invoke()
    with socket.socket() as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        with pytest.raises(SystemExit, match="端口"):
            invoke("init", "--port", str(occupied.getsockname()[1]), "--no-start")
    db = Path("data/events.sqlite3")
    db.parent.mkdir()
    db.write_bytes(b"existing data")
    with pytest.raises(SystemExit, match="事件库"):
        invoke("init", "--no-start")
    assert db.read_bytes() == b"existing data"
    assert not Path("config/settings.json").exists()


def test_preflight_and_password_errors_leave_install_retryable(
    port: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = ("init", "--port", port, "--no-start")
    with patch.object(install, "TemporaryFile", side_effect=PermissionError("private path")):
        with pytest.raises(SystemExit, match="权限"):
            invoke(*args)
    with pytest.raises(SystemExit, match="PURIN_ADMIN_PASSWORD"):
        invoke(*args)
    with patch.object(sys.stdin, "isatty", return_value=True):
        with patch("builtins.input", side_effect=["", "not-a-number"]):
            with pytest.raises(SystemExit, match="端口"):
                invoke("init", "--no-start")
        with (
            patch("builtins.input", return_value=""),
            patch.object(install, "getpass", side_effect=[_PASSWORD, "wrong"]),
            pytest.raises(SystemExit, match="不一致"),
        ):
            invoke(*args)
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", "short")
    with pytest.raises(SystemExit, match="PURIN_ADMIN_PASSWORD"):
        invoke(*args)
    assert not Path("config/settings.json").exists()
    assert not list(Path("private").rglob("*.json"))


def test_cli_redacts_runtime_failures_and_handles_cancellation() -> None:
    ConfigManager("config/settings.json").save(initial_config())
    with patch.object(server, "run_server", side_effect=RuntimeError(_PASSWORD)):
        with pytest.raises(SystemExit, match="RuntimeError") as error:
            invoke()
        assert _PASSWORD not in str(error.value)
    with patch.object(server, "run_server", side_effect=asyncio.CancelledError):
        invoke()
    with patch.object(server, "run_server", side_effect=ImportError(_PASSWORD)):
        with pytest.raises(SystemExit, match="uv sync") as missing:
            invoke()
        assert _PASSWORD not in str(missing.value)


def test_cli_end_of_input_does_not_create_a_config() -> None:
    with (
        patch.object(sys.stdin, "isatty", return_value=True),
        patch("builtins.input", side_effect=EOFError),
        pytest.raises(SystemExit, match="输入已结束"),
    ):
        invoke("init", "--no-start")
    assert not Path("config/settings.json").exists()
