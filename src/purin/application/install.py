"""仅在服务器终端操作的部署步骤，Web 端不提供管理员注册入口。"""

import os
import socket
import sys
from getpass import getpass
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryFile
from urllib.parse import urlsplit

from pydantic import ValidationError

from purin._file_lock import try_lock
from purin.config import AppConfig, ConfigError, ConfigManager
from purin.config.bootstrap import initial_config, password_path, private_dir
from purin.interfaces.admin.auth import AdminAuth, save_admin_password


def _prompt(label: str, default: str) -> str:
    if not sys.stdin.isatty():
        return default
    return input(f"{label} [{default}] ").strip() or default


def _credentials(config: AppConfig, base_dir: Path) -> None:
    admin = config.interfaces.http.admin
    path = password_path(config, base_dir)
    if admin.password_env in os.environ or path.exists():
        AdminAuth(admin, None, password_file=path)
        if admin.password_env in os.environ:
            print(f"已使用 {admin.password_env}，请在每次启动时提供此环境变量。")
        return
    if not sys.stdin.isatty():
        raise ConfigError(f"非交互部署请设置 {admin.password_env}（16–1024 个字符）。")
    password = getpass("设置管理员口令（16–1024 个字符） ")
    if password != getpass("再次输入管理员口令 "):
        raise ConfigError("两次输入的口令不一致。")
    save_admin_password(path, password)


def initialize(
    manager: ConfigManager, *, port: int | None = None, timezone: str | None = None,
    public_url: str | None = None,
) -> None:
    if manager.path.exists():
        raise ConfigError("配置已存在。请直接启动 Purin 继续，init 不会覆盖现有配置。")
    print("Purin · 首次部署")
    public_url = public_url or _prompt("HTTPS 地址", "https://localhost")
    if "://" not in public_url:
        public_url = "https://" + public_url
    if port is None:
        try:
            port = int(_prompt("本机 HTTP 端口", "8080"))
        except ValueError:
            raise ConfigError("端口必须是 1–65535 之间的整数。") from None
    if not 1 <= port <= 65535:
        raise ConfigError("端口必须是 1–65535 之间的整数。")
    timezone = timezone or _prompt("时区", "Asia/Shanghai")
    try:
        config = initial_config(port=port, timezone=timezone, public_url=public_url)
    except ValidationError:
        raise ConfigError("请填写不含路径的 HTTPS 地址和有效的 IANA 时区。") from None
    assert config.setup is not None and config.setup.public_url is not None
    origin = config.setup.public_url
    external = urlsplit(origin)
    if (external.port or 443) == port:
        raise ConfigError("HTTPS 代理和本机 HTTP 服务需要使用不同端口。")
    db = manager.resolve_path(config.events.database_path)
    if db.exists():
        raise ConfigError("数据目录已存在事件库，请检查配置路径或选择新的实例目录。")
    with socket.socket() as probe:
        try:
            probe.bind((config.interfaces.http.host, port))
        except OSError:
            raise ConfigError(f"本机端口 {port} 不可用，请通过 --port 指定其他端口。") from None
    secrets = private_dir(config, manager.base_dir)
    assert config.logging.file is not None
    logs = manager.resolve_path(config.logging.file).parent
    for folder in (manager.base_dir, db.parent, secrets, logs):
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        with TemporaryFile(dir=folder):
            pass
    # 路径和口令可能需要交互输入，不能只在命令开始时检查配置是否存在。
    with (secrets / "install.lock").open("a+b") as lock:
        if not try_lock(lock) or manager.path.exists() or db.exists():
            raise ConfigError("实例已创建或另一个初始化进程正在运行，请检查部署状态。")
        _credentials(config, manager.base_dir)
        manager.save(config)
    print(f"已创建 {manager.path}")
    caddy = manager.base_dir / "Caddyfile"
    snippet = f"{origin} {{\n    reverse_proxy 127.0.0.1:{port}\n}}\n"
    try:
        with caddy.open("x", encoding="utf-8") as stream:
            stream.write(snippet)
    except OSError:
        print(f"未写入 Caddyfile。以下配置可供现有反向代理参考\n{snippet}")
    else:
        print(f'如需 HTTPS 代理，可在另一终端运行 caddy run --config "{caddy}"')
    if external.hostname in {"localhost", "127.0.0.1", "::1"}:
        print("当前地址仅供本机使用。跨设备配对需要各端都能访问的 HTTPS 域名。")
    print(f"服务和 HTTPS 代理启动后，请访问 {origin}/admin 完成首次配置。", flush=True)


def enable_admin(manager: ConfigManager) -> None:
    config = manager.load()
    _credentials(config, manager.base_dir)
    if config.interfaces.http.admin.enabled:
        print("管理后台已启用。")
        return
    secrets = private_dir(config, manager.base_dir)
    secrets.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=secrets, prefix="before-admin-", suffix=".json", delete=False) as f:
        f.write(manager.path.read_bytes())
        f.flush()
        os.fsync(f.fileno())
    print(f"原配置已备份到 {f.name}")
    manager.update({"interfaces": {"http": {"enabled": True, "admin": {"enabled": True}}}})
    print("管理后台已启用。请重启服务后通过 HTTPS 访问 /admin。")
