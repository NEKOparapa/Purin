"""首次部署 Purin，或用已有配置启动服务。"""

import argparse
import asyncio
import signal
from pathlib import Path

from purin.config import ConfigError, ConfigManager

_DEFAULT = Path("config/settings.json")


async def serve(path: Path) -> None:
    from purin.application.server import run_server

    manager = ConfigManager(path)
    if not manager.path.exists():
        raise ConfigError("未找到配置，请先运行 python -m purin init。")
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(run_server(manager))
    installed = False
    try:
        try:
            loop.add_signal_handler(signal.SIGTERM, task.cancel)
            installed = True
        except NotImplementedError:
            pass  # Windows 由 asyncio.run 处理 Ctrl+C。
        await task
    finally:
        if installed:
            loop.remove_signal_handler(signal.SIGTERM)


def _arguments() -> argparse.Namespace:
    path = argparse.ArgumentParser(add_help=False)
    path.add_argument(
        "--config", type=Path, default=argparse.SUPPRESS, help=f"配置路径（默认 {_DEFAULT}）"
    )
    parser = argparse.ArgumentParser(description=__doc__, parents=[path])
    commands = parser.add_subparsers(dest="command")
    init = commands.add_parser("init", parents=[path], help="创建新实例并启动首次配置向导")
    init.add_argument("--public-url", help="外部访问地址，例如 https://purin.example.com")
    init.add_argument("--port", type=int, help="后端本机监听端口（默认 8080）")
    init.add_argument("--timezone", help="IANA 时区（默认 Asia/Shanghai）")
    init.add_argument("--no-start", action="store_true", help="只生成配置，稍后启动")
    admin = commands.add_parser("admin", parents=[path], help="管理后台")
    admin.add_subparsers(required=True).add_parser(
        "enable", parents=[path], help="启用管理后台，重启服务后生效"
    )
    return parser.parse_args()


def main() -> None:
    args = _arguments()
    path = getattr(args, "config", _DEFAULT)
    try:
        if args.command:
            from purin.application.install import enable_admin, initialize

            manager = ConfigManager(path)
            if args.command == "admin":
                enable_admin(manager)
                return
            initialize(manager, port=args.port, timezone=args.timezone, public_url=args.public_url)
            if args.no_start:
                return
        asyncio.run(serve(path))
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    except ImportError:
        raise SystemExit("请先运行 uv sync --locked --extra openai --extra interfaces。") from None
    except ConfigError as exc:
        raise SystemExit(f"配置错误：{exc}") from None
    except EOFError:
        raise SystemExit("输入已结束，未完成初始化。") from None
    except OSError as exc:
        raise SystemExit(
            f"请检查端口占用和目录读写权限（{type(exc).__name__}）。"
        ) from None
    except Exception as exc:
        # 第三方异常正文可能含有访问地址与凭据。
        raise SystemExit(f"服务启动或运行失败（{type(exc).__name__}），请检查日志。") from None


if __name__ == "__main__":
    main()
