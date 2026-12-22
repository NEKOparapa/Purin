# Purin 浏览器运行环境

Linux 服务使用独立的 Ubuntu 24.04 文件系统，内含 Playwright Python、Playwright CLI、配套 Node.js 和 Chromium Headless Shell。浏览器随命令启动，不随 Purin 常驻。服务继续使用自己的 Python 环境，记忆库和模型凭据无需挂载到浏览器中。

## 安装

以下示例用于 Ubuntu x86_64 主机，要求允许非特权用户命名空间和嵌套沙箱。以项目根目录为起点，使用已有的 uv 导出锁定依赖。构建时需要管理员权限，运行时使用普通服务账号。

```sh
sudo apt-get install --no-install-recommends debootstrap bubblewrap ubuntu-keyring ca-certificates
mkdir -p build
uv export --locked --only-group browser --format requirements-txt --no-header -o build/browser-req.txt
sudo bash deploy/browser/install.sh build/browser-req.txt pw-1.66.1-cli-0.1.26
```

安装脚本每次创建新目录，升级时换用新版本名。可按需设置 `UBUNTU_MIRROR`、`PIP_INDEX_URL` 或 `PLAYWRIGHT_DOWNLOAD_HOST`，通过 sudo 显式传入。镜像需提供对应版本的完整包，Python 和 npm 依赖分别由 `uv.lock`、`package-lock.json` 校验。

## 接入服务

先以服务用户在空的可写测试目录中验证，再切换版本。示例使用 `purin.service` 和默认系统命令路径。若已有自定义 PATH，请合并 [purin-browser.conf](purin-browser.conf) 中的路径。

```sh
sudo ln -sfnT /opt/purin/browser/pw-1.66.1-cli-0.1.26 /opt/purin/browser/current
sudo install -D -m 644 deploy/browser/purin-browser.conf /etc/systemd/system/purin.service.d/browser.conf
sudo systemctl daemon-reload
sudo systemctl restart purin
```

也可以仅在启动 Purin 的进程中把 `/opt/purin/browser/current/bin` 加到 PATH 前端。回退时将链接指回原环境，首次安装则移除该服务的 browser.conf 并重载、重启服务。无需变更 Agent 的工具清单、权限或提示词。

## 验证

在服务用户的测试目录中运行。浏览器进程把调用目录挂载为 `/work`，脚本和下载文件使用相对路径。CLI 命名会话保存在服务用户的缓存中，跨命令复用时须保持相同工作目录与会话名。使用后关闭会话。

```sh
export PATH=/opt/purin/browser/current/bin:$PATH
playwright --version
playwright-cli --version
playwright-cli -s=check open about:blank
playwright-cli -s=check snapshot
playwright-cli -s=check close
playwright-python - <<'PY'
from playwright.sync_api import sync_playwright

with sync_playwright() as pw:
    browser = pw.chromium.launch(chromium_sandbox=True)
    page = browser.new_page()
    page.set_content("<title>OK</title>")
    assert page.title() == "OK"
    browser.close()
PY
```

命令通过 Bubblewrap 以只读根文件系统运行，共享宿主网络。仅在愿意让浏览器读写的目录中执行。CLI 默认启用 Chromium 沙箱，使用 Python 时同样应传入 `chromium_sandbox=True`。此隔离仅覆盖浏览器入口，原有 `exec` 的主机权限不变。
