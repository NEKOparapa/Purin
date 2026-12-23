<div align="center">

<img src="https://raw.githubusercontent.com/NEKOparapa/purin-desktop/main/public/app-icon.png" width="96" alt="Purin Logo" />

# Purin

**一个逐渐理解你的跨设备个人 AI 执事**

在电脑上聊到一半，出门用手机接着聊。想安静读书时换到墨水屏，想看看家里的书桌时，也可以请 Purin 通过 MaixCAM Pro 拍张照。

<p>
  <img src="https://img.shields.io/badge/Python-3.12+-18181B?style=flat-square&logo=python&logoColor=F97316" alt="Python 3.12+" />
  <img src="https://img.shields.io/badge/Runtime-Multi--Agent-18181B?style=flat-square" alt="Multi-Agent Runtime" />
  <img src="https://img.shields.io/badge/Memory-Local--First-18181B?style=flat-square" alt="Local-First Memory" />
  <img src="https://img.shields.io/badge/Ecosystem-Desktop%20%C2%B7%20Mobile%20%C2%B7%20E--Ink%20%C2%B7%20MaixCAM-EA580C?style=flat-square" alt="Desktop · Mobile · E-Ink · MaixCAM" />
</p>

<p>
  <b>🧠 Purin 核心大脑</b> ·
  <a href="https://github.com/NEKOparapa/purin-desktop">💻 Desktop 桌面端</a> ·
  <a href="https://github.com/NEKOparapa/purin-mobile">📱 Mobile 移动端</a> ·
  <a href="https://github.com/NEKOparapa/purin-esp32">📟 ESP32 墨水屏终端</a> ·
  <a href="https://github.com/NEKOparapa/purin-maixcam">📷 MaixCAM 空间感知</a>
</p>

</div>

---

## ✨ 为什么是 Purin？

大多数 AI 助手只活在“你点开聊天框的那几分钟”里——关掉窗口，它便忘记了你刚才在忙什么、习惯怎样的节奏。**Purin** 以分层事件引擎与多角色协同架构为基础，让一位真正懂分寸的数字执事住进你的所有设备。

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🧠 前后台协同的四个 Agent</h3>
      <p><b>主 Agent</b> 负责对话、日程和多端调度。<b>感知 Agent</b> 与 <b>记忆 Agent</b> 整理跨端动态和长期记忆。主 Agent 和可选的<b>支援 Agent</b> 都能将资料与跟进卡片投递到用户的「为你」收件箱，支持电脑、手机和 ESP32 墨水屏查看。</p>
    </td>
    <td width="50%" valign="top">
      <h3>📖 会随时间生长的长期记忆</h3>
      <p>感知 Agent 记录日常活动，支援 Agent 维护计划并按需整理资料。主 Agent 每次运行按配置读取最新动态和支援计划，作为临时背景。记忆 Agent 定期复盘，只把有依据的长期信息写入用户档案和笔记。</p>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>🌐 一脑多端的连续陪伴</h3>
      <p>在电脑上约好周六去观星，出门后用手机改时间，回家在墨水屏上查看当天的安排。接入 MaixCAM Pro 并授权拍照后，还能问一句「帮我拍张照，看看望远镜还在桌上吗？」</p>
    </td>
    <td width="50%" valign="top">
      <h3>🔌 设备即工具（Connectors & MCP）</h3>
      <p>每台配对设备都是执事延伸的触角。一句话即可跨端唤醒桌面上的本地 AI 编程助手、查询或操作手机日历与音乐、向墨水屏远程推送书稿与专注倒计时。</p>
    </td>
  </tr>
</table>

---

## 🧩 一脑多端，全场景生态

Purin 由核心引擎与四类原生终端共同组成，你可以从单台设备起步，随时按自己的生活方式扩展：

| 项目 | 角色定位 | 支持平台 | 获取与入口 |
| :--- | :--- | :--- | :--- |
| **Purin** | 核心异步 Agent 运行时、长期记忆库与可视化 Web 管理后台 | Python 3.12+（自托管） | **当前仓库** |
| **[Purin Desktop](https://github.com/NEKOparapa/purin-desktop)** | 驻留桌面边缘的小猫伴侣、多模态对话窗与本地 CLI AI 连接器 | Windows · macOS | [仓库主页](https://github.com/NEKOparapa/purin-desktop) · [下载安装包](https://github.com/NEKOparapa/purin-desktop/releases/latest) |
| **[Purin Mobile](https://github.com/NEKOparapa/purin-mobile)** | 随身对话窗口、iOS / Android 原生系统连接器与移动生活感知 | Android · iOS | [仓库主页](https://github.com/NEKOparapa/purin-mobile) · [下载 APK](https://github.com/NEKOparapa/purin-mobile/releases/latest) |
| **[Purin ESP32](https://github.com/NEKOparapa/purin-esp32)** | 安静不打扰的墨水屏阅读器、一键长时录音与桌面轻交互硬件终端 | ESP32-S3 · 3.97" E-Ink | [仓库主页](https://github.com/NEKOparapa/purin-esp32) |
| **[Purin MaixCAM](https://github.com/NEKOparapa/purin-maixcam)** | 空间感知，支持按需拍照和短时收音 | MaixCAM Pro | [部署与权限](https://github.com/NEKOparapa/purin-maixcam#readme) |

用 MaixCAM Pro 扫描管理后台生成的配对二维码。它负责空间感知，不接收聊天消息或日程提醒。

- **日常感知**开启后，设备在本地筛选关键画面和语音片段，发给 Purin。画面描述需要开启 `events.perception.image.enabled` 并配置视觉模型，语音转写需要开启 `events.perception.audio.enabled` 并配置 ASR。
- **按需拍照与短时收音**由主 Agent 根据你的请求发起。设备端的 `allow_snapshot` 和 `allow_listen` 分别控制这两项权限，默认都关闭。收音默认 5 秒，最长 10 秒。识别后，Purin 会在原对话中告诉你画面内容或语音转写结果。

---

## 🏗️ 运行架构一览

```mermaid
---
config:
  flowchart:
    wrappingWidth: 480
    rankSpacing: 32
    padding: 12
---
flowchart TB
    devices("<b>01　设备接入</b><br/>桌面端　·　移动端　·　ESP32 墨水屏　·　MaixCAM Pro")
    events("<b>02　四层事件入口</b><br/>交流层　　·　　通知层　　·　　感知层　　·　　记录层")
    agents("<b>03　Agent 协作</b><br/>主 Agent　·　感知 Agent　·　记忆 Agent　·　支援 Agent")
    memory("<b>04　记忆工作区</b><br/>日常记录　·　用户档案　·　长期笔记　·　支援计划与资料")

    devices <--> events <--> agents <--> memory

    classDef layer fill:#F6F8FA,stroke:#CBD5E1,color:#253449
    classDef core fill:#FFF3E6,stroke:#F59E53,color:#833C12
    class devices,events,memory layer
    class agents core
```

| 事件入口 | 接收内容 | 处理方式 |
| :--- | :--- | :--- |
| **交流层** | 用户消息与追问 | 主 Agent 在原会话中回应 |
| **通知层** | 到期日程、子任务结果 | 唤醒相应的 Agent 跟进 |
| **感知层** | 经授权的设备活动、阅读进度 | 感知 Agent 更新当前动态和日常记录 |
| **记录层** | 导入的笔记、文档和历史记录 | 记忆 Agent 核对来源，提炼长期信息 |

同一账号的四个 Agent 都能检索记忆。主 Agent 只读，其他三个 Agent 分别维护日常记录、长期记忆和支援计划。[查看架构图与读写权限 →](docs/agent-architecture.md)

<details>
<summary><b>四个 Agent 如何协作？</b>　以墨水屏阅读为例</summary>

> 把第三章发到墨水屏。今晚八点考我一道题，只考我读过的部分。

- **主 Agent** 发送第三章，安排晚上的练习。
- **感知 Agent** 在 `perception/` 记录墨水屏同步的进度，比如第三章第 6 页。
- **支援 Agent** 在 `support/` 维护练习计划，晚上八点从前 6 页出一道题，放进「为你」。
- **记忆 Agent** 定期复盘对话和活动记录，把「下次先给提示」这样的偏好写入用户档案或专题笔记。

本例需开启阅读进度同步、日常感知、长期记忆和支援。

</details>

<details>
<summary><b>核心细节体验</b>　管理后台、工具、导入与存储</summary>

- **管理后台**　扫码配对设备，回看四层事件时间线和记忆档案。在「Agent 架构」中点击节点，可查看执行过程、提示词、工具和运行记录。
- **感知与工具**　支持语音转写、多图识别、Office / PDF / EPUB 解析、联网搜索和中国大陆法定节假日与调休日程。
- **历史导入**　批量导入笔记、文档和历史记录。记忆 Agent 过滤无关内容，整理成长期笔记。
- **本地存储**　事件保存在 SQLite 中，长期记忆按目录存为 Markdown 文件，支持读写权限校验、审计日志和可选的 Git 快照。

</details>

---

## 🚀 快速开始

准备好 [uv](https://docs.astral.sh/uv/)、支持 OpenAI Responses 或 Chat Completions 的模型服务，以及一个能从设备访问的 HTTPS 地址。新装不需要复制示例 JSON，也不需要提前生成设备令牌。

**1. 在服务器上初始化**

```bash
uv run --locked --extra openai --extra interfaces python -m purin init
```

按提示填写外部 HTTPS 地址、本机 HTTP 端口、时区和管理员口令（16–1024 个字符）。命令检查端口和目录，创建 `config/settings.json` 和 `config/Caddyfile`，然后启动首次设置服务。默认监听 `127.0.0.1:8080`。仅在本机体验可接受默认的 `https://localhost`，手机或其他设备配对需要改用各端可达、证书受信任的域名。

**2. 通过 HTTPS 打开后台**

已经使用同机反向代理时，将该域名转发至 Purin 本机端口，保留原始 `Host` 并由代理覆盖 `X-Forwarded-Proto` 为 `https`。如使用 [Caddy](https://caddyserver.com/docs/automatic-https)，可在同机的另一个终端加载生成的配置。使用公网域名时请先配置 DNS，并确认 Caddy 能接收 80 和 443 端口的流量。

```bash
caddy run --config config/Caddyfile
```

访问初始化命令打印的地址，例如 `https://purin.example.com/admin`，使用部署口令登录。管理后台和设备配对都要求 HTTPS，只有来自回环地址的代理才能提供可信协议头。Purin 不会自动安装或启动代理。

**3. 测试主模型并启用**

1. 选择服务商或自定义接口，核对协议、Base URL 和模型 ID，输入 API Key。点击「测试连接并继续」会发出一条简短请求，可能产生少量费用。测试不发送用户档案和会话历史。
2. 选填称呼、角色和时区。默认勾选后台密钥共用、长期记忆、支援 Agent 和主动联系。日常感知需要单独勾选。确认启用时，向导会把主模型密钥写入所选任务的独立密钥槽。跳过偏好即可只启用主对话。
3. 点击「启用 Purin」。服务会启动调度器和已选任务，成功后打开「设备绑定」。点击「添加第一台设备」生成 5 分钟有效的单设备邀请，扫码或粘贴链接完成配对。也可稍后再添加。

启用前只提供登录、设置和存活检查，`GET /health` 返回 `setup_required`。启动失败会保留向导供重试，已经写入的私有密钥及偏好可能保留。测试结果有效期为 15 分钟，服务器重启或过期后需要重新测试。完成后 `/health` 返回 `ok`，首次设置路由关闭。

### 浏览器自动化运行环境

Linux 服务部署可按[浏览器环境部署说明](deploy/browser/README.md)安装独立的 Playwright Python、Playwright CLI 和无头 Chromium。由现有 `exec` 按需调用，服务启动时不启动浏览器。

### 后续启动和无人值守部署

重启或继续未完成的初始化使用同一条命令。不要重复执行 `init`，它会拒绝覆盖现有配置或事件库。

```bash
uv run --locked --extra openai --extra interfaces python -m purin
```

无人值守部署请通过服务管理器注入 `PURIN_ADMIN_PASSWORD`，每次启动都需提供。用 `--no-start` 只生成配置，然后由服务管理器执行上面的启动命令。

```bash
uv run --locked --extra openai --extra interfaces python -m purin init --no-start --public-url https://purin.example.com --port 8080 --timezone Asia/Shanghai
```

- 自定义路径使用 `--config /path/to/config/settings.json`，后续启动使用同一路径。相对数据路径以配置文件所在目录为基准。
- 交互设置的管理员口令只保存加盐哈希。模型密钥以可读取的 JSON 保存在实例私有目录中，请限制该目录的访问权限。默认位于 Windows 的 `%LOCALAPPDATA%/purin` 或 Linux 的 `$XDG_CONFIG_HOME/purin`（未设置时为 `~/.config/purin`），也可指定绝对路径 `PURIN_SETTINGS_DIR`。子目录由数据库绝对路径确定。部署和重启需保持运行用户、私有目录和数据库路径一致。
- 手工配置关闭了后台时，运行 `uv run --locked --extra openai --extra interfaces python -m purin admin enable` 可备份原配置并启用后台，重启后生效。新装已默认启用。
- 新装默认给主 Agent 和支援 Agent 开启 `read`、`write`、`edit`、`exec`。动态子 Agent 跟随主 Agent。文件和命令以服务账号的系统权限运行，工作目录不构成沙箱。修改 `tools.enabled` 可按需开启其中几项，设为 `[]` 可全部关闭。
- 截图识别及录音感知默认关闭。联网搜索和网页读取由 [DDGS](https://github.com/deedy5/ddgs) 提供，默认启用。搜索词会发送给搜索引擎，网页由后端直接访问。可通过 `tools.web.enabled` 关闭或用 `tools.web.timeout` 调整默认 45 秒的超时。

主 Agent 与子 Agent 共用 `tools.cwd` 下的 `workspaces/<账号>/main/`，支援 Agent 使用 `workspaces/<账号>/support/`。感知和记忆 Agent 沿用现有记忆工作区。默认目录、工具权限和文件交接方式见[运行工作目录](docs/agent-architecture.md#运行工作目录)。

`tools.web.search_backend` 默认为 `"default"`，使用多个搜索源。支援 Agent 在默认搜索超时、失败或没有可用结果时，会用同一组公开关键词改查 Yandex。若设为 `"yandex"`，所有 Agent 仅通过 DDGS 内置的 Yandex 引擎搜索。

### 让 Purin 主动跟进生活与学习

配置了长期记忆目录的账号默认开启支援 Agent，允许通过主 Agent 主动联系。支援 Agent 默认按服务时区每天 08:00 和 20:00 唤醒，可通过 `events.support_agent.wake_times` 调整。日程到期和新工具回执也可唤醒支援 Agent。支援任务不设模型轮数上限，持续调用会消耗模型额度。已有实例请检查「模型密钥」中的支援 Agent 密钥。可在配置中设置 `events.support_agent.enabled` 为 `false` 关闭，详见[唤醒方式与权限](docs/agent-architecture.md#唤醒方式与权限)。

例如，你在聊天里提过 ESP32 烧录一直失败，最近又多次查看相关资料。主 Agent、感知 Agent 和支援 Agent 都能用 `event_query` 查当前账号的交流、获准感知、通知和导入记录。支援 Agent 可以跨设备和会话核对已经试过的办法。开启联网后，它可以查阅文档，把排查步骤和来源放进「为你」。如果问题还没解决，它可以把下一步写进支援计划，安排一次、每天或每周指定日的复查。两个 Agent 都能通过日程表给自己或对方安排工作。在「调度中心」查看日程和投递内容，在「Agent 记忆 → 支援工作」查看计划和自建资料，在「Agent 运行」查看执行记录。

## 运行与升级

- **记忆工作区升级**。请先备份完整记忆目录和事件库。首次启动时，系统把旧动态和日记迁入感知工作区，保留文件内容和原有日记层级。遇到重名会另存迁入的文件。支援工作区的已有文件会原位保留。详见[分工、迁移与恢复](docs/agent-architecture.md#已有记忆如何迁移)。

- **实例配置**。备份 `settings.json`、反向代理配置和实例私有目录，妥善保护其中的凭据。更换域名时请同步更新代理配置和 `setup.public_url`，设备邀请使用该地址。
- **升级前备份**。停止服务后备份事件数据库及其同名 WAL 文件、记忆目录和附件目录。「为你」资料附件保存在数据库旁的 `<数据库文件名>.material-files/` 中，请与数据库一同备份和恢复。启动时，Purin 在一个事务中将 SQLite v55 至 v72 升级到 v73，保留已有 Agent 运行记录和定时任务。「为你」会迁移原先可见的资料及其阅读、归档状态。v65 移除旧内部任务和任务偏好，保留已有的支援计划、跟进卡片及通讯记录。v66 将支援定时复查合并到日程表，旧规则保留暂停或停用状态。v67 停用未送达的旧支援消息，保留历史记录和日程。回退旧版程序时需同时恢复升级前的数据库备份。
- **长会话恢复**。启用 `context.enabled` 后，主 Agent 使用已校验的摘要和近期原文恢复上下文。重启后首次恢复、其他连接修改数据库或摘要校验失败时会重新读取完整历史。历史查询和审计仍保留全部原文。自定义上下文变换与自定义组装器继续使用完整历史。
- **运行检查**。`GET /health` 用于确认 HTTP 服务存活。开启管理后台并登录后，可访问 `GET /admin/health` 查看调度器租约、记忆、感知和支援任务的运行状态、活跃运行数、排队任务数及待设备确认的回复数。排队数包含等待搭载的通知。后台任务正在退避重试或有失败状态待写回时返回 `degraded`，调度器不可用时返回 HTTP 503。此接口不会主动请求模型。

---

* **`交♂交流群`** · Q群（反馈与交流） 10473741二八

<div align="center">
  <sub>Built with care · 让 AI 像一位熟识多年的老友与执事，安静而笃定地陪伴在侧。</sub>
</div>
