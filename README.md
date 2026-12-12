<div align="center">

<img src="https://raw.githubusercontent.com/NEKOparapa/purin-desktop/main/public/app-icon.png" width="96" alt="Purin Logo" />

# Purin

**一个逐渐理解你的跨设备个人 AI 执事**

在对话时即时响应，在日常里静默观察与沉淀记忆，穿过电脑、手机与墨水屏陪伴你的每一天。

<p>
  <img src="https://img.shields.io/badge/Python-3.12+-18181B?style=flat-square&logo=python&logoColor=F97316" alt="Python 3.12+" />
  <img src="https://img.shields.io/badge/Runtime-Multi--Agent-18181B?style=flat-square" alt="Multi-Agent Runtime" />
  <img src="https://img.shields.io/badge/Memory-Local--First-18181B?style=flat-square" alt="Local-First Memory" />
  <img src="https://img.shields.io/badge/Ecosystem-Desktop%20%C2%B7%20Mobile%20%C2%B7%20E--Ink-EA580C?style=flat-square" alt="Ecosystem" />
</p>

<p>
  <b>🧠 Purin 核心大脑</b> ·
  <a href="https://github.com/NEKOparapa/purin-desktop">💻 Desktop 桌面端</a> ·
  <a href="https://github.com/NEKOparapa/purin-mobile">📱 Mobile 移动端</a> ·
  <a href="https://github.com/NEKOparapa/purin-esp32">📟 ESP32 墨水屏终端</a>
</p>

</div>

---

## ✨ 为什么是 Purin？

大多数 AI 助手只活在“你点开聊天框的那几分钟”里——关掉窗口，它便忘记了你刚才在忙什么、习惯怎样的节奏。**Purin** 以分层事件引擎与多角色协同架构为基础，让一位真正懂分寸的数字执事住进你的所有设备。

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>🧠 前后台协同的三重 Agent</h3>
      <p><b>主 Agent</b> 专注即时对话、日程安排与多端调度；<b>感知 Agent</b> 与 <b>记忆 Agent</b> 在后台静默梳理跨端动态、复盘每日轨迹，既有随叫随到的敏捷，也有深思熟虑的默契。</p>
    </td>
    <td width="50%" valign="top">
      <h3>📖 会随时间生长的长期记忆</h3>
      <p>拥有结构化的本地 Markdown 记忆区：角色约定、用户画像、每日共享黑板与定时记忆复盘有机协同，自动识别偏好与近期状态，越相处越懂你。</p>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>🌐 一脑多端的连续陪伴</h3>
      <p>电脑、手机与墨水屏共享同一段持久会话与同一份日程表。桌面上没聊完的话题，出门拿起手机自然接续；重要提醒按时精准投递到你身边的设备。</p>
    </td>
    <td width="50%" valign="top">
      <h3>🔌 设备即工具（Connectors & MCP）</h3>
      <p>每台配对设备都是执事延伸的触角。一句话即可跨端唤醒桌面上的本地 AI 编程助手、查询或操作手机日历与音乐、向墨水屏远程推送书稿与专注倒计时。</p>
    </td>
  </tr>
</table>

---

## 🧩 一脑多端，全场景生态

Purin 由核心引擎与三类原生终端共同组成，你可以从单台设备起步，随时按自己的生活方式扩展：

| 项目 | 角色定位 | 支持平台 | 获取与入口 |
| :--- | :--- | :--- | :--- |
| **Purin** | 核心异步 Agent 运行时、长期记忆库与可视化 Web 管理后台 | Python 3.12+（自托管） | **当前仓库** |
| **[Purin Desktop](https://github.com/NEKOparapa/purin-desktop)** | 驻留桌面边缘的小猫伴侣、多模态对话窗与本地 CLI AI 连接器 | Windows · macOS | [仓库主页](https://github.com/NEKOparapa/purin-desktop) · [下载安装包](https://github.com/NEKOparapa/purin-desktop/releases/latest) |
| **[Purin Mobile](https://github.com/NEKOparapa/purin-mobile)** | 随身对话窗口、iOS / Android 原生系统连接器与移动生活感知 | Android · iOS | [仓库主页](https://github.com/NEKOparapa/purin-mobile) · [下载 APK](https://github.com/NEKOparapa/purin-mobile/releases/latest) |
| **[Purin ESP32](https://github.com/NEKOparapa/purin-esp32)** | 安静不打扰的墨水屏阅读器、一键长时录音与桌面轻交互硬件终端 | ESP32-S3 · 3.97" E-Ink | [仓库主页](https://github.com/NEKOparapa/purin-esp32) |

---

## 🏗️ 运作架构一览

```mermaid
flowchart LR
    subgraph Devices["多端随身设备"]
        D1["💻 Purin Desktop<br/>桌面小猫 · 本地 AI 连接器"]
        D2["📱 Purin Mobile<br/>随身聊天 · 原生系统桥接"]
        D3["📟 Purin ESP32<br/>墨水屏阅读 · 长时录音"]
    end

    subgraph Layers["四层事件入口"]
        L1["💬 交流层"]
        L2["🔔 通知层"]
        L3["👁️ 感知层"]
        L4["🗂️ 记录层"]
    end

    subgraph Brain["Purin 协同核心"]
        A1["主 Agent & 子 Agent"]
        A2["感知 Agent"]
        A3["记忆 Agent"]
        M[("📚 角色 · 画像 · 笔记 · 日记")]
    end

    Devices <--> Layers
    L1 & L2 <--> A1
    L3 --> A2
    L4 --> A3
    A2 <--> M
    A3 <--> M
    A1 <--> M
```

### 核心细节体验

- **全景可视化 Web 管理面板**：内置现代管理后台，一屏完成二维码扫码配对、实时查看 Agent 架构拓扑与执行动画、回溯四层事件时间轴与审阅记忆档案。
- **开箱即用的丰富感知与工具**：支持语音转写、多图视觉理解、Office / PDF / EPUB 等多格式文档直传解析、联网搜索抓取，以及内置中国大陆法定节假日与调休推算的智能日程系统。
- **历史数字足迹平滑迁入**：支持将过往笔记、文档与记录批量导入记录层，自动过滤噪音并交由后台记忆 Agent 提炼归档，无需从零开始调教。
- **透明可控的本地优先存储**：事件脉络持久化于本地 SQLite，长期记忆以纯文本 Markdown 分目录保存，支持严格权限校验、审计日志与可选 Git 版本快照。

---

## 🚀 快速开始

Purin 采用 [uv](https://docs.astral.sh/uv/) 管理依赖，兼容 OpenAI Responses / Chat Completions 接口协议。

**1. 准备配置**

将示例配置复制为本地配置文件，并按需设置模型 API 密钥与管理后台口令环境变量（如 `PURIN_ADMIN_PASSWORD`）：

```bash
cp config/interfaces.example.json config/settings.json
```

联网搜索和网页读取由 [DDGS](https://github.com/deedy5/ddgs) 提供，无需 API Key。默认启用，单次调用超时 45 秒，可通过 `tools.web.enabled` 和 `tools.web.timeout` 调整。搜索词会发送给搜索引擎，网页由后端直接访问。

`tools.web.search_backend` 默认为 `"default"`，使用多个搜索源。若服务器无法访问这些搜索源，可设为 `"yandex"`，仅通过 DDGS 内置的 Yandex 引擎搜索。

**2. 安装依赖并启动核心服务**

```bash
uv sync --locked --extra openai --extra interfaces
uv run python -m purin --config config/settings.json
```

**3. 扫码配对你的第一台设备**

打开 Web 管理面板（`/admin`），在 **「设备」** 页面点击 **「添加设备」** 生成配对二维码或邀请链接，使用桌面端、手机端或墨水屏终端扫码/粘贴，即可开启同一段跨端对话。

## 运行与升级

- **升级前备份**。停止服务后备份事件数据库及其同名 WAL 文件、记忆目录和附件目录。启动时，Purin 在一个事务中将 SQLite v55 或 v56 逐级升级到 v57，为待确认的设备回复建立部分索引。旧版程序无法直接打开 v57 数据库，回退程序时需同时恢复升级前的备份。
- **长会话恢复**。启用 `context.enabled` 后，主 Agent 使用已校验的摘要和近期原文恢复上下文。重启后首次恢复、其他连接修改数据库或摘要校验失败时会重新读取完整历史。历史查询和审计仍保留全部原文。自定义上下文变换与自定义组装器继续使用完整历史。
- **运行检查**。`GET /health` 用于确认 HTTP 服务存活。开启管理后台并登录后，可访问 `GET /admin/health` 查看调度器租约、记忆和感知任务的运行状态、活跃运行数、排队任务数及待设备确认的回复数。排队数包含等待搭载的通知。后台任务正在退避重试或有失败状态待写回时返回 `degraded`，调度器不可用时返回 HTTP 503。此接口不会主动请求模型。

---

<div align="center">
  <sub>Built with care · 让 AI 像一位熟识多年的老友与执事，安静而笃定地陪伴在侧。</sub>
</div>
