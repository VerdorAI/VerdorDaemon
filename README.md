<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-light.png" />
  <img alt="VerdorDaemon · 幽篁守护内核" src="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-light.png" width="100%" />
</picture>

<h1>VerdorDaemon</h1>

<p>
  <strong>幽篁（Verdor）的纯 Go 零 CGO 单二进制守护内核与多智能体执行引擎</strong><br />
  本地优先（Local-First）· 多引擎统一调度 · 虚拟项目空间 · 五档加密传输 · 多运行时插件宿主
</p>

<p>
  <strong>简体中文</strong> · <a href="./README.en.md">English</a>
</p>

<p>
  <a href="https://github.com/VerdorAI/VerdorDaemon/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/VerdorAI/VerdorDaemon/ci.yml?branch=master&style=flat-square&label=CI" alt="CI Status" /></a>
  <a href="https://github.com/VerdorAI/VerdorDaemon/releases"><img src="https://img.shields.io/github/v/release/VerdorAI/VerdorDaemon?include_prereleases&style=flat-square&color=2B5B84" alt="Release" /></a>
  <img src="https://img.shields.io/badge/Go-1.26%20(CGO__ENABLED%3D0)-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26" />
  <a href="https://ghcr.io/verdorai/verdor-daemon"><img src="https://img.shields.io/badge/Container-GHCR-3B4252?style=flat-square&logo=docker&logoColor=white" alt="GHCR Image" /></a>
  <a href="https://github.com/VerdorAI/.github/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-MIT-4A6B5D?style=flat-square" alt="MIT License" /></a>
</p>

<p>
  <a href="#核心特性">核心特性</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#命令行参考">命令行参考</a> ·
  <a href="#本地开发与校验">本地开发</a> ·
  <a href="#幽篁生态">幽篁生态</a>
</p>

</div>

---

## 简介

**VerdorDaemon**（二进制名 `verdor`）是 **幽篁（Verdor，`verdor.dev`）** 体系部署在个人电脑或远程开发机上的常驻守护内核。它以纯 Go 1.26、零 CGO 单二进制形态运行，统一承接 `VerdorDesktop`（含纯 Web SPA）、`VerdorCLI` 与 `VerdorMobile` 的 `verdor.core.v1` gRPC 请求，将对话持久化、多智能体引擎调度、代码工作区隔离、交互式终端、聚合 MCP 网关与开放插件执行全部留在你的本地宿主机。

---

## 核心特性

- **多会话 Actor 与单写者 SQLite WAL**：内置 `DaemonCorePool` 与单会话串行 `SessionActor`，通过单连接 SQLite WAL 持久化消息、事件序号与 `PendingApproval`；跨端并发审批严格执行 **先决胜出（First-Decision-Wins）**，支持断线 `STREAM_GAP` 自动快照续传。
- **多执行引擎（`AgentHarness`）统一编排**：
  - 内置 **Bamboo** 引擎与轻量无污染平台 AI 能力（自动标题、摘要、模型上下文目录 `models.dev` 匹配）；
  - 原生适配 **Claude Code**（双向 `stream-json`）、**OpenAI Codex**（`app-server` JSON-RPC 2.0）、**Pi Coding Agent**（`pi --mode rpc`）、**Antigravity** 及主流 **ACP（Agent Client Protocol）** 智能体；
  - 支持懒唤醒、闲置休眠淘汰、ACP 按桶进程复用池以及运行中 `Steer` / `FollowUp` 介入与无损回退。
- **五档安全传输与零知识中继**：依次支持本机 UDS（严格 `< 100` UTF-8 字节）、Tailscale Direct TLS 1.3、SSH UDS 隧道、`frp` Direct TLS 与 **`VerdorHub` 零知识中继**（基于 Noise `NK` + `yamux` 端到端加密，并内建 Connect HTTP/1.1 JSON Bridge 供纯 Web 客户端直连）。
- **虚拟项目空间（`p/<hash>/`）与零重启 Worktree 热切**：基于用户登记的「设置项目库」白名单在 `~/.verdor/daemon/p/<hash>/` 构建软链/NTFS Junction 沙盒，支持 0 挂载直聊、多仓热挂载、受审批工具 `request_project_mount`、`os.OpenRoot` 路径防逃逸与单层 `SubSession` 作用域仲裁。
- **聚合 MCP 网关与动态 Skill 投射**：内嵌 `127.0.0.1:0` MCP 聚合网关（每会话 32 字节 Bearer Token 鉴权），按需向投影目录软链投射 Skill（零污染原始代码仓库）。
- **多运行时开放插件宿主**：统一承载 `go-grpc-plugins`（独立子进程）、`wazero`（纯 Go WASM 沙箱）、`mcp` 与随单二进制 `embed.FS` 打包的 `builtin` 内置插件（默认关闭、按需开启，含 `verdor-github`），支持随仓插件 `manifest_hash` 默认拒绝信任审批及外部 Codex / Claude 插件导入。
- **产物（Artifact）CAS 与受管后台 PTY**：SHA-256 内容寻址产物版本存储与跨版本评论重锚；用户交互 PTY 与会话后台 PTY（环形缓冲 + 多端 `ClaimViewport` 视口仲裁），全量外部子进程纳入 Unix PGID / Windows Job Object 进程树监管，杜绝孤儿进程。
- **Ed25519 验签自更新与宿主机安全基线**：纯标准库多源下载与 SHA-256 + Ed25519 原子二进制替换；私有目录强制 `0700`、敏感文件 `0600`、全局拒绝符号链接，链接预览内置四重 SSRF 防护。

---

## 系统架构

```mermaid
flowchart TB
  Clients["客户端<br/>VerdorDesktop / VerdorCLI / VerdorMobile"]

  subgraph Ingress["传输与接入层 (internal/transport · internal/app)"]
    UDS["本机 UDS / Direct TLS 1.3"]
    Relay["VerdorHub Noise NK + yamux<br/>& Connect HTTP/1.1 Bridge"]
  end

  subgraph Runtime["核心运行时与持久化 (internal/daemon · internal/storage)"]
    Pool["DaemonCorePool & SessionActor<br/>ApprovalBroker · NoticeBus"]
    DB["单写者 SQLite WAL<br/>database.sqlite3"]
  end

  subgraph Capabilities["核心能力域"]
    Harness["多引擎路由 (internal/harness)<br/>Bamboo / Claude / Codex / Pi / ACP"]
    Project["虚拟项目与工作区<br/>p/hash · os.OpenRoot · Git Worktree"]
    MCP["聚合 MCP 网关 & 动态 Skill<br/>internal/mcpbridge · internal/skills"]
    Plugin["多运行时插件宿主<br/>gRPC / wazero WASM / MCP / Builtin"]
    Aux["产物 CAS · 后台 PTY · 进程树监管<br/>internal/artifact · background · supervisor"]
  end

  Clients --> UDS
  Clients --> Relay
  UDS --> Pool
  Relay --> Pool
  Pool --> DB
  Pool --> Harness
  Pool --> Project
  Pool --> MCP
  Pool --> Plugin
  Pool --> Aux
```

更多分层边界与跨模块不变量请参阅 [ARCHITECTURE.md](./ARCHITECTURE.md) 与 [INITDEEP.md](./INITDEEP.md)。

---

## 快速开始

### 方式一：一键安装原生二进制（推荐）

**macOS / Linux：**

```bash
curl -fsSL https://verdor.dev/install.sh | VERDOR_APP=daemon bash
```

**Windows (PowerShell)：**

```powershell
$env:VERDOR_APP="daemon"; irm https://verdor.dev/install.ps1 | iex
```

> 脚本默认将校验通过的原生二进制安装至 `~/.verdor/bin/verdor`（Windows 为 `%USERPROFILE%\.verdor\bin\verdor.exe`）。也可以从 [GitHub Releases](https://github.com/VerdorAI/VerdorDaemon/releases) 或 [verdor.dev/update](https://verdor.dev/update) 直接下载。

启动守护进程并查看节点身份指纹：

```bash
# 前台启动常驻守护进程
verdor daemon --foreground

# 查看节点身份与 8 位短指纹（XXXX-XXXX）
verdor identity
```

### 方式二：Docker Compose 部署（远程开发机 / 服务器）

仓库自带开箱即用的 [docker-compose.yml](./docker-compose.yml)，使用非特权用户（`10001:10001`）与只读安全选项运行官方多架构镜像：

```bash
# 1. 拉取并后台启动（默认镜像 ghcr.io/verdorai/verdor-daemon:latest）
docker compose up -d

# 2. 查看节点身份与 8 位短指纹
docker exec verdor-daemon verdor identity

# 3. 检查运行状态与健康诊断
docker exec verdor-daemon verdor ctl status --json
```

> 如需本地源码构建容器，可执行 `docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build`。

### 方式三：从源码编译

前置要求：**Go 1.26+**（无需 C 编译器，纯 Go 构建）：

```bash
git clone https://github.com/VerdorAI/VerdorDaemon.git
cd VerdorDaemon

CGO_ENABLED=0 go build -o ./bin/verdor ./cmd/verdor
./bin/verdor version
```

---

## 命令行参考

| 命令 | 说明 |
| --- | --- |
| `verdor daemon [--foreground] [--ephemeral] [--socket <path>]` | 启动常驻守护进程，或由客户端以 `--ephemeral` 隔离边车模式拉起 |
| `verdor once "<prompt>" [--harness <kind>] [--workspace <dir>] [--model <provider/id>]` | 单轮非交互执行，适合脚本调用与问题复现 |
| `verdor identity [--json]` | 输出当前宿主机节点 ID、公钥与 8 位 TOFU 短指纹 |
| `verdor ctl <status\|stop\|restart\|doctor\|harnesses\|identity> [--json]` | 控制与巡检本地守护实例、探测已安装执行引擎与诊断环境 |
| `verdor mcp-bridge [--session <id>]` | 作为外部 Harness 的内嵌聚合 MCP 桥接入口运行 |
| `verdor update [--check] [--channel stable\|beta\|nightly] [--restart]` | 检查并执行 SHA-256 + Ed25519 验签自更新 |
| `verdor version` | 输出版本与构建信息 |

> 支持通过 `--home <dir>` 或 `--verdor-home <dir>`（或环境变量 `VERDOR_HOME`）实现开发/测试运行时完全隔离。

---

## 目录结构

```text
VerdorDaemon/
├── cmd/verdor/          # 单二进制 CLI 入口
├── proto/               # verdor.core.v1 与 verdor.plugin.v1 协议唯一真源
├── gen/                 # buf generate 生成代码（严禁手改）
├── pkg/pluginsdk/       # 外部 go-grpc-plugins 自包含 SDK（零 internal/* 依赖）
├── plugins/             # 随单二进制内置的官方插件仓（含 verdor-github 与合规测试）
├── examples/plugins/    # 参考插件示例（gRPC / WASM）
├── internal/
│   ├── app/             # 运行时装配、CLI 分发、HostLock 与锁接力重启
│   ├── daemon/          # DaemonCorePool、SessionActor、ApprovalBroker 与 gRPC 服务
│   ├── storage/         # 单连接 SQLite WAL 持久化与版本化迁移
│   ├── transport/       # UDS、Direct TLS 1.3 与 VerdorHub Noise NK/yamux/Connect 桥接
│   ├── harness/         # 多引擎策略路由（Bamboo / Claude / Codex / Pi / Antigravity / ACP）
│   ├── project/         # 虚拟项目空间 p/<hash>/、原子挂载与 ScopeArbiter
│   ├── workspace/       # 文件预览、Git 缓存/Worktree 与目录监听
│   ├── artifact/        # 产物 SHA-256 CAS 存储、Diff 与统一评论重锚
│   ├── mcpbridge/       # 聚合 MCP 网关与外部 MCP 复用池
│   ├── plugin/          # 多运行时插件宿主、凭据存储与外部插件导入器
│   ├── skills/          # 动态 Skill 发现与软链投射
│   ├── background/      # 交互 PTY 与会话后台 PTY 托管
│   ├── supervisor/      # Unix PGID / Windows Job Object 进程树监管
│   ├── preview/         # 四重 SSRF 防护链接预览与图片代理
│   ├── updater/         # 纯标准库多源验签自更新
│   ├── config/          # ~/.verdor/daemon/ 配置布局、权限守卫与 ConfigService
│   └── contracts/       # 纯领域契约与哨兵错误
├── Dockerfile           # 多架构 Alpine 非特权容器构建
└── docker-compose.yml   # 容器化编排模板
```

---

## 本地开发与校验

```bash
# 运行全仓单元测试与集成测试
go test ./...

# 静态代码检查
go vet ./...

# 纯 Go 零 CGO 单二进制构建验证
CGO_ENABLED=0 go build ./cmd/verdor

# 修改 proto/ 后重新生成 gen/（需安装 buf，变更后须同步至 VerdorCLI 与 VerdorDesktop）
buf generate proto
```

**开发红线**：
- 严禁手工修改 `gen/` 目录下的自动生成文件；
- `internal/contracts` 保持纯契约边界，`pkg/pluginsdk` 与 `plugins/` 严禁引入 `internal/*`；
- 坚守 `CGO_ENABLED=0` 纯 Go 基线，变更依赖库须遵循 [VerdorDaemon 依赖库登记规范](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0010-stack-daemon-library-registry.md)。

---

## 幽篁生态

| 项目 | 说明 |
| --- | --- |
| **[VerdorDesktop](https://github.com/VerdorAI/VerdorDesktop)** | Electron 45 + React 19 桌面端与纯 Web SPA 工作台 |
| **[VerdorCLI](https://github.com/VerdorAI/VerdorCLI)** | Rust 命令行、REPL 与全屏 TUI 终端客户端 |
| **[VerdorHub](https://github.com/VerdorAI/VerdorHub)** | 可选自托管的零知识加密中继与账号节点中心 |
| **[VerdorPlugins](https://github.com/VerdorAI/VerdorPlugins)** | 官方插件市场、参考实现与社区插件注册表 |
| **[VerdorIndex](https://github.com/VerdorAI/VerdorIndex)** | `verdor.dev` 官方门户、安装脚本与五端更新中心 |
| **[VerdorDocument](https://github.com/VerdorAI/VerdorDocument)** | 中央工程文档、架构设计、规范与设计系统 |

---

## 参与贡献、安全与协议

- **贡献指南与行为准则**：请查阅 [CONTRIBUTING.md](https://github.com/VerdorAI/.github/blob/main/CONTRIBUTING.md) 与 [CODE_OF_CONDUCT.md](https://github.com/VerdorAI/.github/blob/main/CODE_OF_CONDUCT.md)。
- **安全漏洞上报**：请勿在公开 Issue 披露未修复的安全问题，详见 [SECURITY.md](https://github.com/VerdorAI/.github/blob/main/SECURITY.md)。
- **开发文档索引**：深入子系统实现请参阅 [INITDEEP.md](./INITDEEP.md)、[ARCHITECTURE.md](./ARCHITECTURE.md) 与 [AGENTS.md](./AGENTS.md)。
- **开源协议**：本项目遵循 [MIT License](https://github.com/VerdorAI/.github/blob/main/LICENSE)。
