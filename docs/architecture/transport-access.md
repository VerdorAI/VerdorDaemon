# 接入与宿主机控制层

## 职责与入口

承担宿主机目录/多账号配置治理与 `ConfigService`（`internal/config`：`Manager` / `ConfigServiceHandler`）、跨平台本机端点/Direct TLS 1.3/`VerdorHub` 零知识中继与独立通用 Webhook 监听（`internal/transport`：`Services` / `NewUDSPlugin` / `NewDirectTLSGRPCServer` / `HubConnector` / `ConnectHTTP1Handler` / `WebhookServerController`）、进程组级子进程监管（`internal/supervisor`：`ProcessSupervisor`）、多态后台 PTY/ACP 受管终端与滚存日志库（`internal/background`：`BackgroundManager` / `TaskLogStore`）、Browser Use 双向控制枢纽与受控 Cookie 存储（`internal/browser`：`ClientBridgeHub` / `Manager`）、本机单窗口 Computer Use 仲裁中枢（`internal/computer`：`BridgeHub`）以及纯 Go 持久化自动化调度与触发器（`internal/automation`：`Service` / `DurableSource` / `Executor` / `GitTriggerWatcher` / `WebhookHandler`）。运行期按需热启停由 `internal/app` 的 `DirectTLSController`、`hubRelayController` 与 `automation_wiring.go` 协同编排。

## 依赖与数据流

- 允许依赖方向（经 `go list` 实测验证）：
  - `internal/supervisor` → **零内部依赖**（仅 Go 标准库与 `golang.org/x/sys`）；
  - `internal/config` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`、`internal/modelcatalog`、`internal/redact`、`internal/rpcerr`、`internal/utility`；
  - `internal/transport` → `gen/verdor/core/v1`、`internal/contracts`、`internal/rpcerr`、`internal/utility`（及 `bamboo-base`、`coder/websocket`、`flynn/noise`、`hashicorp/yamux`、`go-winio`）；
  - `internal/background` → `gen/verdor/core/v1`、`internal/contracts`、`internal/redact`、`internal/rpcerr`、`internal/supervisor`（及 `charmbracelet/x/xpty`）；
  - `internal/browser` → `gen/verdor/core/v1`、`internal/contracts`；
  - `internal/computer` → `gen/verdor/core/v1`、`internal/contracts`；
  - `internal/automation` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`（及 `bamboo-base-go/plugins/scheduler/v2`、`fsnotify`）。
- 禁止反向依赖：全层七个包均严禁引入 `internal/app`、`internal/daemon` 或 `internal/storage`；`internal/background` 严禁依赖 `internal/automation`；`internal/automation` 严禁依赖 `internal/transport` 或 `internal/workspace`；`internal/transport/endpoints.go` 保持纯无状态网卡分类，15s 巡检与广播归口 `internal/app/direct_tls_ctrl.go`。
- 数据流：
  - 客户端接入：本机端（Unix UDS / Windows Named Pipe + C3 内核校验）、局域网/Tailscale 直连（`OriginFilterListener` + TLS 1.3 + `DirectAuthValidator`）或 `VerdorHub` 中继（WSS → `NoiseNKResponderConn` → `yamux` → 首字节嗅探分流 HTTP/2 gRPC 与纯标准库 `ConnectHTTP1Handler`）→ `RequestOrigin` + `rpcerr` + `Recovery` 拦截器 → 13 项公共 `verdor.core.v1` 服务（`ComputerService` 仅挂本机端点）；
  - 宿主机执行与触发：受管进程与多态终端落入 `supervisor` + `background`（4 MiB 滚存日志）；自动化由时间调度、`GitTriggerWatcher` 或独立 `WebhookServerController` 写入 `DurableSource` → `Executor` 非阻塞受理 → 回合结算异步落定；Browser/Computer 分别经 `ClientBridgeHub` 与本机独占 `BridgeHub` 双向受控执行。

## 边界约束

- **目录权限、多账号隔离与拒软链红线**：`~/.verdor/daemon/`、`hosts/<hosthash>`、`state`、`logs` 与外部智能体多账号目录 `harness-accounts/<provider>/<account>` 强制 `0700`，敏感文件（`identity.json`、`auth.json`、`direct-key.pem`、`direct_state.json`、`automation-secrets.json`、`cookies.json`）强制 `0600`（Windows 施加受保护 NTFS DACL）且全链路拒绝符号链接与 Reparse Point；越权直接返回 `contracts.ErrConfigInvalid`；违反可在 `internal/config/paths_host_tls_test.go`、`store_harness_accounts_test.go` 检出。
- **配置 `snake_case`、凭据哈希与本地更新开关**：`settings.json`、`models.json`、`auth.json` 拒绝 `camelCase`（透传白名单除外），仅允许 `${ENV_VAR}` 展开并禁用 `!command`；`auth.json` 中 `direct.client_tokens[]` 仅保存 SHA-256 哈希与脱敏前缀，严禁明文落盘 `vdir_`；`update.allow_remote_update` 默认 `false` 且仅能宿主机本地编辑，远端 RPC 无权修改；违反可在 `internal/config/store_validation_test.go`、`direct_stage1b_test.go` 检出。
- **UDS 100 字节上限与本机独占 `ComputerService`**：Unix 套接字及其临时接管路径（`.p<8hex>.s`）严格 `< 100` UTF-8 字节，500ms 探活失效后经 `os.Rename` 原子接管且关闭时校验设备号/inode 防误删；`ComputerService` 严禁加入 `transport.Services` 或 `RegisterAllServices`，仅经 `UDSPluginConfig.LocalComputer` 挂载于带 C3 内核 PID/UID/图形会话/锁屏校验的本机端点；违反可在 `internal/transport/transport_test.go`、`local_peer_creds_test.go` 检出。
- **Direct TLS 握手前公网拦截、非阻塞热启停与 Hub 止连**：`ListenDirectTLSWithFilter` 强制 TLS 1.3 + `"h2"` ALPN 并在握手前叠加 `OriginFilterListener`（`allow_public_wan=false` 即刻关闭非私网/非 Tailscale/非回环连接）；`DirectAuthValidator` 对 `vpair_` 仅在 Unary `IssueDirectCredential` 放行并 CAS 单次核销，对 `vdir_` 常量时间比对哈希并注入 `AuthenticatedDirectCredential`；`DirectTLSController` 与 `hubRelayController` 均脱离 `publisherRequires`，任一失败绝不阻塞本机 UDS 启动；`HubConnector` 收到 HTTP `401`/`403` 或 `revoke_notice` 永久进入 `HubStateRevoked`；违反可在 `internal/transport/direct_origin_endpoints_test.go`、`hub_relay_test.go`、`bug_0184_relay_stability_test.go` 与 `internal/app/direct_tls_ctrl_test.go` 检出。
- **跨代际进程树防误杀与后台三层只读门禁**：`supervisor` 持久化 `managed-procs.json` 并在 `ReapOrphans` 时校验平台启动时间戳防 PID 复用误杀；`background` 滚存日志库按单任务 4 MiB（截留 3 MiB）/ 单会话 24 MiB / 全节点 256 MiB LRU 治理且经 `StreamSanitizer` 脱敏保持内存/磁盘偏移 1:1 对齐；ACP 受管终端走非交互 `os.Pipe` 与 10s 晋升门禁，且与外部观测任务统一受 `ComputeTaskCapabilities` 三层只读硬门禁拦截 `WritePtyInput`/`ClaimViewport`/`ResizePty`；多端交互 PTY 调尺强制 `ClaimViewport` 视口仲裁；`KillBySession` 仅杀 `TASK_SCOPE_SESSION` 不伤工作区终端；违反可在 `internal/supervisor/supervisor_test.go`、`internal/background/log_store_test.go`、`readonly_and_managed_test.go`、`manager_test.go` 检出。
- **Browser Use 单写协程无损交接与受控 Cookie 边界**：`ClientBridgeHub` 每条双向流独占单写协程 + 64 槽队列，支持高代次 `connectionGeneration` 无损交接且已有 `tab_id` 精确路由绝不跨端回落，开关关闭或断线即时 Fail-Fast 撤权；仅在 `allow_internal_cookies=true` 时同步并按精确主机返回未过期 Cookie，关闭立即清空 `cookies.json` 与鉴权预览缓存；违反可在 `internal/browser/bridge_hub_handoff_test.go`、`bridge_hub_test.go`、`browser_test.go` 检出。
- **Computer Use 单窗口 C1/C2/C3/C5 安全租约**：仅接受本机可信桌面端（C3，锁屏即拒），宿主机全局单窗口单占用且租约不可延期（120s 闲置 / 10m 硬上限 / 6s 心跳），`revokeCh`/`cancelCh` 优先于普通指令队列；默认要求 `firstObserveRequired`，30s 预检票据经 `ComputeSubmitTurnDigest` 绑定提交载荷防篡改，观察数据入会话前经 C5 脱敏；违反可在 `internal/computer/hub_test.go`、`elevation_test.go` 检出。
- **自动化非阻塞执行、零 Hook Git 与控制面物理隔离 Webhook**：`Executor.ExecuteFire` 仅完成预检与受理即返回，终态由 `OnSessionTurnSettled` 异步收敛；`GitTriggerWatcher` 纯 Go 只读解析 `.git`/`commondir`/`refs/heads/`/`packed-refs`，绝不写 `.git/hooks` 或派生 `git` 子进程；`WebhookServerController` 与 `verdor.core.v1` 控制面端口物理隔离，默认关闭且仅服务 `POST /webhooks/v1/automations/{schedule_id}`（64 KiB、±300s、令牌桶、常量时间 HMAC-SHA256、先落库再 202 ACK），`vwh_*` 明文密钥仅存 `0600` `automation-secrets.json` 绝不入 SQLite；违反可在 `internal/automation/executor_test.go`、`git_trigger_test.go`、`webhook_trigger_test.go` 与 `internal/transport/webhook_server_test.go` 检出。

## 验证

- 执行 `go test ./internal/config/... ./internal/transport/... ./internal/supervisor/... ./internal/background/... ./internal/browser/... ./internal/computer/... ./internal/automation/...`，预期全部通过。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [config 知识索引](../../internal/config/INITDEEP.md)
- [transport 知识索引](../../internal/transport/INITDEEP.md)
- [supervisor 知识索引](../../internal/supervisor/INITDEEP.md)
- [background 知识索引](../../internal/background/INITDEEP.md)
- [browser 知识索引](../../internal/browser/INITDEEP.md)
- [computer 知识索引](../../internal/computer/INITDEEP.md)
- [automation 知识索引](../../internal/automation/INITDEEP.md)
