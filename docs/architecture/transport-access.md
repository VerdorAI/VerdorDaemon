# 接入与宿主机控制层

## 职责与入口

承担宿主机目录与配置治理（`internal/config`）、多监听器 gRPC 接入与认证（`internal/transport`）、进程组级子进程监管（`internal/supervisor`）以及用户/会话级 PTY 后台任务管理（`internal/background`）。主要入口为 `config.NewManager`、`transport.NewUDSPlugin` / `transport.NewDirectTLSPlugin` / `transport.NewDirectTLSGRPCServer` / `transport.DiscoverDirectEndpoints`、`supervisor.NewProcessSupervisor` 与 `background.NewBackgroundManager`；运行期热启停由 `internal/app` 的 `DirectTLSController` 与 `hubRelayController` 协同编排。

## 依赖与数据流

- 允许依赖方向：`internal/config`、`internal/transport` → `internal/contracts`、`gen/verdor/core/v1`；`internal/supervisor` 仅依赖 Go 标准库；`internal/background` → `internal/contracts`、`internal/supervisor`、`internal/rpcerr`、`internal/redact`、`gen/verdor/core/v1`（严禁依赖 `internal/daemon`、`internal/storage`、`internal/automation`）。
- 禁止反向依赖：上述四包均不得引入 `internal/app` 或 `internal/daemon`。`internal/transport/endpoints.go` 保持纯无状态网卡分类与源 IP 判定，15s 网卡变更巡检、`NoticeBus` 通知分发及向在线 `HubConnector` 推送 `endpoints_updated` 全部归口 `internal/app/direct_tls_ctrl.go`。
- 数据流：外部客户端请求 → `transport`（UDS 原子监听器或 `OriginFilterListener` + TLS 1.3 + `DirectAuthUnaryInterceptor`/`DirectAuthStreamInterceptor`）→ `Services`（`internal/daemon`、`config`、`workspace`、`background`、`preview` 实现）→ 受管子进程统一落入 `supervisor.ProcessSupervisor` 进程组追踪。

## 边界约束

- **目录权限与符号链接红线**：`~/.verdor/daemon/` 及 `hosts/<hosthash>`、`state`、`logs` 强制 `0700`，敏感文件（`identity.json`、`auth.json`、`direct-key.pem`、`direct_state.json`）强制 `0600` 且拒绝符号链接，遇越权配置直接返回 `contracts.ErrConfigInvalid` 而非静默覆盖；违反可在 `internal/config/paths_host_tls_test.go` 检出。
- **UDS 路径 100 字节上限与原子接管**：`ValidateSocketPath` / `ValidateUnixSocketPath` 要求套接字路径及其临时接管路径（`<socket>.tmp.<pid>` 或 `.p<8hex>.s`）严格 `< 100` UTF-8 字节；`ListenAtomicUDS` 仅在 500ms 拨号探活确认原端点失效后执行临时绑定与 `os.Rename` 替换；违反可在 `internal/transport/transport_test.go` 检出。
- **配置 `snake_case` 与凭据安全**：`settings.json`、`models.json`、`auth.json` 严格拒绝 `camelCase` 键名（透传白名单字段除外），仅允许 `${ENV_VAR}` 展开并禁用 `!command` 外壳命令凭据；`auth.json` 中 `direct.client_tokens[]` 仅保存 `SHA-256` 哈希与脱敏前缀，严禁落盘明文 `vdir_` 令牌；违反可在 `internal/config/store_validation_test.go` 检出。
- **Direct TLS 1.3、握手前公网源 IP 守卫与结构化 `DirectAuthValidator`**：`ListenDirectTLSWithFilter` 强制最低 TLS 1.3 与 `"h2"` ALPN，并在 `tls.NewListener` 之前叠加 `OriginFilterListener`，默认（`allow_public_wan=false`）在 TLS 握手前即刻关闭非私网/非 Tailscale/非回环公网源连接；`DirectAuthValidator` 先解析 `Authorization: Bearer` 头（消除零配新机早退死锁），对 `vpair_` 仅在 Unary `NodeService.IssueDirectCredential` 放行并配合 CAS 单次核销，对 `vdir_` 常量时间比对哈希并向 `ctx` 注入 `AuthenticatedDirectCredential` 防跨槽续期越权，同时兼容存量静态 `direct.bearer_token`。
- **DirectTLSController 启动解耦与按需热启停**：`DirectTLSController` 彻底脱离 `publisherRequires`，绑定失败仅记录结构化告警并降级 Relay-only，绝不阻塞本机 UDS 与 `endpoint.json` 发布；纯本机无 Hub 且未显式启用 `direct.enabled` 时不开启 TCP 监听，仅在有 Hub 绑定、显式启用或 `CreateDirectPairLink` 触发时按需绑定并持久化高位端口至 `direct_state.json`。
- **跨代际进程树防误杀与视口仲裁**：`supervisor` 持久化 `managed-procs.json` 并在 `ReapOrphans` 时校验平台启动时间戳防 PID 复用误杀；`background` 对多客户端终端尺寸调整采用显式 `ClaimViewport` 视口仲裁；违反可在 `internal/supervisor/supervisor_test.go` 与 `internal/background/manager_test.go` 检出。

## 验证

- 执行 `go test ./internal/config/... ./internal/transport/... ./internal/supervisor/... ./internal/background/...`，预期全部通过。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [config 知识索引](../../internal/config/INITDEEP.md)
