# 安全策略（Security Policy）

**简体中文** · [English](./SECURITY.en.md)

**幽篁（Verdor）守护内核（VerdorDaemon）** 遵循 **Local-First（本地优先）**、**Default-Deny（默认拒绝）** 与 **最小权限边界** 基线，所有敏感凭据、代码工作区、外部执行引擎与插件沙箱均在用户本地宿主机受控运行。

## 核心安全底线

1. **宿主机目录权限与防符号链接逃逸**：
   - `~/.verdor/daemon/`、`hosts/<hosthash>/`、`state/`、`logs/`、`artifacts/` 与任务日志目录强制 `0700` 权限；
   - 敏感文件（`identity.json`、`auth.json`、`direct-key.pem`、`direct_state.json`、`database.sqlite3` 及伴生 `-wal`/`-shm`、`automation-secrets.json`、插件 `secrets.json` 等）强制 `0600` 权限（Windows 施加当前用户 + `SYSTEM` + `Administrators` 受保护 NTFS DACL）；
   - 全局拒绝符号链接与 Windows Reparse Point，核心文件读写与 Skill/产物/日志访问通过 Go `os.OpenRoot` 防路径穿越，越权一律显式拒绝而绝不静默掩盖。
2. **传输隔离、UDS 约束与端到端加密**：
   - 本机 UDS 路径及其临时接管路径严格 `< 100` UTF-8 字节；Windows Named Pipe 强制绑定当前用户 SID SDDL；
   - Direct TLS 强制最低 TLS 1.3 + `"h2"` ALPN、证书 SHA-256 指纹钉扎与握手前非私网/非 Tailscale 公网源 IP 阻断（`allow_public_wan` 默认 `false`）；客户端令牌仅在 `auth.json` 落盘 SHA-256 哈希，不存明文 `vdir_`；
   - `VerdorHub` 中继采用端到端 Noise `NK`（`Noise_NK_25519_ChaChaPoly_SHA256`）+ `yamux` 零知识加密，中继节点无法解密业务负载；
   - `ComputerService` 物理隔离于本机端点并强制操作系统内核对端凭据与图形会话校验（C3），严禁暴露至 Direct TLS 或 Hub Relay；自动化通用 Webhook 监听独立于 `verdor.core.v1` 控制面，强制常量时间 HMAC-SHA256 验签与防重放校验。
3. **插件 Default-Deny 沙箱与受控代理**：
   - 工作区插件与市场高权包遵循默认拒绝与 `manifest_hash` 锁定，清单或入口字节变动即自动失效重审；保留前缀（`verdor-*`、`core-*`、`builtin-*`、`system-*`）仅限内置官方通道；
   - 插件网络访问与凭据读取须声明 `host.http@v1` / `host.secret@v1` / `host.auth@v1`，经 `HostCallbackHub` 统一鉴权代理并隔离于 `<pluginDataDir>/secrets.json`，严禁接触宿主机 `auth.json`；
   - 链接预览与插件 HTTP 代理默认零豁免启用四重 SSRF 防护与拨号前 DNS 重查，阻断私网/回环/CGNAT 与 DNS 重绑定攻击。
4. **纯 Go 零 CGO 与签名校验基线**：
   - 全仓保持 `CGO_ENABLED=0` 纯 Go 构建与 `tetratelabs/wazero` 进程内纯 Go WASM 沙箱；
   - 自更新流水线与市场分发强制 SHA-256 + Ed25519 离线验签，远程触发自更新与托管安装默认关闭（`update.allow_remote_update = false`），仅允许宿主机本地配置开启。

## 如何负责任地报告安全漏洞

如果你在 `VerdorDaemon` 中发现权限绕过、路径穿越、符号链接逃逸、SSRF、沙箱逃逸、凭据泄漏、远程代码执行或加密传输缺陷，**请勿在公开 Issue 或 Pull Request 中披露利用细节**。

请通过以下私密渠道联系我们：

1. **GitHub Security Advisories（推荐）**：在 [VerdorDaemon Security 页面](https://github.com/VerdorAI/VerdorDaemon/security/advisories/new) 发起私密漏洞报告；
2. **安全响应邮箱**：发送详情至 <gm@x-lf.cn>（邮件主题建议以 `[VerdorDaemon Security]` 开头，并尽量附带影响版本、复现步骤与预期边界）。

我们将在 **72 小时内** 确认收到报告，核实后协同评估修复方案并同步发布安全更新与公告。
