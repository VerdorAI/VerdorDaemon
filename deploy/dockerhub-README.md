# VerdorDaemon (幽篁守护内核)

`VerdorDaemon`（`verdor`）是幽篁（Verdor）体系的纯 Go 零 CGO 常驻守护进程与 Agentic 执行引擎，提供多会话 Actor、`verdor.core.v1` gRPC、SQLite WAL 存储、Git Worktree 虚拟项目空间、聚合 MCP 网关与 `VerdorHub` 零知识中继接入能力。

- **官方主页**：https://verdor.dev
- **源码仓库**：https://github.com/VerdorAI/VerdorDaemon
- **多架构支持**：`linux/amd64`、`linux/arm64`

## 快速启动

### 拉取镜像

```bash
# GHCR（主开源源）
docker pull ghcr.io/verdorai/verdor-daemon:latest

# 或从 Docker Hub 拉取（替换为实际发布命名空间）
docker pull <namespace>/verdor-daemon:latest
```

### 使用 Docker Run 启动

```bash
docker run -d \
  --name verdor-daemon \
  --hostname verdor-daemon \
  --restart unless-stopped \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  -v verdor_daemon_home:/home/verdor/.verdor \
  -v /path/to/projects:/workspace \
  ghcr.io/verdorai/verdor-daemon:latest
```

查看运行状态与宿主机 8 位短指纹（`XXXX-XXXX`）：

```bash
docker exec verdor-daemon verdor ctl status
docker exec verdor-daemon verdor identity
```

## 容器部署注意事项

1. **务必固定 `--hostname`（或 Compose `hostname:`）**：Alpine 基础镜像无 `/etc/machine-id`，`VerdorDaemon` 会回退使用 `hostname` 计算 `hostHash`；固定主机名可保证容器升级或重建后 `daemon_id` 与静态公钥指纹保持不变。
2. **目录权限 `0700` 与 UID `10001`**：`VerdorDaemon` 会严格校验 `/home/verdor/.verdor` 归属当前运行用户（`10001:10001`）且权限为 `0700`（拒绝符号链接）。强烈建议使用 Docker Named Volume；若使用宿主机绑定目录，请提前执行 `chown -R 10001:10001 <dir> && chmod 0700 <dir>`。
3. **按需扩展外部 Harness**：官方基础镜像仅内置 `git`、`ca-certificates`、`tzdata` 与 `procps`（保持最小体积与攻击面）。若需要在容器内运行 Node.js 或外部 Harness CLI，可基于官方镜像二次 `FROM` 自行扩层。
