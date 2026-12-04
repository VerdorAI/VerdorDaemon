<!-- init-deep:synced@eeb7f31 -->

# VerdorDaemon

幽篁（Verdor）的 Go 1.26 常驻守护进程与单二进制后端，提供 `verdor.core.v1` gRPC 服务、多会话 Actor、SQLite WAL 存储、外部 Harness 调度、聚合 MCP 网关与多运行时插件宿主。

## 工作前

- 禁止手改 `gen/` 生成代码（改 `proto/` 后生成并同步给 CLI/Desktop）；`internal/contracts` 保持纯契约，`pkg/pluginsdk` 禁止引入 `internal/*`。
- 私有目录 `0700`、敏感文件 `0600`、拒绝符号链接；UDS 路径须 `< 100` UTF-8 字节；注意 `go.mod` 含本地 `../../bamboo-service/bamboo-base` 的 `replace`。
- 依赖库治理硬门禁：须遵守 `../VerdorDocument/engineering/spec/0009-stack-dependency-governance-and-oss-reuse.md` 与 `../VerdorDocument/engineering/spec/0010-stack-daemon-library-registry.md`（优先复用标准库与已登记开源库、严禁擅自 `go get`/改 `go.mod` 引入未评审依赖、坚守纯 Go 零 CGO 基线）。
- 常用校验：`go test ./...`、`go vet ./...`、`go build ./cmd/verdor`。

## 按需阅读

- 初次了解全仓结构、代码地图与修改入口：[项目知识索引](./INITDEEP.md)。进入具体子系统时按需读取对应 `INITDEEP.md`（`daemon` / `config` / `storage` / `harness` / `plugin` / `project` / `workspace`）。
- 改变模块依赖、部署模式或跨层边界：[架构总览](./ARCHITECTURE.md)；依主题沿文中链接读取具体层级文件。
