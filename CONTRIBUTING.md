# 贡献指南（Contributing to VerdorDaemon）

**简体中文** · [English](./CONTRIBUTING.en.md)

感谢你关注 **幽篁（Verdor，`verdor.dev`）守护内核（VerdorDaemon）**！

## PR 与 Issue 协作政策（必读）

1. **当前阶段暂不接受外部 PR**：项目正处于主体能力建设与核心架构完善期，**当前阶段拒绝所有外部 Pull Request**；如遇缺陷或有功能建议，请统一提交 **Issue**。
2. **主体完善后仅开放 `Fix` 类型 PR**：待软件主体完善并正式开放 PR 后，**仅允许提交 `Fix` 类型（缺陷修复、回归止血、配置/文档纠偏等）的 PR**，用于对现有内容进行快速补丁修复。
3. **`Feature` 新特性不接受直接 PR，统一走 Issue 审定**：外部直接提交的 `Feature` 往往代表各自不同的想法与设计方向，容易让软件变得臃肿、机制相互排斥并最终不可维护。所有新功能与架构设想请先提交 **Issue**，经核心团队审定并作出决策后再安排开发。

> 下文保留的环境要求、分层红线与本地校验命令，用于核心开发协作、本地复现排查，以及未来开放 `Fix` 补丁 PR 时的统一基线（详细模块导航请参阅 [INITDEEP.md](./INITDEEP.md) 与 [ARCHITECTURE.md](./ARCHITECTURE.md)）。

---

## 环境要求

- **Go 1.26+**（全仓纯 Go 构建，无需 C 编译器，坚守 `CGO_ENABLED=0` 基线）；
- 修改 `proto/` 下 `.proto` 协议文件时需安装 **`buf`** 工具链。

---

## 本地校验命令

提交变更前，请在仓库根目录依次通过以下校验：

```bash
# 运行全仓单元测试与集成测试
go test ./...

# 静态代码检查
go vet ./...

# 验证纯 Go 零 CGO 单二进制构建
CGO_ENABLED=0 go build ./cmd/verdor
```

如需针对单个子系统快速定位或回归：

```bash
go test -race ./internal/<package>/...
go test ./plugins/... ./pkg/pluginsdk/...
```

---

## 核心开发约定与红线

1. **协议单一真源（`proto/` → `gen/`）**：
   - `proto/verdor/core/v1/*.proto` 与 `proto/verdor/plugin/v1/*.proto` 是唯一协议真源；
   - **严禁手工编辑 `gen/` 目录下的 `.pb.go` / `_grpc.pb.go` 文件**；
   - 修改 `.proto` 后运行 `buf generate proto` 重新生成 `gen/`，并同步协议变更至 `VerdorCLI` 与 `VerdorDesktop`。
2. **模块分层与零反向依赖**：
   - `internal/contracts` 保持纯领域契约与接口定义，严禁引入任何 `internal/*` 实现包；
   - `internal/daemon` 不得直接导入 `internal/storage`、`internal/config`、`internal/harness`、`internal/plugin`、`internal/project`、`internal/skills` 或 `internal/mcpbridge`，一切跨模块协作经 `internal/contracts` 由 `internal/app` 装配；
   - `pkg/pluginsdk` 与 `plugins/` 严禁导入任何 `internal/*` 包（`plugins/` 另禁 `os/exec`，由 `plugins/import_boundary_test.go` 强制拦截）。
3. **依赖库治理门禁**：
   - 遵循中央文档 [依赖库治理与开源复用规范（spec/0009）](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0009-stack-dependency-governance-and-oss-reuse.md) 与 [VerdorDaemon 依赖库登记表（spec/0010）](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0010-stack-daemon-library-registry.md)；
   - 优先复用 Go 标准库与已登记开源库，严禁擅自引入未评审第三方依赖或破坏 `CGO_ENABLED=0` 基线。
4. **安全与存储不变量**：
   - 所有私有目录强制 `0700`、敏感文件强制 `0600`（Windows 施加受保护 NTFS DACL），拒绝符号链接与 Reparse Point；
   - Unix Domain Socket 路径及临时接管路径严格 `< 100` UTF-8 字节；
   - SQLite 持久化仅允许递增版本号的向前迁移，禁止篡改已发布的历史迁移脚本；
   - 新增或修改子进程管理逻辑必须纳入 `internal/supervisor` 进程组 / Job Object 监管。
5. **代码注释与测试要求**：
   - 导出类型与核心包入口保持清晰准确的中文 GoDoc 注释；
   - 关键行为改动与缺陷修复应附带确定性单元测试或回归测试，避免依赖真实外网或不可控延时。

---

## 提交流程（开放 `Fix` PR 后适用 / 核心开发基线）

> 再次提醒：**当前阶段拒绝外部 PR**，请优先提交 Issue 反馈缺陷或提出 Feature 构想；待主体完善开放 PR 后，外部贡献仅限 `Fix` 补丁类型。

1. Fork 本仓库并从 `master` 切出聚焦单一问题的修复分支（如 `fix/...`），不夹带未经审定的新特性；
2. 完成最小化补丁修复并补充对应回归单测，确认 `go test ./...`、`go vet ./...` 与 `CGO_ENABLED=0 go build ./cmd/verdor` 全部通过；
3. 发起清晰简洁的 `Fix` Pull Request，说明复现路径、根因、验证方式及是否涉及 `proto/` 跨仓同步。

---

## 安全与行为准则

- 发现安全漏洞请勿提交公开 Issue，请参阅 [SECURITY.md](./SECURITY.md) 通过私密渠道上报；
- 所有参与协作的开发者须遵守 [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md)。
