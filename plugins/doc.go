// Package plugins 提供随 VerdorDaemon 单二进制内置交付的官方插件聚合注册表与实现。
//
// 本包依据 spec/0005、spec/0010、design/0078、design/0088 与 design/0091，通过 [BuiltinSpecs]
// 以确定性顺序暴露全部内置官方插件的 [BuiltinSpec]（当前包含 `verdor-github` 与标杆伴生插件
// `verdor-pet`），由 `internal/app` 在守护进程装配期注册至中央插件经纪人。
//
// # 开放契约隔离与生命周期红线
//
// 本目录及其全部子包严格遵守与第三方外部插件完全一致的公开契约边界：
//
//   - 仅允许导入 `github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk`、
//     `github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1`、经 spec/0010 §3.2 锁定准入的纯 Go
//     `github.com/cli/go-gh/v2/pkg/api` 子包（仅限 `plugins/github/client.go`）与 Go 标准库；
//   - 严禁导入任何 `github.com/VerdorAI/VerdorDaemon/internal/*` 内部包或 `os/exec`，
//     由包内 `import_boundary_test.go` 在测试阶段通过 AST 静态强制拦截；
//   - 内置插件的发布阶段（`beta` / `stable`）与默认启用态（`defaultEnabled`）统一以各自内嵌
//     `manifest.json` 的 `builtin` 块为单一真源（缺省保守为 `false`）；未手动覆写过启停状态的用户
//     随版本演进自动切换，手动操作过的用户永久保留个人选择（design/0088）。
package plugins
