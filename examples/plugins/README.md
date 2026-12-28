# Verdor 双模参考示例插件

本目录提供两枚精简的端到端参考示例插件，分别对应 `spec/0005` 开放的两类可编程运行时形态（免代码 `assets` 包、`artifact.type@v1`、`command.slash@v1`、`host.events@v1` 等完整进阶示例请参阅兄弟仓库 `VerdorPlugins/official/`）：

1. **`demo-grpc-plugin`**（`go-grpc-plugins` 独立子进程）：
   - 仅依赖 `pkg/pluginsdk` 与公开生成的 `gen/verdor/plugin/v1`（零依赖 `VerdorDaemon/internal/`）；
   - 演示 `ai.tools@v1`、`ui.right_side@v1`（`sheet-on-select`、`defaultWidthRatio: 0.65`）、`ui.sdui@v1`、`ui.iframe@v1`（消费宿主 CSS 主题变量）、`ui.tui_canvas@v1`（`dirty_rows`）、`link.card@v1`、`board.status@v1`，以及 `host.secret@v1`、`host.session@v1` 与 `host.ui_effect@v1`。
2. **`demo-wasm-plugin`**（`wazero` 同进程零 gRPC 沙箱）：
   - 标准 Go `GOOS=wasip1 GOARCH=wasm` 编译为单文件 `wasm/plugin.wasm`；
   - 演示线性内存 Protobuf 桥、`ai.tools@v1`、`ui.right_side@v1`、`ui.sdui@v1`、`link.card@v1` 以及 `host.http@v1` 域名白名单代理与 `host.ui_effect@v1`。

> 权限提示：复制到 `~/.verdor/daemon/plugins/` 后，守护进程会自动发现插件并默认授予非敏感基础权限；凡清单中涉及的敏感业务权限（如 `session:send`、`workspace:*`、`git:*`、`events:*` 等）仍须在客户端「市场 → 已安装」完成显式信任授权后方可调用。

## 一键构建与安装至全局插件目录

```bash
# 1. 构建 demo-grpc-plugin
CGO_ENABLED=0 go build -o examples/plugins/demo-grpc-plugin/bin/plugin-server ./examples/plugins/demo-grpc-plugin

# 2. 构建 demo-wasm-plugin（单文件全平台通用）
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o examples/plugins/demo-wasm-plugin/wasm/plugin.wasm ./examples/plugins/demo-wasm-plugin

# 3. 复制到 ~/.verdor/daemon/plugins/ 并按需在客户端确认敏感权限即可生效
mkdir -p ~/.verdor/daemon/plugins
cp -R examples/plugins/demo-grpc-plugin ~/.verdor/daemon/plugins/
cp -R examples/plugins/demo-wasm-plugin ~/.verdor/daemon/plugins/
```
