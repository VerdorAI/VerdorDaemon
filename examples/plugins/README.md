# Verdor 双模参考示例插件

本目录提供两枚端到端参考示例插件，分别对应 `spec/0005` 开放的两类运行时形态：

1. **`demo-grpc-plugin`**（`go-grpc-plugins` 独立子进程）：
   - 仅依赖 `pkg/pluginsdk`，零依赖 `VerdorDaemon/internal/`；
   - 完整演示 `ai.tools@v1`、`ui.right_side@v1`（`sheet-on-select`、`defaultWidthRatio: 0.65`）、`ui.sdui@v1`、`ui.iframe@v1`（消费宿主 CSS 主题变量）、`ui.tui_canvas@v1`（`dirty_rows`）、`link.card@v1`、`board.status@v1` 与 `host.ui_effect@v1`。
2. **`demo-wasm-plugin`**（`wazero` 同进程零 gRPC 沙箱）：
   - 标准 Go `GOOS=wasip1 GOARCH=wasm` 编译为单文件 `wasm/plugin.wasm`；
   - 演示线性内存 Protobuf 桥、`host.http@v1` 域名白名单代理、`ui.sdui@v1` 与 `link.card@v1`。

## 一键构建与安装至全局插件目录

```bash
# 1. 构建 demo-grpc-plugin
CGO_ENABLED=0 go build -o examples/plugins/demo-grpc-plugin/bin/plugin-server ./examples/plugins/demo-grpc-plugin

# 2. 构建 demo-wasm-plugin（单文件全平台通用）
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o examples/plugins/demo-wasm-plugin/wasm/plugin.wasm ./examples/plugins/demo-wasm-plugin

# 3. 复制到 ~/.verdor/daemon/plugins/ 即可零核心改代码自动生效
mkdir -p ~/.verdor/daemon/plugins
cp -R examples/plugins/demo-grpc-plugin ~/.verdor/daemon/plugins/
cp -R examples/plugins/demo-wasm-plugin ~/.verdor/daemon/plugins/
```
