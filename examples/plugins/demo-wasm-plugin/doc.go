//go:build wasm

// Package main 实现 Verdor 单文件 WASM 沙箱参考插件（demo-wasm-plugin）。
//
// 本插件依据 spec/0005 与 design/0014 以标准 Go wasip1/wasm 架构编译为单文件 wasm/plugin.wasm，
// 运行在 VerdorDaemon 宿主内嵌的 wazero 零信任同进程沙箱中：
// 不走 gRPC 通信，也不具备本地文件系统或任意网络访问权限。
//
// # 线性内存 ABI 与演示能力
//
// 插件与宿主通过 WASI 线性内存指针和打包返回值 ((uint64(ptr) << 32) | uint64(len))
// 交换 verdor.plugin.v1 Protobuf 字节负载：
//
//   - verdor_alloc / verdor_free：供宿主分配与回收请求/响应缓冲区的内存管理导出；
//   - verdor_call_tool（ai.tools@v1）：提供 summarize_text 文本统计工具，
//     在提供 fetchUrl 时通过宿主导入函数 verdor.host_http_fetch（host.http@v1）
//     经域名白名单（network:example.com）与 SSRF 防护代理发起 HTTP GET 请求；
//   - verdor_get_view / verdor_invoke_action（ui.sdui@v1）：构建零信任沙箱演示界面并处理交互动作；
//   - verdor_resolve_link_card（link.card@v1）：匹配 https://wasm.verdor.dev/notes/{noteId}
//     并解析返回对应的摘要型 LinkCard。
//
// # 零反射 Protobuf 线协议
//
// 为保证生成的单文件 plugin.wasm 体积精简并在 wazero 中维持毫秒级冷启动，
// 源码直接提供轻量的无反射 Varint 与 Length-Delimited 字段编解码辅助函数，
// 不依赖 google.golang.org/protobuf 反射运行时。
//
// # 编译与安装
//
// 使用标准 Go 工具链直接编译为跨平台通用 WASM 模块，无需额外 SDK 或 CGO：
//
//	GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -ldflags="-s -w" -o examples/plugins/demo-wasm-plugin/wasm/plugin.wasm ./examples/plugins/demo-wasm-plugin
//	mkdir -p ~/.verdor/daemon/plugins
//	cp -R examples/plugins/demo-wasm-plugin ~/.verdor/daemon/plugins/
package main
