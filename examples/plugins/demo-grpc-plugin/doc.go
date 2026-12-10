// Package main 实现 Verdor gRPC 外部参考插件（demo-grpc-plugin）。
//
// 本示例依据 spec/0005 与 design/0014 仅依赖 [pluginsdk] 与 [pluginv1] 开放契约，
// 不引入 VerdorDaemon 内部实现包，展示如何编写独立运行的多能力外部子进程插件。
// 同目录下的 manifest.json 定义插件元数据与权限声明，ui/index.html
// 演示桌面端受限 iframe 视图如何响应宿主主题与动效变量注入。
//
// # 演示能力清单
//
// 本插件对外提供（provides）7 项开放能力并向宿主申请（uses）3 项受控能力：
//
//   - [pluginsdk.AbilityAITools]：暴露 list_tasks 与 create_task 两个 AI 工具；
//   - [pluginsdk.AbilityUIRightSide]：在右侧栏注册「Demo 工作台」并启用 sheet-on-select（0.65 宽比）；
//   - [pluginsdk.AbilityUISDUI]：返回声明式任务看板文档并响应行选中与底部新增按钮动作；
//   - [pluginsdk.AbilityUIIframe]：挂载静态 HTML 页面，消费宿主注入的主题 CSS 变量并发送引用消息；
//   - [pluginsdk.AbilityUITuiCanvas]：为 RustTUI 渲染终端字符列表并支持上下键 dirty_rows 行级差分；
//   - [pluginsdk.AbilityLinkCard]：匹配并解析 https://demo.verdor.dev/tasks/{taskId} 链接卡片；
//   - [pluginsdk.AbilityBoardStatus]：向实况看板推送开放任务数状态行；
//   - [pluginsdk.AbilityHostSecret]、[pluginsdk.AbilityHostSession]、[pluginsdk.AbilityHostUiEffect]：
//     其中 create_task 工具会通过 [pluginsdk.HostClient.EmitUiEffect] 推送视图增量补丁与打开 Tab 指令。
//
// # 编译与安装
//
// 从仓库根目录执行静态编译并将完整插件目录拷贝至全局插件目录：
//
//	CGO_ENABLED=0 go build -o examples/plugins/demo-grpc-plugin/bin/plugin-server ./examples/plugins/demo-grpc-plugin
//	mkdir -p ~/.verdor/daemon/plugins
//	cp -R examples/plugins/demo-grpc-plugin ~/.verdor/daemon/plugins/
//
// # 运行边界
//
// 编译产物需由 VerdorDaemon 校验清单并注入 [pluginsdk.EnvMagicCookie] 后拉起，
// 直接在终端手动执行将因缺少握手魔术 Cookie 而退出并返回非零状态码。
package main
