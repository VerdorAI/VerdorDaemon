// Package importer 实现 Codex、Claude Code 插件与市场目录以及 Codex 静态精灵图集包的
// 探测、兼容性分析、安全资产转换与原子落盘安装。
//
// 本包依据 spec/0005、design/0028、design/0089、design/0091 与 research/0017 实现外部插件
// 免写代码的纯资产导入管线，负责在安装前拦截软链越界与未声明密钥，并将外部市场生态包或
// Codex v1/v2 静态精灵图集转换为幽篁原生 `runtime.kind == "assets"`（含 `ui.window@v1` + `ui.sdui@v1`）插件。
//
// # 核心类型与入口
//
//   - [ResolveSource] / [ResolveSourceWithOptions]：支持本地目录、本地市场目录、Git 仓库（含子目录片段）
//     与官方/自定义市场索引（`marketplace.json`）的源解析，并允许注入自定义 HTTP 客户端与全链路网络代理
//     Git 环境变量（design/0089 §4.1）；
//   - [DetectMarketplace] / [ParseMarketplaceBytes] / [DetectPackage]：识别 Codex 与 Claude Code 生态目录结构、
//     完整整包组件与 Codex v1/v2 精灵图集包（`${CODEX_HOME:-~/.codex}/{pets,avatars}/*`，design/0091）；
//   - [InspectResolvedSource]：生成只读兼容矩阵（[Inspection]、[CompatEntryWithStatus]、[EnvRequirement]、
//     [McpPreview]）与插件 ID 冲突消解建议（[SuggestPluginID]）；
//   - [MaterializeAndInstall] / [InstallOptions]：将 Skill 资产、MCP 配置、系统提示词片段、
//     静态精灵图集及 `import-origin.json` 元数据原子安装到插件目录；
//   - [ScanLocalExternalPlugins] / [LoadImportOrigin]：扫描本机已存在的外部生态插件与精灵图集包（[Candidate]）
//     及读取历史导入溯源清单（[ImportOriginFile]）。
//
// # 典型用法
//
// 导入流程分为“解析与预检”和“确认安装”两个阶段：
//
//	res, err := importer.ResolveSource(ctx, corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL, srcPath, "", stagingDir)
//	if err != nil {
//	    return err
//	}
//	defer res.Cleanup()
//	inspection, err := importer.InspectResolvedSource(res, pluginsDir, loadSecrets)
//	if err != nil {
//	    return err
//	}
//	pluginID, err := importer.MaterializeAndInstall(importer.InstallOptions{Resolved: res, Inspection: inspection, PluginsDir: pluginsDir})
//
// # 边界与安全约束
//
//   - 资产拷贝严格经 `copyTreeNoEscape` 逐项校验并拒绝任何符号链接逃逸，拒绝复制宿主未追踪可执行二进制；
//   - 外部插件名若命中保留前缀或与现有冲突，经 [SuggestPluginID] 自动重写为 `ext-` 前缀或去重标识；
//   - MCP 环境变量占位符统一隔离为 `${SECRET:VAR}`，明文凭据绝不写入插件清单或 Git 追踪配置，仅配合外部 `secrets.json` 注入；
//   - 安装采用 `.staging-*` 同分区临时目录准备并校验后原子重命名，失败不污染既有已启用插件。
//
// # 并发模型
//
// 本包导出的各函数均为无全局共享状态的纯输入输出或独立临时目录操作；
// 调用方在同一目标 `PluginsDir` 并发执行导入、更新或卸载时，应通过外层插件管理锁串行化同 ID 落盘操作。
package importer
