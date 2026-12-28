// Package modelcatalog 实现 VerdorDaemon 的远端模型元信息目录拉取、本地精简缓存、
// 跨引擎五级上下文窗口智能匹配与候选推荐。
//
// 本包依据 spec/0010、design/0002、design/0030、design/0069 与 design/0089，
// 面向 `https://models.dev/api.json` 公开模型目录提供只读消费能力，
// 严格仅使用标准库 `net/http` 与 `encoding/json`（零新增第三方依赖），
// 并支持按 [Options.NetworkProxy] 注入全链路网络代理（ProfileApp）；
// 离线或远端异常时自动回退已有本地缓存，绝不阻断守护进程启动。
//
// # 核心类型与入口
//
//   - [Catalog] 与 [New]（配置 [Options]）：维护内存模型索引、磁盘精简缓存及后台单飞异步更新状态机，
//     提供 [Catalog.Status]、[Catalog.Lookup]、[Catalog.EnsureFreshAsync]、[Catalog.Refresh] 与 [Catalog.Close]；
//   - 跨引擎五级上下文匹配（design/0069）：[ResolveEffectiveSpec] 按 [EffectiveSpecInput]
//     依次按显式覆盖（[MatchSourceExplicit]）、Codex 原生配置（[MatchSourceNativeCodex]）、
//     目录引用/缓存（[MatchSourceCatalogRef] / [MatchSourceCatalogRefCached]）、
//     运行时/上游权威上报（[MatchSourceRuntime] / [MatchSourceUpstream]）、
//     Pi 原生配置（[MatchSourceNativePi]）与目录自动匹配（[MatchSourceCatalogAuto]）产出 [EffectiveSpecResult]，
//     兼容 JSON 二元组与 `provider::model` / `<subProvider>/<bare>` 复合模型标识，
//     并对 Google Antigravity 渠道下的 Google/Gemini 系模型强制施加 [AntigravityGoogleMaxContextWindow]（512K）硬上限；
//   - [CompactModelSpec]、[ModelCost]、[DiskCache] 与 [MatchResult]：承载精简模型规格
//     （上下文窗口、最大输出、模态、推理档位与百万 Token 单价）及匹配结果；
//   - [ToProtoModelDef] 与 [ResolveQueries]：将查询到的远端或本地覆盖规格映射为 Protobuf
//     [corev1.ModelDefinition]，自动补全 `models.json` 缺省字段；
//   - 默认常量：[DefaultEndpointURL]（`https://models.dev/api.json`）与 [DefaultTTL]（24 小时）。
//
// # 典型用法
//
// 启动时以宿主机状态目录初始化目录缓存，按需异步刷新并对用户配置模型执行归一化查找：
//
//	cat := modelcatalog.New(modelcatalog.Options{
//		StateDir:     paths.StateDir,
//		NetworkProxy: proxyMgr,
//	})
//	defer cat.Close()
//	cat.EnsureFreshAsync(ctx)
//	if res, ok := cat.Lookup("anthropic", "claude-sonnet-4-5"); ok {
//		_ = res.Model.ContextWindow
//	}
//
// # 边界、安全与内存收敛
//
//   - HTTP 与体积护栏：单次远端拉取默认超时 `12s`、响应体硬上限 `32 MiB`、自动刷新冷却窗口 `5m`，
//     支持 `If-None-Match` 304 复用；
//   - 四级归一化匹配与指针共享：依次尝试精确键、去日期/版本后缀变体、提供商别名与规范化前缀匹配；
//     遵循 incidents/0019 防线，6 张只读索引 Map 与搜索条目表共享同一只读 `*catalogEntry` 指针，
//     消除每个模型 7 倍值复制造成的堆常驻膨胀；
//   - 权限与软链防护：磁盘缓存目录保持 `0700`、缓存文件保持 `0600`，写入前校验目标路径绝非符号链接。
//
// # 并发模型
//
// [Catalog] 内部以读写锁隔离内存只读索引，并以独立刷新锁及背景协程等待组保证
// [Catalog.EnsureFreshAsync] 单飞去重与 [Catalog.Close] 无孤儿协程优雅退出；
// 所有导出方法均支持多 goroutine 并发安全调用。
package modelcatalog
