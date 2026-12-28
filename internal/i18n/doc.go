// Package i18n 提供 VerdorDaemon 纯 Go（CGO_ENABLED=0）零运行时磁盘 IO 的全栈双语本地化底座。
//
// 本包依据 design/0079 与 design/0080 在编译期通过 `//go:embed` 加载内嵌的 `zh-CN` / `en-US` JSON 词典，
// 基于已锁定的 `golang.org/x/text/language.Matcher` 实现 BCP-47 语言协商，为 gRPC 结构化错误、
// 服务端生成文案与插件请求级 locale 透传提供并发安全的查表与安全插值能力。
//
// # 核心常量与 API
//
//   - 受支持语言常量：[LocaleEnUS]、[LocaleZhCN]、[DefaultLocale] 与 [SupportedLocales]；
//   - 语言协商与上下文存取：[ResolveLocale]、[ParseHeaderLocale]、[DetectOSLocale]、
//     [WithLocale]、[CachedLocaleFromContext]、[HeaderLocaleFromContext]、[LocaleFromContext]
//     与 [ExtractRequestLocale]（单测可通过 [SetOSEnvLookupForTest] 隔离宿主环境变量）；
//   - 词典查询与错误渲染：[Lookup]、[T]、[LookupError] 与 [RenderError]。
//
// # 典型用法
//
// 按请求上下文解析生效语言，并渲染带字面占位符的结构化错误文案：
//
//	locale := i18n.ExtractRequestLocale(ctx, settingsLocale)
//	ctx = i18n.WithLocale(ctx, locale)
//	msg := i18n.RenderError(locale, contracts.ReasonNotFound, map[string]string{
//		"target_name": "demo",
//	})
//	_ = msg
//
// # 语言协商优先级与回落规则
//
// [ExtractRequestLocale] 严格遵循 design/0080 §2.2 的五级优先级：
//
//   - 第一级：已通过 [WithLocale] 写入 ctx 的缓存语言标识；
//   - 第二级：gRPC 入站 metadata 中的 `x-verdor-locale`（经 [ParseHeaderLocale] 校验长度 <= 35 字节且符合受控 BCP-47 正则，非法或 `"system"` 静默跳过绝不拒单）；
//   - 第三级：节点持久化配置 `settingsLocale`（非空且非 `"system"`）；
//   - 第四级：宿主进程环境变量（`LC_ALL` → `LC_MESSAGES` → `LANG`，兼容 `.UTF-8` / `@euro` 等 POSIX 后缀）；
//   - 第五级：最终兜底 [DefaultLocale]（`en-US`）。
//
// [ResolveLocale] 将 `zh` / `zh-Hans` / `zh-CN` / `zh-SG` 及首期的 `zh-Hant` / `zh-TW` / `zh-HK` 统一映射至 `zh-CN`，
// 其余英语或未知/非法标签回落至 `en-US`。
//
// # 安全插值与并发边界
//
// [T]、[LookupError] 与 [RenderError] 均采用单趟纯字面 `{param}` 扫描替换器，绝不使用 `text/template`，
// 防止参数值被二次求值引发模板注入（SSTI）；缺失参数替换为空字符串而非 `<no value>`；
// [LookupError] 与 [RenderError] 渲染结果统一截断在 300 字符上限内。
//
// 内嵌词典在 `init()` 阶段扁平化并冻结为只读映射，运行期所有查询与渲染均可无锁并发调用；
// [SetOSEnvLookupForTest] 内部通过读写锁保护，仅限单元测试调用。
package i18n
