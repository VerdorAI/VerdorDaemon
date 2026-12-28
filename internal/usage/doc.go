// Package usage 实现已登录智能体的实时订阅配额调度、防 429 三重护栏、
// 多账号隔离错峰刷新、窗口节奏计算与凭据脱敏守卫。
//
// 本包承接 design/0056（已登录智能体用量与订阅额度总览设计）、design/0066（发消息前查看剩余额度与
// 分组重置时间）、design/0068（外部智能体多账号隔离与跨账号额度协同）、design/0077（统一脱敏委托）
// 与 design/0085（跨设备配额账号身份哈希去重），位于 [contracts] 契约层之上，不直接依赖具体 SQLite
// 实现或外部 CLI 驱动细节，仅通过 [ManagerDeps] 注入 [contracts.UsageStore]、驱动列表查询、
// 上游只读探针及阈值回调，供上层 gRPC/Connect 服务（internal/daemon）与会话事件旁路消费。
//
// # 核心类型与调用路径
//
//   - [QuotaManager]：实现 [contracts.QuotaObserver] 接口，统一承接启动缓存加载
//     （[QuotaManager.LoadCache]）、活跃会话零成本被动回写（[QuotaManager.RecordObserved]）、
//     五档有界用量窗口与小时级趋势分桶总览聚合（[QuotaManager.GetOverview]）、受控主动刷新
//     （[QuotaManager.Refresh]）、低频周期自动刷新（[QuotaManager.StartAutoRefresh]，默认
//     [DefaultAutoRefreshInterval] 即 30 分钟）以及单智能体与多账号详情查询
//     （[QuotaManager.GetProviderDetail]）。
//   - [MaskAccount]、[SanitizeText]、[SanitizeSnapshot]：委托 `internal/redact`（design/0077）
//     在内存缓存、SQLite `usage_quota_cache`、日志与 RPC 响应边界前强制执行的脱敏守卫，
//     在脱敏前保留或补算合法的 32 位小写十六进制 `account_identity_hash` 以支持多设备配额去重
//     （design/0085），确保零明文凭据与零完整邮箱泄漏。
//   - [ComputePacing] 与 [ApplyWindowPacing]：基于窗口已用百分比、窗口时长与重置时间戳计算
//     [corev1.QuotaPacingState]（`STEADY` / `FAST` / `CRITICAL`）。
//   - [RateLimitError]、[AuthExpiredError] 与 [MinCooldownForProvider]：供外部探针标准化回报
//     HTTP 429 / 鉴权失效状态并触发对应冷却与退避策略。
//
// # 防 429 三重护栏与多账号错峰
//
// 上游订阅额度端点（如 Anthropic OAuth Usage）对高频请求高度敏感，[QuotaManager] 强制落实三重防线
// 与同引擎多账号错峰机制（design/0068）：
//
//  1. 单飞并发合并（singleflight）：同一 `(provider_id, account_id)` 并发到达的多个刷新请求合并为唯一一次上游探测；
//  2. 分引擎硬性最小冷却（[MinCooldownForProvider]）：Codex 最小 30s（复用本机 app-server JSON-RPC），
//     其余实时订阅引擎（Claude Code / Antigravity / Gemini / Copilot / Grok 及默认引擎）最小 60s，
//     即使请求携带 `force=true` 亦严守硬冷却；
//  3. 429 Retry-After 与同引擎共享指数退避：上游返回 [RateLimitError] 时优先遵循其 `RetryAfter`，
//     否则按 5m → 15m → 30m 阶梯退避并按 providerID 维度共享退避窗口；限流或瞬时失败期间严格保留上次
//     有效缓存窗口并标注降级状态，绝不清空卡片。
//
// # 凭据零泄漏与诚实降级红线
//
// 所有进入缓存、持久化及响应的 [corev1.ProviderQuotaSnapshot] 均经 [SanitizeSnapshot] 深拷贝清洗，
// 剥离 `Bearer`、`sk-*`、`sk-ant-*`、`gho_*`/`ghu_*`/`ghp_*`、`ya29.*`、`access_token`/`refresh_token`、
// `Cookie` 及完整邮箱地址。对内生 Bamboo（BYOK 按量计费）固定标记为
// [corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO]，对未开放上游配额接口的已登录助手
// 固定标记为 [corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY]，均零伪造配额窗口。
//
// # 并发与回调约束
//
// [QuotaManager] 内部以互斥锁保护缓存映射、单飞表、身份代次与阈值去重表，可被多个 RPC 与会话 goroutine
// 安全并发调用。遵循 incidents/0012 防死锁红线：[ManagerDeps.Store] 持久化写入、错峰等待与
// [ManagerDeps.OnThreshold] 阈值回调均严格在释放内部锁之后执行；每个
// `(providerID, accountID, windowID, resetsAtUnixMs, level)` 复位周期内 85%（warning）与
// 95%（critical）预警各最多触发一次。
//
// # 典型用法
//
//	mgr := usage.NewQuotaManager(usage.ManagerDeps{
//		Store:              usageStore,
//		ListHarnesses:      listHarnesses,
//		ProbeAccount:       probeAccount,
//		IsBambooConfigured: isBambooConfigured,
//		OnThreshold:        publishNotice,
//	})
//	if err := mgr.LoadCache(ctx); err != nil {
//		return err
//	}
//	overview, err := mgr.GetOverview(ctx, &corev1.GetUsageOverviewRequest{
//		Range: corev1.UsageTimeRange_USAGE_TIME_RANGE_7D,
//	})
package usage
