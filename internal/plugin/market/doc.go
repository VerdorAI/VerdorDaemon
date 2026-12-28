// Package market 实现幽篁（Verdor）多源扩展市场引擎（`verdor-market.v1` 与 Agent 市场源双体系），
// 负责官方与私有市场源管理、双区聚合检索、跨平台资产选路、静态信任分级、
// SHA-256 / Ed25519 供应链强校验、安全解压与原子落盘安装以及批量更新与撤回告警检测。
//
// 本包依据 spec/0005、spec/0007、design/0014、design/0028、design/0037、design/0079、
// design/0080、design/0087、design/0089 及 incidents/0007、incidents/0013 的安全与跨平台权限红线落地。
//
// # 核心类型与入口
//
//   - [Service] / [NewService] / [ServiceConfig]：市场多源引擎总入口，支持注入全链路网络代理（design/0089）
//     与应用市场设置快照（design/0087，确保显式停用的官方或本机市场源不再复活），提供来源管理、
//     双体系目录检索（含 `QuickInstallable` 矩阵与双语 `ProvidesSummary`，design/0080）、详情查询、
//     安装预审、原子安装与更新检测能力，并将上游错误归一化为结构化 CodedError（design/0079）；
//   - [MarketOriginFile] / [LoadMarketOrigin] / [WriteMarketOrigin]：读写插件根目录 `.verdor-market.json`
//     市场来源锁文件（独立于 `manifest.json`）；
//   - [SelectArtifact] / [DeriveTrustTier]：依据当前宿主 `(GOOS, GOARCH)` 选择匹配分发包，
//     并从实际执行面静态推导不可伪造的 `T0`–`T3` 风险等级；
//   - [VerifySHA256] / [VerifyEd25519Signature]：下载产物完整性与可选公钥签名强校验。
//
// # 安全边界与不变量
//
//   - 私有源鉴权令牌仅写入 `<pluginDataDir>/_market_auth/secrets.json`（Unix `0600` / Windows 受保护
//     NTFS DACL，拒绝符号链接与 Reparse Point），绝不落盘至 `settings.json` 或回传客户端；
//   - 离线友好：任一市场源不可达（DNS、连接超时或 5xx）时记录到响应 `warnings[]` 与源状态 `last_error`，
//     不阻断其余可用源的搜索与更新检查；
//   - 下载物化严格在 `<stateDir>/market-staging/<rand>/` 与 `<pluginsDir>/.staging-<id>-<rand>/` 进行，
//     校验或解压失败立即清理 staging；
//   - 解压 `.zip` 严禁路径穿越（`..`、绝对路径、盘符前缀）、符号链接条目与超限膨胀
//     （下载 ≤ 128 MiB、解压总字节 ≤ 256 MiB、文件数 ≤ 4096）；
//   - 同名不同 `(sourceId, listingId)` 严禁静默覆盖，预审期自动标记 `id_conflict=true`
//     并给出带源前缀的 `suggested_plugin_id`；
//   - T3 本机高权执行包遵循 Default-Deny：未显式批准 `approve_execution=true` 时由外层 [Broker]
//     以 `Trusted=false, Enabled=false` 落盘且不拉起任何子进程。
//
// # 并发模型
//
// [Service] 内部对内存市场源回退表、静态索引 ETag/TTL 缓存与源运行状态快照使用细粒度读写锁保护，
// 可安全被多条 gRPC 请求并发调用；网络 I/O 与磁盘解压均在锁外执行。
package market
