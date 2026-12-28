// Package computer 实现幽篁本机单窗口 Computer Use 仲裁中枢、确定性摘要、虚拟时钟与测试替身。
//
// 本包承接 design/0062（Computer Use 三端自主选窗、软件首次授权与人工接管设计），
// 严格落实 C1/C2/C3/C5 安全不变量：仅通过本地 UDS / Named Pipe 接入经校验的图形会话桌面端，
// 强制单窗口单占用与不可延期租约，并为全部受控顶层会话（已解除早期仅限 Bamboo 的引擎限制）
// 签发会话级/逐轮受限执行凭据。
//
// # 核心类型与工作方式
//
//   - [BridgeHub] 与 [NewBridgeHub]（配置 [BridgeHubOptions]）：Computer Use 双向流与单窗口租约仲裁中枢，
//     管理桌面端握手、2s 心跳看门狗（连续 3 次缺失即 6s 撤销）、自主选窗与软件首次授权白名单
//     （`AllowedApps`，触发 [BridgeHubOptions.OnAllowedAppsChanged] 回调）、30s 预备票据、
//     120s 空闲超时与 10 分钟硬上限不可延期租约，以及人类介入/锁屏/Windows UAC 提权等待态与高权窗口的独立归因拆分；
//   - [ComputerTurnStarter]、[ComputerStartTurnInput] 与 [ComputerStartTurnResult]：
//     供上层 `internal/daemon` 注入受控顶层回合启动器的窄接口，保持分层无环；
//   - [ComputeSubmitTurnDigest]：对 [corev1.SubmitTurnCommand] 计算确定性 SHA-256 内容摘要，
//     防止预备票据与实际启动回合之间的参数篡改；
//   - [Clock]、[Timer]、[RealClock] 与 [FakeClock]：抽象单调时钟与可复位定时器接口，
//     支持单元测试零真实等待确定性推进租约与心跳超时；
//   - 内存测试替身：[FakeAttachStream]、[FakeConfigManager]、[FakeTokenIssuer]、[FakeTurnStarter]、
//     [FakeDesktopClient]、[DefaultVerifiedPeerInfo] 与 [AdvanceClockWithHeartbeats]，
//     供本包及上层集成测试完整驱动握手、预备、起轮、心跳与指令应答闭环。
//
// # 安全与并发边界
//
// [BridgeHub] 内部对每条桌面端流采用独立写协程与双优先级有界队列（普通队列 64、高优撤销队列 16），
// 保证所有导出方法及 [FakeClock] 均支持多 goroutine 安全并发调用；发生断连、超时、人工接管或配置关闭时，
// 立即撤销关联逐轮 MCP 令牌并终止在途受控指令。
package computer
