// Package contracts 定义 VerdorDaemon 各内部子系统共享的领域模型、哨兵错误、协议常量与跨模块接口契约。
//
// 本包依据 spec/0002、spec/0004、spec/0005、spec/0006、design/0001、design/0002、design/0003、
// design/0016、design/0017、design/0020、design/0027、design/0030、design/0031、design/0032、
// design/0036 与 design/0038 属于纯契约层，位于所有内部实现包（storage、config、workspace、daemon、
// transport、plugin 与 harness）之下，不依赖任何具体运行时或持久化实现。
// 各模块通过本包声明的接口与值对象协作，从而避免循环依赖并固定跨边界语义。
//
// # 核心类型与接口
//
// 本包按领域划分为七组核心契约：
//
//   - 错误与协议标识：[ErrNotFound] 等域哨兵错误、[MetadataAuthorization] 等 gRPC 元数据键、
//     [RequestOrigin] 来源上下文追踪以及协议版本号 [ProtocolVersion]；
//   - 宿主布局与身份：[Paths]、[HostIdentity]、[EndpointRecord]、[InstructionSnapshot] 与 [DirectTLSBundle]；
//   - 配置与模型目录：[SettingsConfig]、[ModelsConfig]、[AuthConfig]、[SettingsPatch]、
//     [HarnessConfigPatch]、[BambooCapabilitiesConfig]、[HarnessPoolConfig]、[DaemonUpdateConfig] 与统一管理接口 [ConfigManager]；
//   - 会话、标签与持久化：[SessionRecord]、[StoredEvent]、[StoredMessage]、[ApprovalRecord]、
//     [CommitTurnParams]、[SessionSnapshotData]、[SessionMessagesPage]、[TagDefinitionRecord]、
//     [SessionTagBindingRecord]、[ContextDeltaRecord] 与单拥有者存储接口 [Store]（含 [TagAndContextDeltaStore]）；
//   - 虚拟项目与作用域仲裁：[RegisteredRepoRecord]、[ProjectRecord]、[ProjectMountRecord]、
//     [ProjectManager] 与 SubSession 动态域仲裁接口 [ScopeArbiter]；
//   - 插件、技能与网关：[PluginGrantRecord]、[PluginsConfig]、[PluginToolSpec]、
//     [PluginToolRuntime]、[WorkspaceManager]、[SkillRecord]、[SkillRegistry]、
//     [MCPBridgeSpec]、[MCPToolRouter] 与聚合网关接口 [MCPBridge]；
//   - 执行引擎驱动：[OpenSessionOptions]、[TurnInput]、[TurnHandle]、[ApprovalDecision]、
//     [CanonicalEvent] 与会话执行接口 [HarnessSession]（含 [RemoteDeletableSession]、[SubagentControllableSession] 等可选能力接口）、[HarnessProvider]。
//
// # 典型用法
//
// 上层模块通过组合本包的数据模型和接口完成状态转换与持久化，例如构造并投影会话与审批记录：
//
//	snap := contracts.InstructionSnapshot{
//		Source:   corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR,
//		Path:     "/home/user/.verdor/daemon/AGENTS.md",
//		Content:  "Keep APIs minimal.",
//		SHA256:   "abc123",
//		ByteSize: 18,
//	}
//	rec := &contracts.SessionRecord{
//		SessionID:     "sess-1",
//		WorkspaceRoot: "/workspace/repo",
//		EffectiveCWD:  "/workspace/repo",
//		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
//		Instruction:   snap,
//	}
//	summary := rec.ToSummary()
//	if err := store.CreateSession(ctx, rec); errors.Is(err, contracts.ErrAlreadyExists) {
//		return nil
//	}
//	_ = summary
//
// # 输入边界与零值语义
//
// 值投影方法对 nil 接收器具备防御性语义：[SessionRecord.ToSummary]、[StoredMessage.ToProto]
// 与 [ApprovalRecord.ToPendingProto] 在接收器为 nil 时安全返回 nil，不会触发空指针解引用。
// [PluginsConfig.IsEnabled] 在接收器为 nil 或 Enabled 字段为 nil 时默认返回 true，
// 仅当显式配置为 false 时关闭插件框架。
//
// [InstructionSnapshot.Meta] 与 [SessionRecord.ToSummary] 会刻意剥离全局指令正文 Content，
// 仅保留来源、路径、哈希与字节大小，用于通过摘要和 RPC 安全向客户端展示。
//
// 字段级业务必填约束（例如 SessionID、WorkspaceRoot、ProviderID）与时间戳零值回填规则，
// 均由具体实现包（如 storage 与 config）在入口处校验与补齐。
//
// # 错误处理
//
// 本包定义了供 RPC 与内部边界统一识别的哨兵错误，调用方应始终使用 errors.Is 匹配：
//
//   - [ErrInvalidArgument] / [ErrConfigInvalid] / [ErrSocketPathTooLong]：参数不合法、
//     配置结构违反约定或 Unix 域套接字路径超长；
//   - [ErrNotFound] / [ErrAlreadyExists]：目标资源不存在或主键/标识冲突；
//   - [ErrPreconditionFailed] / [ErrDirtyWorktree] / [ErrInstructionLoad] / [ErrDaemonLocked]：
//     前置状态不满足（如未就绪引擎、过期凭据、脏工作树、全局指令读取异常或宿主机锁竞争）；
//   - [ErrAlreadyResolved]：HITL 工具审批已被其他并发客户端率先裁决；
//   - [ErrUnsupported]：所选 [HarnessSession] 驱动不支持对应能力（如 Steer 或 FollowUp）。
//
// # 并发与资源约束
//
// 本包定义的数据结构体均为纯值对象或传输记录，不包含内部锁或后台 goroutine；
// 多个 goroutine 并发修改同一结构体实例时由调用方负责同步。
//
// 涉及外部资源的接口（如 [Store.Close] 与 [HarnessSession.Close]）由实现方保证幂等或可清理关闭；
// [HarnessSession.Events] 返回的只读通道在会话关闭后由驱动负责收敛并关闭。
//
// # 使用边界
//
// 本包严禁引入具体存储、配置 I/O、Git 进程调用或驱动运行时实现，
// 跨模块依赖必须仅通过本包抽象类型与接口传递。
package contracts
