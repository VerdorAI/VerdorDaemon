package external

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 ACP 会话启动配置与公共连接工厂
// ==============================

// ACPLaunchConfig 描述拉起并初始化 ACP stdio 子进程所需的全量参数。
// 该结构对包内外暴露以便同包适配器（如 [AntigravityDriver]）复用完整的 ACP 生命周期、
// 权限仲裁桥接与工作区路径沙箱能力。
type ACPLaunchConfig struct {
	Kind                   corev1.HarnessKind            // 目标执行引擎类型枚举；未指定时默认回退为 HARNESS_KIND_ACP
	ProviderID             string                        // 逻辑助手唯一标识（design/0046）
	Command                string                        // 可执行程序路径或名称，必填
	Args                   []string                      // 传递给子进程的命令行参数列表
	Env                    []string                      // 子进程完整环境变量切片；为 nil 时继承当前进程环境
	SessionID              string                        // 守护进程受管会话 ID，用于进程监管作用域追踪
	ProjectID              string                        // 关联虚拟项目 ID；非空时严格按投影与权威挂载集合构造沙盒白名单
	WorkspaceRoot          string                        // 工作区根目录，单仓模式下用作文件读写沙箱逃逸检查锚点
	EffectiveCWD           string                        // 子进程实际工作目录；为空时回退自 WorkspaceRoot 或当前工作目录
	ExternalSessionID      string                        // 可选外部历史会话 ID；非空且代理支持时优先尝试恢复或加载
	Label                  string                        // 写入进程监管记录的可读标签；为空时默认 `"acp"`
	Protocol               string                        // 协议标识元数据，当前约定为 `"acp"`
	Mode                   string                        // 握手成功后尝试通过 SetSessionMode 应用的初始会话模式
	ModelProvider          string                        // 可选目标模型所属厂商路由标识（供 JSON 二元组模型值无歧义匹配）
	Model                  string                        // 握手成功后尝试通过配置项应用的目标模型 ID
	Effort                 string                        // 握手成功后尝试通过配置项应用的推理深度等级
	NonStreamingOutput     bool                          // 是否为上游仅提交完整消息的非流式代理（如官方 dsh --profile acp）
	StaticAdditionalDirs   []string                      // 通过驱动配置或选项显式声明的静态附加目录（独立于动态项目挂载）
	AdditionalDirs         []string                      // 当代理支持时透传的附加工作区目录列表
	SandboxAllowedPaths    []string                      // 外部驱动文件读写沙盒放行路径白名单（含活跃挂载目标与去重 GitCommonDir）
	AllowedLogRoots            []string                      // 允许后台任务实时采集器安全读取的外部日志根目录白名单（遵循 os.OpenRoot 边界）
	SystemPrompt               string                        // 兼容旧调用方直接传入的完整系统提示词正文
	BaseSystemPrompt           string                        // 非技能部分系统提示词（Instruction + RegisteredReposSummary，design/0095）
	SkillsSummary              string                        // 仅当握手确认 len(mcpServers) > 0 时才拼入最终系统提示词的技能引导摘要（design/0095）
	DisableAgyMetaSystemPrompt bool                          // 一键回退开关：为 true 时跳过 Tier B _meta.antigravity.systemPrompt.append 并降级至 Tier C（默认 false）
	CompactSkillReminder       string                        // 仅 Tier C 且挂载了 MCP 工具的会话在压缩后下轮前置注入的极简技能重锚提醒（<= 256 字节）
	MCPBridge                  *contracts.MCPBridgeSpec      // 可选：会话作用域 verdor-mcp-bridge 聚合网关连接规格
	SupportsSkillIsolation bool                          // 驱动经探针确认是否支持屏蔽外部自带全局 Skill
	AutoApprovePermissions bool                          // 是否以 YOLO 全自动免审批策略启动（命中 ACP RequestPermission 时即时自动放行）
	RestartOnModeSwitch    bool                          // 切入/切出 YOLO 或受限权限模式时是否要求通过安全边界重启同会话生效
	EnableElicitation      bool                          // 是否在 ACP initialize 握手时向代理声明 Elicitation 结构化征询能力（默认 false）
	EnableTerminalHost     bool                          // 是否在 ACP initialize 握手时向代理声明客户端终端代管能力（terminal/*）
	PromoteAfter           time.Duration                 // 可选：后台任务 10s 晋升阈值覆写；<=0 采用 bgtrack.DefaultPromoteAfter
	PurgeProfileJSON       string                        // 可选脱敏隔离环境描述 JSON（如 binary_path/gemini_dir），供异步发件箱安全销毁外部快照
	ClientName             string                        // ACP initialize 请求声明的客户端名称；为空时默认 `"verdor-daemon"`
	ClientVersion          string                        // ACP initialize 请求声明的客户端版本；为空时默认 `"0.1.0"`
	Restoring              bool                          // 是否为休眠唤醒或模式重启恢复会话（design/0075）
	InitialPlans           []*corev1.SessionPlanSnapshot // 恢复会话时注入的已持久化权威计划基线（design/0075）
}

// OpenACPSession 在 [supervisor.ProcessSupervisor] 隔离下启动指定 ACP stdio 代理进程，
// 完成协议能力协商、会话恢复或新建及初始选项配置，并返回就绪的 [contracts.HarnessSession]。
// 若启动参数 `cfg.Command` 为空，返回包裹 [contracts.ErrPreconditionFailed] 的错误；
// 若握手失败会自动终止并清理子进程，同时将子进程 `stderr` 尾部内容附加到返回错误中。
func OpenACPSession(
	ctx context.Context,
	cfg ACPLaunchConfig,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if strings.TrimSpace(cfg.Command) == "" {
		return nil, fmt.Errorf("%w: ACP command is required", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	workspaceRoot, effectiveCWD, err := normalizeACPWorkspacePaths(cfg.WorkspaceRoot, cfg.EffectiveCWD)
	if err != nil {
		return nil, err
	}

	sup, err := resolveACPSupervisor(deps)
	if err != nil {
		return nil, err
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	label := cfg.Label
	if label == "" {
		label = "acp"
	}

	launchEnv := cfg.Env
	if len(launchEnv) > 0 {
		launchEnv = netproxy.FinalizeChildEnv(launchEnv)
	}
	// 使用 context.Background() 启动子进程，避免短超时的 OpenSession RPC 上下文提前终止长生命周期会话；
	// 后续资源释放统一由 Close() 与 ProcessSupervisor 接管。
	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      cfg.Command,
		Args:      cfg.Args,
		Dir:       effectiveCWD,
		Env:       launchEnv,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness",
		SessionID: cfg.SessionID,
		Label:     label,
	})
	// 子进程拉起后立即关闭父进程持有的子进程端点句柄，确保通道 EOF 可正确传播。
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return nil, fmt.Errorf("start ACP process %q: %w", cfg.Command, err)
	}

	kind := cfg.Kind
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = corev1.HarnessKind_HARNESS_KIND_ACP
	}

	allowedPaths := buildACPAllowedPaths(
		cfg.ProjectID,
		workspaceRoot,
		effectiveCWD,
		cfg.AdditionalDirs,
		cfg.SandboxAllowedPaths,
	)

	enableTerminalHost := cfg.EnableTerminalHost && deps.ManagedTerminal != nil

	sess := &acpSession{
		sessionID:              strings.TrimSpace(cfg.SessionID),
		kind:                   kind,
		providerID:             contracts.ResolveEffectiveProviderID(cfg.ProviderID, kind),
		projectID:              strings.TrimSpace(cfg.ProjectID),
		workspaceRoot:          workspaceRoot,
		effectiveCWD:           effectiveCWD,
		staticAddDirs:          mergeAllowedDirs(cfg.StaticAdditionalDirs),
		allowedPaths:           allowedPaths,
		allowedLogRoots:        buildACPAllowedLogRoots(cfg, workspaceRoot, effectiveCWD, allowedPaths),
		caps:                   defaultACPCapabilities(false),
		autoApprovePermissions: cfg.AutoApprovePermissions,
		restartOnModeSwitch:    cfg.RestartOnModeSwitch,
		managedTerminal:        deps.ManagedTerminal,
		enableTerminalHost:     enableTerminalHost,
		proc:                   mp,
		stdinW:                 stdinW,
		stdoutR:                stdoutR,
		stderrBuf:              stderrBuf,
		events:                 make(chan contracts.CanonicalEvent, defaultEventBufSize),
		planTracker:            plan.NewTracker(),
		claudeTasks:            plan.NewClaudeTaskTracker(),
		toolCalls:              make(map[string]*trackedToolCall),
		pendingApprovals:       make(map[string]*pendingApproval),
		managedTerminals:       make(map[string]struct{}),
		terminalSessionOwners:  make(map[string]string),
		closedCh:               make(chan struct{}),
		eventsClosed:           make(chan struct{}),
		procWaitDone:           make(chan struct{}),
		watchDone:              make(chan struct{}),
	}
	sess.initBGTracker(cfg.PromoteAfter, nil)
	if cfg.Restoring && len(cfg.InitialPlans) > 0 {
		sess.SyncPlansState(cfg.InitialPlans)
	}

	clientHandler := &acpClientHandler{sess: sess}
	conn := acp.NewClientSideConnection(clientHandler, stdinW, stdoutR)
	conn.SetLogger(newACPSDKLogger("acp_dedicated", cfg.ProviderID, label))
	sess.conn = conn

	// 立即启动进程退出守望协程，确保握手阶段的早期崩溃可被准确观测和清理。
	go sess.watchProcess()

	cleanupOnErr := func(cause error) (contracts.HarnessSession, error) {
		_ = sess.Close(context.Background())
		tail := strings.TrimSpace(stderrBuf.String())
		if tail != "" {
			return nil, fmt.Errorf("%w (stderr: %s)", cause, tail)
		}
		return nil, cause
	}

	initCfg := cfg
	initCfg.EnableTerminalHost = enableTerminalHost
	initResp, err := initACPConnection(ctx, conn, initCfg)
	if err != nil {
		return cleanupOnErr(fmt.Errorf("acp initialize failed: %w", err))
	}

	supportsFork := initResp.AgentCapabilities.SessionCapabilities.Fork != nil
	sess.caps = buildACPObservedCapabilities(kind, initResp, cfg.NonStreamingOutput, cfg.SupportsSkillIsolation)
	sess.supportsClose = initResp.AgentCapabilities.SessionCapabilities.Close != nil
	sess.supportsDelete = initResp.AgentCapabilities.SessionCapabilities.Delete != nil
	sess.supportsFork = supportsFork
	sess.supportsResume = initResp.AgentCapabilities.SessionCapabilities.Resume != nil
	sess.supportsLoad = initResp.AgentCapabilities.LoadSession
	sess.supportsAdditionalDirs = initResp.AgentCapabilities.SessionCapabilities.AdditionalDirectories != nil
	sess.promptImageKnown = true
	sess.supportsPromptImage = initResp.AgentCapabilities.PromptCapabilities.Image || kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
	sess.agyTurnUsage = kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && hasAgyTurnUsageCapability(initResp)
	sess.enableElicitation = cfg.EnableElicitation
	sess.purgeProfileJSON = strings.TrimSpace(cfg.PurgeProfileJSON)

	mcpServers := buildACPMcpServers(cfg.MCPBridge, initResp.AgentCapabilities.McpCapabilities)
	addDirs := prepareACPAdditionalDirs(cfg.AdditionalDirs, sess.supportsAdditionalDirs)
	if sess.supportsAdditionalDirs {
		sess.initialAddDirsFP = fingerprintNormalizedDirs(addDirs)
	}

	effectiveSysPrompt := resolveEffectiveACPSystemPrompt(cfg, len(mcpServers) > 0)
	sysPrompt, sysPromptMeta, fallbackSysPrompt := prepareACPSystemPromptForAgent(effectiveSysPrompt, kind, initResp, cfg.DisableAgyMetaSystemPrompt)
	sess.mcpServers = mcpServers
	sess.addDirs = addDirs
	sess.sysPrompt = sysPrompt
	sess.sysPromptMeta = sysPromptMeta
	sess.fallbackSystemPrompt = fallbackSysPrompt
	sess.pendingSystemPrompt = fallbackSysPrompt
	if len(mcpServers) > 0 {
		sess.compactSkillReminder = resolveCompactSkillReminder(cfg)
	}

	sessionMeta := buildACPSessionMeta(sysPromptMeta, cfg.ProviderID, cfg.AutoApprovePermissions)

	var (
		acpSessID     acp.SessionId
		configOptions []acp.SessionConfigOption
		modeState     *acp.SessionModeState
	)

	resumed := false
	if extID := strings.TrimSpace(cfg.ExternalSessionID); extID != "" {
		switch {
		case initResp.AgentCapabilities.SessionCapabilities.Resume != nil:
			resResp, resErr := conn.ResumeSession(ctx, acp.ResumeSessionRequest{
				SessionId:             acp.SessionId(extID),
				Cwd:                   effectiveCWD,
				McpServers:            mcpServers,
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
				Meta:                  sessionMeta,
			})
			if resErr == nil {
				acpSessID = acp.SessionId(extID)
				configOptions = resResp.ConfigOptions
				modeState = resResp.Modes
				resumed = true
			}
		case initResp.AgentCapabilities.LoadSession:
			loadResp, loadErr := conn.LoadSession(ctx, acp.LoadSessionRequest{
				SessionId:             acp.SessionId(extID),
				Cwd:                   effectiveCWD,
				McpServers:            mcpServers,
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
				Meta:                  sessionMeta,
			})
			if loadErr == nil {
				acpSessID = acp.SessionId(extID)
				configOptions = loadResp.ConfigOptions
				modeState = loadResp.Modes
				resumed = true
			}
		}
	}

	if resumed {
		// 恢复/模式重启已有历史会话时严禁重注 Tier C <system_instructions> 污染历史中部（design/0095）。
		sess.pendingSystemPrompt = ""
	}

	if !resumed {
		if ctx.Err() != nil {
			return cleanupOnErr(ctx.Err())
		}
		newResp, newErr := conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:                   effectiveCWD,
			McpServers:            mcpServers,
			AdditionalDirectories: addDirs,
			SystemPrompt:          sysPrompt,
			Meta:                  sessionMeta,
		})
		if newErr != nil {
			if isACPAuthRequiredError(newErr) {
				return cleanupOnErr(buildACPAuthRequiredError(cfg.ProviderID, cfg.Label, newErr, initResp.AuthMethods))
			}
			return cleanupOnErr(fmt.Errorf("acp session/new failed: %w", newErr))
		}
		acpSessID = newResp.SessionId
		configOptions = newResp.ConfigOptions
		modeState = newResp.Modes
	}

	sess.mu.Lock()
	sess.externalSessionID = string(acpSessID)
	if modeState != nil {
		sess.availableModes = append([]acp.SessionMode(nil), modeState.AvailableModes...)
		sess.currentMode = string(modeState.CurrentModeId)
	}
	sess.mu.Unlock()
	sess.setConfigOptions(configOptions)

	// 尽力通过 ACP RPC 应用可选的初始 mode/model/effort 参数（并非所有 ACP 代理都实现了这些选择器）。
	sess.applyInitialSessionOptions(ctx, acpSessID, cfg, configOptions)

	return sess, nil
}

// ==============================
// 私有握手辅助、初始选项下发与配置项转换
// ==============================

func normalizeACPWorkspacePaths(rawWorkspaceRoot, rawEffectiveCWD string) (string, string, error) {
	workspaceRoot := strings.TrimSpace(rawWorkspaceRoot)
	effectiveCWD := strings.TrimSpace(rawEffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = workspaceRoot
	}
	if workspaceRoot == "" {
		workspaceRoot = effectiveCWD
	}
	if workspaceRoot == "" {
		wd, err := os.Getwd()
		if err != nil {
			return "", "", fmt.Errorf("resolve working directory: %w", err)
		}
		workspaceRoot = wd
		effectiveCWD = wd
	}
	var err error
	if workspaceRoot, err = filepath.Abs(workspaceRoot); err != nil {
		return "", "", fmt.Errorf("resolve absolute workspace root: %w", err)
	}
	if effectiveCWD, err = filepath.Abs(effectiveCWD); err != nil {
		return "", "", fmt.Errorf("resolve absolute cwd: %w", err)
	}
	return workspaceRoot, effectiveCWD, nil
}

func resolveACPSupervisor(deps harness.DriverDeps) (*supervisor.ProcessSupervisor, error) {
	if deps.Supervisor != nil {
		return deps.Supervisor, nil
	}
	sup, err := supervisor.NewProcessSupervisor("", "ephemeral")
	if err != nil {
		return nil, fmt.Errorf("create fallback process supervisor: %w", err)
	}
	return sup, nil
}

// shouldEnableACPTerminalHost 判定当前 ACP 会话是否应向代理声明 ClientCapabilities.Terminal 能力：
// 仅当宿主机注入了 ManagedTerminalRunner 且会话与引擎配置均未设置 disable_acp_terminal_host=true/1 时启用。
func shouldEnableACPTerminalHost(
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) bool {
	if deps.ManagedTerminal == nil {
		return false
	}
	raw := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "disable_acp_terminal_host"),
		configOption(cfg, "disable_acp_terminal_host"),
	)
	return !isTruthyOption(raw)
}

func resolveBGTrackPromoteAfter(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) time.Duration {
	if optionValue(opts.HarnessOptions, bgtrack.PromoteAfterOptionKey) != "" {
		return bgtrack.ParsePromoteAfter(opts.HarnessOptions)
	}
	if cfg != nil && len(cfg.Options) > 0 {
		return bgtrack.ParsePromoteAfter(cfg.Options)
	}
	return bgtrack.DefaultPromoteAfter
}

func initACPConnection(ctx context.Context, conn *acp.ClientSideConnection, cfg ACPLaunchConfig) (acp.InitializeResponse, error) {
	clientName := cfg.ClientName
	if clientName == "" {
		clientName = "verdor-daemon"
	}
	clientVersion := cfg.ClientVersion
	if clientVersion == "" {
		clientVersion = "0.1.0"
	}
	var elicitationCap *acp.ElicitationCapabilities
	if cfg.EnableElicitation {
		elicitationCap = &acp.ElicitationCapabilities{
			Form: &acp.ElicitationFormCapabilities{},
			Url:  &acp.ElicitationUrlCapabilities{},
		}
	}
	return conn.Initialize(ctx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		Meta: acp.Meta{
			"subagent-transcript": json.RawMessage("true"),
		},
		ClientCapabilities: acp.ClientCapabilities{
			Auth: acp.AuthCapabilities{
				Terminal: true,
			},
			Fs: acp.FileSystemCapabilities{
				ReadTextFile:  true,
				WriteTextFile: true,
			},
			Elicitation: elicitationCap,
			Plan:        &acp.PlanCapabilities{},
			Subagents:   &acp.SubagentCapabilities{},
			Session: &acp.ClientSessionCapabilities{
				ConfigOptions: &acp.SessionConfigOptionsCapabilities{
					Boolean: &acp.BooleanConfigOptionCapabilities{},
				},
				Notices:           &acp.NoticeCapabilities{},
				Compaction:        &acp.CompactionCapabilities{},
				PromptSuggestions: &acp.PromptSuggestionsCapabilities{},
			},
			Terminal: cfg.EnableTerminalHost,
		},
		ClientInfo: &acp.Implementation{
			Name:    clientName,
			Version: clientVersion,
		},
	})
}

func prepareACPAdditionalDirs(rawDirs []string, supported bool) []string {
	if !supported || len(rawDirs) == 0 {
		return nil
	}
	merged := mergeAllowedDirs(rawDirs)
	if len(merged) == 0 {
		return nil
	}

	// 防御性剔除系统级 $TMPDIR 根目录（避免下游代理将其作为 Active Workspace 递归监控耗尽 FD）。
	tmpDirs := make(map[string]struct{}, 2)
	if rawTmp := strings.TrimSpace(os.TempDir()); rawTmp != "" {
		cleanTmp := filepath.Clean(rawTmp)
		if abs, err := filepath.Abs(cleanTmp); err == nil {
			cleanTmp = abs
		}
		tmpDirs[cleanTmp] = struct{}{}
		if resolved, err := filepath.EvalSymlinks(cleanTmp); err == nil && resolved != "" {
			tmpDirs[filepath.Clean(resolved)] = struct{}{}
		}
	}

	dirSet := make(map[string]struct{}, len(merged))
	for _, d := range merged {
		dirSet[d] = struct{}{}
	}

	out := make([]string, 0, len(merged))
	for _, d := range merged {
		if _, isSysTmp := tmpDirs[d]; isSysTmp {
			continue
		}
		if resolved, err := filepath.EvalSymlinks(d); err == nil && resolved != "" {
			if _, isSysTmp := tmpDirs[filepath.Clean(resolved)]; isSysTmp {
				continue
			}
		}
		// 若 `<repo>/.git` 对应的父仓库根目录已在 AdditionalDirectories 中，则无需把 `.git` 单独暴露为独立工作区；
		// 仅保留独立 worktree 场景下位于挂载目录之外的外部 GitCommonDir。
		if filepath.Base(d) == ".git" {
			if _, parentPresent := dirSet[filepath.Dir(d)]; parentPresent {
				continue
			}
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func resolveEffectiveACPSystemPrompt(cfg ACPLaunchConfig, hasMCPServers bool) string {
	base := strings.TrimSpace(cfg.BaseSystemPrompt)
	if base == "" {
		base = strings.TrimSpace(cfg.SystemPrompt)
	}
	if !hasMCPServers {
		return base
	}
	return composeEffectiveSystemPrompt(base, cfg.SkillsSummary)
}

func shouldDisableAgyMetaSystemPrompt(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) bool {
	raw := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "disable_agy_meta_system_prompt"),
		configOption(cfg, "disable_agy_meta_system_prompt"),
	)
	return isTruthyOption(raw)
}

func resolveCompactSkillReminder(cfg ACPLaunchConfig) string {
	if explicit := strings.TrimSpace(cfg.CompactSkillReminder); explicit != "" {
		return explicit
	}
	return buildCompactSkillReminderFromSummary(cfg.SkillsSummary)
}

// buildCompactSkillReminderFromSummary 从已按 Bucket 1/2/3 排序的 SkillsSummary 提取前 8 项技能名，
// 构造严格 <= 256 字节的单行压缩重锚提醒，供 Tier C 会话压缩后自动重锚（design/0095）。
func buildCompactSkillReminderFromSummary(summary string) string {
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return ""
	}
	var names []string
	for _, line := range strings.Split(trimmed, "\n") {
		if !strings.HasPrefix(line, "- ") {
			continue
		}
		rest := strings.TrimSpace(strings.TrimPrefix(line, "- "))
		if idx := strings.Index(rest, " — "); idx > 0 {
			rest = strings.TrimSpace(rest[:idx])
		}
		if rest != "" {
			names = append(names, rest)
			if len(names) >= 8 {
				break
			}
		}
	}
	if len(names) == 0 {
		return "[Verdor Skills Reminder] Call verdor_list_skills() / verdor_read_skill(name) before specialized tasks."
	}
	const prefix = "[Verdor Skills Reminder] Key active skills: "
	const suffix = ". Call verdor_read_skill(name) or verdor_list_skills() before specialized tasks."
	for k := len(names); k >= 1; k-- {
		line := prefix + strings.Join(names[:k], ", ") + suffix
		if len(line) <= 256 {
			return line
		}
	}
	return "[Verdor Skills Reminder] Call verdor_list_skills() / verdor_read_skill(name) before specialized tasks."
}

// prepareACPSystemPromptForAgent 按三阶优先级适配 ACP SystemPrompt（design/0095 §工作方式.二.2）：
//   - Tier A：代理声明标准 sessionCapabilities.systemPrompt 时，返回 *acp.SystemPrompt；
//   - Tier B：Antigravity 声明 _meta.antigravity.systemPrompt.append 且未禁用时，返回严格纯 string 载荷的 acp.Meta；
//   - Tier C：其余无原生能力代理，返回留待首轮 <system_instructions> 兜底注入的 fallback 字符串。
func prepareACPSystemPromptForAgent(
	rawPrompt string,
	kind corev1.HarnessKind,
	initResp acp.InitializeResponse,
	disableAgyMeta bool,
) (*acp.SystemPrompt, acp.Meta, string) {
	trimmed := strings.TrimSpace(rawPrompt)
	if trimmed == "" {
		return nil, nil, ""
	}
	if initResp.AgentCapabilities.SessionCapabilities.SystemPrompt != nil {
		return &acp.SystemPrompt{
			Mode:    acp.SystemPromptModeAppend,
			Content: []acp.ContentBlock{acp.TextBlock(trimmed)},
		}, nil, ""
	}
	if kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY &&
		!disableAgyMeta &&
		hasAgySystemPromptAppendCapability(initResp) {
		return nil, buildAgySystemPromptMeta(trimmed), ""
	}
	return nil, nil, trimmed
}

func buildAgySystemPromptMeta(trimmed string) acp.Meta {
	raw, err := json.Marshal(struct {
		SystemPrompt struct {
			Append string `json:"append"`
		} `json:"systemPrompt"`
	}{
		SystemPrompt: struct {
			Append string `json:"append"`
		}{
			Append: trimmed, // agy 1.6.5 硬校验：必须为纯 string
		},
	})
	if err != nil {
		return nil
	}
	return acp.Meta{
		"antigravity": json.RawMessage(raw),
	}
}

func prepareACPSystemPrompt(rawPrompt string, supported bool) (*acp.SystemPrompt, string) {
	trimmed := strings.TrimSpace(rawPrompt)
	if trimmed == "" {
		return nil, ""
	}
	if supported {
		return &acp.SystemPrompt{
			Mode:    acp.SystemPromptModeAppend,
			Content: []acp.ContentBlock{acp.TextBlock(trimmed)},
		}, ""
	}
	// 当底层 ACP 代理未声明 SessionCapabilities.SystemPrompt 能力时，
	// 留存至首轮 StartTurn 以系统指令前导块兜底注入，避免项目库摘要与工作区指令静默丢失。
	return nil, trimmed
}

// buildACPSessionMeta 在保留原 Tier B 系统提示词 _meta 的基础上，为支持协议层免审批元数据的引擎
// （如 Grok Build 的 `_meta.yoloMode: true`）叠加会话级 YOLO 标志，不污染 sess.sysPromptMeta 本身。
func buildACPSessionMeta(base acp.Meta, providerID string, autoApprove bool) acp.Meta {
	if !autoApprove || !strings.EqualFold(strings.TrimSpace(providerID), "grok") {
		return base
	}
	out := make(acp.Meta, len(base)+1)
	maps.Copy(out, base)
	out["yoloMode"] = json.RawMessage("true")
	return out
}

func promptImageCapabilityFromBool(supported bool) corev1.PromptImageCapability {
	if supported {
		return corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED
	}
	return corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSUPPORTED
}

func buildACPObservedCapabilities(
	kind corev1.HarnessKind,
	initResp acp.InitializeResponse,
	nonStreamingOutput bool,
	supportsSkillIsolation bool,
) *corev1.HarnessCapabilities {
	canResume := initResp.AgentCapabilities.LoadSession || initResp.AgentCapabilities.SessionCapabilities.Resume != nil
	supportsFork := initResp.AgentCapabilities.SessionCapabilities.Fork != nil
	caps := defaultACPCapabilities(canResume)
	if nonStreamingOutput {
		caps.SupportsStreaming = false
	}
	caps.SupportsSteer = supportsACPSteering(kind, initResp)
	caps.SupportsSkillIsolation = supportsSkillIsolation
	caps.SupportsMcpOverride = true
	caps.SupportsConversationRollback = supportsFork && canResume
	caps.PromptImageCapability = promptImageCapabilityFromBool(initResp.AgentCapabilities.PromptCapabilities.Image)
	if kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		caps.SupportsCrossProviderContinuation = true
		caps.SupportsNativeModelSwitch = true
		caps.PromptImageCapability = corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED
	}
	return caps
}

func convertACPConfigOptions(raw []acp.SessionConfigOption, autoApprovePermissions bool) []*corev1.SessionConfigOption {
	converted := acpConfigOptionsToProto(raw)
	// 仅在代理原样提供了 mode 配置项时补充 YOLO 候选值（非 YOLO 启动时不改变 configOptions 长度）；
	// 或在代理未提供 mode 配置项但处于 YOLO 启动态时保留合成的当前权限状态（BUG 0205）。
	hasModeOpt := false
	for _, opt := range converted {
		if opt != nil && contracts.IsPermissionModeOption(opt, opt.GetId()) {
			hasModeOpt = true
			break
		}
	}
	if hasModeOpt || autoApprovePermissions {
		preferred := ""
		if autoApprovePermissions {
			preferred = contracts.DefaultYOLOModeValue
		}
		converted = contracts.EnsureYOLOPermissionModeOption(converted, preferred)
	}
	return converted
}

func (s *acpSession) applyInitialSessionOptions(
	ctx context.Context,
	sessionID acp.SessionId,
	cfg ACPLaunchConfig,
	configOptions []acp.SessionConfigOption,
) {
	if mode := strings.TrimSpace(cfg.Mode); mode != "" {
		// 仅当代理握手响应确实声明了可用 modes，且目标模式非隐式 YOLO（或显式存在于 availableModes 中）时才下发 SetSessionMode，
		// 避免对 modes: null 的无原生 mode 代理（如 Grok）发射冗余 RPC 或 acp_set_mode_skipped 伪告警（BUG 0205）。
		if s.hasAnyAvailableModes() && (!cfg.AutoApprovePermissions || !contracts.IsYOLOPermissionMode(mode) || s.hasAvailableMode(mode)) {
			if _, err := s.conn.SetSessionMode(ctx, acp.SetSessionModeRequest{
				SessionId: sessionID,
				ModeId:    acp.SessionModeId(mode),
			}); err != nil {
				s.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventSystemNotice,
					NoticeLevel:     "warn",
					NoticeCode:      "acp_set_mode_skipped",
					NoticeMessage:   fmt.Sprintf("ACP agent did not apply mode %q: %v", mode, err),
					TimestampUnixMs: time.Now().UnixMilli(),
				})
			}
		}
	}

	currentOpts := configOptions
	inferredEffort := ""

	if model := strings.TrimSpace(cfg.Model); model != "" {
		configID := findConfigOptionID(currentOpts, "model", acp.SessionConfigOptionCategoryModel)
		if configID != "" {
			resolvedModel, suffixEffort := resolveACPModelConfigValue(currentOpts, configID, cfg.ModelProvider, model)
			inferredEffort = suffixEffort
			// 目标模型已与握手返回当前值一致时跳过冗余 SetSessionConfigOption，减少延迟并避免诱发无谓 config_option_update。
			if resolvedModel != "" && findSelectConfigCurrentValue(currentOpts, configID) != resolvedModel {
				resp, err := s.conn.SetSessionConfigOption(ctx, acp.SetSessionConfigOptionRequest{
					ValueId: &acp.SetSessionConfigOptionValueId{
						SessionId: sessionID,
						ConfigId:  configID,
						Value:     acp.SessionConfigValueId(resolvedModel),
					},
				})
				if err != nil {
					s.emit(contracts.CanonicalEvent{
						Kind:            contracts.CanonicalEventSystemNotice,
						NoticeLevel:     "warn",
						NoticeCode:      "acp_set_model_skipped",
						NoticeMessage:   fmt.Sprintf("ACP agent did not apply model %q: %v", resolvedModel, err),
						TimestampUnixMs: time.Now().UnixMilli(),
					})
				} else if len(resp.ConfigOptions) > 0 {
					currentOpts = resp.ConfigOptions
					s.setConfigOptions(currentOpts)
				} else {
					s.updateSelectConfigOptionLocal(string(configID), resolvedModel)
				}
			}
		}
	}

	effort := strings.TrimSpace(cfg.Effort)
	if effort == "" {
		effort = inferredEffort
	}
	if effort != "" {
		configID := findConfigOptionID(currentOpts, "thought_level", acp.SessionConfigOptionCategoryThoughtLevel)
		if configID == "" {
			configID = findConfigOptionID(currentOpts, "effort", "")
		}
		if configID == "" {
			configID = findConfigOptionID(currentOpts, "reasoning_effort", "")
		}
		if configID != "" && findSelectConfigCurrentValue(currentOpts, configID) != effort {
			resp, err := s.conn.SetSessionConfigOption(ctx, acp.SetSessionConfigOptionRequest{
				ValueId: &acp.SetSessionConfigOptionValueId{
					SessionId: sessionID,
					ConfigId:  configID,
					Value:     acp.SessionConfigValueId(effort),
				},
			})
			if err != nil {
				s.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventSystemNotice,
					NoticeLevel:     "warn",
					NoticeCode:      "acp_set_effort_skipped",
					NoticeMessage:   fmt.Sprintf("ACP agent did not apply thought_level %q: %v", effort, err),
					TimestampUnixMs: time.Now().UnixMilli(),
				})
			} else if len(resp.ConfigOptions) > 0 {
				s.setConfigOptions(resp.ConfigOptions)
			} else {
				s.updateSelectConfigOptionLocal(string(configID), effort)
			}
		}
	}
}

func findSelectConfigCurrentValue(options []acp.SessionConfigOption, configID acp.SessionConfigId) string {
	for _, opt := range options {
		if opt.Select != nil && opt.Select.Id == configID {
			return strings.TrimSpace(string(opt.Select.CurrentValue))
		}
	}
	return ""
}

func (s *acpSession) updateSelectConfigOptionLocal(optionID, value string) {
	s.mu.Lock()
	for _, opt := range s.configOptions {
		if opt != nil && opt.GetId() == optionID && opt.GetKind() == "select" {
			opt.CurrentValue = value
		}
	}
	s.mu.Unlock()
}

func findConfigOptionID(
	options []acp.SessionConfigOption,
	targetID string,
	targetCategory acp.SessionConfigOptionCategory,
) acp.SessionConfigId {
	for _, opt := range options {
		if opt.Select == nil {
			continue
		}
		if strings.EqualFold(string(opt.Select.Id), targetID) {
			return opt.Select.Id
		}
		if targetCategory != "" && opt.Select.Category != nil && *opt.Select.Category == targetCategory {
			return opt.Select.Id
		}
	}
	return ""
}

func resolveACPModelConfigValue(
	options []acp.SessionConfigOption,
	configID acp.SessionConfigId,
	rawProvider string,
	rawModel string,
) (modelValue string, inferredEffort string) {
	var choices []acp.SessionConfigSelectOption
	for _, opt := range options {
		if opt.Select == nil || opt.Select.Id != configID {
			continue
		}
		if opt.Select.Options.Ungrouped != nil {
			choices = append(choices, (*opt.Select.Options.Ungrouped)...)
		}
		if opt.Select.Options.Grouped != nil {
			for _, grp := range *opt.Select.Options.Grouped {
				choices = append(choices, grp.Options...)
			}
		}
	}
	if len(choices) == 0 {
		return rawModel, ""
	}
	if matched, ok := matchACPModelChoice(choices, rawProvider, rawModel); ok {
		return matched, ""
	}
	// 兼容旧式组合模型 ID（如 "gemini-4-neon-high" -> 基础模型 "gemini-4-neon" + 思考等级 "high"）。
	for _, suffix := range []string{"-xhigh", "-high", "-medium", "-low", "-minimal"} {
		if strings.HasSuffix(strings.ToLower(rawModel), suffix) {
			base := rawModel[:len(rawModel)-len(suffix)]
			if matched, ok := matchACPModelChoice(choices, rawProvider, base); ok {
				return matched, strings.TrimPrefix(suffix, "-")
			}
		}
	}
	return rawModel, ""
}

func matchACPModelChoice(choices []acp.SessionConfigSelectOption, rawProvider, rawModel string) (string, bool) {
	trimmedModel := strings.TrimSpace(rawModel)
	trimmedProv := strings.TrimSpace(rawProvider)
	if trimmedModel == "" {
		return "", false
	}
	for _, ch := range choices {
		if string(ch.Value) == trimmedModel {
			return string(ch.Value), true
		}
	}
	// 兼容 JSON 二元组候选值 `["provider","model"]`（如 DeepSeek Harness ACP）：
	// 优先按 `(provider, model)` 精确路由匹配，缺省 provider 时仅在裸模型名或展示名唯一命中时解析。
	reqProv := trimmedProv
	reqModel := trimmedModel
	if p, m, ok := contracts.SplitCompositeModelOptionValue(trimmedModel); ok {
		reqProv = p
		reqModel = m
	} else if reqProv == "" {
		if p, m, found := strings.Cut(trimmedModel, "/"); found && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
			// 先尝试作为 `provider/model` 精确路由匹配 JSON 元组，不命中时再按完整裸模型名（如 OpenRouter 带斜杠模型）匹配。
			for _, ch := range choices {
				if cp, cm, ok := contracts.ParseJSONModelTuple(string(ch.Value)); ok &&
					strings.EqualFold(cp, strings.TrimSpace(p)) && strings.EqualFold(cm, strings.TrimSpace(m)) {
					return string(ch.Value), true
				}
			}
		}
	}
	if reqProv != "" {
		for _, ch := range choices {
			if cp, cm, ok := contracts.ParseJSONModelTuple(string(ch.Value)); ok &&
				strings.EqualFold(cp, reqProv) && strings.EqualFold(cm, reqModel) {
				return string(ch.Value), true
			}
		}
	}
	uniqueVal := ""
	uniqueCount := 0
	for _, ch := range choices {
		if _, cm, ok := contracts.ParseJSONModelTuple(string(ch.Value)); ok && strings.EqualFold(cm, reqModel) {
			uniqueVal = string(ch.Value)
			uniqueCount++
		}
	}
	if uniqueCount == 1 {
		return uniqueVal, true
	}
	uniqueVal = ""
	uniqueCount = 0
	for _, ch := range choices {
		if _, _, ok := contracts.ParseJSONModelTuple(string(ch.Value)); ok && strings.EqualFold(strings.TrimSpace(ch.Name), reqModel) {
			uniqueVal = string(ch.Value)
			uniqueCount++
		}
	}
	if uniqueCount == 1 {
		return uniqueVal, true
	}
	return "", false
}

func acpConfigOptionsToProto(options []acp.SessionConfigOption) []*corev1.SessionConfigOption {
	if len(options) == 0 {
		return nil
	}
	out := make([]*corev1.SessionConfigOption, 0, len(options))
	for _, opt := range options {
		switch {
		case opt.Select != nil:
			sel := opt.Select
			pbOpt := &corev1.SessionConfigOption{
				Id:           string(sel.Id),
				Name:         sel.Name,
				Kind:         "select",
				CurrentValue: string(sel.CurrentValue),
			}
			if sel.Description != nil {
				pbOpt.Description = *sel.Description
			}
			if sel.Category != nil {
				pbOpt.Category = string(*sel.Category)
			}
			if sel.Options.Ungrouped != nil {
				for _, ch := range *sel.Options.Ungrouped {
					pbChoice := &corev1.SessionConfigChoice{
						Value: string(ch.Value),
						Label: ch.Name,
					}
					if ch.Description != nil {
						pbChoice.Description = *ch.Description
					}
					pbOpt.Choices = append(pbOpt.Choices, pbChoice)
				}
			}
			if sel.Options.Grouped != nil {
				for _, grp := range *sel.Options.Grouped {
					groupLabel := grp.Name
					if groupLabel == "" {
						groupLabel = string(grp.Group)
					}
					for _, ch := range grp.Options {
						pbChoice := &corev1.SessionConfigChoice{
							Value: string(ch.Value),
							Label: ch.Name,
							Group: groupLabel,
						}
						if ch.Description != nil {
							pbChoice.Description = *ch.Description
						}
						pbOpt.Choices = append(pbOpt.Choices, pbChoice)
					}
				}
			}
			out = append(out, pbOpt)

		case opt.Boolean != nil:
			b := opt.Boolean
			pbOpt := &corev1.SessionConfigOption{
				Id:          string(b.Id),
				Name:        b.Name,
				Kind:        "boolean",
				CurrentBool: b.CurrentValue,
			}
			if b.Description != nil {
				pbOpt.Description = *b.Description
			}
			if b.Category != nil {
				pbOpt.Category = string(*b.Category)
			}
			out = append(out, pbOpt)
		}
	}
	return out
}

func parseStrictBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean value %q", raw)
	}
}

func hasConfigChoiceValue(choices []*corev1.SessionConfigChoice, value string) bool {
	for _, ch := range choices {
		if ch != nil && ch.GetValue() == value {
			return true
		}
	}
	return false
}

// buildACPMcpServers 根据会话网关规格与代理在 initialize 阶段声明的 MCP 传输能力构造唯一 `verdor-core` 连接。
//
// 传输优先级：
//  1. 若代理声明支持 `http` 且网关已提供本地 Loopback EndpointURL，优先使用 Streamable HTTP + Bearer Token；
//  2. 否则优雅回退至 `stdio` shim（`verdor mcp-bridge --session <id>`），仅经环境变量注入端点与 Token，
//     严禁将 Token 拼接至命令行参数中。
func buildACPMcpServers(spec *contracts.MCPBridgeSpec, caps acp.McpCapabilities) []acp.McpServer {
	return buildACPMcpServersWithMode(spec, caps, false, false)
}

// buildACPMcpServersWithMode 允许共享连接池按门禁策略强制使用 HTTP MCP 并禁止 stdio shim 泄漏入复用池。
// 当 forceHTTP 为 true 时，即便 caps.Http 为 false 也优先构造 Streamable HTTP 网关定义；
// 当 forbidStdio 为 true 时，绝不构造会造成进程泄漏的 stdio shim 条目。
func buildACPMcpServersWithMode(spec *contracts.MCPBridgeSpec, caps acp.McpCapabilities, forceHTTP bool, forbidStdio bool) []acp.McpServer {
	if spec == nil {
		return []acp.McpServer{}
	}
	serverName := strings.TrimSpace(spec.ServerName)
	if serverName == "" {
		serverName = contracts.DefaultMCPBridgeServerName
	}

	endpoint := strings.TrimSpace(spec.EndpointURL)
	token := strings.TrimSpace(spec.Token)
	if (caps.Http || forceHTTP) && endpoint != "" {
		headers := make([]acp.HttpHeader, 0, 1)
		if token != "" {
			headers = append(headers, acp.HttpHeader{
				Name:  "Authorization",
				Value: "Bearer " + token,
			})
		}
		return []acp.McpServer{
			{
				Http: &acp.McpServerHttpInline{
					Type:    "http",
					Name:    serverName,
					Url:     endpoint,
					Headers: headers,
				},
			},
		}
	}
	if forbidStdio {
		return []acp.McpServer{}
	}

	shimCmd := strings.TrimSpace(spec.ShimCommand)
	if shimCmd == "" {
		return []acp.McpServer{}
	}

	args := make([]string, 0, len(spec.ShimArgs)+3)
	if len(spec.ShimArgs) > 0 {
		for _, a := range spec.ShimArgs {
			// 兜底防线：严禁将明文 Token 拼入命令行参数（防止 ps 泄露）。
			if token != "" && strings.Contains(a, token) {
				continue
			}
			args = append(args, a)
		}
	} else {
		args = append(args, "mcp-bridge")
		if sid := strings.TrimSpace(spec.SessionID); sid != "" {
			args = append(args, "--session", sid)
		}
	}

	envMap := make(map[string]string, len(spec.ShimEnv)+3)
	for k, v := range spec.ShimEnv {
		if strings.TrimSpace(k) != "" {
			envMap[k] = v
		}
	}
	if endpoint != "" {
		envMap[contracts.EnvMCPBridgeEndpoint] = endpoint
	}
	if token != "" {
		envMap[contracts.EnvMCPBridgeToken] = token
	}
	if sid := strings.TrimSpace(spec.SessionID); sid != "" {
		envMap[contracts.EnvMCPBridgeSessionID] = sid
	}

	keys := slices.Sorted(maps.Keys(envMap))

	envVars := make([]acp.EnvVariable, 0, len(keys))
	for _, k := range keys {
		envVars = append(envVars, acp.EnvVariable{
			Name:  k,
			Value: envMap[k],
		})
	}

	return []acp.McpServer{
		{
			Stdio: &acp.McpServerStdio{
				Name:    serverName,
				Command: shimCmd,
				Args:    args,
				Env:     envVars,
			},
		},
	}
}
