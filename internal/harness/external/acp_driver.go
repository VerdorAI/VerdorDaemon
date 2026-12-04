package external

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 导出常量、驱动与入口方法
// ==============================

// EnvACPCommand 指定当 `settings.json` 未显式配置 `harnesses.acp.binary_path` 或
// `harnesses.acp.options.command` 时用于定位通用 ACP 代理可执行文件的回退环境变量名。
const EnvACPCommand = "VERDOR_ACP_COMMAND"

// ACPDriver 面向任意兼容 ACP v2 协议的代理程序实现 [harness.Driver] 接口，
// 通过 `github.com/coder/acp-go-sdk` 基于 stdio JSON-RPC 2.0 管理会话通信。
type ACPDriver struct{}

// NewACPDriver 创建通用 ACP 执行引擎驱动实例。
func NewACPDriver() *ACPDriver {
	return &ACPDriver{}
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_ACP]。
func (d *ACPDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ACP
}

// Probe 检查当前宿主机与配置中是否存在合法且可执行的 ACP 代理命令。
// 若配置显式禁用了 ACP、未指定命令或可执行文件不存在，返回 `Available = false` 及明确诊断原因。
func (d *ACPDriver) Probe(_ context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:           "acp",
		DisplayName:  "ACP (Agent Client Protocol)",
		Protocol:     "acp",
		Capabilities: defaultACPCapabilities(true),
	}
	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	rawCmd := resolveACPCommand(cfg, nil)
	if rawCmd == "" {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf(
			"no ACP agent command configured (set harnesses.acp.binary_path, harnesses.acp.options.command, or %s)",
			EnvACPCommand,
		)
		return info
	}

	resolved, err := resolveExecutable(rawCmd)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("ACP executable %q not found: %v", rawCmd, err)
		return info
	}

	info.Available = true
	info.Version = fmt.Sprintf("acp-v%d (%s)", acp.ProtocolVersionNumber, filepath.Base(resolved))
	return info
}

// Open 在 [supervisor.ProcessSupervisor] 隔离控制下启动配置好的 ACP 代理子进程，
// 并完成协议 `initialize` 与 `session/resume` / `session/load` / `session/new` 握手。
// 若配置禁用或命令无法解析，直接返回包裹 [contracts.ErrPreconditionFailed] 的错误。
func (d *ACPDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: acp harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	rawCmd := resolveACPCommand(cfg, opts.HarnessOptions)
	if rawCmd == "" {
		return nil, fmt.Errorf("%w: no ACP command configured", contracts.ErrPreconditionFailed)
	}
	binPath, err := resolveExecutable(rawCmd)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve ACP command %q: %v", contracts.ErrPreconditionFailed, rawCmd, err)
	}

	args := parseArgsOption(firstNonEmpty(optionValue(opts.HarnessOptions, "args"), configOption(cfg, "args")))
	env := buildProcessEnv(cfg, opts.HarnessOptions)

	addDirs := mergeAllowedDirs(
		parseListOption(firstNonEmpty(optionValue(opts.HarnessOptions, "add_dir"), optionValue(opts.HarnessOptions, "add_dirs"), configOption(cfg, "add_dir"), configOption(cfg, "add_dirs"))),
		opts.SandboxAllowedPaths,
	)

	rawMode := firstNonEmpty(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configPermissionMode(cfg),
	)
	autoApprove := isTruthyOption(firstNonEmpty(
		optionValue(opts.HarnessOptions, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	)) || contracts.IsYOLOPermissionMode(rawMode)

	launchCfg := ACPLaunchConfig{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:                binPath,
		Args:                   args,
		Env:                    env,
		SessionID:              opts.SessionID,
		WorkspaceRoot:          opts.WorkspaceRoot,
		EffectiveCWD:           opts.EffectiveCWD,
		ExternalSessionID:      opts.ExternalSessionID,
		Label:                  "acp",
		Protocol:               "acp",
		Mode:                   rawMode,
		Model:                  firstNonEmpty(optionValue(opts.HarnessOptions, "model"), opts.ModelID),
		Effort:                 firstNonEmpty(optionValue(opts.HarnessOptions, "effort"), configOption(cfg, "effort")),
		AdditionalDirs:         addDirs,
		SandboxAllowedPaths:    opts.SandboxAllowedPaths,
		SystemPrompt:           composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		MCPBridge:              opts.MCPBridge,
		AutoApprovePermissions: autoApprove,
		RestartOnModeSwitch:    true,
	}
	return OpenACPSession(ctx, launchCfg, deps)
}

// ==============================
// 私有契约断言、能力声明与命令解析
// ==============================

var _ harness.Driver = (*ACPDriver)(nil)

func defaultACPCapabilities(supportsResume bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsSteer:           false,
		SupportsFollowUp:        false,
		SupportsApprovalRewrite: false,
		SupportsCheckpointUndo:  false,
		UsesCoreModelCatalog:    false,
		SupportsSessionResume:   supportsResume,
		SupportsStreaming:       true,
		SupportsToolApproval:    true,
		SupportsSkillIsolation:  false,
		SupportsMcpOverride:     true,
	}
}

func resolveACPCommand(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	if v := optionValue(opts, "command"); v != "" {
		return v
	}
	if v := optionValue(opts, "binary_path"); v != "" {
		return v
	}
	if cfg != nil {
		if v := strings.TrimSpace(cfg.BinaryPath); v != "" {
			return v
		}
		if v := configOption(cfg, "command"); v != "" {
			return v
		}
	}
	return strings.TrimSpace(os.Getenv(EnvACPCommand))
}
