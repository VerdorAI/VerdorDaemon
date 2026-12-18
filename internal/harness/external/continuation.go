package external

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 外部执行引擎跨渠道对话接续能力实现（design/0050 §2.5）
// 首批开放：Codex、Pi、Antigravity (仅 ACP 模式)；第二批：Claude Code（接口预置、白名单待第二批开放）。
// ==============================

var (
	_ harness.ContinuationDriver = (*CodexDriver)(nil)
	_ harness.ContinuationDriver = (*PiDriver)(nil)
	_ harness.ContinuationDriver = (*AntigravityDriver)(nil)
	_ harness.ContinuationDriver = (*ClaudeCodeDriver)(nil)
)

// ResolveContinuationTarget 解析 Codex 目标命名空间、脱敏账号标识与接续准入能力。
func (d *CodexDriver) ResolveContinuationTarget(
	_ context.Context,
	spec contracts.ContinuationTargetSpec,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*contracts.ResolvedContinuationTarget, error) {
	isoMode := resolveContinuationIsolationMode(cfg, spec.HarnessOptions)
	hostRoot := resolveHostScope(deps)
	accountID := contracts.NormalizeAccountID(spec.AccountID)
	accountScope := strings.TrimSpace(os.Getenv("CODEX_HOME"))
	if accountScope == "" {
		accountScope = "default-codex-home"
	}
	if !contracts.IsDefaultAccountID(accountID) {
		accountScope = "account:" + accountID
	}
	alias := strings.TrimSpace(spec.AccountLabel)
	if alias == "" {
		alias = "本机已登录账号"
	}
	nsKey := fmt.Sprintf("codex:%s:%s", shortDigest(hostRoot+"\x00"+isoMode), shortDigest(accountScope))
	launchJSON := buildSanitizedContinuationLaunchJSON(spec.EffectiveCWD, spec.WorkspaceRoot, isoMode, "")

	return &contracts.ResolvedContinuationTarget{
		ProviderID:            "codex",
		AccountID:             accountID,
		HarnessKind:           corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelProvider:         strings.TrimSpace(spec.ModelProvider),
		ModelID:               strings.TrimSpace(spec.ModelID),
		NamespaceKey:          nsKey,
		AccountRef:            accountID,
		RecipientDisplayLabel: fmt.Sprintf("Codex · %s", alias),
		RecipientProvider:     "Codex",
		RecipientAccountAlias: alias,
		RecipientFingerprint:  harness.ComputeRecipientFingerprint("codex", nsKey, spec.ModelProvider, accountScope),
		ContextWindowTokens:   0, // 由运行期预检或模型目录元数据补充，绝不编造虚假定值
		ReservedOutputTokens:  4096,
		SystemOverheadTokens:  2048,
		SupportsImageAttach:   true,
		SupportsFileAttach:    true,
		SupportsNativeSwitch:  true,
		SupportsContinuation:  true,
		SanitizedLaunchJSON:   launchJSON,
	}, nil
}

// ReconcileContinuationTurn Codex 断线/崩溃后无法在无活跃复用连接时盲猜远端 Thread 投递结果，返回 ErrUnsupported 交由人工核对。
func (d *CodexDriver) ReconcileContinuationTurn(
	_ context.Context,
	_ contracts.ContinuationReconcileTarget,
	_ *contracts.HarnessConfigEntry,
	_ harness.DriverDeps,
) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

// ResolveContinuationTarget 解析 Pi 目标命名空间、脱敏接收方信息与接续准入能力。
func (d *PiDriver) ResolveContinuationTarget(
	_ context.Context,
	spec contracts.ContinuationTargetSpec,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*contracts.ResolvedContinuationTarget, error) {
	isoMode := resolveContinuationIsolationMode(cfg, spec.HarnessOptions)
	hostRoot := resolveHostScope(deps)
	accountID := contracts.NormalizeAccountID(spec.AccountID)
	modelProv := strings.TrimSpace(spec.ModelProvider)
	accountScope := modelProv
	if accountScope == "" {
		accountScope = "default-pi-provider"
	}
	if !contracts.IsDefaultAccountID(accountID) {
		accountScope = fmt.Sprintf("account:%s:%s", accountID, accountScope)
	}
	nsKey := fmt.Sprintf("pi:%s:%s", shortDigest(hostRoot+"\x00"+isoMode), shortDigest(accountScope))
	launchJSON := buildSanitizedContinuationLaunchJSON(spec.EffectiveCWD, spec.WorkspaceRoot, isoMode, "")

	alias := strings.TrimSpace(spec.AccountLabel)
	if alias == "" {
		alias = "本机配置"
	}
	providerLabel := "Pi"
	displayLabel := fmt.Sprintf("Pi · %s", alias)
	if modelProv != "" {
		providerLabel = modelProv
		if !contracts.IsDefaultAccountID(accountID) {
			displayLabel = fmt.Sprintf("Pi · %s (%s)", modelProv, alias)
		} else {
			displayLabel = fmt.Sprintf("Pi · %s", modelProv)
		}
	}

	return &contracts.ResolvedContinuationTarget{
		ProviderID:            "pi",
		AccountID:             accountID,
		HarnessKind:           corev1.HarnessKind_HARNESS_KIND_PI,
		ModelProvider:         modelProv,
		ModelID:               strings.TrimSpace(spec.ModelID),
		NamespaceKey:          nsKey,
		AccountRef:            accountID,
		RecipientDisplayLabel: displayLabel,
		RecipientProvider:     providerLabel,
		RecipientAccountAlias: alias,
		RecipientFingerprint:  harness.ComputeRecipientFingerprint("pi", nsKey, modelProv, accountScope),
		ContextWindowTokens:   0,
		ReservedOutputTokens:  4096,
		SystemOverheadTokens:  2048,
		SupportsImageAttach:   true,
		SupportsFileAttach:    true,
		SupportsNativeSwitch:  true,
		SupportsContinuation:  true,
		SanitizedLaunchJSON:   launchJSON,
	}, nil
}

// ReconcileContinuationTurn Pi 无法凭空判定未落盘首轮是否被上游模型计费，保守返回 ErrUnsupported。
func (d *PiDriver) ReconcileContinuationTurn(
	_ context.Context,
	_ contracts.ContinuationReconcileTarget,
	_ *contracts.HarnessConfigEntry,
	_ harness.DriverDeps,
) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

// ResolveContinuationTarget 解析 Antigravity 目标能力：仅 ACP 模式开放首批接续，stream-json 降级模式禁用接续。
func (d *AntigravityDriver) ResolveContinuationTarget(
	_ context.Context,
	spec contracts.ContinuationTargetSpec,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*contracts.ResolvedContinuationTarget, error) {
	protoName := resolveAntigravityProtocol(cfg, spec.HarnessOptions)
	isoMode := resolveContinuationIsolationMode(cfg, spec.HarnessOptions)
	hostRoot := resolveHostScope(deps)
	accountID := contracts.NormalizeAccountID(spec.AccountID)
	accountScope := protoName
	if !contracts.IsDefaultAccountID(accountID) {
		accountScope = fmt.Sprintf("account:%s:%s", accountID, protoName)
	}
	nsKey := fmt.Sprintf("antigravity:%s:%s", shortDigest(hostRoot+"\x00"+isoMode), shortDigest(accountScope))
	launchJSON := buildSanitizedContinuationLaunchJSON(spec.EffectiveCWD, spec.WorkspaceRoot, isoMode, protoName)

	alias := strings.TrimSpace(spec.AccountLabel)
	if alias == "" {
		alias = "本机已登录账号"
	}
	isACP := protoName != antigravityProtocolStreamJSON
	blocked := ""
	if !isACP {
		blocked = "当前 Antigravity 处于非 ACP 兼容模式，暂不支持对话内跨渠道接续。"
	}

	return &contracts.ResolvedContinuationTarget{
		ProviderID:            "antigravity",
		AccountID:             accountID,
		HarnessKind:           corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ModelProvider:         strings.TrimSpace(spec.ModelProvider),
		ModelID:               strings.TrimSpace(spec.ModelID),
		NamespaceKey:          nsKey,
		AccountRef:            accountID,
		RecipientDisplayLabel: fmt.Sprintf("Antigravity · %s", alias),
		RecipientProvider:     "Antigravity",
		RecipientAccountAlias: alias,
		RecipientFingerprint:  harness.ComputeRecipientFingerprint("antigravity", nsKey, spec.ModelProvider, accountScope),
		ContextWindowTokens:   0,
		ReservedOutputTokens:  4096,
		SystemOverheadTokens:  2048,
		SupportsImageAttach:   isACP,
		SupportsFileAttach:    isACP,
		SupportsNativeSwitch:  isACP,
		SupportsContinuation:  isACP,
		BlockedReason:         blocked,
		SanitizedLaunchJSON:   launchJSON,
	}, nil
}

// ReconcileContinuationTurn Antigravity 断线未知态保守返回 ErrUnsupported，交由人工核对隔离。
func (d *AntigravityDriver) ReconcileContinuationTurn(
	_ context.Context,
	_ contracts.ContinuationReconcileTarget,
	_ *contracts.HarnessConfigEntry,
	_ harness.DriverDeps,
) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

// ResolveContinuationTarget 预置 Claude Code 接续解析；按既定白名单排入第二批，首期默认仅只读预览（可通过 harness_options 显式开启实验）。
func (d *ClaudeCodeDriver) ResolveContinuationTarget(
	_ context.Context,
	spec contracts.ContinuationTargetSpec,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*contracts.ResolvedContinuationTarget, error) {
	isoMode := resolveContinuationIsolationMode(cfg, spec.HarnessOptions)
	hostRoot := resolveHostScope(deps)
	accountID := contracts.NormalizeAccountID(spec.AccountID)
	accountScope := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR"))
	if accountScope == "" {
		accountScope = "default-claude-config"
	}
	if !contracts.IsDefaultAccountID(accountID) {
		accountScope = "account:" + accountID
	}
	alias := strings.TrimSpace(spec.AccountLabel)
	if alias == "" {
		alias = "本机已登录账号"
	}
	nsKey := fmt.Sprintf("claude-code:%s:%s", shortDigest(hostRoot+"\x00"+isoMode), shortDigest(accountScope))
	launchJSON := buildSanitizedContinuationLaunchJSON(spec.EffectiveCWD, spec.WorkspaceRoot, isoMode, "")

	explicitAllow := strings.EqualFold(optionValue(spec.HarnessOptions, "enable_continuation"), "true") ||
		strings.EqualFold(configOption(cfg, "enable_continuation"), "true")
	blocked := ""
	if !explicitAllow {
		blocked = "Claude Code 跨渠道接续将于下一批验证后开放，当前请使用新建对话。"
	}

	return &contracts.ResolvedContinuationTarget{
		ProviderID:            "claude-code",
		AccountID:             accountID,
		HarnessKind:           corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ModelProvider:         strings.TrimSpace(spec.ModelProvider),
		ModelID:               strings.TrimSpace(spec.ModelID),
		NamespaceKey:          nsKey,
		AccountRef:            accountID,
		RecipientDisplayLabel: fmt.Sprintf("Claude Code · %s", alias),
		RecipientProvider:     "Claude Code",
		RecipientAccountAlias: alias,
		RecipientFingerprint:  harness.ComputeRecipientFingerprint("claude-code", nsKey, spec.ModelProvider, accountScope),
		ContextWindowTokens:   0,
		ReservedOutputTokens:  4096,
		SystemOverheadTokens:  2048,
		SupportsImageAttach:   true,
		SupportsFileAttach:    true,
		SupportsNativeSwitch:  true,
		SupportsContinuation:  explicitAllow,
		BlockedReason:         blocked,
		SanitizedLaunchJSON:   launchJSON,
	}, nil
}

// ReconcileContinuationTurn Claude Code 断线未知态保守返回 ErrUnsupported。
func (d *ClaudeCodeDriver) ReconcileContinuationTurn(
	_ context.Context,
	_ contracts.ContinuationReconcileTarget,
	_ *contracts.HarnessConfigEntry,
	_ harness.DriverDeps,
) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

func resolveHostScope(deps harness.DriverDeps) string {
	if deps.Config != nil {
		if dir := strings.TrimSpace(deps.Config.Paths().HostDir); dir != "" {
			return dir
		}
	}
	return "default-host"
}

func resolveContinuationIsolationMode(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	return resolveIsolationMode(optionValue(opts, "isolation_mode"), cfg)
}

func buildSanitizedContinuationLaunchJSON(effectiveCWD, workspaceRoot, isoMode, protoName string) string {
	m := map[string]string{}
	if v := strings.TrimSpace(effectiveCWD); v != "" {
		m["effective_cwd"] = v
	}
	if v := strings.TrimSpace(workspaceRoot); v != "" {
		m["workspace_root"] = v
	}
	if v := strings.TrimSpace(isoMode); v != "" {
		m["isolation_mode"] = v
	}
	if v := strings.TrimSpace(protoName); v != "" {
		m["protocol"] = v
	}
	if len(m) == 0 {
		return "{}"
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func shortDigest(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:6])
}
