package external

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ==============================
// 导出驱动建会前预热接口实现
// ==============================

var (
	_ harness.WarmupDriver        = (*AntigravityDriver)(nil)
	_ harness.AccountWarmupDriver = (*AntigravityDriver)(nil)
	_ harness.WarmupDriver        = (*ACPDriver)(nil)
	_ harness.WarmupDriver        = (*PiDriver)(nil)
	_ harness.AccountWarmupDriver = (*PiDriver)(nil)
)

const (
	defaultDriverWarmupTimeout     = 15 * time.Second
	maxWarmupModelEffortProbeCount = 24
	perModelEffortProbeTimeout     = 1500 * time.Millisecond
	totalModelEffortProbeBudget    = 6 * time.Second
)

// Warmup 在隔离临时目录内无副作用预热 Antigravity（ACP 协议）以拉取最新可用模型与 Effort 配置项。
// 优先通过 [acpMuxPool.WarmupViaPool] 借用同桶健康活连接执行轻量 `session/new` + `session/close`（零新开进程），
// 或拉起洁净连接留存为桶内热槽；若不满足池化门禁则退回临时 1:1 探测并在结束后立即回收子进程组与临时目录。
func (d *AntigravityDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	return d.WarmupAccount(ctx, cfg, opts, nil, deps)
}

// WarmupAccount 按指定隔离账号无副作用预热 Antigravity 实时可用模型与 Effort 选项（design/0068）。
func (d *AntigravityDriver) WarmupAccount(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	accountID := effectiveAccountID("", account)
	if cfg != nil && !cfg.Enabled {
		res := classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, fmt.Errorf("%w: antigravity harness is disabled in settings", contracts.ErrPreconditionFailed))
		res.AccountID = accountID
		return res, nil
	}
	protoName := resolveAntigravityProtocol(cfg, opts)
	switch protoName {
	case antigravityProtocolStreamJSON:
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:   "antigravity",
			AccountID:    accountID,
			Ready:        true,
			Capabilities: antigravityCapabilities(antigravityProtocolStreamJSON),
		}, nil
	case antigravityProtocolACP:
	default:
		res := classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, fmt.Errorf("%w: unsupported antigravity protocol %q", contracts.ErrInvalidArgument, protoName))
		res.AccountID = accountID
		return res, nil
	}

	warmupCtx, cancel := withDefaultTimeout(ctx, defaultDriverWarmupTimeout)
	defer cancel()

	daemonDir := d.daemonDir
	if daemonDir == "" && deps.Config != nil {
		daemonDir = strings.TrimSpace(deps.Config.Paths().DaemonDir)
	}
	resolved := resolveAntigravityLaunchTarget(cfg, opts, daemonDir, protoName)
	if resolved.err != nil {
		res := classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, fmt.Errorf("%w: antigravity CLI (agy) not found: %v", contracts.ErrPreconditionFailed, resolved.err))
		res.AccountID = accountID
		return res, nil
	}

	tmpDir, err := os.MkdirTemp("", "verdor-warmup-antigravity-*")
	if err != nil {
		return nil, fmt.Errorf("warmup antigravity: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if resolved.source == "managed" && resolved.managedManifest != nil {
		m := resolved.managedManifest
		cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(m.EntryCmd, m.Args)
		launchCfg := ACPLaunchConfig{
			Kind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID: "antigravity",
			Command:    cmdPath,
			Args:       wrappedArgs,
			Env: netproxy.FinalizeChildEnv(buildAntigravityAccountRuntimeEnv(
				enrichedProcessEnv(mergeProfileEnvSlice(buildProcessEnvWithProxy(d.networkProxy(), cfg, opts), m.Env), filepath.Dir(m.EntryCmd)),
				account,
			)),
			SessionID:     "warmup-antigravity",
			WorkspaceRoot: tmpDir,
			EffectiveCWD:  tmpDir,
			Label:         "antigravity-managed-warmup",
			Protocol:      antigravityProtocolACP,
		}
		res, wErr := warmupACPLaunchConfigWithAuth(warmupCtx, launchCfg, deps, nil)
		if res != nil {
			res.AccountID = accountID
		}
		return res, wErr
	}

	openOpts := contracts.OpenSessionOptions{
		SessionID:      "warmup-antigravity",
		WorkspaceRoot:  tmpDir,
		EffectiveCWD:   tmpDir,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:     "antigravity",
		AccountID:      accountID,
		AccountRuntime: account,
		HarnessOptions: writableWarmupOptions(opts),
		IsolationMode:  opts["isolation_mode"],
	}

	plan, err := prepareAntigravityACPLaunchPlanWithProxy(warmupCtx, resolved.binaryPath, openOpts, cfg, deps, d.networkProxy())
	if err != nil {
		res := classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, err)
		res.AccountID = accountID
		return res, nil
	}
	// Antigravity 按项目/工作区隔离池化桶；Warmup 使用的一次性临时目录探完即删，
	// 强制走短生命周期 1:1 探测并在返回前立即回收子进程，避免留下不可复用的孤儿热桶或污染真实项目工作区。
	plan.forceDedicated = true
	res, wErr := warmupACPWithPool(warmupCtx, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, d.muxPool(), plan, tmpDir, deps)
	if res != nil {
		res.AccountID = accountID
	}
	return res, wErr
}

// Warmup 在隔离临时目录内无副作用预热通用 ACP 代理以拉取最新可用模型、思考深度与模式配置项。
// 优先通过 [acpMuxPool.WarmupViaPool] 借用同桶健康活连接执行轻量 `session/new` + `session/close`（零新开进程），
// 或拉起洁净连接留存为桶内热槽；若不满足池化门禁则退回临时 1:1 探测并在结束后立即回收子进程组与临时目录。
func (d *ACPDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	warmupCtx, cancel := withDefaultTimeout(ctx, defaultDriverWarmupTimeout)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "verdor-warmup-acp-*")
	if err != nil {
		return nil, fmt.Errorf("warmup acp: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	openOpts := contracts.OpenSessionOptions{
		SessionID:      "warmup-acp",
		WorkspaceRoot:  tmpDir,
		EffectiveCWD:   tmpDir,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessOptions: writableWarmupOptions(opts),
		IsolationMode:  opts["isolation_mode"],
	}

	plan, err := prepareACPLaunchPlanWithProxy(warmupCtx, openOpts, cfg, deps, d.networkProxy())
	if err != nil {
		return classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_ACP, err), nil
	}
	return warmupACPWithPool(warmupCtx, corev1.HarnessKind_HARNESS_KIND_ACP, d.muxPool(), plan, tmpDir, deps)
}

// Warmup 在隔离临时会话目录内轻量启动 `pi --mode rpc`，直接复用建会期水合得到的全部动态配置项
// （模型目录、真实 7 档思考深度、权限模式、队列策略与自动压缩开关），完成后立即销毁临时目录与子进程组。
func (d *PiDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	return d.WarmupAccount(ctx, cfg, opts, nil, deps)
}

// WarmupAccount 按指定隔离账号无副作用预热 Pi 动态配置项（design/0068）。
func (d *PiDriver) WarmupAccount(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	accountID := effectiveAccountID("", account)
	warmupCtx, cancel := withPiWarmupDeadline(ctx, cfg, opts)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "verdor-warmup-pi-*")
	if err != nil {
		return nil, fmt.Errorf("pi warmup: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	mergedOpts := writableWarmupOptions(opts)
	mergedOpts["session_dir"] = tmpDir

	sess, err := d.Open(warmupCtx, contracts.OpenSessionOptions{
		SessionID:      "warmup-pi",
		WorkspaceRoot:  tmpDir,
		EffectiveCWD:   tmpDir,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_PI,
		ProviderID:     "pi",
		AccountID:      accountID,
		AccountRuntime: account,
		HarnessOptions: mergedOpts,
		IsolationMode:  opts["isolation_mode"],
	}, cfg, deps)
	if err != nil {
		res := classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_PI, err)
		res.AccountID = accountID
		return res, nil
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer closeCancel()
		_ = sess.Close(closeCtx)
	}()

	if piSess, ok := sess.(*piSession); ok {
		piSess.probePerModelThinkingLevels(warmupCtx, opts["model"])
	}

	var configOpts []*corev1.SessionConfigOption
	if cfgSess, ok := sess.(contracts.ConfigOptionsSession); ok {
		configOpts = cfgSess.ConfigOptions()
	}
	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		ProviderID:    "pi",
		AccountID:     accountID,
		Ready:         true,
		ConfigOptions: configOpts,
		Capabilities:  sess.Capabilities(),
	}, nil
}

func withPiWarmupDeadline(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
) (context.Context, context.CancelFunc) {
	isoMode := resolveIsolationMode(opts["isolation_mode"], cfg)
	allowExt := strings.TrimSpace(opts["allow_extensions"])
	if allowExt == "" && cfg != nil && cfg.Options != nil {
		allowExt = strings.TrimSpace(cfg.Options["allow_extensions"])
	}
	timeout := 10 * time.Second
	if isoMode == contracts.HarnessIsolationModePassthrough || allowExt != "" {
		timeout = 25 * time.Second
	}
	return withDefaultTimeout(ctx, timeout)
}

// ==============================
// 私有预热探测与认证失败分类辅助
// ==============================

func warmupACPWithPool(
	ctx context.Context,
	kind corev1.HarnessKind,
	pool *acpMuxPool,
	plan *acpDriverLaunchPlan,
	tmpDir string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	if !plan.forceDedicated && pool != nil {
		configOpts, observedCaps, fallback, err := pool.WarmupViaPool(ctx, plan.acquireReq, tmpDir)
		if err != nil {
			return classifyWarmupOpenError(kind, err), nil
		}
		if !fallback {
			return &contracts.WarmupResult{
				HarnessKind:   kind,
				Ready:         true,
				ConfigOptions: configOpts,
				Capabilities:  observedCaps,
			}, nil
		}
	}

	sess, err := OpenACPSession(ctx, plan.dedicatedCfg, deps)
	if err != nil {
		return classifyWarmupOpenError(kind, err), nil
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer closeCancel()
		_ = sess.Close(closeCtx)
	}()

	var configOpts []*corev1.SessionConfigOption
	if cfgSess, ok := sess.(contracts.ConfigOptionsSession); ok {
		configOpts = cfgSess.ConfigOptions()
		configOpts = probeACPPerModelEffortsViaSetter(ctx, configOpts, func(probeCtx context.Context, modelOptionID, modelValue string) ([]*corev1.SessionConfigOption, error) {
			return cfgSess.SetConfigOption(probeCtx, modelOptionID, modelValue, false, false)
		})
	}
	return &contracts.WarmupResult{
		HarnessKind:   kind,
		Ready:         true,
		ConfigOptions: configOpts,
		Capabilities:  sess.Capabilities(),
	}, nil
}

func classifyWarmupOpenError(kind corev1.HarnessKind, err error) *contracts.WarmupResult {
	msg := strings.TrimSpace(err.Error())
	if errors.Is(err, contracts.ErrIsolationProfileConflict) {
		return &contracts.WarmupResult{
			HarnessKind:  kind,
			Ready:        false,
			AuthRequired: false,
			ErrorMessage: msg,
		}
	}
	lower := strings.ToLower(msg)
	authRequired := strings.Contains(lower, "auth") ||
		strings.Contains(lower, "login") ||
		strings.Contains(lower, "log in") ||
		strings.Contains(lower, "sign in") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "unauthenticated") ||
		strings.Contains(lower, "credential") ||
		strings.Contains(lower, "api key") ||
		strings.Contains(lower, "apikey") ||
		strings.Contains(lower, "token expired") ||
		strings.Contains(msg, "未登录") ||
		strings.Contains(msg, "授权")
	return &contracts.WarmupResult{
		HarnessKind:  kind,
		Ready:        false,
		AuthRequired: authRequired,
		ErrorMessage: msg,
	}
}

func writableWarmupOptions(opts map[string]string) map[string]string {
	out := make(map[string]string, len(opts))
	maps.Copy(out, opts)
	return out
}

func isEffortConfigOption(opt *corev1.SessionConfigOption) bool {
	if opt == nil {
		return false
	}
	cat := strings.ToLower(strings.TrimSpace(opt.GetCategory()))
	if cat == "thought_level" || cat == "reasoning_effort" || cat == "effort" || cat == "thinking" {
		return true
	}
	id := strings.ToLower(strings.TrimSpace(opt.GetId()))
	return id == "thought_level" || id == "reasoning_effort" || id == "effort" || id == "thinking"
}

func findModelAndEffortOptions(opts []*corev1.SessionConfigOption) (modelOpt *corev1.SessionConfigOption, effortOpt *corev1.SessionConfigOption) {
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if modelOpt == nil {
			cat := strings.ToLower(strings.TrimSpace(opt.GetCategory()))
			id := strings.ToLower(strings.TrimSpace(opt.GetId()))
			if cat == "model" || id == "model" {
				modelOpt = opt
				continue
			}
		}
		if effortOpt == nil && isEffortConfigOption(opt) {
			effortOpt = opt
		}
	}
	return modelOpt, effortOpt
}

func cloneLeafEffortChoices(choices []*corev1.SessionConfigChoice) []*corev1.SessionConfigChoice {
	if len(choices) == 0 {
		return nil
	}
	out := make([]*corev1.SessionConfigChoice, 0, len(choices))
	for _, c := range choices {
		if c == nil || (strings.TrimSpace(c.GetValue()) == "" && strings.TrimSpace(c.GetLabel()) == "") {
			continue
		}
		out = append(out, &corev1.SessionConfigChoice{
			Value:       c.GetValue(),
			Label:       c.GetLabel(),
			Description: c.GetDescription(),
			Group:       c.GetGroup(),
		})
	}
	return out
}

func applyModelEffortToChoice(choice *corev1.SessionConfigChoice, effortOpt *corev1.SessionConfigOption) {
	if choice == nil {
		return
	}
	choice.EffortProbed = true
	if effortOpt == nil || len(effortOpt.GetChoices()) == 0 {
		choice.EffortChoices = nil
		choice.DefaultEffort = ""
		return
	}
	choice.EffortChoices = cloneLeafEffortChoices(effortOpt.GetChoices())
	choice.DefaultEffort = strings.TrimSpace(effortOpt.GetCurrentValue())
}

// probeACPPerModelEffortsViaSetter 在预热期对 ACP 会话的每个候选模型执行轻量切模探测，
// 收集真实模型级思考深度档位（含显式不支持思考深度的空列表模型）并回填至各模型 choice。
// 返回克隆后的配置项列表，严格保持初始激活模型与初始思考深度不变。
func probeACPPerModelEffortsViaSetter(
	ctx context.Context,
	initialOpts []*corev1.SessionConfigOption,
	setModel func(probeCtx context.Context, modelOptionID, modelValue string) ([]*corev1.SessionConfigOption, error),
) []*corev1.SessionConfigOption {
	cloned := contracts.CloneSessionConfigOptions(initialOpts)
	modelOpt, initialEffortOpt := findModelAndEffortOptions(cloned)
	if modelOpt == nil || len(modelOpt.Choices) == 0 {
		return cloned
	}

	initialModel := strings.TrimSpace(modelOpt.GetCurrentValue())
	if initialModel != "" {
		for _, ch := range modelOpt.Choices {
			if ch != nil && strings.EqualFold(strings.TrimSpace(ch.GetValue()), initialModel) {
				applyModelEffortToChoice(ch, initialEffortOpt)
				break
			}
		}
	}

	if setModel == nil {
		return cloned
	}
	modelOptionID := strings.TrimSpace(modelOpt.GetId())
	if modelOptionID == "" {
		modelOptionID = "model"
	}

	deadline := time.Now().Add(totalModelEffortProbeBudget)
	probed := 0
	lastSetModel := ""
	for _, ch := range modelOpt.Choices {
		if ch == nil || ch.GetEffortProbed() {
			continue
		}
		val := strings.TrimSpace(ch.GetValue())
		if val == "" {
			continue
		}
		if probed >= maxWarmupModelEffortProbeCount {
			break
		}
		if ctx != nil && ctx.Err() != nil {
			break
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		callTimeout := perModelEffortProbeTimeout
		if remaining < callTimeout {
			callTimeout = remaining
		}
		parentCtx := ctx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		probeCtx, cancel := context.WithTimeout(parentCtx, callTimeout)
		nextOpts, err := setModel(probeCtx, modelOptionID, val)
		cancel()
		probed++
		if err != nil {
			continue
		}
		lastSetModel = val
		if len(nextOpts) == 0 {
			continue
		}
		_, effOpt := findModelAndEffortOptions(nextOpts)
		applyModelEffortToChoice(ch, effOpt)
	}

	// 探测完成后切回初始模型，避免会话停留在最后探测的模型上落盘污染状态（design/0046）。
	if lastSetModel != "" && initialModel != "" && !strings.EqualFold(lastSetModel, initialModel) {
		parentCtx := ctx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		restoreCtx, cancel := context.WithTimeout(parentCtx, perModelEffortProbeTimeout)
		_, _ = setModel(restoreCtx, modelOptionID, initialModel)
		cancel()
	}

	return cloned
}
