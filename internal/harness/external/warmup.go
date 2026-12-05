package external

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 导出驱动建会前预热接口实现
// ==============================

var (
	_ harness.WarmupDriver = (*AntigravityDriver)(nil)
	_ harness.WarmupDriver = (*ACPDriver)(nil)
	_ harness.WarmupDriver = (*PiDriver)(nil)
)

const defaultDriverWarmupTimeout = 15 * time.Second

// Warmup 在隔离临时目录内无副作用预热 Antigravity（ACP 协议）以拉取最新可用模型与 Effort 配置项，
// 探测结束后立即调用 session/close（若支持）并回收子进程组与临时目录。
func (d *AntigravityDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	protoName := resolveAntigravityProtocol(cfg, opts)
	if protoName == antigravityProtocolStreamJSON {
		return &contracts.WarmupResult{
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			Ready:       true,
		}, nil
	}
	return warmupViaConfigOptionsOpen(ctx, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, d, cfg, opts, deps)
}

// Warmup 在隔离临时目录内无副作用预热通用 ACP 代理以拉取最新可用模型、思考深度与模式配置项，
// 探测结束后立即优雅关闭并回收子进程组与临时目录。
func (d *ACPDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	return warmupViaConfigOptionsOpen(ctx, corev1.HarnessKind_HARNESS_KIND_ACP, d, cfg, opts, deps)
}

// Warmup 在隔离临时会话目录内轻量启动 `pi --mode rpc`，通过只读 `get_state` 与可选 `get_available_models`
// 提取可用模型列表与思考深度选项，完成后立即销毁临时目录与子进程组，不留磁盘残留。
func (d *PiDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	warmupCtx, cancel := withWarmupDeadline(ctx)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "verdor-warmup-pi-*")
	if err != nil {
		return nil, fmt.Errorf("pi warmup: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	mergedOpts := cloneStringMap(opts)
	mergedOpts["session_dir"] = tmpDir

	sess, err := d.Open(warmupCtx, contracts.OpenSessionOptions{
		SessionID:      "warmup-pi",
		WorkspaceRoot:  tmpDir,
		EffectiveCWD:   tmpDir,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_PI,
		HarnessOptions: mergedOpts,
	}, cfg, deps)
	if err != nil {
		return classifyWarmupOpenError(corev1.HarnessKind_HARNESS_KIND_PI, err), nil
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer closeCancel()
		_ = sess.Close(closeCtx)
	}()

	piSess, ok := sess.(*piSession)
	if !ok {
		return &contracts.WarmupResult{
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
			Ready:       true,
		}, nil
	}

	configOpts := collectPiWarmupConfigOptions(warmupCtx, piSess)
	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		Ready:         true,
		ConfigOptions: configOpts,
	}, nil
}

// ==============================
// 私有预热探测与认证失败分类辅助
// ==============================

func warmupViaConfigOptionsOpen(
	ctx context.Context,
	kind corev1.HarnessKind,
	drv harness.Driver,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	warmupCtx, cancel := withWarmupDeadline(ctx)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "verdor-warmup-*")
	if err != nil {
		return nil, fmt.Errorf("warmup %s: create temp dir: %w", kind.String(), err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	sess, err := drv.Open(warmupCtx, contracts.OpenSessionOptions{
		SessionID:      "warmup-" + strings.ToLower(kind.String()),
		WorkspaceRoot:  tmpDir,
		EffectiveCWD:   tmpDir,
		HarnessKind:    kind,
		HarnessOptions: cloneStringMap(opts),
	}, cfg, deps)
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
	}
	return &contracts.WarmupResult{
		HarnessKind:   kind,
		Ready:         true,
		ConfigOptions: configOpts,
	}, nil
}

func withWarmupDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultDriverWarmupTimeout)
}

func classifyWarmupOpenError(kind corev1.HarnessKind, err error) *contracts.WarmupResult {
	msg := strings.TrimSpace(err.Error())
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

func cloneStringMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func collectPiWarmupConfigOptions(ctx context.Context, sess *piSession) []*corev1.SessionConfigOption {
	var (
		currentProvider string
		currentModelID  string
		thinkingLevel   string
		thinkingLevels  []string
		choices         []*corev1.SessionConfigChoice
	)

	if stateResp, err := sess.sendCommand(ctx, piRPCRequest{Type: "get_state"}); err == nil && stateResp.Success && len(stateResp.Data) > 0 {
		var st struct {
			Model *struct {
				Provider string `json:"provider"`
				ID       string `json:"id"`
				Name     string `json:"name"`
			} `json:"model"`
			ThinkingLevel  string   `json:"thinkingLevel"`
			ThinkingLevels []string `json:"thinkingLevels"`
		}
		if json.Unmarshal(stateResp.Data, &st) == nil {
			if st.Model != nil {
				currentProvider = strings.TrimSpace(st.Model.Provider)
				currentModelID = strings.TrimSpace(st.Model.ID)
			}
			thinkingLevel = strings.TrimSpace(st.ThinkingLevel)
			thinkingLevels = st.ThinkingLevels
		}
	}

	if modelsResp, err := sess.sendCommand(ctx, piRPCRequest{Type: "get_available_models"}); err == nil && modelsResp.Success && len(modelsResp.Data) > 0 {
		choices = parsePiAvailableModelChoices(modelsResp.Data)
	}

	currentValue := formatPiCompositeModel(currentProvider, currentModelID)
	if currentValue != "" {
		found := false
		for _, c := range choices {
			if c.GetValue() == currentValue || c.GetValue() == currentModelID {
				found = true
				currentValue = c.GetValue()
				break
			}
		}
		if !found {
			label := currentModelID
			if label == "" {
				label = currentValue
			}
			choices = append([]*corev1.SessionConfigChoice{{
				Value: currentValue,
				Label: label,
				Group: currentProvider,
			}}, choices...)
		}
	}

	var out []*corev1.SessionConfigOption
	if len(choices) > 0 {
		if currentValue == "" {
			currentValue = choices[0].GetValue()
		}
		out = append(out, &corev1.SessionConfigOption{
			Id:           "model",
			Name:         "模型",
			Category:     "model",
			Kind:         "select",
			CurrentValue: currentValue,
			Choices:      choices,
		})
	}

	if thinkingLevel != "" || len(thinkingLevels) > 0 {
		if len(thinkingLevels) == 0 {
			thinkingLevels = []string{"off", "minimal", "low", "medium", "high"}
		}
		effortChoices := make([]*corev1.SessionConfigChoice, 0, len(thinkingLevels))
		seen := make(map[string]struct{}, len(thinkingLevels))
		for _, lvl := range thinkingLevels {
			trimmed := strings.TrimSpace(lvl)
			if trimmed == "" {
				continue
			}
			if _, ok := seen[trimmed]; ok {
				continue
			}
			seen[trimmed] = struct{}{}
			effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
				Value: trimmed,
				Label: strings.ToUpper(trimmed[:1]) + trimmed[1:],
			})
		}
		if thinkingLevel != "" {
			if _, ok := seen[thinkingLevel]; !ok {
				effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
					Value: thinkingLevel,
					Label: strings.ToUpper(thinkingLevel[:1]) + thinkingLevel[1:],
				})
			}
		}
		if len(effortChoices) > 0 {
			if thinkingLevel == "" {
				thinkingLevel = effortChoices[0].GetValue()
			}
			out = append(out, &corev1.SessionConfigOption{
				Id:           "thought_level",
				Name:         "思考深度",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: thinkingLevel,
				Choices:      effortChoices,
			})
		}
	}

	return out
}

func parsePiAvailableModelChoices(raw json.RawMessage) []*corev1.SessionConfigChoice {
	type piModelEntry struct {
		Provider string `json:"provider"`
		ID       string `json:"id"`
		Name     string `json:"name"`
	}
	var entries []piModelEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		var wrapper struct {
			Models          []piModelEntry `json:"models"`
			AvailableModels []piModelEntry `json:"availableModels"`
		}
		if err2 := json.Unmarshal(raw, &wrapper); err2 == nil {
			if len(wrapper.Models) > 0 {
				entries = wrapper.Models
			} else {
				entries = wrapper.AvailableModels
			}
		}
	}
	if len(entries) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(entries))
	choices := make([]*corev1.SessionConfigChoice, 0, len(entries))
	for _, entry := range entries {
		val := formatPiCompositeModel(entry.Provider, entry.ID)
		if val == "" {
			continue
		}
		if _, ok := seen[val]; ok {
			continue
		}
		seen[val] = struct{}{}
		label := strings.TrimSpace(entry.Name)
		if label == "" {
			label = strings.TrimSpace(entry.ID)
		}
		choices = append(choices, &corev1.SessionConfigChoice{
			Value: val,
			Label: label,
			Group: strings.TrimSpace(entry.Provider),
		})
	}
	return choices
}

func formatPiCompositeModel(provider, modelID string) string {
	p := strings.TrimSpace(provider)
	m := strings.TrimSpace(modelID)
	if m == "" {
		return ""
	}
	if p != "" && !strings.Contains(m, "/") {
		return p + "/" + m
	}
	return m
}
