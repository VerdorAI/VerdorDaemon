package bamboo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

// ==============================
// Bamboo 跨渠道对话接续能力实现（design/0050 §2.5）
// ==============================

var _ harness.ContinuationDriver = (*Driver)(nil)

// ResolveContinuationTarget 解析 Bamboo 目标模型对应的实际 BYOK 服务商、脱敏账号别名与上下文窗口预算。
func (d *Driver) ResolveContinuationTarget(
	ctx context.Context,
	spec contracts.ContinuationTargetSpec,
	_ *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*contracts.ResolvedContinuationTarget, error) {
	cfgMgr := d.resolveConfigManager(deps)
	if cfgMgr == nil {
		return nil, fmt.Errorf("%w: bamboo config manager unavailable", contracts.ErrPreconditionFailed)
	}

	modelProv := strings.TrimSpace(spec.ModelProvider)
	modelID := strings.TrimSpace(spec.ModelID)
	target, err := platformai.ResolveModelTarget(ctx, cfgMgr, modelProv, modelID)
	if err != nil {
		return nil, err
	}

	baseURL := strings.TrimSpace(target.Provider.BaseURL)
	if target.Model != nil && strings.TrimSpace(target.Model.BaseURL) != "" {
		baseURL = strings.TrimSpace(target.Model.BaseURL)
	}
	authType := "none"
	accountAlias := "默认配置"
	accountFingerprintInput := "no-auth"
	if target.Auth != nil {
		if t := strings.TrimSpace(target.Auth.Type); t != "" {
			authType = t
		}
		switch authType {
		case "oauth":
			accountAlias = "已登录账号"
			accountFingerprintInput = "oauth:" + hashShort(target.Auth.Access)
		default:
			if strings.TrimSpace(target.Auth.Key) != "" {
				accountAlias = "API 密钥"
				accountFingerprintInput = "key:" + hashShort(target.Auth.Key)
			}
		}
	} else if target.Provider.AuthOptional {
		accountAlias = "免鉴权本地服务"
	}

	nsKey := fmt.Sprintf("bamboo:%s:%s:%s",
		strings.TrimSpace(target.ProviderID),
		hashShort(baseURL),
		hashShort(accountFingerprintInput),
	)
	providerLabel := strings.TrimSpace(target.ProviderID)
	if providerLabel == "" {
		providerLabel = "Bamboo"
	}
	displayLabel := fmt.Sprintf("%s · %s", providerLabel, accountAlias)

	specRes := resolveEffectiveModelSpec(ctx, cfgMgr, d.modelCatalog, target.ProviderID, target.ModelID)

	var ctxWindow uint64
	var reservedOutput uint64 = 4096
	supportsImage := false
	if specRes.Matched && specRes.ContextWindow > 0 {
		ctxWindow = specRes.ContextWindow
	} else if target.Model != nil && target.Model.ContextWindow > 0 {
		ctxWindow = target.Model.ContextWindow
	}
	if target.Model != nil && target.Model.MaxTokens > 0 {
		reservedOutput = target.Model.MaxTokens
	} else if specRes.Matched && specRes.MaxTokens > 0 {
		reservedOutput = specRes.MaxTokens
	}
	if target.Model != nil {
		for _, mod := range target.Model.Input {
			if strings.EqualFold(strings.TrimSpace(mod), "image") {
				supportsImage = true
				break
			}
		}
	}
	if !supportsImage && specRes.Model != nil {
		for _, mod := range specRes.Model.GetInput() {
			if strings.EqualFold(strings.TrimSpace(mod), "image") {
				supportsImage = true
				break
			}
		}
	}

	return &contracts.ResolvedContinuationTarget{
		ProviderID:            "bamboo",
		HarnessKind:           corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider:         target.ProviderID,
		ModelID:               target.ModelID,
		NamespaceKey:          nsKey,
		AccountRef:            hashShort(target.ProviderID + "\x00" + baseURL + "\x00" + accountFingerprintInput),
		RecipientDisplayLabel: displayLabel,
		RecipientProvider:     providerLabel,
		RecipientAccountAlias: accountAlias,
		RecipientFingerprint: harness.ComputeRecipientFingerprint(
			"bamboo",
			nsKey,
			target.ProviderID,
			accountFingerprintInput,
		),
		ContextWindowTokens:  ctxWindow,
		ReservedOutputTokens: reservedOutput,
		SystemOverheadTokens: 2048,
		SupportsImageAttach:  supportsImage,
		SupportsFileAttach:   true,
		SupportsNativeSwitch: true,
		SupportsContinuation: true,
	}, nil
}

// ReconcileContinuationTurn Bamboo 运行于本机进程内存，进程崩溃后无外部持久化会话状态，确认未接纳。
func (d *Driver) ReconcileContinuationTurn(
	_ context.Context,
	_ contracts.ContinuationReconcileTarget,
	_ *contracts.HarnessConfigEntry,
	_ harness.DriverDeps,
) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{
		Status: contracts.ContinuationReconcileUnknown,
		Detail: "Bamboo 无远端会话核对接口",
	}, contracts.ErrUnsupported
}

func hashShort(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:6])
}
