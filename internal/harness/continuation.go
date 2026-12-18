package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 跨渠道对话接续驱动路由与解析（design/0050 §2.5）
// ==============================

var _ contracts.ContinuationTargetResolver = (*Registry)(nil)

// ResolveContinuationTarget 按 spec.ProviderID（为空回退 spec.HarnessKind）定位目标驱动，
// 解析其稳定无凭据命名空间键、接收方展示信息、上下文窗口预算与接续准入资格。
func (r *Registry) ResolveContinuationTarget(
	ctx context.Context,
	spec contracts.ContinuationTargetSpec,
) (*contracts.ResolvedContinuationTarget, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: harness registry unavailable", contracts.ErrPreconditionFailed)
	}
	pid := contracts.ResolveEffectiveProviderID(spec.ProviderID, spec.HarnessKind)
	drv, resolvedPID := r.findDriverForContinuation(pid, spec.HarnessKind)
	if drv == nil {
		return nil, fmt.Errorf("%w: target harness %q is not registered", contracts.ErrNotFound, pid)
	}
	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfigByProvider(settingsMap, resolvedPID, drv.Kind())
	if cfgEntry != nil && !cfgEntry.Enabled {
		return nil, fmt.Errorf("%w: target harness %q is disabled", contracts.ErrPreconditionFailed, resolvedPID)
	}

	spec.ProviderID = resolvedPID
	spec.HarnessKind = drv.Kind()
	deps := r.Deps()

	// 解析目标账号（design/0068）：空账号自动回落引擎默认账号；显式指定被禁用或不存在的账号直接阻断。
	resolvedAccountID := strings.TrimSpace(spec.AccountID)
	resolvedAccountLabel := strings.TrimSpace(spec.AccountLabel)
	if acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if resolvedAccountID == "" {
			if defID, _, defErr := acctMgr.ListHarnessAccounts(ctx, resolvedPID); defErr == nil {
				resolvedAccountID = defID
			}
		}
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
		runtimeAcct, rErr := acctMgr.ResolveHarnessAccountRuntime(ctx, resolvedPID, resolvedAccountID)
		if rErr != nil {
			return nil, fmt.Errorf("resolve continuation target account %s/%s: %w", resolvedPID, resolvedAccountID, rErr)
		}
		if runtimeAcct != nil && strings.TrimSpace(runtimeAcct.Label) != "" {
			resolvedAccountLabel = strings.TrimSpace(runtimeAcct.Label)
		}
	} else {
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
	}
	spec.AccountID = resolvedAccountID
	spec.AccountLabel = resolvedAccountLabel

	if cd, ok := drv.(ContinuationDriver); ok {
		resolved, err := cd.ResolveContinuationTarget(ctx, spec, cfgEntry, deps)
		if err != nil {
			return nil, err
		}
		if resolved != nil {
			if strings.TrimSpace(resolved.ProviderID) == "" {
				resolved.ProviderID = resolvedPID
			}
			if strings.TrimSpace(resolved.AccountID) == "" {
				resolved.AccountID = resolvedAccountID
			}
			if resolved.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
				resolved.HarnessKind = drv.Kind()
			}
			if strings.TrimSpace(resolved.NamespaceKey) == "" {
				resolved.NamespaceKey = DefaultNamespaceKey(resolvedPID, drv.Kind(), resolved.AccountRef, "")
			}
			if strings.TrimSpace(resolved.RecipientFingerprint) == "" {
				resolved.RecipientFingerprint = ComputeRecipientFingerprint(
					resolved.ProviderID,
					resolved.NamespaceKey,
					resolved.ModelProvider,
					resolved.AccountRef,
				)
			}
		}
		return resolved, nil
	}

	// 未实现 ContinuationDriver 的驱动（含尚未验证的精选 ACP）：仅支持只读预览，拒绝跨渠道接续。
	nsKey := DefaultNamespaceKey(resolvedPID, drv.Kind(), resolvedAccountID, "")
	return &contracts.ResolvedContinuationTarget{
		ProviderID:            resolvedPID,
		AccountID:             resolvedAccountID,
		HarnessKind:           drv.Kind(),
		ModelProvider:         strings.TrimSpace(spec.ModelProvider),
		ModelID:               strings.TrimSpace(spec.ModelID),
		NamespaceKey:          nsKey,
		AccountRef:            resolvedAccountID,
		RecipientDisplayLabel: resolvedPID,
		RecipientProvider:     resolvedPID,
		RecipientAccountAlias: resolvedAccountLabel,
		RecipientFingerprint:  ComputeRecipientFingerprint(resolvedPID, nsKey, spec.ModelProvider, resolvedAccountID),
		SupportsContinuation:  false,
		BlockedReason:         "该智能体尚未启用对话内跨渠道接续，请使用新建对话。",
	}, nil
}

// ReconcileContinuationTurn 将首轮投递状态未知的核对请求路由至对应驱动执行。
func (r *Registry) ReconcileContinuationTurn(
	ctx context.Context,
	target contracts.ContinuationReconcileTarget,
) (contracts.ContinuationReconcileOutcome, error) {
	if r == nil {
		return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
	}
	pid := contracts.ResolveEffectiveProviderID(target.ProviderID, target.HarnessKind)
	drv, resolvedPID := r.findDriverForContinuation(pid, target.HarnessKind)
	if drv == nil {
		return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrNotFound
	}
	cd, ok := drv.(ContinuationDriver)
	if !ok {
		return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
	}
	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, err
	}
	cfgEntry := lookupHarnessConfigByProvider(settingsMap, resolvedPID, drv.Kind())
	return cd.ReconcileContinuationTurn(ctx, target, cfgEntry, r.Deps())
}

// DefaultNamespaceKey 生成不含明文凭据、模型名与段号的确定性外部句柄命名空间键。
func DefaultNamespaceKey(providerID string, kind corev1.HarnessKind, scopeA, scopeB string) string {
	pid := contracts.ResolveEffectiveProviderID(providerID, kind)
	if pid == "" {
		pid = fmt.Sprintf("kind_%d", int32(kind))
	}
	h := sha256.Sum256([]byte(strings.TrimSpace(scopeA) + "\x00" + strings.TrimSpace(scopeB)))
	return fmt.Sprintf("%s:%s", pid, hex.EncodeToString(h[:6]))
}

// ComputeRecipientFingerprint 计算用于前端确认与后端复验的接收方确定性指纹（严禁包含密钥原文）。
func ComputeRecipientFingerprint(providerID, namespaceKey, modelProvider, accountRef string) string {
	payload := strings.Join([]string{
		strings.TrimSpace(providerID),
		strings.TrimSpace(namespaceKey),
		strings.TrimSpace(modelProvider),
		strings.TrimSpace(accountRef),
	}, "\x00")
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:16])
}

func (r *Registry) findDriverForContinuation(pid string, kind corev1.HarnessKind) (Driver, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if pid != "" {
		if drv := r.drivers[pid]; drv != nil {
			return drv, pid
		}
	}
	if kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		for candidatePID, drv := range r.drivers {
			if drv != nil && drv.Kind() == kind {
				return drv, candidatePID
			}
		}
	}
	return nil, pid
}
