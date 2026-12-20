package config

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出外部智能体多账号 gRPC 钩子与 RPC 处理器（design/0068）
// ==============================

// WithOnAccountMutated 注册在单个外部引擎账号增删改或切换默认账号后触发的精准失效与通知钩子。
func (h *ConfigServiceHandler) WithOnAccountMutated(fn func(providerID, accountID string)) *ConfigServiceHandler {
	h.onAccountMutated = fn
	return h
}

// SetOnAccountMutated 挂载单个外部引擎账号变更回调（支持构造后按需装配）。
func (h *ConfigServiceHandler) SetOnAccountMutated(fn func(providerID, accountID string)) {
	if h != nil {
		h.onAccountMutated = fn
	}
}

// SetActiveAccountTurnChecker 挂载账号活跃回合数检查回调，用于阻止删除或停用正在执行任务的账号。
func (h *ConfigServiceHandler) SetActiveAccountTurnChecker(fn func(ctx context.Context, providerID, accountID string) (int, error)) {
	if h != nil {
		h.activeAccountTurnChecker = fn
	}
}

// SetAccountHistorySessionCounter 挂载账号历史会话计数回调，用于在删除确认时告知受影响的只读历史会话数。
func (h *ConfigServiceHandler) SetAccountHistorySessionCounter(fn func(ctx context.Context, providerID, accountID string) (uint32, error)) {
	if h != nil {
		h.accountHistorySessionCounter = fn
	}
}

// SetLiveAccountCatalogProvider 挂载实时融合引擎认证态与账号摘要的查询回调。
func (h *ConfigServiceHandler) SetLiveAccountCatalogProvider(fn func(ctx context.Context, providerID string) (string, []*corev1.HarnessAccountSummary, error)) {
	if h != nil {
		h.liveAccountCatalogProvider = fn
	}
}

// ListHarnessAccounts 列举指定外部智能体引擎的默认账号与全部受管账号摘要（严格脱敏，不含任何明文密钥）。
func (h *ConfigServiceHandler) ListHarnessAccounts(ctx context.Context, req *corev1.ListHarnessAccountsRequest) (*corev1.ListHarnessAccountsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, mapConfigError(err)
	}

	if h.liveAccountCatalogProvider != nil {
		defaultID, accounts, err := h.liveAccountCatalogProvider(ctx, pid)
		if err == nil {
			return &corev1.ListHarnessAccountsResponse{
				ProviderId:       pid,
				DefaultAccountId: contracts.NormalizeAccountID(defaultID),
				Accounts:         accounts,
			}, nil
		}
	}

	acctMgr, ok := h.manager.(contracts.HarnessAccountConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness account manager not supported")
	}
	defaultID, accounts, err := acctMgr.ListHarnessAccounts(ctx, pid)
	if err != nil {
		return nil, mapConfigError(err)
	}
	out := make([]*corev1.HarnessAccountSummary, 0, len(accounts))
	for _, a := range accounts {
		envKeys, authHint, hasAuth, _ := acctMgr.HarnessAccountAuthSummary(ctx, pid, a.AccountID)
		out = append(out, buildHarnessAccountSummaryProto(pid, a, defaultID, envKeys, authHint, hasAuth))
	}
	return &corev1.ListHarnessAccountsResponse{
		ProviderId:       pid,
		DefaultAccountId: defaultID,
		Accounts:         out,
	}, nil
}

// CreateHarnessAccount 为指定外部引擎新建独立受管账号（0700 隔离目录 + 可选 0600 auth.json 环境变量凭据）。
func (h *ConfigServiceHandler) CreateHarnessAccount(ctx context.Context, req *corev1.CreateHarnessAccountRequest) (*corev1.CreateHarnessAccountResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness account creation is disabled by host settings"); err != nil {
		return nil, err
	}
	acctMgr, ok := h.manager.(contracts.HarnessAccountConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness account manager not supported")
	}

	pid := contracts.NormalizeProviderID(req.GetProviderId())
	created, envKeys, authHint, err := acctMgr.CreateHarnessAccount(ctx, contracts.CreateHarnessAccountSpec{
		ProviderID:         pid,
		Label:              req.GetLabel(),
		Kind:               contracts.HarnessAccountKindFromProto(req.GetKind()),
		AuthMode:           req.GetAuthMode(),
		Env:                req.GetEnv(),
		CopyModelsTemplate: req.GetCopyModelsTemplate(),
		SetAsDefault:       req.GetSetAsDefault(),
	})
	if err != nil {
		return nil, mapConfigError(err)
	}

	defaultID, _, _ := acctMgr.ListHarnessAccounts(ctx, pid)
	h.notifyAccountMutated(pid, created.AccountID)

	summary := buildHarnessAccountSummaryProto(pid, *created, defaultID, envKeys, authHint, len(envKeys) > 0)
	return &corev1.CreateHarnessAccountResponse{
		Account: summary,
	}, nil
}

// UpdateHarnessAccount 增量修改指定外部引擎账号的展示别名、启用状态或环境变量凭据。
func (h *ConfigServiceHandler) UpdateHarnessAccount(ctx context.Context, req *corev1.UpdateHarnessAccountRequest) (*corev1.UpdateHarnessAccountResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" || strings.TrimSpace(req.GetAccountId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id and account_id are required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness account modification is disabled by host settings"); err != nil {
		return nil, err
	}
	acctMgr, ok := h.manager.(contracts.HarnessAccountConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness account manager not supported")
	}

	pid := contracts.NormalizeProviderID(req.GetProviderId())
	aid := contracts.NormalizeAccountID(req.GetAccountId())

	// 正在运行中的账号不允许被停用。
	if req.Enabled != nil && !*req.Enabled && h.activeAccountTurnChecker != nil {
		if activeCount, cerr := h.activeAccountTurnChecker(ctx, pid, aid); cerr == nil && activeCount > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "account %s/%s has %d active running session(s); wait for them to finish before disabling", pid, aid, activeCount)
		}
	}

	updated, envKeys, authHint, err := acctMgr.UpdateHarnessAccount(ctx, contracts.UpdateHarnessAccountSpec{
		ProviderID:   pid,
		AccountID:    aid,
		Label:        req.Label,
		Enabled:      req.Enabled,
		Env:          req.GetEnv(),
		UnsetEnvKeys: req.GetUnsetEnvKeys(),
	})
	if err != nil {
		return nil, mapConfigError(err)
	}

	defaultID, _, _ := acctMgr.ListHarnessAccounts(ctx, pid)
	h.notifyAccountMutated(pid, updated.AccountID)

	summary := buildHarnessAccountSummaryProto(pid, *updated, defaultID, envKeys, authHint, len(envKeys) > 0)
	return &corev1.UpdateHarnessAccountResponse{
		Account: summary,
	}, nil
}

// DeleteHarnessAccount 移除非默认托管账号：拦截活跃回合、检查历史会话确认、删除配置/凭据并回收隔离目录。
func (h *ConfigServiceHandler) DeleteHarnessAccount(ctx context.Context, req *corev1.DeleteHarnessAccountRequest) (*corev1.DeleteHarnessAccountResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" || strings.TrimSpace(req.GetAccountId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id and account_id are required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness account deletion is disabled by host settings"); err != nil {
		return nil, err
	}
	acctMgr, ok := h.manager.(contracts.HarnessAccountConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness account manager not supported")
	}

	pid := contracts.NormalizeProviderID(req.GetProviderId())
	aid := contracts.NormalizeAccountID(req.GetAccountId())
	if aid == contracts.DefaultHarnessAccountID {
		return nil, status.Error(codes.FailedPrecondition, "host default account cannot be deleted")
	}

	if h.activeAccountTurnChecker != nil {
		activeCount, cerr := h.activeAccountTurnChecker(ctx, pid, aid)
		if cerr != nil {
			return nil, status.Errorf(codes.Internal, "check active account turns: %v", cerr)
		}
		if activeCount > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "account %s/%s has %d active running session(s); stop or finish them before deleting", pid, aid, activeCount)
		}
	}

	var historySessions uint32
	if h.accountHistorySessionCounter != nil {
		if count, herr := h.accountHistorySessionCounter(ctx, pid, aid); herr == nil {
			historySessions = count
		}
	} else if acctStore, ok := h.store.(contracts.AccountUsageStore); ok && acctStore != nil {
		if count, herr := acctStore.CountSessionsByProviderAccount(ctx, pid, aid); herr == nil {
			historySessions = count
		}
	}

	if historySessions > 0 && !req.GetAcknowledgeHistorySessions() {
		return nil, status.Errorf(codes.FailedPrecondition, "account %s/%s is referenced by %d history session(s); pass acknowledge_history_sessions=true to confirm deletion", pid, aid, historySessions)
	}

	deleted, fallbackDefault, _, err := acctMgr.DeleteHarnessAccount(ctx, pid, aid)
	if err != nil {
		return nil, mapConfigError(err)
	}
	if deleted {
		if rmErr := RemoveHarnessAccountDir(h.manager.Paths().StateDir, pid, aid); rmErr != nil {
			return nil, mapConfigError(rmErr)
		}
		if acctStore, ok := h.store.(contracts.AccountUsageStore); ok && acctStore != nil {
			_ = acctStore.DeleteQuotaCache(ctx, pid, aid)
		}
		h.notifyAccountMutated(pid, aid)
	}

	return &corev1.DeleteHarnessAccountResponse{
		Deleted:                     deleted,
		FallbackDefaultAccountId:    fallbackDefault,
		AffectedHistorySessionCount: historySessions,
	}, nil
}

// SetDefaultHarnessAccount 将指定账号切换为该引擎的默认建会账号。
func (h *ConfigServiceHandler) SetDefaultHarnessAccount(ctx context.Context, req *corev1.SetDefaultHarnessAccountRequest) (*corev1.SetDefaultHarnessAccountResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" || strings.TrimSpace(req.GetAccountId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id and account_id are required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness default account modification is disabled by host settings"); err != nil {
		return nil, err
	}
	acctMgr, ok := h.manager.(contracts.HarnessAccountConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness account manager not supported")
	}

	pid := contracts.NormalizeProviderID(req.GetProviderId())
	defaultID, err := acctMgr.SetDefaultHarnessAccount(ctx, pid, req.GetAccountId())
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyAccountMutated(pid, defaultID)
	return &corev1.SetDefaultHarnessAccountResponse{
		ProviderId:       pid,
		DefaultAccountId: defaultID,
	}, nil
}

// GetHarnessThirdPartyModels 读取指定外部引擎与账号的原生第三方模型与提供商配置（严格脱敏），
// 支持 Codex / Claude Code / Pi（Pi 为只读模式），并对每条模型走 ResolveEffectiveSpec 富化上下文识别状态（design/0069）。
func (h *ConfigServiceHandler) GetHarnessThirdPartyModels(ctx context.Context, req *corev1.GetHarnessThirdPartyModelsRequest) (*corev1.GetHarnessThirdPartyModelsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	tpMgr, ok := h.manager.(contracts.HarnessThirdPartyModelsManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness third-party models manager not supported")
	}
	cfg, err := tpMgr.GetHarnessThirdPartyModels(ctx, req.GetProviderId(), req.GetAccountId())
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.enrichThirdPartyModelsConfig(ctx, cfg, true)
	return &corev1.GetHarnessThirdPartyModelsResponse{Config: cfg}, nil
}

// SaveHarnessThirdPartyModels 将用户编辑后的第三方提供商与自定义模型双向写回原生配置，
// Codex 写回原生 model_context_window 时自动清理幽篁冲突显式覆写，并精准驱逐目标账号缓存与广播变更通知。
func (h *ConfigServiceHandler) SaveHarnessThirdPartyModels(ctx context.Context, req *corev1.SaveHarnessThirdPartyModelsRequest) (*corev1.SaveHarnessThirdPartyModelsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness third-party model modification is disabled by host settings"); err != nil {
		return nil, err
	}
	tpMgr, ok := h.manager.(contracts.HarnessThirdPartyModelsManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness third-party models manager not supported")
	}
	updated, err := tpMgr.SaveHarnessThirdPartyModels(ctx, req)
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.enrichThirdPartyModelsConfig(ctx, updated, false)
	pid := normalizeThirdPartyModelsProviderID(req.GetProviderId())
	aid := contracts.NormalizeAccountID(req.GetAccountId())
	h.notifyAccountMutated(pid, aid)
	return &corev1.SaveHarnessThirdPartyModelsResponse{Config: updated}, nil
}

// ==============================
// 私有账号摘要构造与失效通知助手
// ==============================

func (h *ConfigServiceHandler) enrichThirdPartyModelsConfig(
	ctx context.Context,
	cfg *corev1.HarnessThirdPartyModelsConfig,
	mergeObserved bool,
) {
	if h == nil || cfg == nil || !cfg.GetSupported() {
		return
	}
	var modelsCfg *contracts.ModelsConfig
	if h.manager != nil {
		modelsCfg, _ = h.manager.Models(ctx)
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
	}

	scopePID := normalizeThirdPartyModelsProviderID(cfg.GetProviderId())
	normAcct := normalizeBindingAccountID(cfg.GetAccountId())

	if mergeObserved {
		var piCfg *PiNativeModelConfig
		if scopePID == "pi" && h.manager != nil {
			if parsed, err := ReadPiNativeModelConfig(h.manager.Paths().HomeDir); err == nil && parsed != nil && parsed.Exists {
				piCfg = parsed
			}
		}
		observed := collectObservedEngineCustomModels(ctx, h.store, h.unmatchedRing, modelsCfg, h.modelCatalog, piCfg, scopePID, normAcct)
		if len(observed) > 0 {
			existing := make(map[string]struct{}, len(cfg.Models))
			for _, m := range cfg.Models {
				if m != nil && strings.TrimSpace(m.GetModelId()) != "" {
					existing[strings.ToLower(strings.TrimSpace(m.GetModelId()))] = struct{}{}
				}
			}
			for _, mid := range observed {
				low := strings.ToLower(strings.TrimSpace(mid))
				if _, dup := existing[low]; dup {
					continue
				}
				existing[low] = struct{}{}
				cfg.Models = append(cfg.Models, &corev1.HarnessThirdPartyModelEntry{
					ModelId:     mid,
					DisplayName: mid,
					ProviderId:  scopePID,
					Description: "近期会话观测",
				})
			}
		}
	}

	for _, entry := range cfg.Models {
		if entry == nil || strings.TrimSpace(entry.GetModelId()) == "" {
			continue
		}
		var nativeCtx uint64
		var nativeSrc string
		if entry.GetContextWindow() > 0 && isValidContextWindowRange(entry.GetContextWindow()) {
			switch scopePID {
			case "codex":
				nativeCtx = entry.GetContextWindow()
				nativeSrc = modelcatalog.MatchSourceNativeCodex
			case "pi":
				nativeCtx = entry.GetContextWindow()
				nativeSrc = modelcatalog.MatchSourceNativePi
			}
		}
		res := modelcatalog.ResolveEffectiveSpec(modelsCfg, h.modelCatalog, modelcatalog.EffectiveSpecInput{
			ScopeProviderID:     scopePID,
			AccountID:           normAcct,
			ModelID:             entry.GetModelId(),
			NativeContextWindow: nativeCtx,
			NativeSource:        nativeSrc,
		})
		entry.CatalogRef = res.CatalogRef
		entry.MatchSource = res.MatchSource
		entry.EffectiveContextWindow = res.ContextWindow
		if res.Matched && strings.TrimSpace(res.DisplayName) != "" {
			entry.CachedDisplayName = strings.TrimSpace(res.DisplayName)
		}
	}
}

func buildHarnessAccountSummaryProto(
	providerID string,
	acct contracts.HarnessAccountConfig,
	defaultAccountID string,
	envKeys []string,
	authHint string,
	hasEnvAuth bool,
) *corev1.HarnessAccountSummary {
	aid := contracts.NormalizeAccountID(acct.AccountID)
	authState := corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN
	if acct.AuthMode == contracts.HarnessAccountAuthModeEnvProfile {
		if hasEnvAuth {
			authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
		} else {
			authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
		}
	}
	return &corev1.HarnessAccountSummary{
		AccountId:      aid,
		Label:          acct.Label,
		Kind:           contracts.HarnessAccountKindToProto(acct.Kind),
		AuthMode:       acct.AuthMode,
		AuthState:      authState,
		MaskedIdentity: acct.MaskedIdentity,
		PlanLabel:      acct.PlanLabel,
		IsDefault:      aid == contracts.NormalizeAccountID(defaultAccountID),
		Enabled:        acct.Enabled,
		EnvKeys:        envKeys,
		AuthHint:       authHint,
		CreatedUnixMs:  acct.CreatedUnixMs,
		LastUsedUnixMs: acct.LastUsedUnixMs,
	}
}

func (h *ConfigServiceHandler) notifyAccountMutated(providerID, accountID string) {
	if h.onAccountMutated != nil {
		h.onAccountMutated(providerID, accountID)
		return
	}
	if h.onProviderConfigMutated != nil {
		h.onProviderConfigMutated(providerID)
	}
	h.notifyConfigMutated()
}
