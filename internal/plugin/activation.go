package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出开放插件激活态评估常量与批量入口（design/0102）
// ==============================

const (
	activationBatchConcurrency = 4                       // 单批动态激活评估最大并发数
	activationDynamicTimeout   = 1500 * time.Millisecond // 单插件动态激活钩子硬超时上限
	activationMaxStatBudget    = 64                      // 单插件静态文件探测共享总 Stat 次数上限
	activationMinTTLMs         = 5_000                   // 动态激活结果建议缓存下限（5 秒）
	activationDefaultTTLMs     = 30_000                  // 动态激活结果默认缓存窗口（30 秒）
	activationMaxTTLMs         = 300_000                 // 动态激活结果建议缓存上限（300 秒）
	activationMaxDraftRepoIDs  = 64                      // 欢迎态草稿仓库 ID 列表上限
	activationCacheMaxEntries  = 512                     // 内存指纹缓存最大条目数
)

type cachedActivationResult struct {
	pluginID  string
	result    *corev1.PluginActivationResult
	expiresAt time.Time
}

// InvalidateActivationCache 清除指定插件（pluginID 为空时清除全部插件）的动态激活态指纹缓存（design/0102）。
func (b *Broker) InvalidateActivationCache(pluginID string) {
	if b == nil {
		return
	}
	pid := strings.TrimSpace(pluginID)
	b.activationCacheMu.Lock()
	defer b.activationCacheMu.Unlock()
	if len(b.activationCache) == 0 {
		return
	}
	if pid == "" {
		clear(b.activationCache)
		return
	}
	for k, ent := range b.activationCache {
		if ent.pluginID == pid {
			delete(b.activationCache, k)
		}
	}
}

// EvaluatePluginActivations 批量评估当前上下文下各启用插件右侧栏页签的激活状态（design/0102）。
//
// 严格遵循三运行时（builtin / wasm / grpc）100% 一致的求值流水线：
//  1. 经由 ResolveActivationTargets / ResolveInvocationScope 解析权威作用域与真实物理仓库根（欢迎态仅信任已校验 repo_ids，绝不把 $HOME 当项目根）；
//  2. 先执行纯静态规则求值（contexts / allowArchivedSession / 顶层前提 / 1 层 anyOf / os.OpenRoot 限额 Stat / 持锁语义判空 settings & secrets），
//     静态未通过或 dynamicCheck=false 时立即短路返回，零插件进程调用；
//  3. 仅对静态通过且显式声明 dynamicCheck=true 的插件按指纹缓存 → 单批并发上限 4 → 单插件 1500ms 硬超时统一派发动态钩子，
//     遇超时、熔断、Unimplemented 或瞬时异常时按 Fail-Open 降级返回 Active=true, Degraded=true。
func (b *Broker) EvaluatePluginActivations(
	ctx context.Context,
	req *corev1.EvaluatePluginActivationsRequest,
) (*corev1.EvaluatePluginActivationsResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	actCtx := req.GetContext()
	if actCtx == nil {
		actCtx = &corev1.PluginActivationContext{
			Surface:     "right_side",
			ContextKind: "welcome",
		}
	}

	locale := b.resolveBrokerLocale(ctx, req.GetLocale())
	surface := strings.ToLower(strings.TrimSpace(actCtx.GetSurface()))
	if surface == "" {
		surface = "right_side"
	}
	sessionID := strings.TrimSpace(actCtx.GetSessionId())
	contextKind := strings.ToLower(strings.TrimSpace(actCtx.GetContextKind()))
	if contextKind == "" {
		if sessionID != "" {
			contextKind = "session"
		} else {
			contextKind = "welcome"
		}
	}
	if contextKind == "welcome" {
		sessionID = ""
	}
	isWelcome := contextKind == "welcome"
	isArchived := !isWelcome && actCtx.GetIsArchivedSession()
	rawWSRoot := strings.TrimSpace(actCtx.GetWorkspaceRoot())
	repoIDs := normalizeDraftRepoIDs(actCtx.GetRepoIds())

	scope, targets := b.resolveActivationScopeAndTargets(ctx, rawWSRoot, sessionID, repoIDs, isWelcome)
	hasWorkspace, hasGitRepo, gitHostKinds := summarizeActivationTargets(targets)

	discoverRoot := ""
	if isWelcome {
		if len(targets) > 0 {
			discoverRoot = targets[0].PhysicalRoot
		}
	} else {
		discoverRoot = rawWSRoot
		if discoverRoot == "" && len(targets) > 0 {
			discoverRoot = targets[0].PhysicalRoot
		}
	}
	pluginsEnabled, all := b.discover(ctx, discoverRoot)
	if !pluginsEnabled {
		return &corev1.EvaluatePluginActivationsResponse{}, nil
	}

	candidates := selectActivationCandidates(b, all, req.GetPluginIds())
	if len(candidates) == 0 {
		return &corev1.EvaluatePluginActivationsResponse{}, nil
	}

	evalInput := activationEvalInput{
		surface:      surface,
		contextKind:  contextKind,
		sessionID:    sessionID,
		isArchived:   isArchived,
		locale:       locale,
		repoIDs:      repoIDs,
		scope:        scope,
		targets:      targets,
		hasWorkspace: hasWorkspace,
		hasGitRepo:   hasGitRepo,
		gitHostKinds: gitHostKinds,
	}

	results := make([]*corev1.PluginActivationResult, len(candidates))
	sem := make(chan struct{}, activationBatchConcurrency)
	var wg sync.WaitGroup

	for i, dp := range candidates {
		wg.Add(1)
		go func(idx int, pluginEntry *discoveredPlugin) {
			defer wg.Done()
			results[idx] = b.evaluateSinglePluginActivation(ctx, pluginEntry, evalInput, sem)
		}(i, dp)
	}
	wg.Wait()

	filtered := make([]*corev1.PluginActivationResult, 0, len(results))
	for _, r := range results {
		if r != nil {
			filtered = append(filtered, r)
		}
	}
	return &corev1.EvaluatePluginActivationsResponse{Results: filtered}, nil
}

// ==============================
// 私有纯静态规则求值、统一动态派发与缓存辅助
// ==============================

type activationEvalInput struct {
	surface      string
	contextKind  string
	sessionID    string
	isArchived   bool
	locale       string
	repoIDs      []string
	scope        InvocationScope
	targets      []ActivationMountTarget
	hasWorkspace bool
	hasGitRepo   bool
	gitHostKinds []string
}

func normalizeDraftRepoIDs(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, min(len(raw), activationMaxDraftRepoIDs))
	for _, item := range raw {
		id := strings.TrimSpace(item)
		if id == "" || slices.Contains(out, id) {
			continue
		}
		out = append(out, id)
		if len(out) >= activationMaxDraftRepoIDs {
			break
		}
	}
	return out
}

func selectActivationCandidates(b *Broker, all []*discoveredPlugin, requestedIDs []string) []*discoveredPlugin {
	byID := make(map[string]*discoveredPlugin, len(all))
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.manifest.RightSide == nil || !dp.manifest.RightSide.Register {
			continue
		}
		if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUIRightSide) {
			continue
		}
		if b.requireExecutable(dp) != nil {
			continue
		}
		// 工作区同名插件优先覆盖全局插件，与 findPlugin 保持一致。
		if prev, exists := byID[dp.manifest.ID]; !exists || (dp.source == "workspace" && prev.source != "workspace") {
			byID[dp.manifest.ID] = dp
		}
	}

	if len(requestedIDs) > 0 {
		out := make([]*discoveredPlugin, 0, len(requestedIDs))
		seen := make(map[string]struct{}, len(requestedIDs))
		for _, rawID := range requestedIDs {
			id := strings.TrimSpace(rawID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if dp, ok := byID[id]; ok {
				out = append(out, dp)
			}
		}
		return out
	}

	out := make([]*discoveredPlugin, 0, len(byID))
	for _, dp := range all {
		if dp == nil || dp.manifest == nil {
			continue
		}
		if winner := byID[dp.manifest.ID]; winner != dp {
			continue
		}
		if dp.manifest.RightSide.Activation != nil && dp.manifest.RightSide.Activation.RequiresDaemonEvaluation() {
			out = append(out, dp)
		}
	}
	return out
}

func (b *Broker) resolveActivationScopeAndTargets(
	ctx context.Context,
	workspaceRoot, sessionID string,
	repoIDs []string,
	isWelcome bool,
) (InvocationScope, []ActivationMountTarget) {
	providers := b.callback.domainProviders()
	if providers.ActivationResolver != nil {
		scope, targets, err := providers.ActivationResolver.ResolveActivationTargets(ctx, workspaceRoot, sessionID, repoIDs, isWelcome)
		if err == nil {
			return scope, targets
		}
	}

	var scope InvocationScope
	if providers.ScopeResolver != nil {
		if resolved, err := providers.ScopeResolver.ResolveInvocationScope(ctx, workspaceRoot, sessionID, repoIDs); err == nil {
			scope = resolved
		}
	}

	// 兜底逻辑（主要用于未装配 ActivationResolver 的隔离单元测试）：
	// 欢迎态严禁将 workspaceRoot 或 $HOME 视为有效工作区根。
	if isWelcome {
		if len(repoIDs) == 0 {
			return scope, nil
		}
		return scope, nil
	}

	if workspaceRoot == "" {
		return scope, nil
	}
	homeDir := utility.ResolveCanonicalHomeDir(b.resolveExternalDiscoveryHomeDir())
	if homeDir != "" && utility.SameWorkspacePath(workspaceRoot, homeDir) {
		return scope, nil
	}
	if info, err := os.Stat(workspaceRoot); err == nil && info.IsDir() {
		isGit, hostKind := detectFallbackGitMeta(workspaceRoot)
		return scope, []ActivationMountTarget{{
			MountID:      "workspace",
			PhysicalRoot: filepath.Clean(workspaceRoot),
			IsGitRepo:    isGit,
			GitHostKind:  hostKind,
		}}
	}
	return scope, nil
}

// detectFallbackGitMeta 在未注入宿主 ActivationResolver 的纯单测环境下，以零子进程方式检查目录 .git 元数据。
func detectFallbackGitMeta(rootDir string) (bool, string) {
	dotGit := filepath.Join(rootDir, ".git")
	info, err := os.Lstat(dotGit)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return false, ""
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		return false, ""
	}
	cfgPath := filepath.Join(dotGit, "config")
	if info.Mode().IsRegular() {
		raw, rErr := os.ReadFile(dotGit)
		if rErr != nil {
			return true, "local"
		}
		line := strings.TrimSpace(string(raw))
		if strings.HasPrefix(strings.ToLower(line), "gitdir:") {
			gd := strings.TrimSpace(line[len("gitdir:"):])
			if !filepath.IsAbs(gd) {
				gd = filepath.Join(rootDir, gd)
			}
			cfgPath = filepath.Join(filepath.Clean(gd), "config")
		}
	}
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		return true, "local"
	}
	lower := strings.ToLower(string(rawCfg))
	switch {
	case strings.Contains(lower, "github.com"):
		return true, "github"
	case strings.Contains(lower, "gitlab"):
		return true, "gitlab"
	case strings.Contains(lower, "bitbucket.org"):
		return true, "bitbucket"
	case strings.Contains(lower, "gitea") || strings.Contains(lower, "codeberg.org"):
		return true, "gitea"
	default:
		return true, "local"
	}
}

func summarizeActivationTargets(targets []ActivationMountTarget) (hasWorkspace, hasGitRepo bool, gitHostKinds []string) {
	hasWorkspace = len(targets) > 0
	for _, t := range targets {
		if t.IsGitRepo {
			hasGitRepo = true
			if hk := strings.ToLower(strings.TrimSpace(t.GitHostKind)); hk != "" && hk != "none" && !slices.Contains(gitHostKinds, hk) {
				gitHostKinds = append(gitHostKinds, hk)
			}
		}
	}
	sort.Strings(gitHostKinds)
	return hasWorkspace, hasGitRepo, gitHostKinds
}

func (b *Broker) evaluateSinglePluginActivation(
	ctx context.Context,
	dp *discoveredPlugin,
	in activationEvalInput,
	sem chan struct{},
) *corev1.PluginActivationResult {
	pluginID := dp.manifest.ID
	act := dp.manifest.RightSide.Activation
	if act == nil {
		act = &SurfaceActivationConfig{
			Contexts:             []string{"session"},
			AllowArchivedSession: boolPtrCopy(true),
		}
	}

	// 1. 静态规则门禁短路：未通过直接返回 inactive，通过且未启用 dynamicCheck 直接返回 active（均零进程启动）。
	staticRes := b.evaluateStaticActivation(ctx, dp, act, in)
	if !staticRes.GetActive() || !act.DynamicCheck {
		return staticRes
	}

	// 2. 统一动态逃生舱（builtin / wasm / grpc 100% 相同管线）：先查指纹缓存。
	cacheKey := buildActivationCacheKey(dp, in)
	if cached := b.lookupActivationCache(cacheKey); cached != nil {
		return cached
	}

	// 3. 并发度限流（上限 4），遵循上游取消。
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return &corev1.PluginActivationResult{
			PluginId: pluginID,
			Active:   true,
			TtlMs:    activationMinTTLMs,
			Degraded: true,
		}
	}

	// 4. 按 1500ms 硬超时调用统一动态评估钩子（绝不向插件透传物理路径）。
	callCtx, cancel := context.WithTimeout(ctx, activationDynamicTimeout)
	defer cancel()
	callCtx = withOutgoingPluginLocale(i18n.WithLocale(callCtx, in.locale), in.locale)

	auth := dp.sessionAuth().WithInvocationScope(in.scope)
	dynReq := &pluginv1.EvaluateActivationRequest{
		Surface:           in.surface,
		ContextKind:       in.contextKind,
		SessionId:         in.sessionID,
		HasWorkspace:      in.hasWorkspace,
		HasGitRepo:        in.hasGitRepo,
		GitHostKinds:      append([]string(nil), in.gitHostKinds...),
		IsArchivedSession: in.isArchived,
		Locale:            in.locale,
	}

	dynResp, err := b.dispatchEvaluateActivation(callCtx, dp, auth, dynReq)
	if err != nil || dynResp == nil {
		// Fail-Open 降级：超时、熔断、未实现或瞬时异常一律回落至静态通过态并标记 degraded=true（不缓存失败态）。
		return &corev1.PluginActivationResult{
			PluginId: pluginID,
			Active:   true,
			TtlMs:    activationMinTTLMs,
			Degraded: true,
		}
	}

	ttlMs := clampActivationTTL(dynResp.GetTtlMs())
	res := &corev1.PluginActivationResult{
		PluginId:       pluginID,
		Active:         dynResp.GetActive(),
		ReasonCode:     strings.TrimSpace(dynResp.GetReasonCode()),
		ReasonMessage:  sanitizeActivationReasonMessage(dynResp.GetReasonMessage()),
		InactiveAction: normalizeActivationInactiveAction(dynResp.GetInactiveAction()),
		TtlMs:          ttlMs,
		Degraded:       false,
	}
	if !res.Active {
		if res.ReasonMessage == "" {
			res.ReasonMessage = sanitizeActivationReasonMessage(
				resolveStaticInactiveMessage(dp.manifest, in.locale, res.ReasonCode),
			)
		}
		if res.InactiveAction == "" {
			res.InactiveAction = resolveStaticInactiveAction(act, res.ReasonCode)
		}
	}

	b.storeActivationCache(cacheKey, pluginID, res, ttlMs)
	return proto.Clone(res).(*corev1.PluginActivationResult)
}

func (b *Broker) dispatchEvaluateActivation(
	ctx context.Context,
	dp *discoveredPlugin,
	auth *PluginSessionAuth,
	req *pluginv1.EvaluateActivationRequest,
) (*pluginv1.EvaluateActivationResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.EvaluateActivation(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.EvaluateActivation(ctx, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		return b.wasmRT.EvaluateActivation(ctx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support EvaluateActivation", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) evaluateStaticActivation(
	ctx context.Context,
	dp *discoveredPlugin,
	act *SurfaceActivationConfig,
	in activationEvalInput,
) *corev1.PluginActivationResult {
	pluginID := dp.manifest.ID
	makeInactive := func(reasonCode string) *corev1.PluginActivationResult {
		return &corev1.PluginActivationResult{
			PluginId:       pluginID,
			Active:         false,
			ReasonCode:     reasonCode,
			ReasonMessage:  sanitizeActivationReasonMessage(resolveStaticInactiveMessage(dp.manifest, in.locale, reasonCode)),
			InactiveAction: resolveStaticInactiveAction(act, reasonCode),
			TtlMs:          activationDefaultTTLMs,
			Degraded:       false,
		}
	}

	// 1. contexts 校验。
	if !slices.Contains(act.EffectiveContexts(), in.contextKind) {
		return makeInactive("session_required")
	}

	// 2. 归档会话只读限制校验。
	if in.contextKind == "session" && in.isArchived && !act.EffectiveAllowArchivedSession() {
		return makeInactive("archived_session_readonly")
	}

	prober := newActivationFileProber(in.targets, activationMaxStatBudget)
	defer prober.Close()

	// 3. 顶层公共前提子句校验。
	if ok, reason := b.evaluateActivationClause(ctx, dp, act.TopClause(), in, prober); !ok {
		return makeInactive(reason)
	}

	// 4. 可选 1 层 anyOf 分支校验（任一分支全通过即静态放行）。
	if len(act.AnyOf) > 0 {
		firstReason := ""
		for _, cl := range act.AnyOf {
			ok, reason := b.evaluateActivationClause(ctx, dp, cl, in, prober)
			if ok {
				return &corev1.PluginActivationResult{
					PluginId: pluginID,
					Active:   true,
					TtlMs:    activationDefaultTTLMs,
				}
			}
			if firstReason == "" && reason != "" {
				firstReason = reason
			}
		}
		if firstReason == "" {
			firstReason = "workspace_required"
		}
		return makeInactive(firstReason)
	}

	return &corev1.PluginActivationResult{
		PluginId: pluginID,
		Active:   true,
		TtlMs:    activationDefaultTTLMs,
	}
}

func (b *Broker) evaluateActivationClause(
	ctx context.Context,
	dp *discoveredPlugin,
	cl ActivationConditionClause,
	in activationEvalInput,
	prober *activationFileProber,
) (bool, string) {
	if cl.RequiresWorkspace && !in.hasWorkspace {
		return false, "workspace_required"
	}
	if cl.RequiresGitRepo && !in.hasGitRepo {
		return false, "git_repo_required"
	}
	if len(cl.GitHostKinds) > 0 {
		matchedHost := false
		for _, hk := range in.gitHostKinds {
			if slices.Contains(cl.GitHostKinds, hk) {
				matchedHost = true
				break
			}
		}
		if !matchedHost {
			return false, "git_host_mismatch"
		}
	}
	if len(cl.AnyWorkspaceFiles) > 0 {
		if !prober.hasAnyFileAcrossRoots(cl.AnyWorkspaceFiles) {
			return false, "workspace_files_missing"
		}
	}
	if len(cl.AllWorkspaceFiles) > 0 {
		if !prober.hasAllFilesInAnyRoot(cl.AllWorkspaceFiles) {
			return false, "workspace_files_missing"
		}
	}
	if len(cl.RequiredSettings) > 0 {
		projectID := strings.TrimSpace(in.scope.ProjectID)
		for _, rawKey := range cl.RequiredSettings {
			resolvedKey := rawKey
			if strings.Contains(rawKey, "{project_id}") {
				if projectID == "" {
					return false, "setting_required"
				}
				resolvedKey = strings.ReplaceAll(rawKey, "{project_id}", projectID)
			}
			rawJSON, found := b.callback.readPluginSettingForActivation(dp.dataDir, resolvedKey)
			if !found || !isSettingJSONConfigured(rawJSON) {
				return false, "setting_required"
			}
		}
	}
	if len(cl.RequiredSecrets) > 0 {
		for _, secretKey := range cl.RequiredSecrets {
			if !b.callback.hasPluginSecretForActivation(ctx, dp.manifest.ID, dp.dataDir, secretKey) {
				return false, "secret_required"
			}
		}
	}
	return true, ""
}

// isSettingJSONConfigured 对插件私有设置 JSON 值执行语义非空判别（design/0102）：
// null、""、纯空白字符串、false、[]、{} 均判定为未配置（false）。
func isSettingJSONConfigured(rawJSON string) bool {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" {
		return false
	}
	var decoded any
	if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
		return false
	}
	switch v := decoded.(type) {
	case nil:
		return false
	case string:
		return strings.TrimSpace(v) != ""
	case bool:
		return v
	case []any:
		return len(v) > 0
	case map[string]any:
		return len(v) > 0
	default:
		return true
	}
}

// activationFileProber 封装对真实物理仓库根的 os.OpenRoot 限额只读 Stat 探测（共享上限 64 次，带单次结果缓存）。
type activationFileProber struct {
	targets   []ActivationMountTarget
	remaining int
	roots     map[int]*os.Root
	openErr   map[int]bool
	statCache map[string]bool
}

func newActivationFileProber(targets []ActivationMountTarget, budget int) *activationFileProber {
	return &activationFileProber{
		targets:   targets,
		remaining: budget,
		roots:     make(map[int]*os.Root, len(targets)),
		openErr:   make(map[int]bool),
		statCache: make(map[string]bool),
	}
}

func (p *activationFileProber) Close() {
	for idx, r := range p.roots {
		if r != nil {
			_ = r.Close()
		}
		delete(p.roots, idx)
	}
}

func (p *activationFileProber) rootFor(idx int) *os.Root {
	if r, ok := p.roots[idx]; ok {
		return r
	}
	if p.openErr[idx] {
		return nil
	}
	phys := strings.TrimSpace(p.targets[idx].PhysicalRoot)
	if phys == "" {
		p.openErr[idx] = true
		return nil
	}
	r, err := os.OpenRoot(phys)
	if err != nil {
		p.openErr[idx] = true
		return nil
	}
	p.roots[idx] = r
	return r
}

func (p *activationFileProber) existsInRoot(idx int, relPath string) bool {
	cacheKey := fmt.Sprintf("%d\x00%s", idx, relPath)
	if hit, ok := p.statCache[cacheKey]; ok {
		return hit
	}
	if p.remaining <= 0 {
		return false
	}
	r := p.rootFor(idx)
	if r == nil {
		p.statCache[cacheKey] = false
		return false
	}
	p.remaining--
	_, err := r.Stat(relPath)
	ok := err == nil
	p.statCache[cacheKey] = ok
	return ok
}

func (p *activationFileProber) hasAnyFileAcrossRoots(paths []string) bool {
	for idx := range p.targets {
		for _, rel := range paths {
			if p.existsInRoot(idx, rel) {
				return true
			}
		}
	}
	return false
}

func (p *activationFileProber) hasAllFilesInAnyRoot(paths []string) bool {
	for idx := range p.targets {
		allMatched := true
		for _, rel := range paths {
			if !p.existsInRoot(idx, rel) {
				allMatched = false
				break
			}
		}
		if allMatched {
			return true
		}
	}
	return false
}

func resolveStaticInactiveAction(act *SurfaceActivationConfig, reasonCode string) string {
	switch reasonCode {
	case "session_required":
		return "start_session"
	case "archived_session_readonly":
		return ""
	}
	if act != nil {
		if explicit := normalizeActivationInactiveAction(act.InactiveAction); explicit != "" {
			return explicit
		}
	}
	switch reasonCode {
	case "workspace_required", "git_repo_required", "git_host_mismatch", "workspace_files_missing":
		return "select_project"
	case "setting_required", "secret_required":
		return "open_settings"
	default:
		return ""
	}
}

func resolveStaticInactiveMessage(m *Manifest, locale, reasonCode string) string {
	switch reasonCode {
	case "session_required":
		return defaultActivationMessage(locale, reasonCode)
	case "archived_session_readonly":
		return defaultActivationMessage(locale, reasonCode)
	}
	if m != nil {
		if hint := m.LocalizedRightSideInactiveHint(locale); hint != "" {
			return hint
		}
	}
	return defaultActivationMessage(locale, reasonCode)
}

func defaultActivationMessage(locale, reasonCode string) string {
	isEn := strings.HasPrefix(strings.ToLower(strings.TrimSpace(locale)), "en")
	switch reasonCode {
	case "session_required":
		if isEn {
			return "Start a conversation to enable"
		}
		return "开始对话后可用"
	case "archived_session_readonly":
		if isEn {
			return "Unavailable in archived sessions"
		}
		return "已归档对话中不可用"
	case "workspace_required":
		if isEn {
			return "Select a project to enable"
		}
		return "选择项目后可用"
	case "git_repo_required", "git_host_mismatch":
		if isEn {
			return "Selected folder is not a Git repository"
		}
		return "所选目录不是 Git 仓库"
	case "workspace_files_missing":
		if isEn {
			return "Required project files not found"
		}
		return "所选项目缺少所需配置文件"
	case "setting_required", "secret_required":
		if isEn {
			return "Configure this plugin in Settings to enable"
		}
		return "完成插件配置后可用"
	default:
		return ""
	}
}

func normalizeActivationInactiveAction(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "select_project", "start_session", "open_settings":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return ""
	}
}

func clampActivationTTL(raw uint32) uint32 {
	if raw == 0 {
		return activationDefaultTTLMs
	}
	if raw < activationMinTTLMs {
		return activationMinTTLMs
	}
	if raw > activationMaxTTLMs {
		return activationMaxTTLMs
	}
	return raw
}

func sanitizeActivationReasonMessage(raw string) string {
	cleaned := strings.TrimSpace(redact.SanitizeText(raw))
	if cleaned == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(cleaned))
	for _, r := range cleaned {
		if r < 0x20 || r == 0x7f || r == '<' || r == '>' {
			continue
		}
		b.WriteRune(r)
	}
	sanitized := strings.TrimSpace(b.String())
	if utf8.RuneCountInString(sanitized) <= MaxActivationInactiveHintLen {
		return sanitized
	}
	runes := []rune(sanitized)
	return string(runes[:MaxActivationInactiveHintLen])
}

func buildActivationCacheKey(dp *discoveredPlugin, in activationEvalInput) string {
	h := sha256.New()
	writePart := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writePart(dp.manifest.ID)
	writePart(dp.workspaceRoot)
	writePart(fmt.Sprintf("%d", dp.trust.GrantRevision))
	writePart(dp.manifestHash)
	writePart(in.surface)
	writePart(in.contextKind)
	writePart(in.sessionID)
	writePart(in.scope.ProjectID)
	writePart(strings.Join(in.repoIDs, ","))
	writePart(strings.Join(in.scope.AllowedMountIDs, ","))
	for _, tgt := range in.targets {
		writePart(tgt.PhysicalRoot)
	}
	writePart(fmt.Sprintf("%t|%t|%t", in.hasWorkspace, in.hasGitRepo, in.isArchived))
	writePart(strings.Join(in.gitHostKinds, ","))
	writePart(in.locale)
	return hex.EncodeToString(h.Sum(nil))
}

func (b *Broker) lookupActivationCache(key string) *corev1.PluginActivationResult {
	b.activationCacheMu.Lock()
	defer b.activationCacheMu.Unlock()
	if len(b.activationCache) == 0 {
		return nil
	}
	ent, ok := b.activationCache[key]
	if !ok {
		return nil
	}
	if time.Now().After(ent.expiresAt) {
		delete(b.activationCache, key)
		return nil
	}
	return proto.Clone(ent.result).(*corev1.PluginActivationResult)
}

func (b *Broker) storeActivationCache(key, pluginID string, res *corev1.PluginActivationResult, ttlMs uint32) {
	if b == nil || key == "" || res == nil {
		return
	}
	now := time.Now()
	b.activationCacheMu.Lock()
	defer b.activationCacheMu.Unlock()
	if b.activationCache == nil {
		b.activationCache = make(map[string]cachedActivationResult)
	}
	if len(b.activationCache) >= activationCacheMaxEntries {
		for k, ent := range b.activationCache {
			if now.After(ent.expiresAt) {
				delete(b.activationCache, k)
			}
		}
		if len(b.activationCache) >= activationCacheMaxEntries {
			clear(b.activationCache)
		}
	}
	b.activationCache[key] = cachedActivationResult{
		pluginID:  pluginID,
		result:    proto.Clone(res).(*corev1.PluginActivationResult),
		expiresAt: now.Add(time.Duration(ttlMs) * time.Millisecond),
	}
}

// isUnimplementedActivationErr 仅用于识别插件未实现动态钩子时的预期降级错误。
func isUnimplementedActivationErr(err error) bool {
	return status.Code(err) == codes.Unimplemented || errors.Is(err, ErrWasmExportNotFound)
}
