package plugin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出 AI 工具注册与运行时执行入口
// ==============================

// PluginSkillDir 描述单个已启用插件暴露的只读 `skills/` 目录路径及来源治理元数据。
type PluginSkillDir struct {
	PluginID         string // 插件唯一标识
	SkillsDir        string // 插件根目录下存在的 `skills/` 绝对路径
	MarketID         string // 若插件来自市场安装，记录 "<sourceId>/<listingId>"（从 `.verdor-market.json` 安全读取）
	OriginEcosystem  string // 来源生态："verdor" | "agents" | "claude_code" | "codex" | "custom"
	OriginScope      string // 来源作用域："global" | "workspace"
	ReadonlyExternal bool   // 标识来自外部标准目录的只读自动发现插件
	OriginKey        string // SQLite external_discovery_overrides 稳定主键
	SourceSHA256     string // 来源插件目录 SHA-256 指纹
	IsBuiltin        bool   // 是否为官方内置插件（Bucket 2 置顶依据，design/0095）
	HasAITools       bool   // 是否声明提供 ai.tools@v1 能力（Bucket 2 归类依据，design/0095）
}

// ListEnabledSkillDirs 列举全部全局可信且启用的插件（含已生效只读外部插件）暴露的 Skill 只读目录。
func (b *Broker) ListEnabledSkillDirs(ctx context.Context) []PluginSkillDir {
	return b.ListEnabledSkillDirsForWorkspace(ctx, "")
}

// ListEnabledSkillDirsForWorkspace 列举指定工作区与全局作用域下全部可信且启用的插件（含已信任工作区插件与已生效只读外部插件）
// 中真实存在的 Skill 只读目录，按确定性优先级排序（修复 M2）。
func (b *Broker) ListEnabledSkillDirsForWorkspace(ctx context.Context, workspaceRoot string) []PluginSkillDir {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil
	}
	sortDiscoveredByPriority(all)
	var out []PluginSkillDir
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.loadErr != "" {
			continue
		}
		isBuiltinFS := dp.dir == "" && dp.source == "builtin" && dp.assetsFS != nil
		if dp.dir == "" && !isBuiltinFS {
			continue
		}
		if !dp.trust.Trusted || !dp.trust.Enabled {
			continue
		}
		if tripped, _ := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
			continue
		}
		var relDirs []string
		var marketID string
		if dp.readonlyExternal {
			relDirs = dp.manifest.SkillDirs
		} else {
			relDirs = dp.manifest.EffectiveSkillDirs()
			if dp.dir != "" {
				marketID = readPluginMarketID(dp.dir)
			}
		}
		originEco := utility.FirstNonBlank(dp.originEcosystem, contracts.OriginEcosystemVerdor)
		originScope := contracts.OriginScopeGlobal
		if dp.source == "workspace" {
			originScope = contracts.OriginScopeWorkspace
		}
		for _, relDir := range relDirs {
			var skillsDir string
			if isBuiltinFS {
				matDir, matErr := b.materializeBuiltinSkillDir(dp, relDir)
				if matErr != nil || matDir == "" {
					continue
				}
				skillsDir = matDir
			} else {
				resolvedDir, err := ResolveEntrypointPath(dp.dir, relDir)
				if err != nil {
					continue
				}
				skillsDir = resolvedDir
			}
			info, statErr := os.Lstat(skillsDir)
			if statErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
				continue
			}
			out = append(out, PluginSkillDir{
				PluginID:         dp.manifest.ID,
				SkillsDir:        skillsDir,
				MarketID:         marketID,
				OriginEcosystem:  originEco,
				OriginScope:      originScope,
				ReadonlyExternal: dp.readonlyExternal,
				OriginKey:        dp.originKey,
				SourceSHA256:     dp.sourceSHA256,
				IsBuiltin:        dp.source == "builtin",
				HasAITools:       dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools),
			})
		}
	}
	return out
}

// ListEnabledNativeExternalPlugins 返回所有全局可信且启用、经用户显式导入/安装至 `~/.verdor/daemon/plugins/`
// 且目录内保留了原生 `.claude-plugin/plugin.json` 或 `.codex-plugin/plugin.json` 的受管完整插件。
//
// 安全硬红线（design/0087 §2.2）：严禁将任何 `readonlyExternal == true` 的未导入外部目录插件或工作区随仓插件暴露给原生引擎，
// 防止外部 `hooks/hooks.json` 绕过 ApprovalBroker 静默执行任意本机命令。
func (b *Broker) ListEnabledNativeExternalPlugins(ctx context.Context) []contracts.NativeExternalPlugin {
	pluginsEnabled, all := b.discover(ctx, "")
	if !pluginsEnabled {
		return nil
	}
	var out []contracts.NativeExternalPlugin
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.dir == "" || dp.loadErr != "" {
			continue
		}
		if dp.readonlyExternal || dp.source != "global" {
			continue
		}
		if !dp.trust.Trusted || !dp.trust.Enabled {
			continue
		}
		if tripped, _ := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
			continue
		}
		eco := detectNativeExternalBundleEcosystem(dp.dir)
		if eco == "" {
			continue
		}
		out = append(out, contracts.NativeExternalPlugin{
			PluginID:  dp.manifest.ID,
			Version:   utility.FirstNonBlank(dp.manifest.Version, "0.1.0"),
			Ecosystem: eco,
			Dir:       dp.dir,
		})
	}
	return out
}

func detectNativeExternalBundleEcosystem(pluginDir string) string {
	if regular, _ := utility.IsRegularFileNoSymlink(filepath.Join(pluginDir, ".claude-plugin", "plugin.json")); regular {
		return "claude_code"
	}
	if regular, _ := utility.IsRegularFileNoSymlink(filepath.Join(pluginDir, ".codex-plugin", "plugin.json")); regular {
		return "codex"
	}
	return ""
}

// PluginMcpServerEntry 描述单个已启用插件托管并暴露的 MCP 服务器配置及其归属插件标识。
type PluginMcpServerEntry struct {
	PluginID string                    // 来源插件唯一标识
	Config   contracts.McpServerConfig // 解析密钥占位符后的 MCP 服务器配置
}

// ListEnabledMcpServerEntries 返回所有全局可信且启用的插件内联声明的 `mcpServers` 及其归属插件 ID，
// 供 ConfigService 聚合真实来源（`origin_kind="plugin"`, `source_plugin_id`）与 ExternalMCPPool 复用。
func (b *Broker) ListEnabledMcpServerEntries(ctx context.Context) []PluginMcpServerEntry {
	return b.ListEnabledMcpServerEntriesForWorkspace(ctx, "")
}

// ListEnabledMcpServerEntriesForWorkspace 返回指定工作区与全局作用域下全部可信且启用插件（含已信任工作区插件与已生效只读外部插件）
// 内联声明的 `mcpServers` 及其来源治理元数据，按确定性优先级排序（修复 M2）。
func (b *Broker) ListEnabledMcpServerEntriesForWorkspace(ctx context.Context, workspaceRoot string) []PluginMcpServerEntry {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil
	}
	sortDiscoveredByPriority(all)
	var out []PluginMcpServerEntry
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.loadErr != "" || len(dp.manifest.McpServers) == 0 {
			continue
		}
		if !dp.trust.Trusted || !dp.trust.Enabled {
			continue
		}
		if tripped, _ := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
			continue
		}
		var secrets map[string]string
		if !dp.readonlyExternal {
			secrets, _ = LoadPluginSecrets(dp.dataDir)
		}
		for _, srv := range dp.manifest.McpServers {
			cfg, ok := buildPluginMcpServerConfig(dp, srv, secrets)
			if !ok {
				continue
			}
			out = append(out, PluginMcpServerEntry{
				PluginID: dp.manifest.ID,
				Config:   cfg,
			})
		}
	}
	return out
}

// ListEnabledMcpServers 返回所有全局可信且启用的插件内联声明的 `mcpServers`，
// 并从各插件隔离的 `secrets.json` 解析 `${SECRET:KEY}` 占位符后转换为 [contracts.McpServerConfig]。
func (b *Broker) ListEnabledMcpServers(ctx context.Context) []contracts.McpServerConfig {
	return b.ListEnabledMcpServersForWorkspace(ctx, "")
}

// ListEnabledMcpServersForWorkspace 返回指定工作区与全局作用域下全部可信且启用插件的 [contracts.McpServerConfig] 列表。
func (b *Broker) ListEnabledMcpServersForWorkspace(ctx context.Context, workspaceRoot string) []contracts.McpServerConfig {
	entries := b.ListEnabledMcpServerEntriesForWorkspace(ctx, workspaceRoot)
	if len(entries) == 0 {
		return nil
	}
	out := make([]contracts.McpServerConfig, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Config)
	}
	return out
}

func sortDiscoveredByPriority(list []*discoveredPlugin) {
	sort.SliceStable(list, func(i, j int) bool {
		ri := pluginPriorityRank(list[i])
		rj := pluginPriorityRank(list[j])
		if ri != rj {
			return ri < rj
		}
		if list[i].manifest != nil && list[j].manifest != nil && list[i].manifest.ID != list[j].manifest.ID {
			return list[i].manifest.ID < list[j].manifest.ID
		}
		return list[i].originKey < list[j].originKey
	})
}

func pluginPriorityRank(dp *discoveredPlugin) int {
	if dp == nil {
		return 100
	}
	if !dp.readonlyExternal {
		switch dp.source {
		case "workspace":
			return 0
		case "builtin":
			return 1
		default:
			return 2
		}
	}
	switch dp.originEcosystem {
	case contracts.OriginEcosystemAgents:
		return 3
	case contracts.OriginEcosystemClaudeCode:
		return 4
	case contracts.OriginEcosystemCodex:
		return 5
	default:
		return 6
	}
}

func buildPluginMcpServerConfig(dp *discoveredPlugin, srv PluginMcpServerConfig, secrets map[string]string) (contracts.McpServerConfig, bool) {
	id := strings.TrimSpace(srv.ID)
	if id == "" || strings.Contains(id, "__") {
		return contracts.McpServerConfig{}, false
	}
	missingAny := false
	resolve := func(raw string) string {
		val, missing := ResolveSecretPlaceholders(raw, secrets)
		if len(missing) > 0 {
			missingAny = true
		}
		return val
	}

	originScope := contracts.OriginScopeGlobal
	if dp.source == "workspace" {
		originScope = contracts.OriginScopeWorkspace
	}
	approvalState := contracts.DiscoveryApprovalActive
	if dp.readonlyExternal && dp.discoveryApprovalState != "" {
		approvalState = dp.discoveryApprovalState
	}

	cfg := contracts.McpServerConfig{
		Name:              id,
		Transport:         strings.ToLower(strings.TrimSpace(srv.Transport)),
		Command:           resolve(srv.Command),
		URL:               resolve(srv.URL),
		StartupTimeoutSec: srv.StartupTimeoutSec,
		ToolTimeoutSec:    srv.ToolTimeoutSec,
		Enabled:           true,
		OriginKind:        "plugin",
		OriginEcosystem:   utility.FirstNonBlank(dp.originEcosystem, contracts.OriginEcosystemVerdor),
		OriginScope:       originScope,
		ReadonlyExternal:  dp.readonlyExternal,
		ApprovalState:     approvalState,
		OriginKey:         dp.originKey,
		SourceSHA256:      dp.sourceSHA256,
	}
	if cwd := strings.TrimSpace(srv.Cwd); cwd != "" {
		if filepath.IsAbs(cwd) {
			cfg.Cwd = cwd
		} else if resolvedCwd, err := ResolveEntrypointPath(dp.dir, cwd); err == nil {
			cfg.Cwd = resolvedCwd
		}
	}
	for _, a := range srv.Args {
		cfg.Args = append(cfg.Args, resolve(a))
	}
	if len(srv.Headers) > 0 {
		cfg.Headers = make(map[string]string, len(srv.Headers))
		for k, v := range srv.Headers {
			cfg.Headers[k] = resolve(v)
		}
	}
	if len(srv.Env) > 0 {
		cfg.Env = make(map[string]string, len(srv.Env))
		for k, v := range srv.Env {
			cfg.Env[k] = resolve(v)
		}
	}
	if len(srv.ToolApprovalOverrides) > 0 {
		cfg.ToolApprovalOverrides = make(map[string]string, len(srv.ToolApprovalOverrides))
		for k, v := range srv.ToolApprovalOverrides {
			cfg.ToolApprovalOverrides[k] = v
		}
	}
	if missingAny {
		cfg.Enabled = false
	}
	return cfg, true
}

// ListAITools 实现 [contracts.PluginToolRuntime]，列举指定工作区下全部可信、启用且声明
// `ai.tools@v1` 的插件工具定义（限定名格式为 `plugin__<id>__<tool>`）。
func (b *Broker) ListAITools(ctx context.Context, workspaceRoot string) ([]contracts.PluginToolSpec, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil, nil
	}
	locale := b.resolveBrokerLocale(ctx, "")
	var out []contracts.PluginToolSpec
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
			continue
		}
		displayName := resolveLanguageNeutralPluginDisplayName(dp.manifest)
		for _, t := range dp.manifest.Tools {
			out = append(out, contracts.PluginToolSpec{
				PluginID:             dp.manifest.ID,
				PluginDisplayName:    displayName,
				ToolName:             t.Name,
				QualifiedName:        QualifiedToolName(dp.manifest.ID, t.Name),
				Description:          dp.manifest.LocalizedToolDescription(locale, t.Name, t.Description),
				RequiresApproval:     t.RequiresApproval,
				InputSchemaJSON:      string(t.InputSchema),
				TimelineDefaultTitle: dp.manifest.LocalizedToolTimelineTitle(locale, t.Name, t.TimelineDefaultTitle),
				TimelineIcon:         nativetool.NormalizePluginTimelineIcon(t.TimelineIcon),
			})
		}
	}
	return out, nil
}

// resolveLanguageNeutralPluginDisplayName 返回适合落盘至上下文构成的语言无关插件展示名（design/0095）。
// 若 manifest.I18n 对不同语言定义了不同的 displayName，为避免把单一语种写死落盘 SQLite，回退为语言无关的 manifest.ID；
// 单语言或跨语言同名（如 "GitHub"）则保留 manifest.DisplayName。
func resolveLanguageNeutralPluginDisplayName(m *Manifest) string {
	if m == nil {
		return ""
	}
	base := strings.TrimSpace(m.DisplayName)
	if base == "" {
		return m.ID
	}
	for _, entry := range m.I18n {
		locName := strings.TrimSpace(entry.DisplayName)
		if locName != "" && !strings.EqualFold(locName, base) {
			return m.ID
		}
	}
	return base
}

// ExecuteAITool 实现 [contracts.PluginToolRuntime]，委托 [Broker.ExecuteAIToolRich]
// 在校验插件信任状态与 `ai.tools@v1` 能力后，以 30 秒超时路由至对应运行时执行并返回输出 JSON 或文本。
func (b *Broker) ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error) {
	res, err := b.ExecuteAIToolRich(ctx, contracts.PluginToolExecRequest{
		WorkspaceRoot: workspaceRoot,
		SessionID:     sessionID,
		QualifiedName: qualifiedName,
		InputJSON:     inputJSON,
	})
	return res.Output, err
}

// ExecuteAIToolRich 实现 [contracts.PluginToolRichRuntime]（design/0097）：
//   - 复用上游签发的 execution_id（空时签发 ptexec_<16hex>），在调用前登记并在 defer 中无条件注销 activeToolExecs 票据；
//   - 将 execution_id 透传至 CallToolRequest 供 builtin / grpc / wasm 三运行时实时上报进度；
//   - 无论 CallToolResponse.ok 真假，均提取 timeline_card 并在持有 PluginSessionAuth 的插件边界完成全部受控动作权限、
//     通配蓝图与 ui:navigate 作用域预校验裁剪，并保留 has_live_progress 标记。
func (b *Broker) ExecuteAIToolRich(ctx context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
	pluginID, toolName, ok := ParseQualifiedToolName(req.QualifiedName)
	if !ok {
		return contracts.PluginToolExecResult{}, fmt.Errorf("invalid qualified plugin tool name %q", req.QualifiedName)
	}
	dp, err := b.findPlugin(ctx, req.WorkspaceRoot, pluginID)
	if err != nil {
		return contracts.PluginToolExecResult{}, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return contracts.PluginToolExecResult{}, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
		return contracts.PluginToolExecResult{}, fmt.Errorf("plugin %q does not provide ai.tools@v1", pluginID)
	}
	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return contracts.PluginToolExecResult{}, err
	}

	execID := strings.TrimSpace(req.ExecutionID)
	if execID == "" {
		execID = generatePluginToolExecID()
	}

	var (
		defaultIcon  string
		execTimeout  = toolCallTimeout
	)
	for _, t := range dp.manifest.Tools {
		if t.Name == toolName {
			defaultIcon = nativetool.NormalizePluginTimelineIcon(t.TimelineIcon)
			if t.MaxTimeoutSec > 0 {
				sec := t.MaxTimeoutSec
				if sec > maxDeclaredToolTimeoutSec {
					sec = maxDeclaredToolTimeoutSec
				}
				// 预留 15 秒缓冲，确保声明阻塞等待至上限的工具可在内部超时后优雅组装并返回 timed_out 快照。
				execTimeout = time.Duration(sec)*time.Second + toolCallTimeoutGrace
			}
			break
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, execTimeout)
	defer cancel()

	loc := b.resolveBrokerLocale(callCtx, "")
	callCtx = withOutgoingPluginLocale(i18n.WithLocale(callCtx, loc), loc)
	auth := b.resolveAuthForCall(callCtx, dp, req.WorkspaceRoot, req.SessionID)
	displayName := resolveLanguageNeutralPluginDisplayName(dp.manifest)

	unregistered := false
	unregister := func() bool {
		if b.callback == nil || unregistered {
			return false
		}
		unregistered = true
		return b.callback.UnregisterActiveToolExec(execID)
	}
	if b.callback != nil {
		b.callback.RegisterActiveToolExec(ActiveToolExecRegistration{
			ExecutionID:       execID,
			PluginID:          dp.manifest.ID,
			PluginDisplayName: displayName,
			WorkspaceRoot:     auth.WorkspaceRoot,
			ToolName:          toolName,
			CanonicalName:     req.QualifiedName,
			SessionID:         strings.TrimSpace(req.SessionID),
			TurnID:            strings.TrimSpace(req.TurnID),
			DefaultIcon:       defaultIcon,
		})
		defer func() { _ = unregister() }()
	}

	pResp, err := b.dispatchCallToolWithAuth(callCtx, dp, auth, &pluginv1.CallToolRequest{
		ToolName:      toolName,
		InputJson:     req.InputJSON,
		SessionId:     req.SessionID,
		WorkspaceRoot: req.WorkspaceRoot,
		Locale:        loc,
		ExecutionId:   execID,
	})
	hasLiveProgress := unregister()
	if err != nil {
		return contracts.PluginToolExecResult{
			HasLiveProgress: hasLiveProgress,
		}, err
	}

	var timelineCard *corev1.PluginToolDetail
	if rawCard := pResp.GetTimelineCard(); rawCard != nil {
		timelineCard = b.convertTimelineCard(callCtx, dp, auth, toolName, displayName, rawCard, hasLiveProgress)
	}

	if !pResp.GetOk() {
		if timelineCard != nil {
			timelineCard.Tone = "destructive"
		}
		msg := pResp.GetErrorMessage()
		if msg == "" {
			msg = "plugin tool execution failed"
		}
		return contracts.PluginToolExecResult{
			TimelineCard:    timelineCard,
			HasLiveProgress: hasLiveProgress,
		}, errors.New(msg)
	}

	out := pResp.GetOutputJson()
	if out == "" {
		out = pResp.GetOutputText()
	}
	return contracts.PluginToolExecResult{
		Output:          out,
		TimelineCard:    timelineCard,
		HasLiveProgress: hasLiveProgress,
	}, nil
}

// ToolRequiresApproval 实现 [contracts.PluginToolApprovalChecker]，结合清单静态声明与内置插件动态读写判定，
// 判断单次插件工具调用是否需要宿主人工审批。
func (b *Broker) ToolRequiresApproval(ctx context.Context, workspaceRoot, qualifiedName, inputJSON string) bool {
	pluginID, toolName, ok := ParseQualifiedToolName(qualifiedName)
	if !ok {
		return false
	}
	dp, err := b.findPlugin(ctx, workspaceRoot, pluginID)
	if err != nil || dp == nil {
		return false
	}
	for _, t := range dp.manifest.Tools {
		if t.Name == toolName && t.RequiresApproval {
			return true
		}
	}
	if eval, ok := dp.builtinServer.(pluginsdk.ToolApprovalEvaluator); ok {
		return eval.ToolRequiresApproval(toolName, inputJSON)
	}
	return false
}

// ==============================
// 私有跨运行时分发辅助（builtin / grpc / wasm / mcp）
// ==============================

const (
	toolCallTimeout           = 30 * time.Second
	maxDeclaredToolTimeoutSec = 1800
	toolCallTimeoutGrace      = 15 * time.Second
	pluginMarketLockFile      = ".verdor-market.json"
	maxPluginMarketLockBytes  = 64 * 1024
)

// readPluginMarketID 从插件根目录安全读取常规文件 `.verdor-market.json`，
// 经由 os.OpenRoot + Lstat 拒绝符号链接、目录与超长文件；
// 仅当 `sourceId` 与 `listingId` 均非空时返回 `<sourceId>/<listingId>`。
func readPluginMarketID(pluginDir string) string {
	pluginDir = strings.TrimSpace(pluginDir)
	if pluginDir == "" {
		return ""
	}
	root, err := os.OpenRoot(pluginDir)
	if err != nil {
		return ""
	}
	defer func() { _ = root.Close() }()

	info, err := root.Lstat(pluginMarketLockFile)
	if err != nil {
		return ""
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return ""
	}
	if info.Size() <= 0 || info.Size() > maxPluginMarketLockBytes {
		return ""
	}

	f, err := root.Open(pluginMarketLockFile)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return ""
	}

	raw, exceeded, err := utility.ReadLimited(f, maxPluginMarketLockBytes)
	if err != nil || len(raw) == 0 || exceeded {
		return ""
	}

	var lock struct {
		SourceID  string `json:"sourceId"`
		ListingID string `json:"listingId"`
	}
	if err := json.Unmarshal(raw, &lock); err != nil {
		return ""
	}
	sourceID := strings.TrimSpace(lock.SourceID)
	listingID := strings.TrimSpace(lock.ListingID)
	if sourceID == "" || listingID == "" {
		return ""
	}
	return sourceID + "/" + listingID
}

func (b *Broker) precompileWasmPlugin(ctx context.Context, dp *discoveredPlugin) error {
	if b == nil || b.wasmRT == nil || dp == nil || dp.builtinServer != nil || dp.manifest == nil {
		return nil
	}
	if dp.manifest.Runtime.Kind != "wasm" || strings.TrimSpace(dp.entrypoint) == "" {
		return nil
	}
	return b.wasmRT.Precompile(ctx, dp.entrypoint)
}

func (b *Broker) resolveEffectiveDraftWorkspaceRoot(ctx context.Context, workspaceRoot, sessionID string, repoIDs []string) string {
	wsRoot := strings.TrimSpace(workspaceRoot)
	if wsRoot != "" || strings.TrimSpace(sessionID) != "" || len(repoIDs) == 0 {
		return wsRoot
	}
	if resolver := b.callback.domainProviders().ActivationResolver; resolver != nil {
		if _, targets, err := resolver.ResolveActivationTargets(ctx, "", "", normalizeDraftRepoIDs(repoIDs), true); err == nil && len(targets) > 0 {
			return strings.TrimSpace(targets[0].PhysicalRoot)
		}
	}
	return ""
}

func (b *Broker) resolveAuthForCall(ctx context.Context, dp *discoveredPlugin, workspaceRoot, sessionID string, repoIDs ...string) *PluginSessionAuth {
	auth := dp.sessionAuth()
	if strings.TrimSpace(sessionID) != "" {
		auth.Scope.BoundSessionID = strings.TrimSpace(sessionID)
	}
	if resolver := b.callback.domainProviders().ScopeResolver; resolver != nil {
		if scope, err := resolver.ResolveInvocationScope(ctx, workspaceRoot, sessionID, normalizeDraftRepoIDs(repoIDs)); err == nil {
			auth = auth.WithInvocationScope(scope)
		}
	}
	return auth
}

func resolvePluginLocale(ctx context.Context, explicit string) string {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return i18n.ResolveLocale(trimmed)
	}
	return i18n.LocaleFromContext(ctx)
}

func (b *Broker) resolveBrokerLocale(ctx context.Context, explicit string) string {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return i18n.ResolveLocale(trimmed)
	}
	settingsLocale := ""
	if b != nil && b.cfg.ConfigManager != nil {
		if cached, ok := b.cfg.ConfigManager.(interface{ CurrentLocale() string }); ok {
			settingsLocale = cached.CurrentLocale()
		} else if s, err := b.cfg.ConfigManager.Settings(ctx); err == nil && s != nil {
			settingsLocale = s.Locale
		}
	}
	return i18n.ExtractRequestLocale(ctx, settingsLocale)
}

func withOutgoingPluginLocale(ctx context.Context, locale string) context.Context {
	loc := i18n.ResolveLocale(locale)
	var md metadata.MD
	if existing, ok := metadata.FromOutgoingContext(ctx); ok {
		md = existing.Copy()
	} else {
		md = metadata.New(nil)
	}
	md.Set(contracts.MetadataClientLocale, loc)
	return metadata.NewOutgoingContext(ctx, md)
}

func (b *Broker) dispatchCallTool(ctx context.Context, dp *discoveredPlugin, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	loc := b.resolveBrokerLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId())
	return b.dispatchCallToolWithAuth(ctx, dp, auth, req)
}

func (b *Broker) dispatchCallToolWithAuth(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.CallTool(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.CallTool(ctx, req)
	case "wasm":
		var resp pluginv1.CallToolResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnCallTool, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	case "mcp":
		return b.mcpAdapt.CallTool(ctx, dp.manifest, req)
	default:
		return nil, fmt.Errorf("unsupported runtime kind %q", dp.manifest.Runtime.Kind)
	}
}

func generatePluginToolExecID() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return "ptexec_" + hex.EncodeToString(raw[:])
}

// convertTimelineCard 将南向插件返回的 PluginTimelineCard 转换为北向 PluginToolDetail，
// 在持有 PluginSessionAuth 的边界现场执行动作权限、通配蓝图与 ui:navigate 预校验裁剪（design/0097 §2.3）。
func (b *Broker) convertTimelineCard(
	ctx context.Context,
	dp *discoveredPlugin,
	auth *PluginSessionAuth,
	toolName string,
	displayName string,
	card *pluginv1.PluginTimelineCard,
	hasLiveProgress bool,
) *corev1.PluginToolDetail {
	if dp == nil || dp.manifest == nil || card == nil {
		return nil
	}
	detail := &corev1.PluginToolDetail{
		PluginId:          dp.manifest.ID,
		PluginDisplayName: displayName,
		ToolName:          toolName,
		Title:             card.GetTitle(),
		Subtitle:          card.GetSubtitle(),
		Icon:              card.GetIcon(),
		Tone:              card.GetTone(),
		CompactSduiTitle:  card.GetCompactSduiTitle(),
		CompactSduiJson:   nativetool.SanitizeCompactTimelineSdui(card.GetCompactSduiNodes()),
		HasLiveProgress:   hasLiveProgress,
		CardSchemaVersion: 1,
	}

	for _, badge := range card.GetBadges() {
		if badge == nil {
			continue
		}
		detail.Badges = append(detail.Badges, &corev1.PluginToolBadge{
			Label: badge.GetLabel(),
			Tone:  badge.GetTone(),
		})
	}
	for _, field := range card.GetFields() {
		if field == nil {
			continue
		}
		detail.Fields = append(detail.Fields, &corev1.PluginToolField{
			Label:     field.GetLabel(),
			Value:     field.GetValue(),
			Tone:      field.GetTone(),
			Monospace: field.GetMonospace(),
		})
	}
	for _, rawAct := range card.GetActions() {
		if len(detail.Actions) >= nativetool.MaxPluginToolActions {
			break
		}
		if validated, ok := validateTimelineCardAction(ctx, dp.manifest, auth, rawAct); ok {
			detail.Actions = append(detail.Actions, validated)
		}
	}

	nativetool.SanitizePluginToolDetail(detail)
	return detail
}

func validateTimelineCardAction(
	ctx context.Context,
	m *Manifest,
	auth *PluginSessionAuth,
	raw *pluginv1.PluginTimelineAction,
) (*corev1.PluginToolAction, bool) {
	if m == nil || raw == nil {
		return nil, false
	}
	label := strings.TrimSpace(raw.GetLabel())
	if label == "" {
		return nil, false
	}
	targetID := strings.TrimSpace(raw.GetTargetId())
	if utf8.RuneCountInString(targetID) > 128 {
		return nil, false
	}
	payloadJSON := strings.TrimSpace(raw.GetPayloadJson())

	var kind corev1.PluginToolActionKind
	switch strings.ToLower(strings.TrimSpace(raw.GetKind())) {
	case "open_view":
		if !m.HasProvidedAbility(pluginsdk.AbilityUIRightSide) || !matchManifestRegisteredView(m.RightSide, targetID) {
			return nil, false
		}
		kind = corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_OPEN_VIEW

	case "open_window":
		if !m.HasProvidedAbility(pluginsdk.AbilityUIWindow) || m.FindWindowBlueprint(targetID) == nil {
			return nil, false
		}
		kind = corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_OPEN_WINDOW

	case "invoke_action":
		if !m.HasProvidedAbility(pluginsdk.AbilityUISDUI) || targetID == "" {
			return nil, false
		}
		kind = corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_INVOKE_ACTION

	case "navigate_target":
		canonicalPayload, ok := validateTimelineNavigateActionPayload(ctx, auth, payloadJSON)
		if !ok {
			return nil, false
		}
		kind = corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_NAVIGATE_TARGET
		payloadJSON = canonicalPayload

	default:
		return nil, false
	}

	return &corev1.PluginToolAction{
		Id:                   strings.TrimSpace(raw.GetId()),
		Label:                label,
		Icon:                 raw.GetIcon(),
		Tone:                 raw.GetTone(),
		Kind:                 kind,
		TargetId:             targetID,
		PayloadJson:          payloadJSON,
		RequiresConfirmation: raw.GetRequiresConfirmation(),
	}, true
}

// matchManifestRegisteredView 按 design/0097 §2.3 校验目标 view_id 是否命中清单 RightSide.Views 蓝图：
// 支持精确匹配、末尾 `*` 通配前缀与 `{param}` 模板；空表且 Register==true 时仅放行 "main"。
func matchManifestRegisteredView(rs *RightSideConfig, targetViewID string) bool {
	if rs == nil || !rs.Register {
		return false
	}
	target := strings.TrimSpace(targetViewID)
	if target == "" {
		return false
	}
	if len(rs.Views) == 0 {
		return target == "main"
	}
	for _, v := range rs.Views {
		if matchPluginRegisteredViewPattern(v.ViewID, target) {
			return true
		}
	}
	return false
}

// matchPluginRegisteredViewPattern 匹配精确视图 ID、末尾 `*` 通配前缀（如 `pr-*`）与 `{param}` 模板（如 `pr-{owner}/{repo}#{number}`）。
func matchPluginRegisteredViewPattern(pattern, target string) bool {
	p := strings.TrimSpace(pattern)
	t := strings.TrimSpace(target)
	if p == "" || t == "" {
		return false
	}
	if p == t {
		return true
	}
	type patToken struct {
		wildcard bool
		literal  string
	}
	var tokens []patToken
	for i := 0; i < len(p); {
		switch p[i] {
		case '*':
			tokens = append(tokens, patToken{wildcard: true})
			i++
		case '{':
			end := strings.IndexByte(p[i+1:], '}')
			if end > 0 {
				tokens = append(tokens, patToken{wildcard: true})
				i += end + 2
				continue
			}
			// 非闭合 '{' 视为普通字面量。
			tokens = append(tokens, patToken{literal: "{"})
			i++
		default:
			j := i
			for j < len(p) && p[j] != '*' && p[j] != '{' {
				j++
			}
			tokens = append(tokens, patToken{literal: p[i:j]})
			i = j
		}
	}
	failed := make([][]bool, len(tokens))
	markFailed := func(ti, pos int) {
		if failed[ti] == nil {
			failed[ti] = make([]bool, len(t)+1)
		}
		failed[ti][pos] = true
	}
	var match func(ti, pos int) bool
	match = func(ti, pos int) bool {
		if ti == len(tokens) {
			return pos == len(t)
		}
		if failed[ti] != nil && failed[ti][pos] {
			return false
		}
		tok := tokens[ti]
		if !tok.wildcard {
			if !strings.HasPrefix(t[pos:], tok.literal) {
				markFailed(ti, pos)
				return false
			}
			if match(ti+1, pos+len(tok.literal)) {
				return true
			}
			markFailed(ti, pos)
			return false
		}
		// 通配符（* 或 {param}）须至少匹配 1 个字符，禁止空后缀放行如 "pr-"。
		if ti == len(tokens)-1 {
			if pos < len(t) {
				return true
			}
			markFailed(ti, pos)
			return false
		}
		for nextPos := pos + 1; nextPos <= len(t); nextPos++ {
			if match(ti+1, nextPos) {
				return true
			}
		}
		markFailed(ti, pos)
		return false
	}
	return match(0, 0)
}

func validateTimelineNavigateActionPayload(ctx context.Context, auth *PluginSessionAuth, rawPayloadJSON string) (string, bool) {
	if auth == nil || strings.TrimSpace(rawPayloadJSON) == "" {
		return "", false
	}
	var in struct {
		Module           string `json:"module"`
		MountID          string `json:"mountId"`
		MountIDSnake     string `json:"mount_id"`
		RelativePath     string `json:"relativePath"`
		RelativePathSnak string `json:"relative_path"`
		Line             uint32 `json:"line"`
		Staged           bool   `json:"staged"`
	}
	if err := json.Unmarshal([]byte(rawPayloadJSON), &in); err != nil {
		return "", false
	}
	mountID := strings.TrimSpace(in.MountID)
	if mountID == "" {
		mountID = strings.TrimSpace(in.MountIDSnake)
	}
	if mountID == "" {
		resolved, err := auth.resolveMountID("")
		if err != nil {
			return "", false
		}
		mountID = resolved
	}
	relPath := strings.TrimSpace(in.RelativePath)
	if relPath == "" {
		relPath = strings.TrimSpace(in.RelativePathSnak)
	}
	validated, err := validateAndConvertNavigateTarget(ctx, auth, &pluginv1.PluginUiNavigateTarget{
		Module:       in.Module,
		MountId:      mountID,
		RelativePath: relPath,
		Line:         in.Line,
		Staged:       in.Staged,
	}, false)
	if err != nil || validated == nil || strings.TrimSpace(validated.GetMountId()) == "" {
		return "", false
	}
	canonical := struct {
		Module       string `json:"module"`
		MountID      string `json:"mountId"`
		RelativePath string `json:"relativePath,omitempty"`
		Line         uint32 `json:"line,omitempty"`
		Staged       bool   `json:"staged,omitempty"`
	}{
		Module:       validated.GetModule(),
		MountID:      validated.GetMountId(),
		RelativePath: validated.GetRelativePath(),
		Line:         validated.GetLine(),
		Staged:       validated.GetStaged(),
	}
	b, err := json.Marshal(canonical)
	if err != nil || len(b) > nativetool.MaxPluginActionPayloadBytes {
		return "", false
	}
	return string(b), true
}

// parseArtifactViewID 解析形如 "artifact:<art_id>@v<ver>" 或 "artifact:<art_id>" 的产物视图标识。
func parseArtifactViewID(viewID string) (string, bool) {
	v := strings.TrimSpace(viewID)
	rest, ok := strings.CutPrefix(v, "artifact:")
	if !ok || rest == "" {
		return "", false
	}
	artID := rest
	if idx := strings.Index(rest, "@"); idx >= 0 {
		verPart := rest[idx+1:]
		if !strings.HasPrefix(verPart, "v") || len(verPart) < 2 {
			return "", false
		}
		for i := 1; i < len(verPart); i++ {
			if verPart[i] < '0' || verPart[i] > '9' {
				return "", false
			}
		}
		artID = rest[:idx]
	}
	artID = strings.TrimSpace(artID)
	if artID == "" || strings.ContainsAny(artID, " \t\r\n/\\") {
		return "", false
	}
	return artID, true
}

func manifestProvidesArtifactType(m *Manifest, art *corev1.ArtifactSummary) bool {
	if m == nil || art == nil || !m.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
		return false
	}
	typeName := strings.TrimSpace(art.GetTypeName())
	if typeName == "" {
		return false
	}
	providerID := strings.TrimSpace(art.GetProviderPluginId())
	if providerID != "" && providerID != m.ID {
		return false
	}
	for _, at := range m.ArtifactTypes {
		if strings.EqualFold(strings.TrimSpace(at.TypeName), typeName) {
			return true
		}
	}
	return false
}

// attachArtifactViewScope 为打开单产物 SDUI 视图（PluginArtifactViewer）的 GetView / InvokeAction
// 注入目标产物 TargetArtifactID，确保未携带 session_id/workspace_root 时只读产物回调可安全放行。
func (b *Broker) attachArtifactViewScope(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, viewID string) *PluginSessionAuth {
	if b == nil || b.callback == nil || dp == nil || dp.manifest == nil || auth == nil {
		return auth
	}
	if auth.Scope.IsDraftScope {
		return auth
	}
	artID, ok := parseArtifactViewID(viewID)
	if !ok || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
		return auth
	}
	facade := b.callback.domainProviders().Artifacts
	if facade == nil {
		return auth
	}
	artResp, err := facade.GetArtifact(ctx, &corev1.GetArtifactRequest{
		ArtifactId:     artID,
		IncludeDeleted: false,
	})
	if err != nil || artResp == nil || artResp.GetArtifact() == nil {
		return auth
	}
	art := artResp.GetArtifact()
	if !manifestProvidesArtifactType(dp.manifest, art) {
		return auth
	}
	// 若当前调用已绑定明确 ProjectID，严禁借 view_id 跨项目访问其他项目的产物。
	scopeProj := strings.TrimSpace(auth.Scope.ProjectID)
	artProj := strings.TrimSpace(art.GetProjectId())
	if scopeProj != "" && artProj != "" && scopeProj != artProj {
		return auth
	}
	return auth.WithInvocationScope(InvocationScope{
		TargetArtifactID: artID,
	})
}

// enforceUnboundDraftSandbox 确保无会话、无项目、无独立产物绑定的调用（如无项目 Welcome 阶段）
// 同样受草稿只读沙箱（rejectIfDraftScope 与空挂载白名单）硬约束，彻底杜绝无会话越权读全库（design/0102）。
func enforceUnboundDraftSandbox(auth *PluginSessionAuth, sessionID string) *PluginSessionAuth {
	if auth == nil || auth.Scope.IsDraftScope {
		return auth
	}
	if strings.TrimSpace(sessionID) != "" ||
		strings.TrimSpace(auth.Scope.BoundSessionID) != "" ||
		strings.TrimSpace(auth.Scope.ProjectID) != "" ||
		strings.TrimSpace(auth.Scope.TargetArtifactID) != "" {
		return auth
	}
	return auth.WithInvocationScope(InvocationScope{
		IsDraftScope:    true,
		AllowedMountIDs: auth.Scope.AllowedMountIDs,
		DraftMounts:     auth.Scope.DraftMounts,
	})
}

func (b *Broker) dispatchGetView(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetViewRequest, repoIDs []string) (*pluginv1.GetViewResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId(), repoIDs...)
	auth = b.attachArtifactViewScope(ctx, dp, auth, req.GetViewId())
	auth = enforceUnboundDraftSandbox(auth, req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.GetView(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetView(ctx, req)
	case "wasm":
		var resp pluginv1.GetViewResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnGetView, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	case "assets":
		return b.resolveStaticAssetView(dp, req)
	default:
		return nil, fmt.Errorf("runtime %q does not support GetView", dp.manifest.Runtime.Kind)
	}
}

// resolveStaticAssetView 为 runtime.kind == "assets" 的纯静态插件解析声明式 ViewDocument（design/0091）：
// 优先返回只读发现期内存合成的 synthesizedViews[viewID]，否则基于 os.OpenRoot 读取蓝图声明的 staticViewPath JSON。
func (b *Broker) resolveStaticAssetView(dp *discoveredPlugin, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	if dp == nil || dp.manifest == nil {
		return nil, status.Error(codes.NotFound, "static asset plugin unavailable")
	}
	viewID := strings.TrimSpace(req.GetViewId())
	if viewID == "" {
		for i := range dp.manifest.Windows {
			if vid := strings.TrimSpace(dp.manifest.Windows[i].ViewID); vid != "" {
				viewID = vid
				break
			}
		}
	}
	if viewID == "" {
		viewID = "main"
	}

	if len(dp.synthesizedViews) > 0 {
		doc := dp.synthesizedViews[viewID]
		if doc == nil && viewID == "main" {
			doc = dp.synthesizedViews["mascot"]
		}
		if doc == nil && len(dp.synthesizedViews) == 1 {
			for _, only := range dp.synthesizedViews {
				doc = only
			}
		}
		if doc != nil {
			cloned := proto.Clone(doc).(*pluginv1.ViewDocument)
			if cloned.ViewId == "" {
				cloned.ViewId = viewID
			}
			if cloned.DataRev == 0 {
				cloned.DataRev = 1
			}
			return &pluginv1.GetViewResponse{Document: cloned}, nil
		}
	}

	staticRel := resolveStaticViewPathForManifest(dp.manifest, viewID)
	if staticRel == "" {
		return nil, status.Errorf(codes.NotFound, "static assets plugin %q has no view %q", dp.manifest.ID, viewID)
	}
	if strings.TrimSpace(dp.dir) == "" {
		return nil, status.Errorf(codes.NotFound, "static assets plugin %q directory unavailable", dp.manifest.ID)
	}
	raw, err := ReadSandboxedStaticViewJSON(dp.dir, staticRel)
	if err != nil {
		return nil, fmt.Errorf("read static view %q: %w", staticRel, err)
	}
	doc := &pluginv1.ViewDocument{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, doc); err != nil {
		return nil, fmt.Errorf("parse static view %q: %w", staticRel, err)
	}
	if strings.TrimSpace(doc.GetViewId()) == "" {
		doc.ViewId = viewID
	}
	if doc.GetDataRev() == 0 {
		doc.DataRev = 1
	}
	return &pluginv1.GetViewResponse{Document: doc}, nil
}

func resolveStaticViewPathForManifest(m *Manifest, viewID string) string {
	if m == nil {
		return ""
	}
	for i := range m.Windows {
		bp := &m.Windows[i]
		if bp.StaticViewPath != "" && (bp.ViewID == viewID || bp.WindowKey == viewID || viewID == "main") {
			return bp.StaticViewPath
		}
		for _, plat := range []*WindowPlatformFallbackConfig{bp.Mobile, bp.Web, bp.Tui} {
			if plat != nil && plat.StaticViewPath != "" && (plat.ViewID == viewID || viewID == "main") {
				return plat.StaticViewPath
			}
		}
	}
	return ""
}

func (b *Broker) dispatchInvokeAction(ctx context.Context, dp *discoveredPlugin, req *pluginv1.InvokeActionRequest, repoIDs []string) (*pluginv1.InvokeActionResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId(), repoIDs...)
	auth = b.attachArtifactViewScope(ctx, dp, auth, req.GetViewId())
	auth = enforceUnboundDraftSandbox(auth, req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.InvokeAction(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.InvokeAction(ctx, req)
	case "wasm":
		var resp pluginv1.InvokeActionResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnInvokeAction, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support InvokeAction", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchRenderTui(ctx context.Context, dp *discoveredPlugin, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), "")
	if dp.builtinServer != nil {
		return dp.builtinServer.RenderTui(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.RenderTui(ctx, req)
	case "wasm":
		var resp pluginv1.RenderTuiResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnRenderTui, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support RenderTui", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchResolveLinkCard(ctx context.Context, dp *discoveredPlugin, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), "")
	if dp.builtinServer != nil {
		return dp.builtinServer.ResolveLinkCard(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.ResolveLinkCard(ctx, req)
	case "wasm":
		var resp pluginv1.ResolveLinkCardResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnResolveLinkCard, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (b *Broker) dispatchBoardStatus(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.GetBoardStatus(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetBoardStatus(ctx, req)
	case "wasm":
		var resp pluginv1.GetBoardStatusResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnGetBoardStatus, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
}

func (b *Broker) dispatchQueryData(ctx context.Context, dp *discoveredPlugin, req *pluginv1.QueryDataRequest, repoIDs []string) (*pluginv1.QueryDataResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId(), repoIDs...)
	auth = enforceUnboundDraftSandbox(auth, req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.QueryData(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.QueryData(ctx, auth, dp.entrypoint, req)
	case "wasm":
		return b.wasmRT.QueryData(ctx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support QueryData", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchTrackBoardStatus(ctx context.Context, dp *discoveredPlugin, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.TrackBoardStatus(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.TrackBoardStatus(ctx, auth, dp.entrypoint, req)
	case "wasm":
		return b.wasmRT.TrackBoardStatus(ctx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support TrackBoardStatus", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchUntrackBoardStatus(ctx context.Context, dp *discoveredPlugin, req *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveAuthForCall(ctx, dp, req.GetWorkspaceRoot(), req.GetSessionId())
	if dp.builtinServer != nil {
		return dp.builtinServer.UntrackBoardStatus(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.UntrackBoardStatus(ctx, auth, dp.entrypoint, req)
	case "wasm":
		return b.wasmRT.UntrackBoardStatus(ctx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support UntrackBoardStatus", dp.manifest.Runtime.Kind)
	}
}
