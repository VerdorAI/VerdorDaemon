package daemon

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 虚拟项目挂载投影与路径还原辅助
// ==============================

type preloadedVirtualPathResolverFactory interface {
	NewVirtualPathResolver(ctx context.Context, projectID string) (func(inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error), error)
}

type pathLookupKey struct {
	inputPath string
	atUnixMs  int64
}

// snapshotPathTranslator 为单次快照、计划列表或消息分页构造预加载的虚拟路径还原器（BUG 0199），
// 仅在构造阶段查库 1 次并缓存 token 还原结果，消除快照构建期数百至数千次 N+1 SQLite 查询。
type snapshotPathTranslator struct {
	ctx           context.Context
	pm            contracts.ProjectManager
	projectID     string
	projectionDir string
	prefixes      []string
	resolver      func(inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error)
	cache         map[pathLookupKey]string
}

func newSnapshotPathTranslator(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
) *snapshotPathTranslator {
	if pm == nil || strings.TrimSpace(projectID) == "" {
		return nil
	}
	t := &snapshotPathTranslator{
		ctx:           ctx,
		pm:            pm,
		projectID:     projectID,
		projectionDir: projectionDir,
		prefixes:      projectionPathPrefixes(projectionDir),
		cache:         make(map[pathLookupKey]string, 32),
	}
	if factory, ok := pm.(preloadedVirtualPathResolverFactory); ok {
		if resolver, err := factory.NewVirtualPathResolver(ctx, projectID); err == nil && resolver != nil {
			t.resolver = resolver
		}
	}
	return t
}

func (t *snapshotPathTranslator) translateOne(inputPath string, atUnixMs int64) string {
	if t == nil || strings.TrimSpace(inputPath) == "" {
		return inputPath
	}
	key := pathLookupKey{inputPath: inputPath, atUnixMs: atUnixMs}
	if cached, ok := t.cache[key]; ok {
		return cached
	}
	var out string
	if t.resolver != nil {
		res, err := t.resolver(inputPath, atUnixMs)
		if err == nil && res.Matched && res.TranslatedPath != "" {
			out = res.TranslatedPath
		} else {
			out = inputPath
		}
	} else {
		out = TranslateVirtualToReal(t.ctx, t.pm, t.projectID, inputPath, atUnixMs)
	}
	t.cache[key] = out
	return out
}

func (t *snapshotPathTranslator) translateFreeText(text string, atUnixMs int64) string {
	if t == nil || text == "" || len(t.prefixes) == 0 {
		return text
	}
	result := text
	for _, prefix := range t.prefixes {
		if !strings.Contains(result, prefix) {
			continue
		}
		var b strings.Builder
		b.Grow(len(result))
		rest := result
		for {
			idx := strings.Index(rest, prefix)
			if idx < 0 {
				b.WriteString(rest)
				break
			}
			b.WriteString(rest[:idx])
			tokenEnd := scanPathTokenEnd(rest[idx:])
			token := rest[idx : idx+tokenEnd]
			b.WriteString(t.translateOne(token, atUnixMs))
			rest = rest[idx+tokenEnd:]
		}
		result = b.String()
	}
	return result
}

func (t *snapshotPathTranslator) translateJSON(rawJSON string, atUnixMs int64) string {
	if t == nil || strings.TrimSpace(rawJSON) == "" {
		return rawJSON
	}
	var parsed any
	if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
		return t.translateFreeText(rawJSON, atUnixMs)
	}
	changed := false
	translated := t.translateJSONValue("", parsed, atUnixMs, &changed)
	if !changed {
		return rawJSON
	}
	out, err := json.Marshal(translated)
	if err != nil {
		return rawJSON
	}
	return string(out)
}

func (t *snapshotPathTranslator) translateJSONValue(key string, val any, atUnixMs int64, changed *bool) any {
	switch v := val.(type) {
	case map[string]any:
		res := make(map[string]any, len(v))
		for k, child := range v {
			res[k] = t.translateJSONValue(k, child, atUnixMs, changed)
		}
		return res
	case []any:
		res := make([]any, len(v))
		for i, child := range v {
			res[i] = t.translateJSONValue(key, child, atUnixMs, changed)
		}
		return res
	case string:
		next := v
		if isLikelyPathJSONKey(key) {
			if tr := t.translateOne(v, atUnixMs); tr != v {
				next = tr
			}
		}
		if next == v {
			next = t.translateFreeText(v, atUnixMs)
		}
		if next != v {
			*changed = true
		}
		return next
	default:
		return val
	}
}

func (t *snapshotPathTranslator) translateStoredMessage(msg *corev1.StoredMessage) *corev1.StoredMessage {
	if msg == nil || t == nil {
		return msg
	}
	cp := proto.Clone(msg).(*corev1.StoredMessage)
	atMs := cp.GetCreatedUnixMs()
	for _, blk := range cp.GetBlocks() {
		if blk == nil {
			continue
		}
		switch b := blk.Block.(type) {
		case *corev1.ContentBlock_Text:
			if b.Text != nil {
				b.Text.Text = t.translateFreeText(b.Text.Text, atMs)
			}
		case *corev1.ContentBlock_ToolUse:
			if b.ToolUse != nil {
				b.ToolUse.InputJson = t.translateJSON(b.ToolUse.InputJson, atMs)
			}
		case *corev1.ContentBlock_ToolResult:
			if b.ToolResult != nil {
				b.ToolResult.Output = t.translateFreeText(b.ToolResult.Output, atMs)
			}
		}
	}
	return cp
}

func (t *snapshotPathTranslator) translatePlanSnapshotInPlace(plan *corev1.SessionPlanSnapshot, atUnixMs int64) {
	if plan == nil || t == nil {
		return
	}
	if plan.Title != "" {
		plan.Title = t.translateFreeText(plan.Title, atUnixMs)
	}
	if plan.Explanation != "" {
		plan.Explanation = t.translateFreeText(plan.Explanation, atUnixMs)
	}
	if plan.FilePath != "" {
		if tr := t.translateOne(plan.FilePath, atUnixMs); tr != plan.FilePath {
			plan.FilePath = tr
		} else {
			plan.FilePath = t.translateFreeText(plan.FilePath, atUnixMs)
		}
	}
	if plan.MarkdownContent != "" {
		plan.MarkdownContent = t.translateFreeText(plan.MarkdownContent, atUnixMs)
	}
	for _, entry := range plan.Entries {
		if entry == nil {
			continue
		}
		if entry.Content != "" {
			entry.Content = t.translateFreeText(entry.Content, atUnixMs)
		}
		if entry.ActiveLabel != "" {
			entry.ActiveLabel = t.translateFreeText(entry.ActiveLabel, atUnixMs)
		}
		if entry.Description != "" {
			entry.Description = t.translateFreeText(entry.Description, atUnixMs)
		}
	}
}

func (t *snapshotPathTranslator) translateSessionPlans(plans []*corev1.SessionPlanSnapshot) []*corev1.SessionPlanSnapshot {
	if len(plans) == 0 {
		return nil
	}
	nowMs := time.Now().UnixMilli()
	out := make([]*corev1.SessionPlanSnapshot, 0, len(plans))
	for _, p := range plans {
		if p == nil {
			continue
		}
		cp := proto.Clone(p).(*corev1.SessionPlanSnapshot)
		if t != nil {
			atMs := cp.GetUpdatedUnixMs()
			if atMs <= 0 {
				atMs = nowMs
			}
			t.translatePlanSnapshotInPlace(cp, atMs)
		}
		out = append(out, cp)
	}
	return out
}

func (t *snapshotPathTranslator) translateSessionFrame(frame *corev1.SessionServerFrame) *corev1.SessionServerFrame {
	if frame == nil || t == nil {
		return frame
	}
	// 非路径类高频事件帧直接跳过 proto.Clone 零拷贝返回；
	// 所有含路径载荷的帧类型（含 PlanUpdated）必须完整覆盖，严禁漏译泄露内部 p/<hash>/ 路径。
	switch frame.Event.(type) {
	case *corev1.SessionServerFrame_ToolCallStarted,
		*corev1.SessionServerFrame_ToolCallCompleted,
		*corev1.SessionServerFrame_ApprovalRequested,
		*corev1.SessionServerFrame_SubagentUpdated,
		*corev1.SessionServerFrame_PlanUpdated:
	default:
		return frame
	}
	cp := proto.Clone(frame).(*corev1.SessionServerFrame)
	atMs := cp.GetTimestampUnixMs()
	switch ev := cp.Event.(type) {
	case *corev1.SessionServerFrame_ToolCallStarted:
		if ev.ToolCallStarted != nil {
			ev.ToolCallStarted.InputJson = t.translateJSON(ev.ToolCallStarted.InputJson, atMs)
		}
	case *corev1.SessionServerFrame_ToolCallCompleted:
		if ev.ToolCallCompleted != nil {
			ev.ToolCallCompleted.Output = t.translateFreeText(ev.ToolCallCompleted.Output, atMs)
		}
	case *corev1.SessionServerFrame_ApprovalRequested:
		if ev.ApprovalRequested != nil && ev.ApprovalRequested.Approval != nil {
			ev.ApprovalRequested.Approval.InputJson = t.translateJSON(ev.ApprovalRequested.Approval.InputJson, atMs)
			ev.ApprovalRequested.Approval.Reason = t.translateFreeText(ev.ApprovalRequested.Approval.Reason, atMs)
		}
	case *corev1.SessionServerFrame_SubagentUpdated:
		if ev.SubagentUpdated != nil && ev.SubagentUpdated.Subagent != nil && ev.SubagentUpdated.Subagent.Cwd != "" {
			if t.projectionDir != "" && filepath.Clean(ev.SubagentUpdated.Subagent.Cwd) == filepath.Clean(t.projectionDir) {
				ev.SubagentUpdated.Subagent.Cwd = ""
			} else {
				ev.SubagentUpdated.Subagent.Cwd = t.translateFreeText(ev.SubagentUpdated.Subagent.Cwd, atMs)
			}
		}
	case *corev1.SessionServerFrame_PlanUpdated:
		if ev.PlanUpdated != nil && ev.PlanUpdated.Plan != nil {
			planAtMs := ev.PlanUpdated.Plan.GetUpdatedUnixMs()
			if planAtMs <= 0 {
				planAtMs = atMs
			}
			t.translatePlanSnapshotInPlace(ev.PlanUpdated.Plan, planAtMs)
		}
	}
	return cp
}

// SanitizeSessionLogText 将会话后台任务日志中可能出现的虚拟项目投影路径还原为逻辑/真实物理路径。
// 全程容错防 panic 且绝不进入 SessionActor.loop()，供 internal/app 注入为 contracts.LogTextSanitizer（design/0081）。
func (p *DaemonCorePool) SanitizeSessionLogText(sessionID, raw string) (out string) {
	out = raw
	if p == nil || raw == "" {
		return raw
	}
	defer func() {
		if r := recover(); r != nil {
			out = raw
		}
	}()

	pm := p.projectManager()
	if pm == nil {
		return raw
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return raw
	}

	var projectID, projectionDir string
	p.mu.RLock()
	actor := p.actors[sid]
	opening, isOpening := p.openingSessions[sid]
	p.mu.RUnlock()

	if actor != nil {
		projectID = actor.ProjectID()
		projectionDir = actor.currentProjectionDir()
	} else if isOpening {
		projectID = opening.projectID
		projectionDir = opening.projectionDir
	} else if p.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		rec, err := p.store.GetSession(ctx, sid)
		if err == nil && rec != nil && rec.ProjectID != "" {
			projectID = rec.ProjectID
			_, projectionDir = p.resolveSessionProjectionContext(ctx, pm, rec)
		}
		cancel()
	}

	if projectID == "" || projectionDir == "" {
		return raw
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	return translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, raw, time.Now().UnixMilli())
}

// TranslateVirtualToReal 借助 pm 将单条虚拟投影路径按当前态或 atUnixMs 历史时间窗还原为原始物理路径。
// 当 pm 为 nil、projectID 为空或未命中合法挂载时原样返回 inputPath。
func TranslateVirtualToReal(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	inputPath string,
	atUnixMs int64,
) string {
	if pm == nil || strings.TrimSpace(projectID) == "" || strings.TrimSpace(inputPath) == "" {
		return inputPath
	}
	res, err := pm.TranslateVirtualToReal(ctx, projectID, inputPath, atUnixMs)
	if err != nil || !res.Matched || res.TranslatedPath == "" {
		return inputPath
	}
	return res.TranslatedPath
}

func primaryActiveMount(mounts []*contracts.ProjectMountRecord) *contracts.ProjectMountRecord {
	var best *contracts.ProjectMountRecord
	for _, m := range mounts {
		if m == nil || m.Status == contracts.MountStatusDetached {
			continue
		}
		if best == nil || m.SortOrder < best.SortOrder {
			best = m
		}
	}
	return best
}

func activeProtoMounts(mounts []*contracts.ProjectMountRecord) []*corev1.ProjectMount {
	out := make([]*corev1.ProjectMount, 0, len(mounts))
	for _, m := range mounts {
		if m != nil && m.Status != contracts.MountStatusDetached {
			out = append(out, m.ToProto())
		}
	}
	return out
}

func collectSandboxAllowedPaths(details *contracts.ProjectDetails) []string {
	if details == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(details.Mounts)*2)
	out := make([]string, 0, len(details.Mounts)*2)
	add := func(p string) {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return
		}
		cleaned := filepath.Clean(trimmed)
		if _, ok := seen[cleaned]; ok {
			return
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	for _, m := range details.Mounts {
		if m == nil || m.Status == contracts.MountStatusDetached {
			continue
		}
		add(m.ActiveTargetPath)
		add(m.GitCommonDir)
	}
	return out
}

// translateJSONVirtualPaths 递归扫描 JSON 负载中的字符串字段，将命中虚拟投影路径或挂载路径的键值还原为物理路径。
func translateJSONVirtualPaths(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	rawJSON string,
	atUnixMs int64,
) string {
	if pm == nil || projectID == "" || strings.TrimSpace(rawJSON) == "" {
		return rawJSON
	}
	var parsed any
	if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
		return translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, rawJSON, atUnixMs)
	}
	changed := false
	translated := translateJSONValue(ctx, pm, projectID, projectionDir, "", parsed, atUnixMs, &changed)
	if !changed {
		return rawJSON
	}
	out, err := json.Marshal(translated)
	if err != nil {
		return rawJSON
	}
	return string(out)
}

func translateJSONValue(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	key string,
	val any,
	atUnixMs int64,
	changed *bool,
) any {
	switch v := val.(type) {
	case map[string]any:
		res := make(map[string]any, len(v))
		for k, child := range v {
			res[k] = translateJSONValue(ctx, pm, projectID, projectionDir, k, child, atUnixMs, changed)
		}
		return res
	case []any:
		res := make([]any, len(v))
		for i, child := range v {
			res[i] = translateJSONValue(ctx, pm, projectID, projectionDir, key, child, atUnixMs, changed)
		}
		return res
	case string:
		next := v
		if isLikelyPathJSONKey(key) {
			if tr := TranslateVirtualToReal(ctx, pm, projectID, v, atUnixMs); tr != v {
				next = tr
			}
		}
		if next == v {
			next = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, v, atUnixMs)
		}
		if next != v {
			*changed = true
		}
		return next
	default:
		return val
	}
}

func isLikelyPathJSONKey(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "path", "file", "file_path", "filepath", "dir", "directory", "cwd",
		"target_path", "target_worktree_path", "origin_root_path", "active_target_path",
		"workspace_root", "root", "paths", "files":
		return true
	default:
		return false
	}
}

// translateFreeTextVirtualPaths 将文本中出现的投影根路径片段（<projectionDir>/...）还原为物理路径，
// 避免在工具输出、审批理由或历史消息中向前端泄露内部 p/<hash>/ 路径。
func translateFreeTextVirtualPaths(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	text string,
	atUnixMs int64,
) string {
	if pm == nil || projectID == "" || text == "" {
		return text
	}
	prefixes := projectionPathPrefixes(projectionDir)
	if len(prefixes) == 0 {
		return text
	}
	result := text
	for _, prefix := range prefixes {
		if !strings.Contains(result, prefix) {
			continue
		}
		var b strings.Builder
		b.Grow(len(result))
		rest := result
		for {
			idx := strings.Index(rest, prefix)
			if idx < 0 {
				b.WriteString(rest)
				break
			}
			b.WriteString(rest[:idx])
			tokenEnd := scanPathTokenEnd(rest[idx:])
			token := rest[idx : idx+tokenEnd]
			replaced := TranslateVirtualToReal(ctx, pm, projectID, token, atUnixMs)
			b.WriteString(replaced)
			rest = rest[idx+tokenEnd:]
		}
		result = b.String()
	}
	return result
}

func projectionPathPrefixes(projectionDir string) []string {
	cleaned := strings.TrimSpace(projectionDir)
	if cleaned == "" {
		return nil
	}
	cleaned = filepath.Clean(cleaned)
	var out []string
	add := func(p string) {
		if p == "" {
			return
		}
		for _, existing := range out {
			if existing == p {
				return
			}
		}
		out = append(out, p)
	}
	add(cleaned + string(filepath.Separator))
	if slash := filepath.ToSlash(cleaned); slash != cleaned {
		add(slash + "/")
	}
	return out
}

func scanPathTokenEnd(s string) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\r', '\n', '"', '\'', '`', ')', ']', '}', ',', ';', '<', '>':
			return i
		}
	}
	return len(s)
}

func translateStoredMessageForClient(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	msg *corev1.StoredMessage,
) *corev1.StoredMessage {
	if msg == nil || pm == nil || projectID == "" {
		return msg
	}
	cp := proto.Clone(msg).(*corev1.StoredMessage)
	atMs := cp.GetCreatedUnixMs()
	for _, blk := range cp.GetBlocks() {
		if blk == nil {
			continue
		}
		switch b := blk.Block.(type) {
		case *corev1.ContentBlock_Text:
			if b.Text != nil {
				b.Text.Text = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, b.Text.Text, atMs)
			}
		case *corev1.ContentBlock_ToolUse:
			if b.ToolUse != nil {
				b.ToolUse.InputJson = translateJSONVirtualPaths(ctx, pm, projectID, projectionDir, b.ToolUse.InputJson, atMs)
			}
		case *corev1.ContentBlock_ToolResult:
			if b.ToolResult != nil {
				b.ToolResult.Output = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, b.ToolResult.Output, atMs)
			}
		}
	}
	return cp
}

func translateSessionFrameForClient(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	frame *corev1.SessionServerFrame,
) *corev1.SessionServerFrame {
	if frame == nil || pm == nil || projectID == "" {
		return frame
	}
	cp := proto.Clone(frame).(*corev1.SessionServerFrame)
	atMs := cp.GetTimestampUnixMs()
	switch ev := cp.Event.(type) {
	case *corev1.SessionServerFrame_ToolCallStarted:
		if ev.ToolCallStarted != nil {
			ev.ToolCallStarted.InputJson = translateJSONVirtualPaths(ctx, pm, projectID, projectionDir, ev.ToolCallStarted.InputJson, atMs)
		}
	case *corev1.SessionServerFrame_ToolCallCompleted:
		if ev.ToolCallCompleted != nil {
			ev.ToolCallCompleted.Output = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, ev.ToolCallCompleted.Output, atMs)
		}
	case *corev1.SessionServerFrame_ApprovalRequested:
		if ev.ApprovalRequested != nil && ev.ApprovalRequested.Approval != nil {
			ev.ApprovalRequested.Approval.InputJson = translateJSONVirtualPaths(ctx, pm, projectID, projectionDir, ev.ApprovalRequested.Approval.InputJson, atMs)
			ev.ApprovalRequested.Approval.Reason = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, ev.ApprovalRequested.Approval.Reason, atMs)
		}
	case *corev1.SessionServerFrame_SubagentUpdated:
		if ev.SubagentUpdated != nil && ev.SubagentUpdated.Subagent != nil && ev.SubagentUpdated.Subagent.Cwd != "" {
			if projectionDir != "" && filepath.Clean(ev.SubagentUpdated.Subagent.Cwd) == filepath.Clean(projectionDir) {
				ev.SubagentUpdated.Subagent.Cwd = ""
			} else {
				ev.SubagentUpdated.Subagent.Cwd = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, ev.SubagentUpdated.Subagent.Cwd, atMs)
			}
		}
	case *corev1.SessionServerFrame_PlanUpdated:
		if ev.PlanUpdated != nil && ev.PlanUpdated.Plan != nil {
			planAtMs := ev.PlanUpdated.Plan.GetUpdatedUnixMs()
			if planAtMs <= 0 {
				planAtMs = atMs
			}
			translatePlanSnapshotInPlace(ctx, pm, projectID, projectionDir, ev.PlanUpdated.Plan, planAtMs)
		}
	}
	return cp
}

// translatePlanSnapshotInPlace 原地对单份 SessionPlanSnapshot 中的自由文本与路径字段执行虚拟项目路径脱敏/还原（design/0075）。
func translatePlanSnapshotInPlace(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	plan *corev1.SessionPlanSnapshot,
	atUnixMs int64,
) {
	if plan == nil || pm == nil || projectID == "" {
		return
	}
	if plan.Title != "" {
		plan.Title = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, plan.Title, atUnixMs)
	}
	if plan.Explanation != "" {
		plan.Explanation = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, plan.Explanation, atUnixMs)
	}
	if plan.FilePath != "" {
		if tr := TranslateVirtualToReal(ctx, pm, projectID, plan.FilePath, atUnixMs); tr != plan.FilePath {
			plan.FilePath = tr
		} else {
			plan.FilePath = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, plan.FilePath, atUnixMs)
		}
	}
	if plan.MarkdownContent != "" {
		plan.MarkdownContent = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, plan.MarkdownContent, atUnixMs)
	}
	for _, entry := range plan.Entries {
		if entry == nil {
			continue
		}
		if entry.Content != "" {
			entry.Content = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, entry.Content, atUnixMs)
		}
		if entry.ActiveLabel != "" {
			entry.ActiveLabel = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, entry.ActiveLabel, atUnixMs)
		}
		if entry.Description != "" {
			entry.Description = translateFreeTextVirtualPaths(ctx, pm, projectID, projectionDir, entry.Description, atUnixMs)
		}
	}
}

// translateSessionPlanForClient 返回经读时虚拟路径还原后的单份 SessionPlanSnapshot 深拷贝。
func translateSessionPlanForClient(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	plan *corev1.SessionPlanSnapshot,
) *corev1.SessionPlanSnapshot {
	if plan == nil {
		return nil
	}
	cp := proto.Clone(plan).(*corev1.SessionPlanSnapshot)
	if pm == nil || projectID == "" {
		return cp
	}
	atMs := cp.GetUpdatedUnixMs()
	if atMs <= 0 {
		atMs = time.Now().UnixMilli()
	}
	translatePlanSnapshotInPlace(ctx, pm, projectID, projectionDir, cp, atMs)
	return cp
}

// translateSessionPlansForClient 对计划快照切片执行读时虚拟路径还原并返回深拷贝切片。
func translateSessionPlansForClient(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	plans []*corev1.SessionPlanSnapshot,
) []*corev1.SessionPlanSnapshot {
	if len(plans) == 0 {
		return nil
	}
	tr := newSnapshotPathTranslator(ctx, pm, projectID, projectionDir)
	return tr.translateSessionPlans(plans)
}
