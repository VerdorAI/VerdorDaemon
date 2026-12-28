package mcpbridge

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出产物与统一评论 13 项内建 MCP 工具提供者（design/0071 §3.3）
// ==============================

// 产物与统一评论工具前缀及全部 13 项规范工具名常量。
const (
	ArtifactToolPrefix = "verdor_artifact_"
	CommentToolPrefix  = "verdor_comment_"

	// CRUD（5）
	ToolNameArtifactList   = "verdor_artifact_list"
	ToolNameArtifactRead   = "verdor_artifact_read"
	ToolNameArtifactCreate = "verdor_artifact_create"
	ToolNameArtifactUpdate = "verdor_artifact_update"
	ToolNameArtifactDelete = "verdor_artifact_delete"

	// 版本管理（2）
	ToolNameArtifactVersions = "verdor_artifact_versions"
	ToolNameArtifactRestore  = "verdor_artifact_restore"

	// 类型渐进披露（2）
	ToolNameArtifactListTypes = "verdor_artifact_list_types"
	ToolNameArtifactReadType  = "verdor_artifact_read_type"

	// 统一评论闭环（3）
	ToolNameCommentRead    = "verdor_comment_read"
	ToolNameCommentReply   = "verdor_comment_reply"
	ToolNameCommentResolve = "verdor_comment_resolve"

	// 工作区安全导入（1）
	ToolNameArtifactImport = "verdor_artifact_import"
)

const (
	artifactReadDefaultMaxChars = 100_000
	artifactReadHardMaxChars    = 1_000_000
	artifactRateLimitWindow     = time.Minute
)

// ArtifactToolProviderOptions 配置 [ArtifactToolProvider] 所需的领域服务、实时上下文解析器与测试时钟。
type ArtifactToolProviderOptions struct {
	Service        contracts.ArtifactServiceFacade // 必填：产物与统一评论领域门面
	Resolver       contracts.SessionContextResolver // 推荐：按会话实时解析 projectID、授权挂载与 activeTurnID
	Clock          func() time.Time                // 可选：时间来源（默认 time.Now）
	MaxWritesPerMin int                            // 可选：每会话每分钟写入上限（默认 contracts.ArtifactMaxWritesPerMinute = 60）
}

// ArtifactToolProvider 将产物子系统与统一评论能力暴露为 13 项全引擎通用工具（外部 MCP 网关与内生 Bamboo 共用），
// 强制执行 3.5 MiB 请求总载荷与 1 MiB 单文件内联上限、每会话 60 次/分钟写入限流、
// 经 [contracts.SessionContextResolver] 实时解析活跃回合的 Turn 级局部占用锁与落笔进度广播。
type ArtifactToolProvider struct {
	svc             contracts.ArtifactServiceFacade
	resolver        contracts.SessionContextResolver
	now             func() time.Time
	maxWritesPerMin int

	defs    []contracts.MCPToolDefinition
	defsMap map[string]contracts.MCPToolDefinition

	rateMu     sync.Mutex
	writeTimes map[string][]time.Time // sessionID -> 1 分钟滑动窗口内的写入时间戳
}

var (
	_ contracts.MCPToolProvider       = (*ArtifactToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*ArtifactToolProvider)(nil)
	_ contracts.MCPToolRouter         = (*ArtifactToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*ArtifactToolProvider)(nil)
)

// NewArtifactToolProvider 构造绑定产物领域服务与会话上下文解析器的 13 工具提供者。
func NewArtifactToolProvider(opts ArtifactToolProviderOptions) (*ArtifactToolProvider, error) {
	if opts.Service == nil {
		return nil, fmt.Errorf("%w: artifact service is required", contracts.ErrInvalidArgument)
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	maxWrites := opts.MaxWritesPerMin
	if maxWrites <= 0 {
		maxWrites = contracts.ArtifactMaxWritesPerMinute
	}

	defs := artifactToolDefinitions()
	defsMap := make(map[string]contracts.MCPToolDefinition, len(defs))
	for _, d := range defs {
		defsMap[d.Name] = d
	}

	return &ArtifactToolProvider{
		svc:             opts.Service,
		resolver:        opts.Resolver,
		now:             clock,
		maxWritesPerMin: maxWrites,
		defs:            defs,
		defsMap:         defsMap,
		writeTimes:      make(map[string][]time.Time),
	}, nil
}

// IsArtifactReadOnlyTool 返回给定产物或评论工具是否为只读无副作用操作（可供并行执行器放行并发）。
func IsArtifactReadOnlyTool(name string) bool {
	switch strings.TrimSpace(name) {
	case ToolNameArtifactList,
		ToolNameArtifactRead,
		ToolNameArtifactVersions,
		ToolNameArtifactListTypes,
		ToolNameArtifactReadType,
		ToolNameCommentRead:
		return true
	default:
		return false
	}
}

// AllBuiltinToolDefinitions 返回全部 13 项产物与统一评论第一方内置工具静态全集。
func (p *ArtifactToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	if p == nil {
		return artifactToolDefinitions()
	}
	out := make([]contracts.MCPToolDefinition, len(p.defs))
	copy(out, p.defs)
	return out
}

// ListTools 返回全部 13 项产物与统一评论内建工具定义。
func (p *ArtifactToolProvider) ListTools(ctx context.Context, _ string) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]contracts.MCPToolDefinition, len(p.defs))
	copy(out, p.defs)
	return out, nil
}

// ResolveTool 支持按工具名 O(1) 精确查找，供 [Router.ResolveTool] 与 [Router.CallTool] 零扫描路由。
func (p *ArtifactToolProvider) ResolveTool(ctx context.Context, _ string, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	def, ok := p.defsMap[strings.TrimSpace(toolName)]
	return def, ok, nil
}

// CallTool 执行单个产物或统一评论工具调用，严格守住 3.5 MiB/1 MiB 体量护栏、60/min 写限流与 Turn 锁闭环。
func (p *ArtifactToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolCallResult{}, err
	}

	name := strings.TrimSpace(req.ToolName)
	if _, ok := p.defsMap[name]; !ok {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unknown artifact tool %q", contracts.ErrNotFound, name)
	}

	// 1. 严守 3.5 MiB 单次工具入参总字节上限（守住 mcpbridge 4 MiB JSON-RPC 硬红线）。
	if len(req.ArgumentsJSON) > contracts.ArtifactMCPPayloadMaxBytes {
		return toolErrorResult(fmt.Sprintf(
			"artifact tool payload size %d bytes exceeds the %d-byte (3.5 MiB) MCP inline limit; write large files to the authorized workspace and pass source_path or call %s instead",
			len(req.ArgumentsJSON),
			contracts.ArtifactMCPPayloadMaxBytes,
			ToolNameArtifactImport,
		)), nil
	}

	sid := strings.TrimSpace(req.SessionID)
	if !IsArtifactReadOnlyTool(name) {
		if sid == "" {
			return toolErrorResult("authenticated session_id is required for artifact write operations"), nil
		}
		if err := p.checkWriteRateLimit(sid); err != nil {
			return toolErrorResult(err.Error()), nil
		}
	}

	sessCtx := p.resolveSessionContext(ctx, sid, req.Auth)

	switch name {
	case ToolNameArtifactList:
		return p.handleList(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactRead:
		return p.handleRead(ctx, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactCreate:
		return p.handleCreate(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactUpdate:
		return p.handleUpdate(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactDelete:
		return p.handleDelete(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactVersions:
		return p.handleVersions(ctx, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactRestore:
		return p.handleRestore(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactListTypes:
		return p.handleListTypes(ctx, sessCtx)
	case ToolNameArtifactReadType:
		return p.handleReadType(ctx, sessCtx, req.ArgumentsJSON)
	case ToolNameCommentRead:
		return p.handleCommentRead(ctx, sessCtx, req.ArgumentsJSON)
	case ToolNameCommentReply:
		return p.handleCommentReply(ctx, sid, sessCtx, req.ArgumentsJSON)
	case ToolNameCommentResolve:
		return p.handleCommentResolve(ctx, sessCtx, req.ArgumentsJSON)
	case ToolNameArtifactImport:
		return p.handleImport(ctx, sid, sessCtx, req.ArgumentsJSON)
	default:
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unknown artifact tool %q", contracts.ErrNotFound, name)
	}
}

// ==============================
// 私有限流、实时上下文解析与 Turn 锁落笔守卫
// ==============================

func (p *ArtifactToolProvider) checkWriteRateLimit(sessionID string) error {
	now := p.now()
	cutoff := now.Add(-artifactRateLimitWindow)

	p.rateMu.Lock()
	defer p.rateMu.Unlock()

	history := p.writeTimes[sessionID]
	kept := history[:0]
	for _, ts := range history {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= p.maxWritesPerMin {
		p.writeTimes[sessionID] = kept
		return fmt.Errorf("artifact write rate limit exceeded (%d writes per minute for session %s); wait briefly and batch edits", p.maxWritesPerMin, sessionID)
	}
	kept = append(kept, now)
	p.writeTimes[sessionID] = kept

	// 懒清理陈旧会话条目，防止长时间运行内存堆积。
	if len(p.writeTimes) > 256 {
		for k, v := range p.writeTimes {
			if k == sessionID {
				continue
			}
			if len(v) == 0 || !v[len(v)-1].After(cutoff) {
				delete(p.writeTimes, k)
			}
		}
	}
	return nil
}

func (p *ArtifactToolProvider) resolveSessionContext(
	ctx context.Context,
	sessionID string,
	auth *contracts.MCPCallAuthContext,
) *contracts.ArtifactSessionContext {
	var resolved *contracts.ArtifactSessionContext
	if p.resolver != nil && sessionID != "" {
		if sc, err := p.resolver.ResolveArtifactSessionContext(ctx, sessionID); err == nil && sc != nil {
			cp := *sc
			resolved = &cp
		}
	}
	if resolved == nil {
		resolved = &contracts.ArtifactSessionContext{SessionID: sessionID}
	}
	if resolved.SessionID == "" {
		resolved.SessionID = sessionID
	}
	if strings.TrimSpace(resolved.ActiveTurnID) == "" && auth != nil && strings.TrimSpace(auth.TurnID) != "" {
		resolved.ActiveTurnID = strings.TrimSpace(auth.TurnID)
	}
	return resolved
}

// beginArtifactTurnWrite 在会话存在活跃回合（activeTurnID != ""）时挂接 Turn 级局部占用锁并推送落笔进度；
// 若 activeTurnID == ""，仅依赖乐观锁原子写入，严禁挂载无主悬挂锁。
func (p *ArtifactToolProvider) beginArtifactTurnWrite(
	artifactID string,
	sessCtx *contracts.ArtifactSessionContext,
	pieces []string,
	place string,
	relPath string,
) func() {
	artID := strings.TrimSpace(artifactID)
	if artID == "" || sessCtx == nil {
		return func() {}
	}
	sid := strings.TrimSpace(sessCtx.SessionID)
	tid := strings.TrimSpace(sessCtx.ActiveTurnID)
	if sid == "" || tid == "" {
		return func() {}
	}

	callID := "artcall_" + uuid.NewString()
	p.svc.AcquireTurnLock(artID, sid, tid, pieces)
	p.svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{
		ArtifactId:      artID,
		SessionId:       sid,
		TurnId:          tid,
		CallId:          callID,
		Place:           place,
		Path:            relPath,
		Live:            true,
		TimestampUnixMs: p.now().UnixMilli(),
	})

	return func() {
		p.svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{
			ArtifactId:      artID,
			SessionId:       sid,
			TurnId:          tid,
			CallId:          callID,
			Place:           place,
			Path:            relPath,
			Live:            false,
			TimestampUnixMs: p.now().UnixMilli(),
		})
	}
}

// requireSessionArtifactAccess 校验目标产物必须归属当前会话作用域（项目隔离或单仓会话关联）；
// 当 requireSessionOwnership 为 true（如更新、软删、恢复或覆盖导入等变更操作）时，
// 即使在同一虚拟项目下也要求产物与当前会话直接关联（CreatorSessionId、LatestSessionId 或 artifact_session_links），
// 防止同项目跨会话误改或误删其他会话产物。
func (p *ArtifactToolProvider) requireSessionArtifactAccess(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	artifactID string,
	includeDeleted bool,
	requireSessionOwnership ...bool,
) (*corev1.GetArtifactResponse, error) {
	forWrite := len(requireSessionOwnership) > 0 && requireSessionOwnership[0]
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, fmt.Errorf("artifact_id is required")
	}
	if sessCtx == nil {
		return nil, fmt.Errorf("session context is required to access artifact %q", artID)
	}
	scopeProj := strings.TrimSpace(sessCtx.ProjectID)
	scopeSess := strings.TrimSpace(sessCtx.SessionID)
	if scopeProj == "" && scopeSess == "" {
		return nil, fmt.Errorf("authenticated session or project scope is required to access artifact %q", artID)
	}

	artResp, err := p.svc.GetArtifact(ctx, &corev1.GetArtifactRequest{
		ArtifactId:     artID,
		IncludeDeleted: includeDeleted,
	})
	if err != nil {
		return nil, err
	}
	art := artResp.GetArtifact()
	if art == nil {
		return nil, fmt.Errorf("artifact %q not found", artID)
	}

	artProj := strings.TrimSpace(art.GetProjectId())
	if scopeProj != "" {
		if artProj != scopeProj {
			return nil, fmt.Errorf("artifact %q is outside the current project scope", artID)
		}
		if !forWrite {
			return artResp, nil
		}
		if scopeSess == "" {
			return nil, fmt.Errorf("authenticated session is required to modify artifact %q", artID)
		}
		if strings.TrimSpace(art.GetCreatorSessionId()) == scopeSess || strings.TrimSpace(art.GetLatestSessionId()) == scopeSess {
			return artResp, nil
		}
		if p.sessionHasLinkedArtifact(ctx, scopeSess, artID, includeDeleted, scopeProj) {
			return artResp, nil
		}
		return nil, fmt.Errorf("artifact %q belongs to another session and cannot be modified by session %q", artID, scopeSess)
	}

	// 单仓会话（sessCtx.ProjectID == ""）：目标产物必须同样无项目归属且与当前会话关联。
	if artProj != "" {
		return nil, fmt.Errorf("artifact %q belongs to another project and is outside the current session scope", artID)
	}
	if strings.TrimSpace(art.GetCreatorSessionId()) == scopeSess || strings.TrimSpace(art.GetLatestSessionId()) == scopeSess {
		return artResp, nil
	}
	if p.sessionHasLinkedArtifact(ctx, scopeSess, artID, includeDeleted, "") {
		return artResp, nil
	}
	return nil, fmt.Errorf("artifact %q is outside the current session scope", artID)
}

func (p *ArtifactToolProvider) sessionHasLinkedArtifact(
	ctx context.Context,
	sessionID string,
	artifactID string,
	includeDeleted bool,
	expectedProjectID string,
) bool {
	wantProj := strings.TrimSpace(expectedProjectID)
	cursor := ""
	seenCursors := make(map[string]struct{})
	for page := 0; page < 20; page++ {
		resp, err := p.svc.ListArtifacts(ctx, &corev1.ListArtifactsRequest{
			ProjectId:      wantProj,
			SessionId:      sessionID,
			IncludeDeleted: includeDeleted,
			PageSize:       200,
			Cursor:         cursor,
		})
		if err != nil || resp == nil {
			return false
		}
		for _, item := range resp.GetArtifacts() {
			if item != nil && strings.TrimSpace(item.GetArtifactId()) == artifactID && strings.TrimSpace(item.GetProjectId()) == wantProj {
				return true
			}
		}
		next := strings.TrimSpace(resp.GetNextCursor())
		if next == "" {
			break
		}
		if _, dup := seenCursors[next]; dup {
			break
		}
		seenCursors[next] = struct{}{}
		cursor = next
	}
	return false
}

func normalizeWorkspaceCommentRoot(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	if s == "" || s == "/" {
		return s
	}
	return strings.TrimRight(s, "/")
}

// requireSessionWorkspaceTargetAccess 校验工作区文件评论目标 ID（repo:<repoId>:<rel> 或 ws:<hash>:<rel>）
// 真实匹配当前会话的 AuthorizedMounts 或 WorkspaceRoot。
func requireSessionWorkspaceTargetAccess(sessCtx *contracts.ArtifactSessionContext, targetID string) error {
	tid := strings.TrimSpace(targetID)
	if tid == "" {
		return fmt.Errorf("workspace file target_id is required")
	}
	if sessCtx == nil {
		return fmt.Errorf("session context is required to access workspace file comments")
	}

	switch {
	case strings.HasPrefix(tid, "repo:"):
		rest := strings.TrimPrefix(tid, "repo:")
		repoID, rel, ok := strings.Cut(rest, ":")
		repoID = strings.TrimSpace(repoID)
		rel = strings.TrimSpace(rel)
		if !ok || repoID == "" || rel == "" {
			return fmt.Errorf("invalid workspace file comment target_id %q", tid)
		}
		for _, m := range sessCtx.AuthorizedMounts {
			if strings.TrimSpace(m.RepoID) == repoID {
				return nil
			}
		}
		return fmt.Errorf("workspace file comment target %q is outside the current session authorized mounts", tid)

	case strings.HasPrefix(tid, "ws:"):
		rest := strings.TrimPrefix(tid, "ws:")
		hashPart, rel, ok := strings.Cut(rest, ":")
		hashPart = strings.ToLower(strings.TrimSpace(hashPart))
		rel = strings.TrimSpace(rel)
		if !ok || len(hashPart) < 16 || rel == "" {
			return fmt.Errorf("invalid workspace file comment target_id %q", tid)
		}
		matchesRoot := func(root string) bool {
			clean := normalizeWorkspaceCommentRoot(root)
			if clean == "" {
				return false
			}
			full := sha256.Sum256([]byte(clean))
			fullHex := hex.EncodeToString(full[:])
			return hashPart == fullHex[:16] || hashPart == fullHex
		}
		if matchesRoot(sessCtx.WorkspaceRoot) {
			return nil
		}
		for _, m := range sessCtx.AuthorizedMounts {
			if matchesRoot(m.ActiveTargetPath) {
				return nil
			}
		}
		return fmt.Errorf("workspace file comment target %q is outside the current session workspace", tid)

	default:
		return fmt.Errorf("workspace file comment target %q has unsupported format", tid)
	}
}

func isForeignUnsentDraft(th *corev1.CommentThread, sessCtx *contracts.ArtifactSessionContext) bool {
	if th == nil || th.GetSentUnixMs() != 0 {
		return false
	}
	sid := ""
	if sessCtx != nil {
		sid = strings.TrimSpace(sessCtx.SessionID)
	}
	return strings.TrimSpace(th.GetCreatorSessionId()) != sid
}

func (p *ArtifactToolProvider) verifyCommentThreadScope(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	th *corev1.CommentThread,
) error {
	if th == nil {
		return fmt.Errorf("comment thread not found")
	}
	if isForeignUnsentDraft(th, sessCtx) {
		return fmt.Errorf("comment thread %q is an unsent draft belonging to another session", th.GetThreadId())
	}
	switch th.GetTargetKind() {
	case corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT:
		_, err := p.requireSessionArtifactAccess(ctx, sessCtx, th.GetTargetId(), true)
		return err
	case corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE:
		return requireSessionWorkspaceTargetAccess(sessCtx, th.GetTargetId())
	default:
		return fmt.Errorf("comment thread %q has unsupported target kind", th.GetThreadId())
	}
}

type singleCommentThreadReader interface {
	GetCommentThread(ctx context.Context, threadID string) (*corev1.CommentThread, error)
}

func (p *ArtifactToolProvider) findCommentThreadByID(ctx context.Context, threadID string) (*corev1.CommentThread, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return nil, fmt.Errorf("thread_id is required")
	}
	if reader, ok := p.svc.(singleCommentThreadReader); ok {
		th, err := reader.GetCommentThread(ctx, tid)
		if err != nil {
			return nil, err
		}
		if th == nil {
			return nil, fmt.Errorf("comment thread %q not found", tid)
		}
		return th, nil
	}
	resp, err := p.svc.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		IncludeResolved: true,
	})
	if err != nil {
		return nil, err
	}
	for _, th := range resp.GetThreads() {
		if th != nil && strings.TrimSpace(th.GetThreadId()) == tid {
			return th, nil
		}
	}
	return nil, fmt.Errorf("comment thread %q not found", tid)
}

func sanitizeCommentThreadForSession(th *corev1.CommentThread, sessCtx *contracts.ArtifactSessionContext) *corev1.CommentThread {
	if th == nil {
		return nil
	}
	currSID := ""
	if sessCtx != nil {
		currSID = strings.TrimSpace(sessCtx.SessionID)
	}
	entries := th.GetEntries()
	needFilter := false
	for _, e := range entries {
		if e == nil || (e.GetSentUnixMs() == 0 && strings.TrimSpace(e.GetAuthorSessionId()) != currSID) {
			needFilter = true
			break
		}
	}
	if !needFilter {
		return th
	}
	cloned, ok := proto.Clone(th).(*corev1.CommentThread)
	if !ok || cloned == nil {
		return th
	}
	kept := make([]*corev1.CommentEntry, 0, len(entries))
	for _, e := range cloned.GetEntries() {
		if e == nil {
			continue
		}
		if e.GetSentUnixMs() == 0 && strings.TrimSpace(e.GetAuthorSessionId()) != currSID {
			continue
		}
		kept = append(kept, e)
	}
	cloned.Entries = kept
	return cloned
}

func threadHasVisibleUnsentEntry(th *corev1.CommentThread) bool {
	if th == nil {
		return false
	}
	if th.GetSentUnixMs() == 0 {
		return true
	}
	for _, e := range th.GetEntries() {
		if e != nil && e.GetSentUnixMs() == 0 {
			return true
		}
	}
	return false
}

// ==============================
// 私有 13 项工具具体处理器
// ==============================

type artifactFileArg struct {
	Path          string `json:"path"`
	Content       string `json:"content,omitempty"`
	ContentBase64 string `json:"content_base64,omitempty"`
	BlobSHA256    string `json:"blob_sha256,omitempty"`
	SourcePath    string `json:"source_path,omitempty"`
	SourceMountID string `json:"source_mount_id,omitempty"`
	MimeType      string `json:"mime_type,omitempty"`
}

type artifactEditArg struct {
	Path       string `json:"path"`
	OldText    string `json:"old_text"`
	NewText    string `json:"new_text"`
	ReplaceAll bool   `json:"replace_all,omitempty"`
}

func (p *ArtifactToolProvider) handleList(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		Scope          string `json:"scope"` // "project" | "session" | "all"
		ProjectID      string `json:"project_id"`
		SessionID      string `json:"session_id"`
		TypeName       string `json:"type_name"`
		IncludeDeleted bool   `json:"include_deleted"`
		OnlyDeleted    bool   `json:"only_deleted"`
		Query          string `json:"query"`
		PageSize       uint32 `json:"page_size"`
		Cursor         string `json:"cursor"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}

	projID := strings.TrimSpace(args.ProjectID)
	sessFilter := strings.TrimSpace(args.SessionID)
	effSessionID := strings.TrimSpace(sessionID)
	if sessCtx != nil && strings.TrimSpace(sessCtx.SessionID) != "" {
		effSessionID = strings.TrimSpace(sessCtx.SessionID)
	}
	switch strings.ToLower(strings.TrimSpace(args.Scope)) {
	case "project", "all":
		// 仅显式传 scope == "project" 或 "all" 时放宽为项目级只读列表；仍严格限制在当前项目边界内。
		if projID == "" && sessCtx != nil && strings.TrimSpace(sessCtx.ProjectID) != "" {
			projID = strings.TrimSpace(sessCtx.ProjectID)
		}
	default:
		// 默认 scope == ""（或 "session"）且存在会话上下文时，默认按当前会话过滤产物列表。
		if sessFilter == "" && effSessionID != "" {
			sessFilter = effSessionID
		}
		if projID == "" && sessCtx != nil && strings.TrimSpace(sessCtx.ProjectID) != "" {
			projID = strings.TrimSpace(sessCtx.ProjectID)
		}
	}

	// 若当前会话绑定了具体项目，禁止越权列举其他项目产物；单仓会话仅限本会话且禁止跨入其他项目。
	if sessCtx != nil && strings.TrimSpace(sessCtx.ProjectID) != "" {
		if projID != "" && projID != strings.TrimSpace(sessCtx.ProjectID) {
			return toolErrorResult("cannot list artifacts outside the current session project scope"), nil
		}
		projID = strings.TrimSpace(sessCtx.ProjectID)
	} else if sessionID != "" {
		if projID != "" {
			return toolErrorResult("cannot list artifacts of another project from a single-workspace session"), nil
		}
		if sessFilter != "" && sessFilter != sessionID {
			return toolErrorResult("cannot list artifacts of another session outside project scope"), nil
		}
		sessFilter = sessionID
	}

	resp, err := p.svc.ListArtifacts(ctx, &corev1.ListArtifactsRequest{
		ProjectId:      projID,
		SessionId:      sessFilter,
		TypeName:       strings.TrimSpace(args.TypeName),
		IncludeDeleted: args.IncludeDeleted,
		OnlyDeleted:    args.OnlyDeleted,
		Query:          strings.TrimSpace(args.Query),
		PageSize:       args.PageSize,
		Cursor:         strings.TrimSpace(args.Cursor),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	// 单仓无项目会话再次兜底剥离带有其他 project_id 的记录。
	if (sessCtx == nil || strings.TrimSpace(sessCtx.ProjectID) == "") && sessionID != "" && len(resp.GetArtifacts()) > 0 {
		filtered := make([]*corev1.ArtifactSummary, 0, len(resp.GetArtifacts()))
		for _, item := range resp.GetArtifacts() {
			if item != nil && strings.TrimSpace(item.GetProjectId()) == "" {
				filtered = append(filtered, item)
			}
		}
		resp = &corev1.ListArtifactsResponse{
			Artifacts:  filtered,
			NextCursor: resp.GetNextCursor(),
		}
	}
	res, mErr := artifactProtoJSONResult(resp)
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactList, "list", &corev1.ArtifactToolDetail{
		Action:    corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_LIST,
		TypeName:  strings.TrimSpace(args.TypeName),
		FileCount: uint32(len(resp.GetArtifacts())),
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleRead(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ArtifactID     string `json:"artifact_id"`
		Version        uint64 `json:"version"`
		Path           string `json:"path"`
		Offset         int    `json:"offset"`
		MaxChars       int    `json:"max_chars"`
		IncludeDeleted bool   `json:"include_deleted"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	artID := strings.TrimSpace(args.ArtifactID)
	if artID == "" {
		return toolErrorResult("artifact_id is required"), nil
	}

	artResp, err := p.requireSessionArtifactAccess(ctx, sessCtx, artID, args.IncludeDeleted)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	targetVer := args.Version
	if targetVer == 0 {
		targetVer = artResp.GetArtifact().GetHeadVersion()
	}

	verResp, err := p.svc.GetArtifactVersion(ctx, &corev1.GetArtifactVersionRequest{
		ArtifactId: artID,
		Version:    targetVer,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	files := verResp.GetFiles()
	targetPath := strings.TrimSpace(args.Path)
	if targetPath == "" {
		targetPath = pickDefaultReadPath(artResp.GetArtifact().GetTypeName(), files)
	}

	maxChars := args.MaxChars
	if maxChars <= 0 {
		maxChars = artifactReadDefaultMaxChars
	}
	if maxChars > artifactReadHardMaxChars {
		maxChars = artifactReadHardMaxChars
	}
	offset := args.Offset
	if offset < 0 {
		offset = 0
	}

	type fileMetaItem struct {
		Path       string `json:"path"`
		SizeBytes  uint64 `json:"size_bytes"`
		MimeType   string `json:"mime_type"`
		BlobSHA256 string `json:"blob_sha256"`
	}
	fileList := make([]fileMetaItem, 0, len(files))
	for _, f := range files {
		fileList = append(fileList, fileMetaItem{
			Path:       f.GetPath(),
			SizeBytes:  f.GetSizeBytes(),
			MimeType:   f.GetMimeType(),
			BlobSHA256: f.GetBlobSha256(),
		})
	}

	out := map[string]any{
		"artifact": map[string]any{
			"artifact_id":          artResp.GetArtifact().GetArtifactId(),
			"title":                artResp.GetArtifact().GetTitle(),
			"type_name":            artResp.GetArtifact().GetTypeName(),
			"project_id":           artResp.GetArtifact().GetProjectId(),
			"head_version":         artResp.GetArtifact().GetHeadVersion(),
			"seen_version":         artResp.GetArtifact().GetSeenVersion(),
			"linked_mount_id":      artResp.GetArtifact().GetLinkedMountId(),
			"linked_relative_path": artResp.GetArtifact().GetLinkedRelativePath(),
			"open_comment_count":   artResp.GetArtifact().GetOpenCommentCount(),
			"unsent_comment_count": artResp.GetArtifact().GetUnsentCommentCount(),
			"deleted_unix_ms":      artResp.GetArtifact().GetDeletedUnixMs(),
		},
		"version": map[string]any{
			"version":         verResp.GetVersionMeta().GetVersion(),
			"format_version":  verResp.GetVersionMeta().GetFormatVersion(),
			"note":            verResp.GetVersionMeta().GetNote(),
			"file_count":      verResp.GetVersionMeta().GetFileCount(),
			"total_bytes":     verResp.GetVersionMeta().GetTotalBytes(),
			"created_unix_ms": verResp.GetVersionMeta().GetCreatedUnixMs(),
		},
		"files": fileList,
	}

	if targetPath != "" {
		raw, rErr := p.svc.GetArtifactFileText(ctx, artID, targetVer, targetPath)
		if rErr != nil {
			return toolErrorResult(rErr.Error()), nil
		}
		out["path"] = targetPath
		if !utf8.Valid(raw) {
			out["is_binary"] = true
			out["size_bytes"] = len(raw)
		} else {
			runes := []rune(string(raw))
			totalChars := len(runes)
			if offset > totalChars {
				offset = totalChars
			}
			end := offset + maxChars
			if end > totalChars {
				end = totalChars
			}
			truncated := end < totalChars
			out["is_binary"] = false
			out["content"] = string(runes[offset:end])
			out["offset"] = offset
			out["max_chars"] = maxChars
			out["total_chars"] = totalChars
			out["returned_chars"] = end - offset
			out["truncated"] = truncated
			if truncated {
				out["next_offset"] = end
			}
		}
	}

	res, mErr := jsonObjectResult(out)
	art := artResp.GetArtifact()
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactRead, "read", &corev1.ArtifactToolDetail{
		Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_READ,
		ArtifactId:         art.GetArtifactId(),
		Title:              art.GetTitle(),
		TypeName:           art.GetTypeName(),
		Version:            targetVer,
		FileCount:          uint32(len(files)),
		LinkedMountId:      art.GetLinkedMountId(),
		LinkedRelativePath: art.GetLinkedRelativePath(),
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleCreate(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		Title              string            `json:"title"`
		TypeName           string            `json:"type_name"`
		ProjectID          string            `json:"project_id"`
		Note               string            `json:"note"`
		Files              []artifactFileArg `json:"files"`
		Content            string            `json:"content"`
		Path               string            `json:"path"`
		SourcePath         string            `json:"source_path"`
		SourceMountID      string            `json:"source_mount_id"`
		LinkedMountID      string            `json:"linked_mount_id"`
		LinkedRelativePath string            `json:"linked_relative_path"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}

	title := strings.TrimSpace(args.Title)
	typeName := strings.TrimSpace(args.TypeName)
	if title == "" || typeName == "" {
		return toolErrorResult("title and type_name are required"), nil
	}

	projectID := strings.TrimSpace(args.ProjectID)
	if sessCtx != nil && strings.TrimSpace(sessCtx.ProjectID) != "" {
		if projectID != "" && projectID != strings.TrimSpace(sessCtx.ProjectID) {
			return toolErrorResult("cannot create artifact outside the current session project scope"), nil
		}
		projectID = strings.TrimSpace(sessCtx.ProjectID)
	}

	fileArgs := args.Files
	if len(fileArgs) == 0 {
		defaultPath := strings.TrimSpace(args.Path)
		if defaultPath == "" {
			defaultPath = defaultEntryPathForType(typeName, args.SourcePath)
		}
		switch {
		case strings.TrimSpace(args.SourcePath) != "":
			fileArgs = []artifactFileArg{{
				Path:          defaultPath,
				SourcePath:    args.SourcePath,
				SourceMountID: args.SourceMountID,
			}}
		case args.Content != "":
			fileArgs = []artifactFileArg{{
				Path:    defaultPath,
				Content: args.Content,
			}}
		}
	}
	if len(fileArgs) == 0 {
		return toolErrorResult("at least one file (via files, content, or source_path) is required"), nil
	}

	pbFiles, pieces, err := convertFileArgsWithInlineGuard(fileArgs)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	resp, err := p.svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          projectID,
		SessionId:          sessionID,
		Title:              title,
		TypeName:           typeName,
		Note:               strings.TrimSpace(args.Note),
		Files:              pbFiles,
		LinkedMountId:      strings.TrimSpace(args.LinkedMountID),
		LinkedRelativePath: strings.TrimSpace(args.LinkedRelativePath),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	// 若在活跃回合内创建成功，登记该回合的 Turn 级局部占用锁并完成落笔进度事件。
	if createdID := resp.GetArtifact().GetArtifactId(); createdID != "" {
		firstPath := ""
		if len(pieces) > 0 {
			firstPath = pieces[0]
		}
		endWrite := p.beginArtifactTurnWrite(createdID, sessCtx, pieces, "create", firstPath)
		endWrite()
	}

	res, mErr := artifactProtoJSONResult(resp)
	art := resp.GetArtifact()
	ver := resp.GetVersionMeta().GetVersion()
	if ver == 0 {
		ver = art.GetHeadVersion()
	}
	fileCount := resp.GetVersionMeta().GetFileCount()
	if fileCount == 0 {
		fileCount = uint32(len(resp.GetFiles()))
	}
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactCreate, "create", &corev1.ArtifactToolDetail{
		Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_CREATE,
		ArtifactId:         art.GetArtifactId(),
		Title:              art.GetTitle(),
		TypeName:           art.GetTypeName(),
		Version:            ver,
		FileCount:          fileCount,
		ChangedPathsCount:  uint32(len(pieces)),
		Note:               strings.TrimSpace(args.Note),
		LinkedMountId:      art.GetLinkedMountId(),
		LinkedRelativePath: art.GetLinkedRelativePath(),
		IsNewArtifact:      true,
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleUpdate(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ArtifactID         string            `json:"artifact_id"`
		BaseVersion        uint64            `json:"base_version"`
		Title              string            `json:"title"`
		Note               string            `json:"note"`
		ReplaceAllFiles    bool              `json:"replace_all_files"`
		Files              []artifactFileArg `json:"files"`
		Edits              []artifactEditArg `json:"edits"`
		DeletePaths        []string          `json:"delete_paths"`
		Path               string            `json:"path"`
		SourcePath         string            `json:"source_path"`
		SourceMountID      string            `json:"source_mount_id"`
		LinkedExpectedSHA  string            `json:"linked_expected_sha256"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}

	artID := strings.TrimSpace(args.ArtifactID)
	if artID == "" {
		return toolErrorResult("artifact_id is required"), nil
	}
	if args.BaseVersion == 0 {
		return toolErrorResult("base_version is required and must be >= 1"), nil
	}

	fileArgs := args.Files
	if len(fileArgs) == 0 && strings.TrimSpace(args.SourcePath) != "" {
		targetPath := strings.TrimSpace(args.Path)
		if targetPath == "" {
			targetPath = path.Base(strings.ReplaceAll(strings.TrimSpace(args.SourcePath), "\\", "/"))
		}
		fileArgs = []artifactFileArg{{
			Path:          targetPath,
			SourcePath:    args.SourcePath,
			SourceMountID: args.SourceMountID,
		}}
	}

	pbFiles, pieces, err := convertFileArgsWithInlineGuard(fileArgs)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	pbEdits := make([]*corev1.ArtifactTextEdit, 0, len(args.Edits))
	for _, ed := range args.Edits {
		if len(ed.NewText) > contracts.ArtifactInlineMaxBytes {
			return toolErrorResult(fmt.Sprintf(
				"edit new_text for %q is %d bytes, exceeding the 1 MiB (%d bytes) inline limit; write to the workspace and pass source_path or call %s instead",
				ed.Path, len(ed.NewText), contracts.ArtifactInlineMaxBytes, ToolNameArtifactImport,
			)), nil
		}
		pbEdits = append(pbEdits, &corev1.ArtifactTextEdit{
			Path:       strings.TrimSpace(ed.Path),
			OldText:    ed.OldText,
			NewText:    ed.NewText,
			ReplaceAll: ed.ReplaceAll,
		})
		if pth := strings.TrimSpace(ed.Path); pth != "" {
			pieces = append(pieces, pth)
		}
	}
	for _, dp := range args.DeletePaths {
		if pth := strings.TrimSpace(dp); pth != "" {
			pieces = append(pieces, pth)
		}
	}

	if strings.TrimSpace(args.Title) == "" && len(pbFiles) == 0 && len(pbEdits) == 0 && len(args.DeletePaths) == 0 && !args.ReplaceAllFiles {
		return toolErrorResult("at least one of files, edits, delete_paths, or title must be provided"), nil
	}

	existingResp, err := p.requireSessionArtifactAccess(ctx, sessCtx, artID, false, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	firstPath := ""
	if len(pieces) > 0 {
		firstPath = pieces[0]
	}
	endWrite := p.beginArtifactTurnWrite(artID, sessCtx, pieces, "update", firstPath)
	defer endWrite()

	resp, err := p.svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:           artID,
		BaseVersion:          args.BaseVersion,
		SessionId:            sessionID,
		Title:                strings.TrimSpace(args.Title),
		Note:                 strings.TrimSpace(args.Note),
		ReplaceAllFiles:      args.ReplaceAllFiles,
		Files:                pbFiles,
		Edits:                pbEdits,
		DeletePaths:          args.DeletePaths,
		LinkedExpectedSha256: strings.TrimSpace(args.LinkedExpectedSHA),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	res, mErr := artifactProtoJSONResult(resp)
	if mErr != nil {
		return res, mErr
	}
	art := resp.GetArtifact()
	if art == nil && existingResp != nil {
		art = existingResp.GetArtifact()
	}
	ver := resp.GetVersionMeta().GetVersion()
	if ver == 0 && art != nil {
		ver = art.GetHeadVersion()
	}
	fileCount := resp.GetVersionMeta().GetFileCount()
	if fileCount == 0 {
		fileCount = uint32(len(resp.GetFiles()))
	}
	detail := &corev1.ArtifactToolDetail{
		Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_UPDATE,
		ArtifactId:         artID,
		Title:              art.GetTitle(),
		TypeName:           art.GetTypeName(),
		Version:            ver,
		BaseVersion:        args.BaseVersion,
		FileCount:          fileCount,
		ChangedPathsCount:  uint32(len(resp.GetChangedPaths())),
		Conflict:           resp.GetConflict(),
		LatestVersion:      resp.GetLatestVersion(),
		Note:               strings.TrimSpace(args.Note),
		LinkedMountId:      art.GetLinkedMountId(),
		LinkedRelativePath: art.GetLinkedRelativePath(),
	}
	if resp.GetConflict() {
		res.IsError = true
		res.NativeProjection = buildArtifactProjectionWithPhase(ToolNameArtifactUpdate, "update", corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED, detail)
	} else {
		res.NativeProjection = buildArtifactProjection(ToolNameArtifactUpdate, "update", detail)
	}
	return res, nil
}

func (p *ArtifactToolProvider) handleDelete(
	ctx context.Context,
	_ string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ArtifactID string `json:"artifact_id"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	artID := strings.TrimSpace(args.ArtifactID)
	if artID == "" {
		return toolErrorResult("artifact_id is required"), nil
	}
	// 删前保留 requireSessionArtifactAccess 返回的产物元数据，使删除卡片仍能展示标题与类型（design/0093）。
	existingResp, err := p.requireSessionArtifactAccess(ctx, sessCtx, artID, false, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	endWrite := p.beginArtifactTurnWrite(artID, sessCtx, []string{"whole"}, "delete", "")
	defer endWrite()

	resp, err := p.svc.DeleteArtifact(ctx, &corev1.DeleteArtifactRequest{
		ArtifactId: artID,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	preArt := existingResp.GetArtifact()
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactDelete, "delete", &corev1.ArtifactToolDetail{
		Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_DELETE,
		ArtifactId:         artID,
		Title:              preArt.GetTitle(),
		TypeName:           preArt.GetTypeName(),
		Version:            preArt.GetHeadVersion(),
		LinkedMountId:      preArt.GetLinkedMountId(),
		LinkedRelativePath: preArt.GetLinkedRelativePath(),
		Deleted:            true,
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleVersions(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ArtifactID string `json:"artifact_id"`
		PageSize   uint32 `json:"page_size"`
		Cursor     string `json:"cursor"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	artID := strings.TrimSpace(args.ArtifactID)
	if artID == "" {
		return toolErrorResult("artifact_id is required"), nil
	}
	existingResp, err := p.requireSessionArtifactAccess(ctx, sessCtx, artID, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	resp, err := p.svc.ListArtifactVersions(ctx, &corev1.ListArtifactVersionsRequest{
		ArtifactId: artID,
		PageSize:   args.PageSize,
		Cursor:     strings.TrimSpace(args.Cursor),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	art := existingResp.GetArtifact()
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactVersions, "versions", &corev1.ArtifactToolDetail{
		Action:     corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_VERSIONS,
		ArtifactId: artID,
		Title:      art.GetTitle(),
		TypeName:   art.GetTypeName(),
		Version:    art.GetHeadVersion(),
		FileCount:  uint32(len(resp.GetVersions())),
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleRestore(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ArtifactID    string `json:"artifact_id"`
		TargetVersion uint64 `json:"target_version"`
		BaseVersion   uint64 `json:"base_version"`
		Note          string `json:"note"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	artID := strings.TrimSpace(args.ArtifactID)
	if artID == "" || args.TargetVersion == 0 {
		return toolErrorResult("artifact_id and target_version are required"), nil
	}
	existingResp, err := p.requireSessionArtifactAccess(ctx, sessCtx, artID, false, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	endWrite := p.beginArtifactTurnWrite(artID, sessCtx, []string{"whole"}, "restore", "")
	defer endWrite()

	resp, err := p.svc.RestoreArtifactVersion(ctx, &corev1.RestoreArtifactVersionRequest{
		ArtifactId:    artID,
		TargetVersion: args.TargetVersion,
		BaseVersion:   args.BaseVersion,
		SessionId:     sessionID,
		Note:          strings.TrimSpace(args.Note),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	art := resp.GetArtifact()
	if art == nil && existingResp != nil {
		art = existingResp.GetArtifact()
	}
	ver := resp.GetVersionMeta().GetVersion()
	if ver == 0 && art != nil {
		ver = art.GetHeadVersion()
	}
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactRestore, "restore", &corev1.ArtifactToolDetail{
		Action:              corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_RESTORE,
		ArtifactId:          artID,
		Title:               art.GetTitle(),
		TypeName:            art.GetTypeName(),
		Version:             ver,
		BaseVersion:         args.BaseVersion,
		RestoredFromVersion: args.TargetVersion,
		FileCount:           resp.GetVersionMeta().GetFileCount(),
		Note:                strings.TrimSpace(args.Note),
		LinkedMountId:       art.GetLinkedMountId(),
		LinkedRelativePath:  art.GetLinkedRelativePath(),
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleListTypes(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
) (contracts.MCPToolCallResult, error) {
	wsRoot := ""
	if sessCtx != nil {
		wsRoot = strings.TrimSpace(sessCtx.WorkspaceRoot)
	}
	resp, err := p.svc.ListArtifactTypes(ctx, &corev1.ListArtifactTypesRequest{
		WorkspaceRoot: wsRoot,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactListTypes, "list_types", &corev1.ArtifactToolDetail{
		Action:    corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_LIST_TYPES,
		FileCount: uint32(len(resp.GetTypes())),
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleReadType(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		TypeName      string `json:"type_name"`
		ReferenceName string `json:"reference_name"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	typeName := strings.TrimSpace(args.TypeName)
	if typeName == "" {
		return toolErrorResult("type_name is required"), nil
	}
	wsRoot := ""
	if sessCtx != nil {
		wsRoot = strings.TrimSpace(sessCtx.WorkspaceRoot)
	}
	resp, err := p.svc.GetArtifactTypeGuidance(ctx, &corev1.GetArtifactTypeGuidanceRequest{
		TypeName:      typeName,
		ReferenceName: strings.TrimSpace(args.ReferenceName),
		WorkspaceRoot: wsRoot,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	res.NativeProjection = buildArtifactProjection(ToolNameArtifactReadType, "read_type", &corev1.ArtifactToolDetail{
		Action:   corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_READ_TYPE,
		TypeName: typeName,
	})
	return res, mErr
}

func (p *ArtifactToolProvider) handleCommentRead(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		TargetKind      string `json:"target_kind"` // "artifact" | "workspace_file"
		TargetID        string `json:"target_id"`
		ArtifactID      string `json:"artifact_id"`
		ThreadID        string `json:"thread_id"`
		IncludeResolved bool   `json:"include_resolved"`
		OnlyUnsent      bool   `json:"only_unsent"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}

	threadID := strings.TrimSpace(args.ThreadID)
	artifactID := strings.TrimSpace(args.ArtifactID)
	targetID := strings.TrimSpace(args.TargetID)
	if threadID == "" && artifactID == "" && targetID == "" {
		return toolErrorResult("at least one of thread_id, artifact_id, or target_id is required"), nil
	}

	targetKind := parseCommentTargetKind(args.TargetKind)
	if targetID == "" && artifactID != "" {
		targetID = artifactID
		if targetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED {
			targetKind = corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT
		}
	}
	if targetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED && targetID != "" {
		switch {
		case strings.HasPrefix(targetID, "art_"):
			targetKind = corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT
		case strings.HasPrefix(targetID, "repo:") || strings.HasPrefix(targetID, "ws:"):
			targetKind = corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE
		}
	}

	// 若明确指定了目标产物或工作区文件，前置校验归属作用域以杜绝跨项目/越权探测。
	if targetID != "" {
		switch targetKind {
		case corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT:
			if _, err := p.requireSessionArtifactAccess(ctx, sessCtx, targetID, true); err != nil {
				return toolErrorResult(err.Error()), nil
			}
		case corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE:
			if err := requireSessionWorkspaceTargetAccess(sessCtx, targetID); err != nil {
				return toolErrorResult(err.Error()), nil
			}
		}
	}

	if threadID != "" {
		matched, fErr := p.findCommentThreadByID(ctx, threadID)
		if fErr != nil {
			return toolErrorResult(fErr.Error()), nil
		}
		if targetKind != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED && matched.GetTargetKind() != targetKind {
			return toolErrorResult(fmt.Sprintf("comment thread %q does not match requested target_kind", threadID)), nil
		}
		if targetID != "" && strings.TrimSpace(matched.GetTargetId()) != targetID {
			return toolErrorResult(fmt.Sprintf("comment thread %q does not belong to target %q", threadID, targetID)), nil
		}
		if err := p.verifyCommentThreadScope(ctx, sessCtx, matched); err != nil {
			return toolErrorResult(err.Error()), nil
		}
		sanitized := sanitizeCommentThreadForSession(matched, sessCtx)
		if args.OnlyUnsent && !threadHasVisibleUnsentEntry(sanitized) {
			res, mErr := artifactProtoJSONResult(&corev1.ListCommentThreadsResponse{})
			res.NativeProjection = buildCommentProjection(ToolNameCommentRead, "read", commentDetailFromThread(
				corev1.CommentToolAction_COMMENT_TOOL_ACTION_READ, sanitized, targetKind, targetID, artifactID, threadID, 0,
			))
			return res, mErr
		}
		res, mErr := artifactProtoJSONResult(&corev1.ListCommentThreadsResponse{Threads: []*corev1.CommentThread{sanitized}})
		res.NativeProjection = buildCommentProjection(ToolNameCommentRead, "read", commentDetailFromThread(
			corev1.CommentToolAction_COMMENT_TOOL_ACTION_READ, sanitized, targetKind, targetID, artifactID, threadID, uint32(len(sanitized.GetEntries())),
		))
		return res, mErr
	}

	resp, err := p.svc.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		TargetKind:      targetKind,
		TargetId:        targetID,
		IncludeResolved: args.IncludeResolved,
		OnlyUnsent:      args.OnlyUnsent,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	filtered := make([]*corev1.CommentThread, 0, len(resp.GetThreads()))
	var scopeErr error
	for _, th := range resp.GetThreads() {
		if th == nil {
			continue
		}
		// 过滤跨会话未发草稿（防 BUG 0174 串会话读取其他会话未发送草稿）。
		if isForeignUnsentDraft(th, sessCtx) {
			continue
		}
		if err := p.verifyCommentThreadScope(ctx, sessCtx, th); err != nil {
			if scopeErr == nil {
				scopeErr = err
			}
			continue
		}
		sanitized := sanitizeCommentThreadForSession(th, sessCtx)
		if args.OnlyUnsent && !threadHasVisibleUnsentEntry(sanitized) {
			continue
		}
		filtered = append(filtered, sanitized)
	}
	if len(filtered) == 0 && scopeErr != nil {
		return toolErrorResult(scopeErr.Error()), nil
	}

	res, mErr := artifactProtoJSONResult(&corev1.ListCommentThreadsResponse{Threads: filtered})
	var firstThread *corev1.CommentThread
	var totalComments uint32
	for _, th := range filtered {
		if firstThread == nil {
			firstThread = th
		}
		totalComments += uint32(len(th.GetEntries()))
	}
	res.NativeProjection = buildCommentProjection(ToolNameCommentRead, "read", commentDetailFromThread(
		corev1.CommentToolAction_COMMENT_TOOL_ACTION_READ, firstThread, targetKind, targetID, artifactID, threadID, totalComments,
	))
	return res, mErr
}

func (p *ArtifactToolProvider) handleCommentReply(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ThreadID string `json:"thread_id"`
		Body     string `json:"body"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	threadID := strings.TrimSpace(args.ThreadID)
	body := strings.TrimSpace(args.Body)
	if threadID == "" || body == "" {
		return toolErrorResult("thread_id and body are required"), nil
	}

	th, err := p.findCommentThreadByID(ctx, threadID)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	if err := p.verifyCommentThreadScope(ctx, sessCtx, th); err != nil {
		return toolErrorResult(err.Error()), nil
	}

	resp, err := p.svc.ReplyCommentThread(ctx, &corev1.ReplyCommentThreadRequest{
		ThreadId:        threadID,
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_AGENT,
		AuthorSessionId: sessionID,
		Body:            args.Body,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	updatedThread := resp.GetThread()
	if updatedThread == nil {
		updatedThread = th
	}
	res.NativeProjection = buildCommentProjection(ToolNameCommentReply, "reply", commentDetailFromThread(
		corev1.CommentToolAction_COMMENT_TOOL_ACTION_REPLY, updatedThread, updatedThread.GetTargetKind(), updatedThread.GetTargetId(), "", threadID, uint32(len(updatedThread.GetEntries())),
	))
	return res, mErr
}

func (p *ArtifactToolProvider) handleCommentResolve(
	ctx context.Context,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		ThreadID string `json:"thread_id"`
		Resolved *bool  `json:"resolved"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	threadID := strings.TrimSpace(args.ThreadID)
	if threadID == "" {
		return toolErrorResult("thread_id is required"), nil
	}
	resolved := true
	if args.Resolved != nil {
		resolved = *args.Resolved
	}

	th, err := p.findCommentThreadByID(ctx, threadID)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	if err := p.verifyCommentThreadScope(ctx, sessCtx, th); err != nil {
		return toolErrorResult(err.Error()), nil
	}

	resp, err := p.svc.SetCommentThreadResolved(ctx, &corev1.SetCommentThreadResolvedRequest{
		ThreadId: threadID,
		Resolved: resolved,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := artifactProtoJSONResult(resp)
	updatedThread := resp.GetThread()
	if updatedThread == nil {
		updatedThread = th
	}
	detail := commentDetailFromThread(
		corev1.CommentToolAction_COMMENT_TOOL_ACTION_RESOLVE, updatedThread, updatedThread.GetTargetKind(), updatedThread.GetTargetId(), "", threadID, uint32(len(updatedThread.GetEntries())),
	)
	detail.Resolved = resolved
	res.NativeProjection = buildCommentProjection(ToolNameCommentResolve, "resolve", detail)
	return res, mErr
}

func (p *ArtifactToolProvider) handleImport(
	ctx context.Context,
	sessionID string,
	sessCtx *contracts.ArtifactSessionContext,
	argsJSON string,
) (contracts.MCPToolCallResult, error) {
	var args struct {
		SourcePath         string `json:"source_path"`
		SourceMountID      string `json:"source_mount_id"`
		ArtifactID         string `json:"artifact_id"`
		BaseVersion        uint64 `json:"base_version"`
		Title              string `json:"title"`
		TypeName           string `json:"type_name"`
		TargetPath         string `json:"target_path"`
		Note               string `json:"note"`
		ProjectID          string `json:"project_id"`
		LinkedMountID      string `json:"linked_mount_id"`
		LinkedRelativePath string `json:"linked_relative_path"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("invalid arguments: " + err.Error()), nil
	}
	sourcePath := strings.TrimSpace(args.SourcePath)
	if sourcePath == "" {
		return toolErrorResult("source_path is required"), nil
	}

	artID := strings.TrimSpace(args.ArtifactID)
	var existingArt *corev1.GetArtifactResponse
	if artID != "" {
		if args.BaseVersion == 0 {
			return toolErrorResult("base_version is required when updating an existing artifact via verdor_artifact_import"), nil
		}
		// 前置核验目标产物归属作用域，防止越权向跨项目/跨会话产物导入写入。
		var accessErr error
		existingArt, accessErr = p.requireSessionArtifactAccess(ctx, sessCtx, artID, false, true)
		if accessErr != nil {
			return toolErrorResult(accessErr.Error()), nil
		}
	}

	// 1. 经 os.OpenRoot 校验工作区授权边界并将常规文件直接流式导入 CAS。
	shaHex, sizeBytes, mimeType, err := p.svc.ImportWorkspaceSource(ctx, sessionID, strings.TrimSpace(args.SourceMountID), sourcePath)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}

	if artID != "" {
		targetPath := strings.TrimSpace(args.TargetPath)
		if targetPath == "" {
			if existingArt != nil && existingArt.GetArtifact() != nil {
				targetPath = inferImportTargetPath(existingArt.GetArtifact().GetTypeName(), sourcePath)
			} else {
				targetPath = path.Base(strings.ReplaceAll(sourcePath, "\\", "/"))
			}
		}

		endWrite := p.beginArtifactTurnWrite(artID, sessCtx, []string{targetPath}, "import", targetPath)
		defer endWrite()

		updResp, uErr := p.svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
			ArtifactId:  artID,
			BaseVersion: args.BaseVersion,
			SessionId:   sessionID,
			Title:       strings.TrimSpace(args.Title),
			Note:        strings.TrimSpace(args.Note),
			Files: []*corev1.ArtifactFileInput{{
				Path:       targetPath,
				BlobSha256: shaHex,
				MimeType:   mimeType,
			}},
		})
		if uErr != nil {
			return toolErrorResult(uErr.Error()), nil
		}
		res, mErr := artifactProtoJSONResult(updResp)
		if mErr != nil {
			return res, mErr
		}
		art := updResp.GetArtifact()
		if art == nil && existingArt != nil {
			art = existingArt.GetArtifact()
		}
		ver := updResp.GetVersionMeta().GetVersion()
		if ver == 0 && art != nil {
			ver = art.GetHeadVersion()
		}
		detail := &corev1.ArtifactToolDetail{
			Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_IMPORT,
			ArtifactId:         artID,
			Title:              art.GetTitle(),
			TypeName:           art.GetTypeName(),
			Version:            ver,
			BaseVersion:        args.BaseVersion,
			FileCount:          updResp.GetVersionMeta().GetFileCount(),
			ChangedPathsCount:  uint32(len(updResp.GetChangedPaths())),
			Conflict:           updResp.GetConflict(),
			LatestVersion:      updResp.GetLatestVersion(),
			Note:               strings.TrimSpace(args.Note),
			LinkedMountId:      art.GetLinkedMountId(),
			LinkedRelativePath: art.GetLinkedRelativePath(),
			IsNewArtifact:      false,
		}
		if updResp.GetConflict() {
			res.IsError = true
			res.NativeProjection = buildArtifactProjectionWithPhase(ToolNameArtifactImport, "import", corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED, detail)
		} else {
			res.NativeProjection = buildArtifactProjection(ToolNameArtifactImport, "import", detail)
		}
		return res, nil
	}

	// 创建新产物：自动按扩展名推导常见内置类型与默认入口文件名。
	typeName := strings.TrimSpace(args.TypeName)
	if typeName == "" {
		typeName = inferTypeFromSourcePath(sourcePath)
	}
	if typeName == "" {
		return toolErrorResult("type_name is required when importing non-markdown/non-html workspace files into a new artifact"), nil
	}

	targetPath := strings.TrimSpace(args.TargetPath)
	if targetPath == "" {
		targetPath = inferImportTargetPath(typeName, sourcePath)
	}
	title := strings.TrimSpace(args.Title)
	if title == "" {
		title = path.Base(strings.ReplaceAll(sourcePath, "\\", "/"))
	}

	projectID := strings.TrimSpace(args.ProjectID)
	if sessCtx != nil && strings.TrimSpace(sessCtx.ProjectID) != "" {
		if projectID != "" && projectID != strings.TrimSpace(sessCtx.ProjectID) {
			return toolErrorResult("cannot import artifact outside the current session project scope"), nil
		}
		projectID = strings.TrimSpace(sessCtx.ProjectID)
	}

	createResp, cErr := p.svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          projectID,
		SessionId:          sessionID,
		Title:              title,
		TypeName:           typeName,
		Note:               strings.TrimSpace(args.Note),
		LinkedMountId:      strings.TrimSpace(args.LinkedMountID),
		LinkedRelativePath: strings.TrimSpace(args.LinkedRelativePath),
		Files: []*corev1.ArtifactFileInput{{
			Path:       targetPath,
			BlobSha256: shaHex,
			MimeType:   mimeType,
		}},
	})
	if cErr != nil {
		return toolErrorResult(cErr.Error()), nil
	}

	if createdID := createResp.GetArtifact().GetArtifactId(); createdID != "" {
		endWrite := p.beginArtifactTurnWrite(createdID, sessCtx, []string{targetPath}, "import", targetPath)
		endWrite()
	}

	// 附带导入 blob 元信息方便调用方核对与复用。
	createdArt := createResp.GetArtifact()
	ver := createResp.GetVersionMeta().GetVersion()
	if ver == 0 {
		ver = createdArt.GetHeadVersion()
	}
	fileCount := createResp.GetVersionMeta().GetFileCount()
	if fileCount == 0 {
		fileCount = uint32(len(createResp.GetFiles()))
	}
	importProj := buildArtifactProjection(ToolNameArtifactImport, "import", &corev1.ArtifactToolDetail{
		Action:             corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_IMPORT,
		ArtifactId:         createdArt.GetArtifactId(),
		Title:              createdArt.GetTitle(),
		TypeName:           createdArt.GetTypeName(),
		Version:            ver,
		FileCount:          fileCount,
		ChangedPathsCount:  1,
		Note:               strings.TrimSpace(args.Note),
		LinkedMountId:      createdArt.GetLinkedMountId(),
		LinkedRelativePath: createdArt.GetLinkedRelativePath(),
		IsNewArtifact:      true,
	})
	encoded, err := artifactProtoJSONOpts.Marshal(createResp)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil {
		return contracts.MCPToolCallResult{Content: string(encoded), NativeProjection: importProj}, nil
	}
	payload["importedBlobSha256"] = shaHex
	payload["importedSizeBytes"] = sizeBytes
	payload["importedMimeType"] = mimeType
	payload["targetPath"] = targetPath
	res, mErr := jsonObjectResult(payload)
	res.NativeProjection = importProj
	return res, mErr
}

// ==============================
// 私有入参转换、护栏校验与工具 Schema 定义
// ==============================

func convertFileArgsWithInlineGuard(fileArgs []artifactFileArg) ([]*corev1.ArtifactFileInput, []string, error) {
	out := make([]*corev1.ArtifactFileInput, 0, len(fileArgs))
	pieces := make([]string, 0, len(fileArgs))
	for _, f := range fileArgs {
		p := strings.TrimSpace(f.Path)
		if p == "" {
			return nil, nil, fmt.Errorf("file path is required")
		}
		hasContent := f.Content != ""
		hasBase64 := strings.TrimSpace(f.ContentBase64) != ""
		hasBlob := strings.TrimSpace(f.BlobSHA256) != ""
		hasSource := strings.TrimSpace(f.SourcePath) != ""

		sources := 0
		if hasContent {
			sources++
		}
		if hasBase64 {
			sources++
		}
		if hasBlob {
			sources++
		}
		if hasSource {
			sources++
		}
		if sources > 1 {
			return nil, nil, fmt.Errorf("file %q must specify only one of content, content_base64, blob_sha256, or source_path", p)
		}

		item := &corev1.ArtifactFileInput{
			Path:     p,
			MimeType: strings.TrimSpace(f.MimeType),
		}
		switch {
		case hasSource:
			item.SourceMountId = strings.TrimSpace(f.SourceMountID)
			item.SourceRelativePath = strings.TrimSpace(f.SourcePath)
		case hasBlob:
			item.BlobSha256 = strings.TrimSpace(f.BlobSHA256)
		case hasBase64:
			decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(f.ContentBase64))
			if err != nil {
				return nil, nil, fmt.Errorf("file %q invalid content_base64: %v", p, err)
			}
			if len(decoded) > contracts.ArtifactInlineMaxBytes {
				return nil, nil, fmt.Errorf(
					"file %q inline content size %d bytes exceeds the 1 MiB (%d bytes) single-file inline limit; write the file to the authorized workspace and pass source_path or call %s instead",
					p, len(decoded), contracts.ArtifactInlineMaxBytes, ToolNameArtifactImport,
				)
			}
			item.InlineContent = decoded
		default:
			raw := []byte(f.Content)
			if len(raw) > contracts.ArtifactInlineMaxBytes {
				return nil, nil, fmt.Errorf(
					"file %q inline content size %d bytes exceeds the 1 MiB (%d bytes) single-file inline limit; write the file to the authorized workspace and pass source_path or call %s instead",
					p, len(raw), contracts.ArtifactInlineMaxBytes, ToolNameArtifactImport,
				)
			}
			item.InlineContent = raw
		}

		out = append(out, item)
		pieces = append(pieces, p)
	}
	return out, pieces, nil
}

func pickDefaultReadPath(typeName string, files []*corev1.ArtifactVersionFile) string {
	switch typeName {
	case "document":
		for _, f := range files {
			if f.GetPath() == "document.md" {
				return "document.md"
			}
		}
	case "web":
		for _, f := range files {
			if f.GetPath() == "index.html" {
				return "index.html"
			}
		}
	}
	if len(files) == 1 {
		return files[0].GetPath()
	}
	return ""
}

func defaultEntryPathForType(typeName, sourcePath string) string {
	switch typeName {
	case "document":
		return "document.md"
	case "web":
		return "index.html"
	default:
		if strings.TrimSpace(sourcePath) != "" {
			return path.Base(strings.ReplaceAll(strings.TrimSpace(sourcePath), "\\", "/"))
		}
		return "content.txt"
	}
}

func inferTypeFromSourcePath(sourcePath string) string {
	ext := strings.ToLower(path.Ext(strings.ReplaceAll(strings.TrimSpace(sourcePath), "\\", "/")))
	switch ext {
	case ".md", ".markdown":
		return "document"
	case ".html", ".htm":
		return "web"
	default:
		return ""
	}
}

func inferImportTargetPath(typeName, sourcePath string) string {
	normSrc := strings.ReplaceAll(strings.TrimSpace(sourcePath), "\\", "/")
	base := path.Base(normSrc)
	ext := strings.ToLower(path.Ext(base))
	switch typeName {
	case "document":
		if ext == ".md" || ext == ".markdown" {
			return "document.md"
		}
		if ext == ".png" || ext == ".jpg" || ext == ".jpeg" || ext == ".gif" {
			return "images/" + base
		}
	case "web":
		if ext == ".html" || ext == ".htm" {
			return "index.html"
		}
	}
	return base
}

func parseCommentTargetKind(raw string) corev1.CommentTargetKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "artifact", "comment_target_kind_artifact":
		return corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT
	case "workspace_file", "workspace", "comment_target_kind_workspace_file":
		return corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE
	default:
		return corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED
	}
}

var artifactProtoJSONOpts = protojson.MarshalOptions{
	UseProtoNames:   false,
	EmitUnpopulated: false,
}

func artifactProtoJSONResult(msg proto.Message) (contracts.MCPToolCallResult, error) {
	raw, err := artifactProtoJSONOpts.Marshal(msg)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	return contracts.MCPToolCallResult{
		Content: string(raw),
	}, nil
}

func jsonObjectResult(v any) (contracts.MCPToolCallResult, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	return contracts.MCPToolCallResult{
		Content: string(raw),
	}, nil
}

func buildArtifactProjection(canonicalName, action string, detail *corev1.ArtifactToolDetail) *corev1.ToolInvocationMeta {
	return buildArtifactProjectionWithPhase(canonicalName, action, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED, detail)
}

func buildArtifactProjectionWithPhase(
	canonicalName, action string,
	phase corev1.NativeToolPhase,
	detail *corev1.ArtifactToolDetail,
) *corev1.ToolInvocationMeta {
	return &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: canonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
		NativeAction:  action,
		Phase:         phase,
		Detail:        &corev1.ToolInvocationMeta_Artifact{Artifact: detail},
	}
}

func buildCommentProjection(canonicalName, action string, detail *corev1.CommentToolDetail) *corev1.ToolInvocationMeta {
	return &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: canonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT,
		NativeAction:  action,
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail:        &corev1.ToolInvocationMeta_Comment{Comment: detail},
	}
}

func commentDetailFromThread(
	action corev1.CommentToolAction,
	th *corev1.CommentThread,
	fallbackKind corev1.CommentTargetKind,
	fallbackTargetID string,
	fallbackArtifactID string,
	fallbackThreadID string,
	commentCount uint32,
) *corev1.CommentToolDetail {
	kind := fallbackKind
	targetID := fallbackTargetID
	threadID := fallbackThreadID
	artID := fallbackArtifactID
	var filePath string
	var lineNum uint32
	resolved := false

	if th != nil {
		if th.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED {
			kind = th.GetTargetKind()
		}
		if strings.TrimSpace(th.GetTargetId()) != "" {
			targetID = strings.TrimSpace(th.GetTargetId())
		}
		if strings.TrimSpace(th.GetThreadId()) != "" {
			threadID = strings.TrimSpace(th.GetThreadId())
		}
		resolved = th.GetStatus() == corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED
		if anc := th.GetAnchor(); anc != nil {
			if artID == "" {
				artID = strings.TrimSpace(anc.GetArtifactId())
			}
			if strings.TrimSpace(anc.GetRelativePath()) != "" {
				filePath = strings.TrimSpace(anc.GetRelativePath())
			} else if strings.TrimSpace(anc.GetPath()) != "" {
				filePath = strings.TrimSpace(anc.GetPath())
			}
			if anc.GetStartLine() > 0 {
				lineNum = anc.GetStartLine()
			}
		}
	}

	kindStr := ""
	switch kind {
	case corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT:
		kindStr = "artifact"
		if artID == "" && targetID != "" {
			artID = targetID
		}
	case corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE:
		kindStr = "workspace_file"
	}

	return &corev1.CommentToolDetail{
		Action:       action,
		ArtifactId:   artID,
		FilePath:     filePath,
		ThreadId:     threadID,
		Resolved:     resolved,
		CommentCount: commentCount,
		TargetKind:   kindStr,
		TargetId:     targetID,
		LineNumber:   lineNum,
	}
}

func artifactToolDefinitions() []contracts.MCPToolDefinition {
	return []contracts.MCPToolDefinition{
		{
			Name:            ToolNameArtifactList,
			Description:     "列出当前项目或会话下的产物摘要（支持类型、关键词、回收站状态与游标分页）。",
			InputSchemaJSON: `{"type":"object","properties":{"scope":{"type":"string","enum":["project","session","all"]},"project_id":{"type":"string"},"session_id":{"type":"string"},"type_name":{"type":"string"},"include_deleted":{"type":"boolean"},"only_deleted":{"type":"boolean"},"query":{"type":"string"},"page_size":{"type":"integer"},"cursor":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactRead,
			Description:     "读取产物详情、版本文件清单及指定文件的文本内容（支持字符分页 offset/max_chars，默认 100,000 字符、上限 1,000,000 字符）。",
			InputSchemaJSON: `{"type":"object","required":["artifact_id"],"properties":{"artifact_id":{"type":"string"},"version":{"type":"integer"},"path":{"type":"string"},"offset":{"type":"integer"},"max_chars":{"type":"integer"},"include_deleted":{"type":"boolean"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactCreate,
			Description:     "创建独立于代码仓库的持久化产物并生成 v1 版本（单文件内联上限 1 MiB、总载荷上限 3.5 MiB；大文件或二进制资产请传 source_path 从授权工作区安全导入）。",
			InputSchemaJSON: `{"type":"object","required":["title","type_name"],"properties":{"title":{"type":"string"},"type_name":{"type":"string"},"project_id":{"type":"string"},"note":{"type":"string"},"content":{"type":"string"},"path":{"type":"string"},"source_path":{"type":"string"},"source_mount_id":{"type":"string"},"linked_mount_id":{"type":"string"},"linked_relative_path":{"type":"string"},"files":{"type":"array","items":{"type":"object","required":["path"],"properties":{"path":{"type":"string"},"content":{"type":"string"},"content_base64":{"type":"string"},"blob_sha256":{"type":"string"},"source_path":{"type":"string"},"source_mount_id":{"type":"string"},"mime_type":{"type":"string"}}}}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactUpdate,
			Description:     "按 base_version 乐观锁更新已有产物并生成新不可变版本（支持 edits 局部替换、files 覆盖/新增、delete_paths 删除与 source_path 大文件导入）。",
			InputSchemaJSON: `{"type":"object","required":["artifact_id","base_version"],"properties":{"artifact_id":{"type":"string"},"base_version":{"type":"integer"},"title":{"type":"string"},"note":{"type":"string"},"replace_all_files":{"type":"boolean"},"path":{"type":"string"},"source_path":{"type":"string"},"source_mount_id":{"type":"string"},"linked_expected_sha256":{"type":"string"},"delete_paths":{"type":"array","items":{"type":"string"}},"edits":{"type":"array","items":{"type":"object","required":["path","old_text","new_text"],"properties":{"path":{"type":"string"},"old_text":{"type":"string"},"new_text":{"type":"string"},"replace_all":{"type":"boolean"}}}},"files":{"type":"array","items":{"type":"object","required":["path"],"properties":{"path":{"type":"string"},"content":{"type":"string"},"content_base64":{"type":"string"},"blob_sha256":{"type":"string"},"source_path":{"type":"string"},"source_mount_id":{"type":"string"},"mime_type":{"type":"string"}}}}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactDelete,
			Description:     "将指定产物软删除移入 30 天回收站（可恢复，不执行不可逆物理抹除）。",
			InputSchemaJSON: `{"type":"object","required":["artifact_id"],"properties":{"artifact_id":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactVersions,
			Description:     "分页查询产物的不可变版本历史列表。",
			InputSchemaJSON: `{"type":"object","required":["artifact_id"],"properties":{"artifact_id":{"type":"string"},"page_size":{"type":"integer"},"cursor":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactRestore,
			Description:     "将产物恢复至历史指定 target_version（通过复用旧版内容哈希追加新版本，不破坏历史快照）。",
			InputSchemaJSON: `{"type":"object","required":["artifact_id","target_version"],"properties":{"artifact_id":{"type":"string"},"target_version":{"type":"integer"},"base_version":{"type":"integer"},"note":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactListTypes,
			Description:     "列出当前可用的内置产物类型（document/web）与已启用插件产物类型目录。",
			InputSchemaJSON: `{"type":"object","properties":{}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactReadType,
			Description:     "按需渐进式读取指定产物类型的写作规范与参考页（不常驻占用上下文）。",
			InputSchemaJSON: `{"type":"object","required":["type_name"],"properties":{"type_name":{"type":"string"},"reference_name":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameCommentRead,
			Description:     "读取产物或工作区 Markdown 文件的持久化评论线程与锚点上下文（支持按 thread_id / artifact_id / target_id 查询）。",
			InputSchemaJSON: `{"type":"object","properties":{"target_kind":{"type":"string","enum":["artifact","workspace_file"]},"target_id":{"type":"string"},"artifact_id":{"type":"string"},"thread_id":{"type":"string"},"include_resolved":{"type":"boolean"},"only_unsent":{"type":"boolean"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameCommentReply,
			Description:     "在指定持久化评论线程中原地发表智能体回复。",
			InputSchemaJSON: `{"type":"object","required":["thread_id","body"],"properties":{"thread_id":{"type":"string"},"body":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameCommentResolve,
			Description:     "将指定持久化评论线程标记为已解决或重新打开（resolved 默认 true）。",
			InputSchemaJSON: `{"type":"object","required":["thread_id"],"properties":{"thread_id":{"type":"string"},"resolved":{"type":"boolean"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameArtifactImport,
			Description:     "将当前会话授权工作区内的相对路径文件安全导入 CAS 并创建新产物或更新既有产物（单文件上限 20 MiB，避开 4 MiB MCP 载荷限制）。",
			InputSchemaJSON: `{"type":"object","required":["source_path"],"properties":{"source_path":{"type":"string"},"source_mount_id":{"type":"string"},"artifact_id":{"type":"string"},"base_version":{"type":"integer"},"title":{"type":"string"},"type_name":{"type":"string"},"target_path":{"type":"string"},"note":{"type":"string"},"project_id":{"type":"string"},"linked_mount_id":{"type":"string"},"linked_relative_path":{"type":"string"}}}`,
			Source:          "builtin",
		},
	}
}
