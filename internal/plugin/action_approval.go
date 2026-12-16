package plugin

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出插件宿主动作独立审批屏障
// ==============================

// 支持的插件宿主受控动作类型标识常量。
const (
	PluginActionKindWorkspaceEdit     = "workspace_edit"
	PluginActionKindGitStage          = "git_stage"
	PluginActionKindGitCommit         = "git_commit"
	PluginActionKindGitWorktreeCreate = "git_worktree_create"
	PluginActionKindSessionDeliver    = "session_deliver"

	defaultPluginApprovalTTL = 5 * time.Minute
)

// PluginApprovalNoticePublisher 为可选的通知发布器扩展接口，用于向客户端广播插件动作审批单。
type PluginApprovalNoticePublisher interface {
	PublishPluginActionApproval(*corev1.PluginActionApprovalNotice)
}

// CreatePluginApprovalRequest 描述向宿主独立审批屏障提交一张不可篡改动作审批单所需的参数。
type CreatePluginApprovalRequest struct {
	PluginID          string        // 发起动作的插件 ID
	PluginDisplayName string        // 插件展示名称（供用户审查）
	ActionKind        string        // 受控动作类别（workspace_edit / git_stage / git_commit / git_worktree_create / session_deliver）
	TargetSummary     string        // 面向用户的目标资源摘要（如 mount 别名 + 相对路径）
	PreviewDiff       string        // 不可篡改的 Diff 或操作预览摘要
	ContentSHA256     string        // 绑定本次动作全部关键入参/内容的 SHA-256 摘要，消费时强校验防篡改
	Reason            string        // 插件说明的修改/操作原因
	ProjectID         string        // 关联授权项目 ID
	SessionID         string        // 关联授权会话 ID
	MountID           string        // 关联授权 Mount ID
	GrantRevision     uint64        // 创建审批单时的插件 grant_revision，撤权时自动作废
	TTL               time.Duration // 审批有效期；非正数时默认 5 分钟
}

// PluginActionApprovalBroker 管理独立于 AI Tool `requiresApproval` 与会话 YOLO 模式的
// 插件宿主动作审批单生命周期（design/0014 §7.1.4 · spec/0005 §6.3）。
//
// 所有写文件、受控 Git 写操作与高风险投递均经此屏障生成带内容 SHA-256 绑定的审批单，
// 审批通过后仅允许一次性消费，且在插件撤权或超时后立即失效。
type PluginActionApprovalBroker struct {
	notices NoticePublisher
	nowFn   func() time.Time

	mu      sync.Mutex
	records map[string]*pluginApprovalRecord
}

type pluginApprovalRecord struct {
	info          *corev1.PluginActionApprovalInfo
	grantRevision uint64
	consumed      bool
}

// NewPluginActionApprovalBroker 构造宿主独立插件动作审批管理器。
func NewPluginActionApprovalBroker(notices NoticePublisher) *PluginActionApprovalBroker {
	return &PluginActionApprovalBroker{
		notices: notices,
		nowFn:   time.Now,
		records: make(map[string]*pluginApprovalRecord),
	}
}

// Create 创建一张新的待决插件动作审批单并通过 NoticeService 推送给客户端。
func (b *PluginActionApprovalBroker) Create(req CreatePluginApprovalRequest) (*corev1.PluginActionApprovalInfo, error) {
	if strings.TrimSpace(req.PluginID) == "" || strings.TrimSpace(req.ActionKind) == "" {
		return nil, errors.New("plugin_id and action_kind are required")
	}
	if strings.TrimSpace(req.ContentSHA256) == "" {
		return nil, errors.New("content_sha256 is required to bind immutable approval payload")
	}

	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("generate plugin approval id: %w", err)
	}
	approvalID := "papp_" + hex.EncodeToString(raw[:])

	now := b.nowFn()
	ttl := req.TTL
	if ttl <= 0 {
		ttl = defaultPluginApprovalTTL
	}
	displayName := strings.TrimSpace(req.PluginDisplayName)
	if displayName == "" {
		displayName = req.PluginID
	}

	info := &corev1.PluginActionApprovalInfo{
		ApprovalId:        approvalID,
		PluginId:          strings.TrimSpace(req.PluginID),
		PluginDisplayName: displayName,
		ActionKind:        strings.TrimSpace(req.ActionKind),
		TargetSummary:     req.TargetSummary,
		PreviewDiff:       req.PreviewDiff,
		ContentSha256:     strings.TrimSpace(req.ContentSHA256),
		Reason:            req.Reason,
		ProjectId:         strings.TrimSpace(req.ProjectID),
		SessionId:         strings.TrimSpace(req.SessionID),
		MountId:           strings.TrimSpace(req.MountID),
		State:             corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_PENDING,
		CreatedUnixMs:     now.UnixMilli(),
		ExpiresUnixMs:     now.Add(ttl).UnixMilli(),
	}

	b.mu.Lock()
	b.expireLocked(now)
	b.records[approvalID] = &pluginApprovalRecord{
		info:          cloneApprovalInfo(info),
		grantRevision: req.GrantRevision,
	}
	b.mu.Unlock()

	b.publishNotice(info)
	return info, nil
}

// ListPending 返回当前所有未过期且处于待决状态的插件动作审批单（可按 projectID / pluginID 过滤）。
func (b *PluginActionApprovalBroker) ListPending(projectID, pluginID string) []*corev1.PluginActionApprovalInfo {
	pID := strings.TrimSpace(projectID)
	plID := strings.TrimSpace(pluginID)

	b.mu.Lock()
	b.expireLocked(b.nowFn())
	out := make([]*corev1.PluginActionApprovalInfo, 0, len(b.records))
	for _, rec := range b.records {
		if rec.info.GetState() != corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_PENDING {
			continue
		}
		if pID != "" && rec.info.GetProjectId() != pID {
			continue
		}
		if plID != "" && rec.info.GetPluginId() != plID {
			continue
		}
		out = append(out, cloneApprovalInfo(rec.info))
	}
	b.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].GetCreatedUnixMs() < out[j].GetCreatedUnixMs()
	})
	return out
}

// Resolve 由用户（客户端 RPC）批准或拒绝一张待决插件动作审批单；已过期、已撤销或已决议的审批单返回错误。
func (b *PluginActionApprovalBroker) Resolve(approvalID string, approve bool, reason string) (*corev1.PluginActionApprovalInfo, error) {
	id := strings.TrimSpace(approvalID)
	if id == "" {
		return nil, errors.New("approval_id is required")
	}

	now := b.nowFn()
	b.mu.Lock()
	b.expireLocked(now)
	rec, ok := b.records[id]
	if !ok {
		b.mu.Unlock()
		return nil, ErrPluginApprovalNotFound
	}
	if rec.info.GetState() != corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_PENDING {
		state := rec.info.GetState()
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: approval %q is in state %s", ErrPluginApprovalInvalidState, id, state.String())
	}
	if approve {
		rec.info.State = corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_APPROVED
	} else {
		rec.info.State = corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_DENIED
	}
	if strings.TrimSpace(reason) != "" {
		rec.info.Reason = strings.TrimSpace(reason)
	}
	rec.info.ResolvedUnixMs = now.UnixMilli()
	snapshot := cloneApprovalInfo(rec.info)
	b.mu.Unlock()

	b.publishNotice(snapshot)
	return snapshot, nil
}

// ConsumeApproved 原子校验并一次性消费一张已获用户批准的插件动作审批单。
// 强校验插件 ID、动作类别、不可篡改内容 SHA-256、未过期、未重放及授权修订号未失效。
func (b *PluginActionApprovalBroker) ConsumeApproved(
	approvalID string,
	pluginID string,
	actionKind string,
	expectedContentSHA256 string,
	currentGrantRevision uint64,
) (*corev1.PluginActionApprovalInfo, error) {
	id := strings.TrimSpace(approvalID)
	if id == "" {
		return nil, ErrPluginApprovalRequired
	}

	now := b.nowFn()
	b.mu.Lock()
	defer b.mu.Unlock()

	b.expireLocked(now)
	rec, ok := b.records[id]
	if !ok {
		return nil, ErrPluginApprovalNotFound
	}
	if rec.info.GetPluginId() != strings.TrimSpace(pluginID) {
		return nil, fmt.Errorf("%w: approval %q does not belong to plugin %q", ErrPluginApprovalScopeMismatch, id, pluginID)
	}
	if rec.info.GetActionKind() != strings.TrimSpace(actionKind) {
		return nil, fmt.Errorf("%w: approval %q action_kind mismatch", ErrPluginApprovalInvalidState, id)
	}
	if currentGrantRevision > 0 && rec.grantRevision > 0 && currentGrantRevision > rec.grantRevision {
		rec.info.State = corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_REVOKED
		return nil, fmt.Errorf("%w: plugin grant_revision advanced", ErrPluginApprovalRevoked)
	}
	if rec.consumed {
		return nil, fmt.Errorf("%w: approval %q already consumed", ErrPluginApprovalInvalidState, id)
	}
	if rec.info.GetState() != corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_APPROVED {
		return nil, fmt.Errorf("%w: approval %q is %s", ErrPluginApprovalNotApproved, id, rec.info.GetState().String())
	}
	if expectedContentSHA256 != "" && rec.info.GetContentSha256() != strings.TrimSpace(expectedContentSHA256) {
		return nil, fmt.Errorf("%w: approval payload hash mismatch", ErrPluginApprovalHashMismatch)
	}

	rec.consumed = true
	return cloneApprovalInfo(rec.info), nil
}

// RevokeByPlugin 在插件撤权、停用或卸载时立即撤销该插件全部未决及未消费的审批单。
func (b *PluginActionApprovalBroker) RevokeByPlugin(pluginID string) int {
	pid := strings.TrimSpace(pluginID)
	if pid == "" {
		return 0
	}
	var revoked []*corev1.PluginActionApprovalInfo
	nowMs := b.nowFn().UnixMilli()

	b.mu.Lock()
	for _, rec := range b.records {
		if rec.info.GetPluginId() != pid || rec.consumed {
			continue
		}
		st := rec.info.GetState()
		if st == corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_PENDING ||
			st == corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_APPROVED {
			rec.info.State = corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_REVOKED
			rec.info.ResolvedUnixMs = nowMs
			revoked = append(revoked, cloneApprovalInfo(rec.info))
		}
	}
	b.mu.Unlock()

	for _, info := range revoked {
		b.publishNotice(info)
	}
	return len(revoked)
}

// 审批屏障专用哨兵错误集合，供调用方映射至统一 PluginErrorCode。
var (
	ErrPluginApprovalRequired      = errors.New("host approval is required")
	ErrPluginApprovalNotFound      = errors.New("plugin approval not found")
	ErrPluginApprovalNotApproved   = errors.New("plugin approval is not approved")
	ErrPluginApprovalRevoked       = errors.New("plugin approval was revoked")
	ErrPluginApprovalScopeMismatch = errors.New("plugin approval scope mismatch")
	ErrPluginApprovalHashMismatch  = errors.New("plugin approval content hash mismatch")
	ErrPluginApprovalInvalidState  = errors.New("plugin approval state is invalid")
)

// ==============================
// 私有过期回收、深拷贝与通知派发辅助
// ==============================

func (b *PluginActionApprovalBroker) expireLocked(now time.Time) {
	nowMs := now.UnixMilli()
	for _, rec := range b.records {
		if rec.consumed {
			continue
		}
		if rec.info.GetExpiresUnixMs() > 0 && nowMs >= rec.info.GetExpiresUnixMs() {
			st := rec.info.GetState()
			if st == corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_PENDING ||
				st == corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_APPROVED {
				rec.info.State = corev1.PluginActionApprovalState_PLUGIN_ACTION_APPROVAL_STATE_EXPIRED
				rec.info.ResolvedUnixMs = nowMs
			}
		}
	}
}

func (b *PluginActionApprovalBroker) publishNotice(info *corev1.PluginActionApprovalInfo) {
	if b.notices == nil || info == nil {
		return
	}
	if pub, ok := b.notices.(PluginApprovalNoticePublisher); ok {
		pub.PublishPluginActionApproval(&corev1.PluginActionApprovalNotice{
			Approval: cloneApprovalInfo(info),
		})
	}
}

func cloneApprovalInfo(src *corev1.PluginActionApprovalInfo) *corev1.PluginActionApprovalInfo {
	if src == nil {
		return nil
	}
	return proto.Clone(src).(*corev1.PluginActionApprovalInfo)
}
