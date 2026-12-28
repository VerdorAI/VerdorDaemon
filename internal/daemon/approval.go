package daemon

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ApprovalBroker 协调跨客户端的 HITL（Human-in-the-Loop）工具审批仲裁。
//
// 依托 [contracts.Store] 的原子条件更新语义严格保证 First-Decision-Wins：
// 当多个客户端并发对同一审批请求提交决断时，仅有首个成功写入的客户端胜出。
// 当底层 store 为 nil 时，自动降级为仅由互斥锁保护的内存态仲裁（适用于单元测试或无持久化模式）。
type ApprovalBroker struct {
	store contracts.Store // 持久化存储接口；为 nil 时启用内存态仲裁回退

	mu          sync.RWMutex                         // 保护内存 pending 缓存映射表与 parentCheck 的读写锁
	pending     map[string]*contracts.ApprovalRecord // 按 approvalID 索引的待审批记录缓存
	parentCheck func(parentID, childID string) bool  // 内存回退模式下校验直属父子会话关系的回调
}

// NewApprovalBroker 构造由 store 支撑的 [ApprovalBroker] 实例。
//
// store 允许为 nil，此时审批登记、裁决与查询均在进程内存中完成。
func NewApprovalBroker(store contracts.Store) *ApprovalBroker {
	return &ApprovalBroker{
		store:   store,
		pending: make(map[string]*contracts.ApprovalRecord),
	}
}

// SetParentChecker 注入用于纯内存回退模式的直属父子会话归属校验函数。
func (b *ApprovalBroker) SetParentChecker(fn func(parentID, childID string) bool) {
	b.mu.Lock()
	b.parentCheck = fn
	b.mu.Unlock()
}

// Register 持久化并登记一条新产生的待审批工具调用记录。
//
// 若 rec 为 nil 或 ApprovalID 为空，返回包装了 [contracts.ErrInvalidArgument] 的错误。
// 调用前若未填充 Status 或 CreatedUnixMs，将自动补全为 "pending" 与当前 Unix 毫秒时间戳。
func (b *ApprovalBroker) Register(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if rec == nil || rec.ApprovalID == "" {
		return fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}
	copyRec := *rec
	if copyRec.Status == "" {
		copyRec.Status = "pending"
	}
	if copyRec.CreatedUnixMs == 0 {
		copyRec.CreatedUnixMs = time.Now().UnixMilli()
	}

	if b.store != nil {
		if err := b.store.RecordApproval(ctx, &copyRec); err != nil {
			return err
		}
	}

	b.mu.Lock()
	b.pending[copyRec.ApprovalID] = &copyRec
	b.mu.Unlock()
	return nil
}

// Resolve 代表 clientID 原子性地裁决归属于 sessionID 的 approvalID。
//
// 返回值中的 alreadyResolved 表示该审批是否已被其他客户端抢先裁决：
// 若 alreadyResolved 为 true，返回的 [contracts.ApprovalRecord] 会携带最终胜出的 ResolvedByClientID；
// 若 approvalID 为空返回 [contracts.ErrInvalidArgument]；若记录不存在或不属于 sessionID，返回 [contracts.ErrNotFound]。
func (b *ApprovalBroker) Resolve(
	ctx context.Context,
	sessionID string,
	approvalID string,
	decision contracts.ApprovalDecision,
	clientID string,
) (*contracts.ApprovalRecord, bool, error) {
	if approvalID == "" {
		return nil, false, fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}
	if updated := strings.TrimSpace(decision.UpdatedInputJSON); updated != "" {
		if err := contracts.ValidateJSONObject(updated); err != nil {
			return nil, false, err
		}
		b.mu.RLock()
		memRec, ok := b.pending[approvalID]
		b.mu.RUnlock()
		if ok {
			if !memRec.SupportsRewrite {
				return nil, false, fmt.Errorf("%w: approval %q does not support input rewrite", contracts.ErrUnsupported, approvalID)
			}
		} else if b.store != nil && sessionID != "" {
			if pendingList, listErr := b.store.ListPendingApprovals(ctx, sessionID); listErr == nil {
				for _, storedRec := range pendingList {
					if storedRec != nil && storedRec.ApprovalID == approvalID && !storedRec.SupportsRewrite {
						return nil, false, fmt.Errorf("%w: approval %q does not support input rewrite", contracts.ErrUnsupported, approvalID)
					}
				}
			}
		}
	}
	nowMs := time.Now().UnixMilli()

	if b.store != nil {
		type sessionOrParentApprovalStore interface {
			ResolveApprovalForSessionOrParent(
				ctx context.Context,
				actingSessionID string,
				approvalID string,
				decision contracts.ApprovalDecision,
				resolvedByClientID string,
				resolvedUnixMs int64,
			) (*contracts.ApprovalRecord, bool, error)
		}
		type sessionScopedApprovalStore interface {
			ResolveApprovalForSession(
				ctx context.Context,
				sessionID string,
				approvalID string,
				decision contracts.ApprovalDecision,
				resolvedByClientID string,
				resolvedUnixMs int64,
			) (*contracts.ApprovalRecord, bool, error)
		}
		var (
			rec               *contracts.ApprovalRecord
			alreadyResolved   bool
			err               error
			parentAuthorized  bool
		)
		if parentScoped, ok := b.store.(sessionOrParentApprovalStore); ok && sessionID != "" {
			// 单事务原子放行子会话自身或其直属父会话，严阻无关第三方会话且绝不改库（incidents/0006）。
			rec, alreadyResolved, err = parentScoped.ResolveApprovalForSessionOrParent(ctx, sessionID, approvalID, decision, clientID, nowMs)
			parentAuthorized = true
		} else if scoped, ok := b.store.(sessionScopedApprovalStore); ok && sessionID != "" {
			rec, alreadyResolved, err = scoped.ResolveApprovalForSession(ctx, sessionID, approvalID, decision, clientID, nowMs)
		} else {
			rec, alreadyResolved, err = b.store.ResolveApproval(ctx, approvalID, decision, clientID, nowMs)
		}
		if err != nil {
			return nil, false, err
		}
		if !parentAuthorized && rec != nil && sessionID != "" && rec.SessionID != "" && rec.SessionID != sessionID {
			return nil, false, fmt.Errorf("%w: approval %q does not belong to session %q", contracts.ErrNotFound, approvalID, sessionID)
		}
		b.mu.Lock()
		delete(b.pending, approvalID)
		b.mu.Unlock()
		return rec, alreadyResolved, nil
	}

	// Store 为 nil 时的内存态仲裁回退路径（常用于单元测试）。
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.pending[approvalID]
	if !ok {
		return nil, false, fmt.Errorf("%w: approval %q", contracts.ErrNotFound, approvalID)
	}
	if sessionID != "" && rec.SessionID != sessionID {
		if b.parentCheck == nil || !b.parentCheck(sessionID, rec.SessionID) {
			return nil, false, fmt.Errorf("%w: approval %q does not belong to session %q", contracts.ErrNotFound, approvalID, sessionID)
		}
	}
	if rec.Status == "resolved" {
		cp := *rec
		return &cp, true, nil
	}
	rec.Status = "resolved"
	rec.Decision = decision.Kind
	rec.UpdatedInputJSON = decision.UpdatedInputJSON
	rec.DecisionReason = decision.Reason
	rec.ResolvedByClientID = clientID
	rec.ResolvedUnixMs = nowMs
	delete(b.pending, approvalID)
	cp := *rec
	return &cp, false, nil
}

// PendingForSession 返回指定 sessionID 当前所有处于 pending 状态的审批记录。
//
// 当配置了持久化存储时，优先从存储查询并回填内存缓存，
// 确保守护进程重启或客户端断线重连后能够恢复孤儿审批请求；纯内存模式下按 CreatedUnixMs 升序返回副本切片。
func (b *ApprovalBroker) PendingForSession(ctx context.Context, sessionID string) ([]*contracts.ApprovalRecord, error) {
	if b.store != nil {
		list, err := b.store.ListPendingApprovals(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		for _, rec := range list {
			if rec != nil && rec.Status == "pending" {
				cp := *rec
				b.pending[cp.ApprovalID] = &cp
			}
		}
		b.mu.Unlock()
		return list, nil
	}

	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*contracts.ApprovalRecord
	for _, rec := range b.pending {
		if rec.SessionID == sessionID && rec.Status == "pending" {
			cp := *rec
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedUnixMs < out[j].CreatedUnixMs
	})
	return out, nil
}

// PeekPending 只读查询指定 approvalID 对应的待决审批记录副本（优先查内存缓存，未命中时回查当前会话持久化待审表），
// 供 ResolveApprovalCommand 入口在落库裁决前执行高危域硬安全校验（design/0093 §工作方式.5.3）。
func (b *ApprovalBroker) PeekPending(ctx context.Context, sessionID, approvalID string) *contracts.ApprovalRecord {
	if b == nil || strings.TrimSpace(approvalID) == "" {
		return nil
	}
	b.mu.RLock()
	if rec, ok := b.pending[approvalID]; ok && rec != nil {
		cp := *rec
		b.mu.RUnlock()
		return &cp
	}
	b.mu.RUnlock()

	if b.store == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	list, err := b.store.ListPendingApprovals(ctx, sessionID)
	if err != nil {
		return nil
	}
	for _, rec := range list {
		if rec != nil && rec.ApprovalID == approvalID {
			cp := *rec
			return &cp
		}
	}
	return nil
}

// ClearSession 清理指定已删除会话在内存中的待审批缓存条目。
func (b *ApprovalBroker) ClearSession(sessionID string) {
	b.mu.Lock()
	for id, rec := range b.pending {
		if rec.SessionID == sessionID {
			delete(b.pending, id)
		}
	}
	b.mu.Unlock()
}
