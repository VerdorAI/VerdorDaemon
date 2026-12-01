package daemon

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ApprovalBroker coordinates cross-client HITL tool approvals with strict
// First-Decision-Wins arbitration backed by contracts.Store.
type ApprovalBroker struct {
	store contracts.Store

	mu      sync.RWMutex
	pending map[string]*contracts.ApprovalRecord // keyed by approvalID
}

// NewApprovalBroker creates an ApprovalBroker backed by store.
func NewApprovalBroker(store contracts.Store) *ApprovalBroker {
	return &ApprovalBroker{
		store:   store,
		pending: make(map[string]*contracts.ApprovalRecord),
	}
}

// Register persists and tracks a newly requested approval.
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

// Resolve attempts to atomically resolve approvalID on behalf of clientID.
// If another client already won the race, alreadyResolved is true and the
// returned ApprovalRecord carries the winning ResolvedByClientID.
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
	nowMs := time.Now().UnixMilli()

	if b.store != nil {
		rec, alreadyResolved, err := b.store.ResolveApproval(ctx, approvalID, decision, clientID, nowMs)
		if err != nil {
			return nil, false, err
		}
		if rec != nil && sessionID != "" && rec.SessionID != "" && rec.SessionID != sessionID {
			return nil, false, fmt.Errorf("%w: approval %q does not belong to session %q", contracts.ErrNotFound, approvalID, sessionID)
		}
		b.mu.Lock()
		delete(b.pending, approvalID)
		b.mu.Unlock()
		return rec, alreadyResolved, nil
	}

	// Fallback in-memory resolution when Store is nil (unit tests).
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.pending[approvalID]
	if !ok {
		return nil, false, fmt.Errorf("%w: approval %q", contracts.ErrNotFound, approvalID)
	}
	if sessionID != "" && rec.SessionID != sessionID {
		return nil, false, fmt.Errorf("%w: approval %q does not belong to session %q", contracts.ErrNotFound, approvalID, sessionID)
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

// PendingForSession returns all currently pending approvals for sessionID,
// hydrating from Store if available so reconnecting clients recover orphan approvals.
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

// ClearSession removes in-memory pending approval entries for a deleted session.
func (b *ApprovalBroker) ClearSession(sessionID string) {
	b.mu.Lock()
	for id, rec := range b.pending {
		if rec.SessionID == sessionID {
			delete(b.pending, id)
		}
	}
	b.mu.Unlock()
}
