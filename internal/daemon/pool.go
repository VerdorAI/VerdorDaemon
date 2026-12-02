package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CorePoolConfig configures DaemonCorePool.
type CorePoolConfig struct {
	Store             contracts.Store
	Config            contracts.ConfigManager
	Workspace         contracts.WorkspaceManager
	Harnesses         contracts.HarnessProvider
	Plugins           contracts.PluginToolRuntime
	Background        *background.BackgroundManager
	NoticeBus         *NoticeBus
	DaemonEpoch       string
	HeartbeatInterval time.Duration
	SubscriberBufSize int
}

// DaemonCorePool coordinates all active SessionActors, ApprovalBroker,
// BackgroundManager, and NoticeBus inside ZephyrDaemon.
type DaemonCorePool struct {
	store             contracts.Store
	config            contracts.ConfigManager
	workspace         contracts.WorkspaceManager
	harnesses         contracts.HarnessProvider
	plugins           contracts.PluginToolRuntime
	background        *background.BackgroundManager
	noticeBus         *NoticeBus
	approvals         *ApprovalBroker
	daemonEpoch       string
	heartbeatInterval time.Duration
	subscriberBufSize int

	mu     sync.RWMutex
	actors map[string]*SessionActor
	closed bool
}

// NewDaemonCorePool constructs a DaemonCorePool.
func NewDaemonCorePool(cfg CorePoolConfig) *DaemonCorePool {
	noticeBus := cfg.NoticeBus
	if noticeBus == nil {
		noticeBus = NewNoticeBus(cfg.DaemonEpoch, cfg.HeartbeatInterval)
	}
	return &DaemonCorePool{
		store:             cfg.Store,
		config:            cfg.Config,
		workspace:         cfg.Workspace,
		harnesses:         cfg.Harnesses,
		plugins:           cfg.Plugins,
		background:        cfg.Background,
		noticeBus:         noticeBus,
		approvals:         NewApprovalBroker(cfg.Store),
		daemonEpoch:       cfg.DaemonEpoch,
		heartbeatInterval: cfg.HeartbeatInterval,
		subscriberBufSize: cfg.SubscriberBufSize,
		actors:            make(map[string]*SessionActor),
	}
}

// NoticeBus returns the shared global NoticeBus.
func (p *DaemonCorePool) NoticeBus() *NoticeBus {
	return p.noticeBus
}

// Approvals returns the shared ApprovalBroker.
func (p *DaemonCorePool) Approvals() *ApprovalBroker {
	return p.approvals
}

// SetPluginRuntime attaches a PluginToolRuntime to inject authorized plugin tools into sessions.
func (p *DaemonCorePool) SetPluginRuntime(rt contracts.PluginToolRuntime) {
	p.mu.Lock()
	p.plugins = rt
	p.mu.Unlock()
}

func (p *DaemonCorePool) pluginRuntime() contracts.PluginToolRuntime {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.plugins
}

// SendPluginSessionPrompt dispatches an authorized plugin prompt into a managed session.
func (p *DaemonCorePool) SendPluginSessionPrompt(
	ctx context.Context,
	pluginID, sessionID, prompt string,
	mentions []string,
	quoteOnly bool,
) (string, error) {
	if quoteOnly {
		// Quote-only requests are emitted as UI effects rather than committing a new AI turn.
		if p.noticeBus != nil {
			p.noticeBus.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
				PluginId:     pluginID,
				ToastMessage: prompt,
				ToastLevel:   "info",
			})
		}
		return "", nil
	}
	if sessionID == "" {
		return "", status.Error(codes.InvalidArgument, "session_id is required when sending a turn from a plugin")
	}
	resp, err := p.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "plugin_" + pluginID + "_" + uuid.NewString(),
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt:   prompt,
				Mentions: mentions,
			},
		},
	})
	if err != nil {
		return "", err
	}
	return resp.GetTurnId(), nil
}

// Close gracefully terminates all active SessionActors, closes the NoticeBus,
// and tears down managed background tasks.
func (p *DaemonCorePool) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		actors = append(actors, a)
	}
	p.actors = make(map[string]*SessionActor)
	p.mu.Unlock()

	var errs []error
	for _, a := range actors {
		if err := a.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.background != nil {
		if err := p.background.KillAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.noticeBus != nil {
		p.noticeBus.Close()
	}
	return errors.Join(errs...)
}

// CreateSession validates workspace, optionally sets up a Git worktree, resolves the
// user-level global instruction snapshot, opens the requested HarnessSession, persists
// the SessionRecord, and spawns its dedicated SessionActor.
func (p *DaemonCorePool) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	wsRoot := req.GetWorkspaceRoot()
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	if p.workspace != nil {
		resolved, err := p.workspace.ValidateRoot(ctx, wsRoot)
		if err != nil {
			return nil, mapDomainError(err)
		}
		wsRoot = resolved
	} else {
		if abs, err := filepath.Abs(wsRoot); err == nil {
			wsRoot = abs
		}
	}

	harnessKind := req.GetHarnessKind()
	if harnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		harnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}

	effectiveCWD := wsRoot
	var wtPath, wtBranch string
	switch req.GetWorktreeMode() {
	case corev1.WorktreeMode_WORKTREE_MODE_AUTO:
		if p.workspace == nil {
			return nil, status.Error(codes.FailedPrecondition, "workspace manager unavailable for worktree creation")
		}
		branch := req.GetWorktreeBranch()
		if branch == "" {
			branch = "zephyr/" + uuid.NewString()[:8]
		}
		wtInfo, err := p.workspace.CreateWorktree(ctx, wsRoot, branch, "", "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		wtPath = wtInfo.GetPath()
		wtBranch = wtInfo.GetBranch()
		if wtPath != "" {
			effectiveCWD = wtPath
		}
	case corev1.WorktreeMode_WORKTREE_MODE_EXISTING:
		if req.GetWorktreeBranch() != "" && p.workspace != nil {
			wts, err := p.workspace.ListWorktrees(ctx, wsRoot)
			if err != nil {
				return nil, mapDomainError(err)
			}
			for _, wt := range wts {
				if wt.GetBranch() == req.GetWorktreeBranch() || wt.GetPath() == req.GetWorktreeBranch() {
					wtPath = wt.GetPath()
					wtBranch = wt.GetBranch()
					effectiveCWD = wtPath
					break
				}
			}
			if wtPath == "" {
				return nil, status.Errorf(codes.NotFound, "existing worktree %q not found", req.GetWorktreeBranch())
			}
		}
	}

	var instruction contracts.InstructionSnapshot
	if p.config != nil {
		snap, err := p.config.ResolveInstruction(ctx)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if snap != nil {
			instruction = *snap
		}
	} else {
		instruction.Source = corev1.InstructionSource_INSTRUCTION_SOURCE_NONE
	}

	modelProvider := req.GetModelProvider()
	modelID := req.GetModelId()
	if (modelProvider == "" || modelID == "") && p.config != nil {
		if settings, err := p.config.Settings(ctx); err == nil && settings != nil {
			if modelProvider == "" {
				modelProvider = settings.DefaultProvider
			}
			if modelID == "" {
				modelID = settings.DefaultModel
			}
		}
	}

	sessionID := "sess_" + uuid.NewString()
	title := req.GetTitle()
	if title == "" {
		title = filepath.Base(effectiveCWD)
	}

	var hSess contracts.HarnessSession
	var caps *corev1.HarnessCapabilities
	var extSessionID string
	if p.harnesses != nil {
		var pluginTools []contracts.PluginToolSpec
		pluginRT := p.pluginRuntime()
		if pluginRT != nil {
			pluginTools, _ = pluginRT.ListAITools(ctx, wsRoot)
		}
		var err error
		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:      sessionID,
			WorkspaceRoot:  wsRoot,
			EffectiveCWD:   effectiveCWD,
			HarnessKind:    harnessKind,
			ModelProvider:  modelProvider,
			ModelID:        modelID,
			Instruction:    instruction,
			HarnessOptions: req.GetHarnessOptions(),
			PluginTools:    pluginTools,
			PluginRuntime:  pluginRT,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
		caps = hSess.Capabilities()
		extSessionID = hSess.ExternalSessionID()
	}

	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:           sessionID,
		Title:               title,
		WorkspaceRoot:       wsRoot,
		EffectiveCWD:        effectiveCWD,
		WorktreePath:        wtPath,
		WorktreeBranch:      wtBranch,
		HarnessKind:         harnessKind,
		HarnessCapabilities: caps,
		ExternalSessionID:   extSessionID,
		Instruction:         instruction,
		ModelProvider:       modelProvider,
		ModelID:             modelID,
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs:       nowMs,
		UpdatedUnixMs:       nowMs,
	}

	if p.store != nil {
		if err := p.store.CreateSession(ctx, rec); err != nil {
			if hSess != nil {
				_ = hSess.Close(ctx)
			}
			return nil, mapDomainError(err)
		}
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:           rec,
		Harness:           hSess,
		Store:             p.store,
		Approvals:         p.approvals,
		NoticeBus:         p.noticeBus,
		DaemonEpoch:       p.daemonEpoch,
		HeartbeatInterval: p.heartbeatInterval,
		SubscriberBufSize: p.subscriberBufSize,
	})

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = actor.Close(ctx)
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	p.actors[sessionID] = actor
	p.mu.Unlock()

	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  sessionID,
			Action:     "created",
			Title:      title,
			TurnStatus: rec.TurnStatus,
			LatestSeq:  rec.LatestSeq,
		})
	}

	return &corev1.CreateSessionResponse{Session: rec.ToSummary()}, nil
}

// ListSessions lists persisted sessions.
func (p *DaemonCorePool) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if p.store == nil {
		return &corev1.ListSessionsResponse{}, nil
	}
	var wsRoot string
	var limit, offset uint32
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		limit = req.GetLimit()
		offset = req.GetOffset()
	}
	recs, total, err := p.store.ListSessions(ctx, wsRoot, limit, offset)
	if err != nil {
		return nil, mapDomainError(err)
	}
	summaries := make([]*corev1.SessionSummary, 0, len(recs))
	for _, r := range recs {
		summaries = append(summaries, r.ToSummary())
	}
	return &corev1.ListSessionsResponse{
		Sessions: summaries,
		Total:    total,
	}, nil
}

// GetSessionSnapshot returns consistent persisted session state, pending approvals,
// and recent sequenced frames.
func (p *DaemonCorePool) GetSessionSnapshot(ctx context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	snap, err := p.store.GetSnapshotData(ctx, req.GetSessionId(), req.GetRecentEventLimit())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if snap == nil || snap.Session == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", req.GetSessionId())
	}

	msgs := make([]*corev1.StoredMessage, 0, len(snap.Messages))
	for _, m := range snap.Messages {
		msgs = append(msgs, m.ToProto())
	}
	approvals := make([]*corev1.PendingApproval, 0, len(snap.PendingApprovals))
	for _, a := range snap.PendingApprovals {
		approvals = append(approvals, a.ToPendingProto())
	}
	recent := make([]*corev1.SessionServerFrame, 0, len(snap.RecentEvents))
	for _, ev := range snap.RecentEvents {
		if f := storedEventToFrame(ev); f != nil {
			recent = append(recent, f)
		}
	}

	return &corev1.GetSessionSnapshotResponse{
		Session:          snap.Session.ToSummary(),
		LatestSeq:        snap.LatestSeq,
		Messages:         msgs,
		PendingApprovals: approvals,
		RecentEvents:     recent,
	}, nil
}

// DeleteSession validates worktree dirtiness, tears down SessionActor and HarnessSession,
// cascade-kills TASK_SCOPE_SESSION background PTYs (without touching TASK_SCOPE_WORKSPACE),
// optionally removes the worktree, deletes the SQLite session row, and broadcasts a notice.
func (p *DaemonCorePool) DeleteSession(ctx context.Context, req *corev1.DeleteSessionRequest) (*corev1.DeleteSessionResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := req.GetSessionId()

	var rec *contracts.SessionRecord
	if p.store != nil {
		var err error
		rec, err = p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
	}

	// Pre-flight dirty worktree check before tearing down session resources.
	if req.GetCleanupWorktree() && rec != nil && rec.WorktreePath != "" && p.workspace != nil {
		dirty, err := p.workspace.IsDirty(ctx, rec.WorktreePath)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if dirty && !req.GetForceDirtyWorktree() {
			return nil, status.Errorf(codes.FailedPrecondition, "worktree %q has uncommitted changes; pass force_dirty_worktree=true to force removal", rec.WorktreePath)
		}
	}

	// 1. Detach and close SessionActor + HarnessSession.
	p.mu.Lock()
	actor := p.actors[sessionID]
	delete(p.actors, sessionID)
	p.mu.Unlock()

	if actor != nil {
		_ = actor.Close(ctx)
	}
	if p.approvals != nil {
		p.approvals.ClearSession(sessionID)
	}

	// 2. Cascade-kill TASK_SCOPE_SESSION background tasks (-pgid / Job Object).
	// TASK_SCOPE_WORKSPACE user terminals remain untouched.
	var killedTasks uint32
	if p.background != nil {
		n, err := p.background.KillBySession(sessionID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "kill session background tasks: %v", err)
		}
		killedTasks = n
	}

	// 3. Remove worktree if requested.
	worktreeRemoved := false
	if req.GetCleanupWorktree() && rec != nil && rec.WorktreePath != "" && p.workspace != nil {
		if err := p.workspace.RemoveWorktree(ctx, rec.WorkspaceRoot, rec.WorktreePath, req.GetForceDirtyWorktree()); err != nil {
			return nil, mapDomainError(err)
		}
		worktreeRemoved = true
	}

	// 4. Delete persisted session row.
	if p.store != nil {
		if err := p.store.DeleteSession(ctx, sessionID); err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 5. Notify subscribers.
	if p.noticeBus != nil {
		title := ""
		if rec != nil {
			title = rec.Title
		}
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId: sessionID,
			Action:    "deleted",
			Title:     title,
		})
	}

	return &corev1.DeleteSessionResponse{
		Deleted:         true,
		WorktreeRemoved: worktreeRemoved,
		KilledTaskCount: killedTasks,
	}, nil
}

// WatchSession attaches to an existing or lazily restored SessionActor.
func (p *DaemonCorePool) WatchSession(req *corev1.WatchSessionRequest, stream corev1.SessionService_WatchSessionServer) error {
	if req == nil || req.GetSessionId() == "" {
		return status.Error(codes.InvalidArgument, "session_id is required")
	}
	actor, err := p.getOrRestoreActor(stream.Context(), req.GetSessionId())
	if err != nil {
		return err
	}
	return actor.WatchSession(req.GetAfterSeq(), stream)
}

// SendSessionCommand routes a command into the target session's serial actor mailbox.
func (p *DaemonCorePool) SendSessionCommand(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	actor, err := p.getOrRestoreActor(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	return actor.SendCommand(ctx, req, ExtractClientIdentity(ctx))
}

// ListCommandsForSession returns available slash commands filtered by the target session's capabilities.
func (p *DaemonCorePool) ListCommandsForSession(ctx context.Context, sessionID string) ([]*corev1.SlashCommandInfo, error) {
	if sessionID == "" {
		return ListSlashCommandsForCapabilities(&corev1.HarnessCapabilities{SupportsCheckpointUndo: true}), nil
	}
	if p.store != nil {
		rec, err := p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		return ListSlashCommandsForCapabilities(rec.HarnessCapabilities), nil
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	return ListSlashCommandsForCapabilities(actor.capabilities()), nil
}

func (p *DaemonCorePool) getOrRestoreActor(ctx context.Context, sessionID string) (*SessionActor, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if actor, ok := p.actors[sessionID]; ok {
		p.mu.RUnlock()
		return actor, nil
	}
	p.mu.RUnlock()

	if p.store == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	var hSess contracts.HarnessSession
	if p.harnesses != nil {
		var pluginTools []contracts.PluginToolSpec
		pluginRT := p.pluginRuntime()
		if pluginRT != nil {
			pluginTools, _ = pluginRT.ListAITools(ctx, rec.WorkspaceRoot)
		}
		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:         rec.SessionID,
			WorkspaceRoot:     rec.WorkspaceRoot,
			EffectiveCWD:      rec.EffectiveCWD,
			HarnessKind:       rec.HarnessKind,
			ExternalSessionID: rec.ExternalSessionID,
			ModelProvider:     rec.ModelProvider,
			ModelID:           rec.ModelID,
			Instruction:       rec.Instruction,
			PluginTools:       pluginTools,
			PluginRuntime:     pluginRT,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
		if rec.HarnessCapabilities == nil {
			rec.HarnessCapabilities = hSess.Capabilities()
		}
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		if hSess != nil {
			_ = hSess.Close(ctx)
		}
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if existing, ok := p.actors[sessionID]; ok {
		p.mu.Unlock()
		if hSess != nil {
			_ = hSess.Close(ctx)
		}
		return existing, nil
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:           rec,
		Harness:           hSess,
		Store:             p.store,
		Approvals:         p.approvals,
		NoticeBus:         p.noticeBus,
		DaemonEpoch:       p.daemonEpoch,
		HeartbeatInterval: p.heartbeatInterval,
		SubscriberBufSize: p.subscriberBufSize,
	})
	p.actors[sessionID] = actor
	p.mu.Unlock()
	return actor, nil
}
