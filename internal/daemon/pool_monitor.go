package daemon

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出任务管理器只读会话池统计接口（design/0101）
// ==============================

var _ contracts.SessionPoolRuntimeInspector = (*DaemonCorePool)(nil)

const unarchivedTopLevelCountTTL = 5 * time.Second

// SnapshotRuntimePoolStats 实现 [contracts.SessionPoolRuntimeInspector]，
// 锁外导出当前活跃 [SessionActor] 只读元数据、独占外部子进程句柄、订阅流数与休眠顶层会话基数（design/0101）。
//
// 休眠顶层会话数使用 5 秒短缓存查询未归档顶层总会话数，并仅减去同口径（未归档且非派生子会话）的活跃 Actor 数，
// 且显式钳位 >= 0，避免高频打压 SQLite 单写连接或活跃 SubSession 导致 uint32 无符号下溢。
func (p *DaemonCorePool) SnapshotRuntimePoolStats(ctx context.Context) contracts.SessionPoolRuntimeStats {
	if p == nil {
		return contracts.SessionPoolRuntimeStats{}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	activeInfos := make([]contracts.ActiveSessionRuntimeInfo, 0, len(actors))
	var (
		activeTurns              uint32
		watchStreams             uint32
		activeUnarchivedTopLevel uint32
		estimatedGoroutines      uint32
	)
	for _, a := range actors {
		info := a.runtimeMonitorInfo(ctx)
		activeInfos = append(activeInfos, info)
		if info.HasActiveTurn {
			activeTurns++
		}
		watchStreams += info.WatchStreamCount
		if !info.Archived && !info.IsSubSession {
			activeUnarchivedTopLevel++
		}
		// 每个活跃 SessionActor 持有 1 条主循环协程 + WatchSession 订阅流协程 + 可选后台投递协程。
		estimatedGoroutines++
		estimatedGoroutines += info.WatchStreamCount
		if info.HasActiveDelivery {
			estimatedGoroutines++
		}
	}

	sort.Slice(activeInfos, func(i, j int) bool {
		if activeInfos[i].LastActiveUnixMs != activeInfos[j].LastActiveUnixMs {
			return activeInfos[i].LastActiveUnixMs > activeInfos[j].LastActiveUnixMs
		}
		return activeInfos[i].SessionID < activeInfos[j].SessionID
	})

	totalUnarchived := p.cachedUnarchivedTopLevelCount(ctx)
	var dormant uint32
	if totalUnarchived > activeUnarchivedTopLevel {
		dormant = totalUnarchived - activeUnarchivedTopLevel
	}

	return contracts.SessionPoolRuntimeStats{
		ActiveActors:               activeInfos,
		ActiveTurnCount:            activeTurns,
		WatchStreamCount:           watchStreams,
		DormantTopLevelSessions:    dormant,
		EstimatedSessionGoroutines: estimatedGoroutines,
	}
}

// ==============================
// 私有缓存维护与 Actor 运行时信息提取辅助
// ==============================

func (p *DaemonCorePool) invalidateUnarchivedTopLevelCount() {
	if p == nil {
		return
	}
	p.unarchivedCountMu.Lock()
	p.unarchivedCountValid = false
	p.unarchivedCountMu.Unlock()
}

func (p *DaemonCorePool) cachedUnarchivedTopLevelCount(ctx context.Context) uint32 {
	if p == nil || p.store == nil {
		return 0
	}
	now := time.Now()
	p.unarchivedCountMu.Lock()
	if p.unarchivedCountValid && now.Sub(p.unarchivedCountAt) < unarchivedTopLevelCountTTL {
		cached := p.unarchivedCount
		p.unarchivedCountMu.Unlock()
		return cached
	}
	p.unarchivedCountMu.Unlock()

	var (
		total uint32
		err   error
	)
	if counter, ok := p.store.(contracts.UnarchivedTopLevelSessionCounter); ok {
		total, err = counter.CountUnarchivedTopLevelSessions(ctx)
	} else {
		_, total, err = p.store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{Limit: 1})
	}
	if err != nil {
		// 查询失败时回退保留最近一次有效缓存值（若从未成功则回退 0），避免瞬时取消污染观测视图。
		p.unarchivedCountMu.Lock()
		fallback := p.unarchivedCount
		p.unarchivedCountMu.Unlock()
		return fallback
	}

	p.unarchivedCountMu.Lock()
	p.unarchivedCount = total
	p.unarchivedCountValid = true
	p.unarchivedCountAt = time.Now()
	p.unarchivedCountMu.Unlock()
	return total
}

func (a *SessionActor) runtimeMonitorInfo(ctx context.Context) contracts.ActiveSessionRuntimeInfo {
	a.metaMu.RLock()
	title := a.titleMirror
	kind := a.harnessKindMirror
	providerID := a.providerIDMirror
	accountID := a.accountIDMirror
	modelID := a.modelIDMirror
	activeTurnID := a.activeTurnIDMirror
	runtimeState := a.runtimeStateMirror
	projectID := a.projectID
	workspaceRoot := a.workspaceRoot
	effectiveCWD := a.effectiveCWD
	archived := a.archivedMirror
	h := a.harness
	hasBgWorker := a.bgWorkerDone != nil
	a.metaMu.RUnlock()

	providerID = contracts.ResolveEffectiveProviderID(providerID, kind)
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED && providerID != "" {
		kind = contracts.HarnessKindForProviderID(providerID)
	}

	var exclusivePID, exclusivePGID int
	if h != nil {
		if insp, ok := h.(contracts.RuntimeProcessInspector); ok {
			if pid, pgid, valid := insp.RuntimeProcessInfo(); valid && pid > 0 {
				exclusivePID = pid
				exclusivePGID = pgid
			}
		}
	}

	turnState := "idle"
	if runtimeState != nil && (runtimeState.GetWaitingForDecision() ||
		runtimeState.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION) {
		turnState = "waiting_approval"
	} else if activeTurnID != "" {
		turnState = "running"
	} else if runtimeState != nil && runtimeState.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
		turnState = "error"
	}

	var watchCount uint32
	if n := a.subscriberCount.Load(); n > 0 {
		watchCount = uint32(n)
	}

	isSub := a.subSessionDepth > 0 || strings.TrimSpace(a.parentSessionID) != ""
	accountLabel := a.resolveAccountLabel(ctx, providerID, accountID)
	projectLabel := a.resolveMonitorProjectLabel(ctx, projectID, workspaceRoot, effectiveCWD)

	return contracts.ActiveSessionRuntimeInfo{
		SessionID:         a.sessionID,
		Title:             strings.TrimSpace(title),
		ProjectLabel:      projectLabel,
		HarnessKind:       kind,
		ProviderID:        providerID,
		DisplayName:       harnessDisplayLabel(providerID, kind),
		AccountLabel:      accountLabel,
		ModelID:           strings.TrimSpace(modelID),
		TurnState:         turnState,
		IsSubSession:      isSub,
		ParentSessionID:   strings.TrimSpace(a.parentSessionID),
		Archived:          archived,
		LastActiveUnixMs:  a.lastActivityUnixMs.Load(),
		StartedUnixMs:     a.createdUnixMs,
		ExclusivePID:      exclusivePID,
		ExclusivePGID:     exclusivePGID,
		WatchStreamCount:  watchCount,
		HasActiveTurn:     activeTurnID != "",
		HasActiveDelivery: hasBgWorker,
	}
}

func (a *SessionActor) resolveMonitorProjectLabel(ctx context.Context, projectID, workspaceRoot, effectiveCWD string) string {
	pid := strings.TrimSpace(projectID)
	if pid != "" && a.projects != nil {
		if proj, err := a.projects.GetProject(ctx, pid); err == nil && proj != nil && proj.Project != nil {
			if name := strings.TrimSpace(proj.Project.DisplayName); name != "" {
				return name
			}
		}
	}
	dir := strings.TrimSpace(workspaceRoot)
	if dir == "" {
		dir = strings.TrimSpace(effectiveCWD)
	}
	if dir != "" {
		base := filepath.Base(filepath.Clean(dir))
		if base != "" && base != "." && base != string(filepath.Separator) {
			return base
		}
	}
	return pid
}

func harnessDisplayLabel(providerID string, kind corev1.HarnessKind) string {
	switch strings.ToLower(strings.TrimSpace(providerID)) {
	case "bamboo":
		return "Bamboo"
	case "claude-code", "claude":
		return "Claude Code"
	case "codex":
		return "Codex"
	case "pi":
		return "Pi Coding Agent"
	case "antigravity":
		return "Google Antigravity"
	}
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "Bamboo"
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "Claude Code"
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "Codex"
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "Pi Coding Agent"
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "Google Antigravity"
	}
	if trimmed := strings.TrimSpace(providerID); trimmed != "" {
		return trimmed
	}
	return "ACP"
}
