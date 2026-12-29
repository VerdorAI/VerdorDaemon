package daemon

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 导出会话 Actor 编辑差异镜像同步方法（design/0098）
// ==============================

// SyncEditDiffTotals 并发安全地按单调时间戳刷新 Actor 内存镜像中的编辑差异汇总。
func (a *SessionActor) SyncEditDiffTotals(totals contracts.SessionEditDiffTotals) {
	if a == nil {
		return
	}
	a.metaMu.Lock()
	if totals.UpdatedUnixMs >= a.editDiffMirror.UpdatedUnixMs {
		a.editDiffMirror = totals
	}
	a.metaMu.Unlock()
}

// ==============================
// 私有 Actor 写工具预采样、重叠时间窗与核销辅助
// ==============================

const maxInFlightPreToolSampleBytes int64 = 8 << 20 // 单会话在途写工具内存预采样硬上限（8 MiB，design/0098 §5.1）

type trackedWriteToolCall struct {
	canonicalName string
	rawToolName   string
	toolKind      string
	paths         []string
	pathSet       map[string]struct{}
	preSamples    map[string][]byte // target.Key() -> 原始字节（nil 显式表示 Started 瞬间文件尚不存在）
	sampleBytes   int64
}

func (a *SessionActor) applyEditDiffTotalsToSessionLocked(totals contracts.SessionEditDiffTotals) {
	if a == nil {
		return
	}
	if totals.UpdatedUnixMs >= a.session.EditDiffUpdatedUnixMs {
		a.session.EditDiffAdditions = totals.Additions
		a.session.EditDiffDeletions = totals.Deletions
		a.session.EditDiffFiles = totals.FilesChanged
		a.session.EditDiffUpdatedUnixMs = totals.UpdatedUnixMs
	}
	a.SyncEditDiffTotals(totals)
}

func (a *SessionActor) hydrateSessionEditDiffFromMirrorLocked() {
	if a == nil {
		return
	}
	a.metaMu.RLock()
	mirror := a.editDiffMirror
	a.metaMu.RUnlock()
	if mirror.UpdatedUnixMs > a.session.EditDiffUpdatedUnixMs {
		a.session.EditDiffAdditions = mirror.Additions
		a.session.EditDiffDeletions = mirror.Deletions
		a.session.EditDiffFiles = mirror.FilesChanged
		a.session.EditDiffUpdatedUnixMs = mirror.UpdatedUnixMs
	}
}

func (a *SessionActor) beginEditDiffTurnTracking(ctx context.Context, nowMs int64) {
	if a == nil {
		return
	}
	a.pendingWriteToolCalls = make(map[string]*trackedWriteToolCall)
	a.erroredWriteToolCalls = make(map[string]bool)
	a.pendingWriteSampleBytes = 0
	a.turnEditTouchedMu.Lock()
	a.turnTouchedEditPaths = make(map[string]struct{})
	a.turnEditTouchedMu.Unlock()

	if a.editDiff == nil {
		return
	}
	if len(a.turnEditRepos) > 0 {
		a.editDiff.OnTurnEnded(a.sessionID, a.turnEditRepos, nowMs)
	}
	repos := ResolveSessionPhysicalRepoRoots(ctx, a.projects, a.session)
	a.turnEditStartMs = nowMs
	a.turnEditRepos = repos
	if len(repos) > 0 {
		a.editDiff.OnTurnRunning(a.sessionID, repos, nowMs)
	}
}

func (a *SessionActor) endEditDiffTurnTracking(endMs int64) {
	if a == nil {
		return
	}
	if a.editDiff != nil && len(a.turnEditRepos) > 0 {
		a.editDiff.OnTurnEnded(a.sessionID, a.turnEditRepos, endMs)
	}
	a.turnEditRepos = nil
	a.turnEditStartMs = 0
	a.pendingWriteToolCalls = nil
	a.erroredWriteToolCalls = nil
	a.pendingWriteSampleBytes = 0
	a.turnEditTouchedMu.Lock()
	a.turnTouchedEditPaths = nil
	a.turnEditTouchedMu.Unlock()
}

func (a *SessionActor) onEditDiffToolCallStarted(
	ctx context.Context,
	turnID string,
	slot string,
	rawToolName string,
	toolKind string,
	extraPaths []string,
	unwrapped nativetool.UnwrappedTool,
	nowMs int64,
	isLateBackfill bool,
) {
	if a == nil || a.editDiff == nil {
		return
	}
	isWrite := IsWriteFileToolCall(unwrapped.CanonicalName, rawToolName, toolKind)
	paths := ExtractWriteToolTargetPathsWithHint(unwrapped.CanonicalName, rawToolName, toolKind, unwrapped.UnwrappedArgs, "", extraPaths)
	if !isWrite && len(paths) == 0 {
		return
	}

	// BUG 0130 迟到回填分支：若 Completed 先到达且未报错，立刻补记写文件轨迹。
	if isLateBackfill {
		if len(paths) == 0 {
			return
		}
		if a.erroredWriteToolCalls != nil && a.erroredWriteToolCalls[slot] {
			return
		}
		a.dispatchToolFileEdits(turnID, paths, nil, nowMs)
		return
	}

	if a.pendingWriteToolCalls == nil {
		a.pendingWriteToolCalls = make(map[string]*trackedWriteToolCall)
	}
	entry := a.pendingWriteToolCalls[slot]
	if entry == nil {
		entry = &trackedWriteToolCall{
			canonicalName: unwrapped.CanonicalName,
			rawToolName:   rawToolName,
			toolKind:      toolKind,
			pathSet:       make(map[string]struct{}, len(paths)),
		}
		a.pendingWriteToolCalls[slot] = entry
	} else {
		if unwrapped.CanonicalName != "" {
			entry.canonicalName = unwrapped.CanonicalName
		}
		if rawToolName != "" {
			entry.rawToolName = rawToolName
		}
		if toolKind != "" {
			entry.toolKind = toolKind
		}
	}

	if len(paths) == 0 {
		return
	}

	needPreSample := a.rollback == nil || !a.rollback.Capabilities().SupportsFiles
	for _, p := range paths {
		if _, dup := entry.pathSet[p]; dup {
			continue
		}
		entry.pathSet[p] = struct{}{}
		entry.paths = append(entry.paths, p)

		if !needPreSample {
			continue
		}
		tg, ok := ResolveSessionPhysicalEditTarget(ctx, a.projects, a.session, a.currentProjectionDir(), p)
		if !ok {
			continue
		}
		if entry.preSamples == nil {
			entry.preSamples = make(map[string][]byte)
		}
		key := tg.Key()
		if _, sampled := entry.preSamples[key]; sampled {
			continue
		}
		remaining := maxInFlightPreToolSampleBytes - a.pendingWriteSampleBytes
		data, exists, okSample := sampleFileBytesBounded(tg.RepoRoot, tg.RelPath, workspace.DefaultEditDiffMaxFileBytes, remaining)
		if !exists {
			entry.preSamples[key] = nil
		} else if okSample {
			entry.preSamples[key] = data
			entry.sampleBytes += int64(len(data))
			a.pendingWriteSampleBytes += int64(len(data))
		}
	}
}

func (a *SessionActor) onEditDiffToolCallCompleted(
	_ context.Context,
	turnID string,
	slot string,
	rawToolName string,
	toolKind string,
	extraPaths []string,
	unwrapped nativetool.UnwrappedTool,
	rawOutput string,
	isError bool,
	nowMs int64,
) {
	if a == nil || a.editDiff == nil {
		return
	}
	var entry *trackedWriteToolCall
	if a.pendingWriteToolCalls != nil {
		entry = a.pendingWriteToolCalls[slot]
		delete(a.pendingWriteToolCalls, slot)
	}
	if entry != nil {
		a.pendingWriteSampleBytes -= entry.sampleBytes
		if a.pendingWriteSampleBytes < 0 {
			a.pendingWriteSampleBytes = 0
		}
	}

	if isError {
		if a.erroredWriteToolCalls == nil {
			a.erroredWriteToolCalls = make(map[string]bool)
		}
		a.erroredWriteToolCalls[slot] = true
		return
	}

	var (
		allPaths   []string
		seen       = make(map[string]struct{}, 4)
		preSamples map[string][]byte
	)
	add := func(p string) {
		if p == "" {
			return
		}
		if _, dup := seen[p]; dup {
			return
		}
		seen[p] = struct{}{}
		allPaths = append(allPaths, p)
	}
	canonForExtract := unwrapped.CanonicalName
	rawForExtract := rawToolName
	kindForExtract := toolKind
	if entry != nil {
		for _, p := range entry.paths {
			add(p)
		}
		preSamples = entry.preSamples
		if canonForExtract == "" {
			canonForExtract = entry.canonicalName
		}
		if rawForExtract == "" {
			rawForExtract = entry.rawToolName
		}
		if kindForExtract == "" {
			kindForExtract = entry.toolKind
		}
	}
	for _, p := range ExtractWriteToolTargetPathsWithHint(canonForExtract, rawForExtract, kindForExtract, unwrapped.UnwrappedArgs, rawOutput, extraPaths) {
		add(p)
	}
	if len(allPaths) == 0 {
		if a.editDiff.HasActiveSession(a.sessionID) && mayMutateWorkspaceTool(canonForExtract, rawForExtract, kindForExtract, unwrapped.ReadOnly) {
			a.editDiff.ScheduleReconcileSession(a.sessionID, editDiffToolDebounceDelay)
		}
		return
	}
	a.dispatchToolFileEdits(turnID, allPaths, preSamples, nowMs)
}

func mayMutateWorkspaceTool(canonicalName, rawToolName, toolKind string, unwrappedReadOnly bool) bool {
	if unwrappedReadOnly {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(toolKind)) {
	case "read", "search", "think", "fetch":
		return false
	case "execute", "edit", "delete", "move":
		return true
	}
	checkHumanReadOnlyPrefix := func(raw string) bool {
		fields := strings.Fields(strings.ToLower(strings.TrimSpace(raw)))
		if len(fields) < 2 {
			return false
		}
		switch strings.Trim(fields[0], ":,.") {
		case "read", "reading", "view", "viewing", "search", "searching",
			"grep", "grepping", "glob", "globbing", "list", "listing",
			"find", "finding", "fetch", "fetching", "ask", "asking",
			"think", "thinking", "inspect", "inspecting", "check", "checking":
			return true
		}
		return false
	}
	if checkHumanReadOnlyPrefix(rawToolName) || checkHumanReadOnlyPrefix(canonicalName) {
		return false
	}
	checkName := func(raw string) (known bool, mutates bool) {
		tok := normalizeWriteToolToken(raw)
		if tok == "" {
			return false, false
		}
		compact := strings.NewReplacer("_", "", "-", "").Replace(tok)
		switch compact {
		case "read", "readfile", "viewfile", "viewfileoutline", "viewcodeitem", "notebookread",
			"listdir", "listdirectory", "listfiles", "ls", "find", "findbyname", "findsymbol",
			"glob", "grep", "grepsearch", "search", "ripgrep", "codebasesearch", "filesearch",
			"toolsearch", "getdiagnostics", "getsymbolsoverview", "websearch", "searchweb",
			"webfetch", "fetch", "readurlcontent",
			"updatesteps", "updateplan", "todowrite", "taskcreate", "taskupdate", "tasklist", "taskget",
			"task", "agent", "invokesubagent", "definesubagent", "managesubagents",
			"enterplanmode", "exitplanmode",
			"askquestion", "askuser", "askuserquestion", "sendmessage", "managetask",
			"schedule", "listresources", "readresource":
			return true, false
		case "bash", "sh", "zsh", "shell", "runcommand", "runshellcommand", "executecommand",
			"exec", "execute", "terminal", "command", "commandexecution":
			return true, true
		}
		return false, false
	}
	if known, mut := checkName(canonicalName); known {
		return mut
	}
	if known, mut := checkName(rawToolName); known {
		return mut
	}
	return true
}

func (a *SessionActor) dispatchToolFileEdits(turnID string, rawPaths []string, preSamples map[string][]byte, nowMs int64) {
	if a == nil || a.editDiff == nil || len(rawPaths) == 0 {
		return
	}
	sessCopy := a.session
	projDir := a.currentProjectionDir()
	pm := a.projects
	tracker := a.editDiff
	pathsCopy := append([]string(nil), rawPaths...)

	a.turnEditWG.Add(1)
	go func() {
		defer a.turnEditWG.Done()
		callCtx, cancel := context.WithTimeout(context.Background(), editDiffReconcileTimeout)
		defer cancel()

		targets := make([]ResolvedEditTarget, 0, len(pathsCopy))
		seen := make(map[string]struct{}, len(pathsCopy))
		for _, raw := range pathsCopy {
			tg, ok := ResolveSessionPhysicalEditTarget(callCtx, pm, sessCopy, projDir, raw)
			if !ok {
				continue
			}
			key := tg.Key()
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			targets = append(targets, tg)
		}
		if len(targets) == 0 {
			return
		}

		a.turnEditTouchedMu.Lock()
		if a.turnTouchedEditPaths == nil {
			a.turnTouchedEditPaths = make(map[string]struct{}, len(targets))
		}
		for _, tg := range targets {
			a.turnTouchedEditPaths[tg.Key()] = struct{}{}
		}
		a.turnEditTouchedMu.Unlock()

		if err := tracker.RecordToolFileEdits(callCtx, ToolFileEditsInput{
			SessionID:    sessCopy.SessionID,
			TurnID:       turnID,
			Targets:      targets,
			PreSamples:   preSamples,
			EditedUnixMs: nowMs,
		}); err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("record tool file edits failed",
				"session_id", sessCopy.SessionID,
				"turn_id", turnID,
				"target_count", len(targets),
				"error", err,
			)
		}
	}()
}

func (a *SessionActor) snapshotTurnTouchedEditPaths() map[string]struct{} {
	a.turnEditTouchedMu.Lock()
	defer a.turnEditTouchedMu.Unlock()
	if len(a.turnTouchedEditPaths) == 0 {
		return nil
	}
	cp := make(map[string]struct{}, len(a.turnTouchedEditPaths))
	for k := range a.turnTouchedEditPaths {
		cp[k] = struct{}{}
	}
	return cp
}

func (a *SessionActor) reconcileEditDiffInActor(ctx context.Context) *corev1.SessionEditDiffSummary {
	if a == nil {
		return nil
	}
	if a.editDiff == nil {
		a.hydrateSessionEditDiffFromMirrorLocked()
		return a.session.ToSummary().GetEditDiff()
	}
	totals, _, err := a.editDiff.ReconcileSessionNow(ctx, a.sessionID)
	if err == nil {
		a.applyEditDiffTotalsToSessionLocked(totals)
	} else {
		a.hydrateSessionEditDiffFromMirrorLocked()
	}
	return a.session.ToSummary().GetEditDiff()
}

// sampleFileBytesBounded 仅在内存中通过 os.OpenRoot 只读采样目标常规文件，严禁写入 .git/objects。
func sampleFileBytesBounded(repoRoot, relPath string, maxFileBytes, remainingBudget int64) (data []byte, exists bool, sampled bool) {
	if remainingBudget <= 0 {
		return nil, true, false
	}
	fsRoot, err := os.OpenRoot(repoRoot)
	if err != nil {
		return nil, false, false
	}
	defer func() { _ = fsRoot.Close() }()

	info, err := fsRoot.Lstat(relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, true
		}
		return nil, false, false
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, true, false
	}
	limit := maxFileBytes
	if remainingBudget < limit {
		limit = remainingBudget
	}
	if info.Size() > limit {
		return nil, true, false
	}
	f, err := fsRoot.Open(relPath)
	if err != nil {
		return nil, false, false
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, true, false
	}
	return raw, true, true
}
