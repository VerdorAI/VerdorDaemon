package workspace

import (
	"context"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出工作区 Diff 回调事件与订阅绑定
// ==============================

// WorkspaceDiffChangeEvent 描述工作区文件或 Git 元数据的一次防抖合并变更批次，
// 供 [Manager.NotifyDiffChanged] 异步计算增量并经 CallbackService 推送文件级 Diff 回调（BUG 0127）。
type WorkspaceDiffChangeEvent struct {
	WorkspaceRoot  string   // 规范化后的工作区根路径
	ChangedPaths   []string // 本批次直接观测到变化的相对文件路径集合（去重、不含 .git/）
	ChangedDirs    []string // 本批次发生变化的相对目录集合
	GitChanged     bool     // 是否可能影响 Git 状态或 Diff
	GitMetaChanged bool     // 是否涉及 HEAD/分支/提交/合并或监听溢出等元信息变化
	Overflow       bool     // 路径数量超限或底层监听溢出标记
}

// SetDiffCallbackPublisher 注册用于判断活跃回调订阅与发布 [corev1.WorkspaceDiffChangedCallback] 的钩子。
// 传入 nil 停止发布；hasSubscribers 可为 nil（视为始终允许发布，便于单测）。
func (m *Manager) SetDiffCallbackPublisher(
	hasSubscribers func(workspaceRoot string) bool,
	publish func(*corev1.WorkspaceDiffChangedCallback),
) {
	if m == nil {
		return
	}
	m.diffCallbacks.mu.Lock()
	m.diffCallbacks.hasSubscribers = hasSubscribers
	m.diffCallbacks.publish = publish
	m.diffCallbacks.mu.Unlock()
}

// NotifyDiffChanged 将工作区文件或 Git 变化事件合并排队，异步计算单文件 Diff 增量并推送回调。
// 当未注册发布器、总线已关闭或当前无任何活跃 Diff 订阅端时直接短路返回，保持零额外开销。
func (m *Manager) NotifyDiffChanged(ev WorkspaceDiffChangeEvent) {
	if m == nil {
		return
	}
	rawRoot := strings.TrimSpace(ev.WorkspaceRoot)
	if rawRoot == "" {
		return
	}
	root := filepath.Clean(rawRoot)

	dc := &m.diffCallbacks
	dc.mu.Lock()
	if dc.closed || dc.publish == nil {
		dc.mu.Unlock()
		return
	}
	hasSubscribers := dc.hasSubscribers
	dc.mu.Unlock()

	if hasSubscribers != nil && !hasSubscribers(root) {
		return
	}

	dc.mu.Lock()
	if dc.closed || dc.publish == nil {
		dc.mu.Unlock()
		return
	}
	if dc.pending == nil {
		dc.pending = make(map[string]*WorkspaceDiffChangeEvent)
	}
	if dc.inFlight == nil {
		dc.inFlight = make(map[string]bool)
	}
	if existing, ok := dc.pending[root]; ok {
		mergeDiffChangeEvent(existing, ev)
	} else {
		copied := cloneDiffChangeEvent(root, ev)
		dc.pending[root] = copied
	}
	if dc.inFlight[root] {
		dc.mu.Unlock()
		return
	}
	dc.inFlight[root] = true
	baseCtx := dc.ensureCtxLocked()
	dc.wg.Add(1)
	dc.mu.Unlock()

	go func() {
		defer dc.wg.Done()
		m.drainDiffCallbacks(baseCtx, root)
	}()
}

// ==============================
// 私有异步合并协调器与增量 Diff 构帧
// ==============================

const (
	// maxCallbackChangedPaths 限制单批次保留的精确变更文件路径上限，超出时置 overflow。
	maxCallbackChangedPaths = 64
	// maxCallbackInlineDiffFiles 限制单帧回调内联计算 Unified Diff 的文件数上限，超出文件以 diff_omitted=true 通知按需拉取。
	maxCallbackInlineDiffFiles = 8
	// maxCallbackInlineDiffBytes 限制单帧回调中单文件内联 Unified Diff 的最大字节数（128 KiB）。
	maxCallbackInlineDiffBytes = 128 * 1024
	// maxCallbackFrameDiffBytes 限制单帧回调所有内联 Unified Diff 的总字节预算（256 KiB）。
	maxCallbackFrameDiffBytes = 256 * 1024
	// diffCallbackComputeTimeout 限制单次异步增量 Diff 构帧的最长执行时间。
	diffCallbackComputeTimeout = 6 * time.Second
)

type diffCallbackCoordinator struct {
	mu             sync.Mutex
	hasSubscribers func(workspaceRoot string) bool
	publish        func(*corev1.WorkspaceDiffChangedCallback)
	revisions      map[string]uint64
	lastStatus     map[string]*corev1.GetGitStatusResponse
	pending        map[string]*WorkspaceDiffChangeEvent
	inFlight       map[string]bool
	closed         bool
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
}

func (c *diffCallbackCoordinator) ensureCtxLocked() context.Context {
	if c.ctx == nil {
		c.ctx, c.cancel = context.WithCancel(context.Background())
	}
	return c.ctx
}

func (c *diffCallbackCoordinator) close() {
	c.mu.Lock()
	c.closed = true
	cancel := c.cancel
	c.pending = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
}

func (c *diffCallbackCoordinator) evictRoot(root string) {
	if root == "" {
		return
	}
	clean := filepath.Clean(root)
	c.mu.Lock()
	delete(c.lastStatus, clean)
	delete(c.pending, clean)
	c.mu.Unlock()
}

// seedBaselineStatus 在尚未记录基准快照时以首次权威 GitStatus 预置对比基线，
// 确保首次回调触发时也能捕获到相对于初始展示态的深层文件增删与修改差集。
func (c *diffCallbackCoordinator) seedBaselineStatus(root string, resp *corev1.GetGitStatusResponse) {
	if root == "" || resp == nil {
		return
	}
	clean := filepath.Clean(root)
	c.mu.Lock()
	if c.closed || c.publish == nil {
		c.mu.Unlock()
		return
	}
	if c.lastStatus[clean] != nil {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	cloned := cloneGitStatusResponse(resp)
	c.mu.Lock()
	if !c.closed && c.publish != nil && c.lastStatus[clean] == nil {
		if c.lastStatus == nil {
			c.lastStatus = make(map[string]*corev1.GetGitStatusResponse)
		}
		c.lastStatus[clean] = cloned
	}
	c.mu.Unlock()
}

func (m *Manager) drainDiffCallbacks(baseCtx context.Context, root string) {
	dc := &m.diffCallbacks
	for {
		dc.mu.Lock()
		if dc.closed {
			delete(dc.inFlight, root)
			dc.mu.Unlock()
			return
		}
		ev := dc.pending[root]
		if ev == nil {
			delete(dc.inFlight, root)
			dc.mu.Unlock()
			return
		}
		delete(dc.pending, root)
		hasSubscribers := dc.hasSubscribers
		publish := dc.publish
		prevStatus := dc.lastStatus[root]
		dc.mu.Unlock()

		if publish == nil || (hasSubscribers != nil && !hasSubscribers(root)) {
			continue
		}

		runCtx, cancel := context.WithTimeout(baseCtx, diffCallbackComputeTimeout)
		cb, nextStatus := m.buildDiffCallback(runCtx, root, ev, prevStatus)
		cancel()

		if nextStatus != nil {
			dc.mu.Lock()
			if !dc.closed {
				if dc.lastStatus == nil {
					dc.lastStatus = make(map[string]*corev1.GetGitStatusResponse)
				}
				dc.lastStatus[root] = cloneGitStatusResponse(nextStatus)
			}
			dc.mu.Unlock()
		}

		if cb == nil {
			continue
		}

		dc.mu.Lock()
		if dc.closed || dc.publish == nil {
			dc.mu.Unlock()
			return
		}
		if dc.revisions == nil {
			dc.revisions = make(map[string]uint64)
		}
		dc.revisions[root]++
		cb.Revision = dc.revisions[root]
		pub := dc.publish
		dc.mu.Unlock()

		pub(cb)
	}
}

type diffSlotKey struct {
	path   string
	staged bool
}

func (m *Manager) buildDiffCallback(
	ctx context.Context,
	root string,
	ev *WorkspaceDiffChangeEvent,
	prevStatus *corev1.GetGitStatusResponse,
) (*corev1.WorkspaceDiffChangedCallback, *corev1.GetGitStatusResponse) {
	nextStatus, err := m.gitStatusFresh(ctx, root)
	if err != nil || nextStatus == nil || !nextStatus.GetIsGitRepo() {
		return nil, nil
	}

	prevSlots := indexGitChangeSlots(prevStatus)
	nextSlots := indexGitChangeSlots(nextStatus)

	affectedSlots := make(map[diffSlotKey]struct{})
	changedPathSet := make(map[string]struct{})

	// 1. 纳入本批次 watcher / 显式写操作直接观测到的路径，确保同行数原地编辑不漏推。
	for _, rawPath := range ev.ChangedPaths {
		p := normalizeRelativeSlashPath(rawPath)
		if p == "" {
			continue
		}
		matchedAny := false
		for _, staged := range []bool{false, true} {
			slot := diffSlotKey{path: p, staged: staged}
			_, inPrev := prevSlots[slot]
			_, inNext := nextSlots[slot]
			if inPrev || inNext {
				affectedSlots[slot] = struct{}{}
				changedPathSet[p] = struct{}{}
				matchedAny = true
			}
		}
		// 若此前尚无基准快照且直接收到写操作/丢弃路径（现已干净），仍发射 removed 清理前端可能残留的旧缓存。
		if !matchedAny && prevStatus == nil {
			affectedSlots[diffSlotKey{path: p, staged: false}] = struct{}{}
			affectedSlots[diffSlotKey{path: p, staged: true}] = struct{}{}
			changedPathSet[p] = struct{}{}
		}
	}

	// 2. 对比前后权威 GitStatus 差集，补齐深层未展开子目录变化及暂存/提交/回退引发的增删改。
	if prevStatus != nil {
		for slot, nextChange := range nextSlots {
			prevChange, existed := prevSlots[slot]
			if !existed || !gitFileChangeEqual(prevChange, nextChange) {
				affectedSlots[slot] = struct{}{}
				changedPathSet[slot.path] = struct{}{}
			}
		}
		for slot := range prevSlots {
			if _, stillExists := nextSlots[slot]; !stillExists {
				affectedSlots[slot] = struct{}{}
				changedPathSet[slot.path] = struct{}{}
			}
		}
	}

	summaryChanged := prevStatus != nil && (prevStatus.GetBranch() != nextStatus.GetBranch() ||
		prevStatus.GetHeadCommit() != nextStatus.GetHeadCommit() ||
		prevStatus.GetAhead() != nextStatus.GetAhead() ||
		prevStatus.GetBehind() != nextStatus.GetBehind())
	gitMetaChanged := ev.GitMetaChanged || summaryChanged

	if len(affectedSlots) == 0 && !gitMetaChanged && !ev.Overflow {
		return nil, nextStatus
	}

	orderedSlots := make([]diffSlotKey, 0, len(affectedSlots))
	for slot := range affectedSlots {
		orderedSlots = append(orderedSlots, slot)
	}
	sort.Slice(orderedSlots, func(i, j int) bool {
		if orderedSlots[i].path != orderedSlots[j].path {
			return orderedSlots[i].path < orderedSlots[j].path
		}
		return !orderedSlots[i].staged && orderedSlots[j].staged
	})

	changedPaths := make([]string, 0, len(changedPathSet))
	for p := range changedPathSet {
		changedPaths = append(changedPaths, p)
	}
	sort.Strings(changedPaths)
	overflow := ev.Overflow
	if len(changedPaths) > maxCallbackChangedPaths {
		changedPaths = changedPaths[:maxCallbackChangedPaths]
		overflow = true
	}

	fileUpdates := make([]*corev1.WorkspaceDiffFileUpdate, 0, len(orderedSlots))
	inlineDiffCount := 0
	inlineBytesUsed := 0

	for _, slot := range orderedSlots {
		nextChange, stillDirty := nextSlots[slot]
		if !stillDirty {
			fileUpdates = append(fileUpdates, &corev1.WorkspaceDiffFileUpdate{
				RelativePath: slot.path,
				Staged:       slot.staged,
				Removed:      true,
			})
			continue
		}

		update := &corev1.WorkspaceDiffFileUpdate{
			RelativePath: slot.path,
			Staged:       slot.staged,
			Removed:      false,
			Change:       proto.Clone(nextChange).(*corev1.GitFileChange),
		}

		if inlineDiffCount < maxCallbackInlineDiffFiles && inlineBytesUsed < maxCallbackFrameDiffBytes {
			remainingBudget := maxCallbackFrameDiffBytes - inlineBytesUsed
			perFileCap := maxCallbackInlineDiffBytes
			if remainingBudget < perFileCap {
				perFileCap = remainingBudget
			}
			diffResp, diffErr := m.GetFileDiff(ctx, root, slot.path, slot.staged, 3, uint32(perFileCap))
			if diffErr == nil && diffResp != nil {
				diffBytes := len(diffResp.GetUnifiedDiff())
				if diffBytes <= remainingBudget {
					update.Diff = diffResp
					inlineDiffCount++
					inlineBytesUsed += diffBytes
				} else {
					update.DiffOmitted = true
				}
			} else {
				update.DiffOmitted = true
			}
		} else {
			update.DiffOmitted = true
		}
		fileUpdates = append(fileUpdates, update)
	}

	cb := &corev1.WorkspaceDiffChangedCallback{
		WorkspaceRoot:  root,
		GitMetaChanged: gitMetaChanged,
		ChangedPaths:   changedPaths,
		FileUpdates:    fileUpdates,
		Overflow:       overflow,
		Branch:         nextStatus.GetBranch(),
		HeadCommit:     nextStatus.GetHeadCommit(),
		Ahead:          nextStatus.GetAhead(),
		Behind:         nextStatus.GetBehind(),
		HasGitSummary:  true,
	}
	return cb, nextStatus
}

func indexGitChangeSlots(status *corev1.GetGitStatusResponse) map[diffSlotKey]*corev1.GitFileChange {
	slots := make(map[diffSlotKey]*corev1.GitFileChange)
	if status == nil {
		return slots
	}
	for _, change := range status.GetChanges() {
		if change == nil {
			continue
		}
		p := normalizeRelativeSlashPath(change.GetPath())
		if p == "" {
			continue
		}
		hasStaged, hasUnstaged := gitChangeSlots(change)
		if hasStaged {
			slots[diffSlotKey{path: p, staged: true}] = change
		}
		if hasUnstaged {
			slots[diffSlotKey{path: p, staged: false}] = change
		}
	}
	return slots
}

// gitChangeSlots 将 GitFileChange.status 映射到与前端 splitGitChanges 一致的暂存/未暂存双槽位。
func gitChangeSlots(change *corev1.GitFileChange) (hasStaged, hasUnstaged bool) {
	st := change.GetStatus()
	switch st {
	case "??", "C", "U", "DD", "AU", "UD", "UA", "DU", "AA", "UU":
		return false, true
	}
	if len(st) == 2 && isPorcelainXYChar(st[0]) && isPorcelainXYChar(st[1]) && st != ".." {
		return st[0] != '.', st[1] != '.'
	}
	if change.GetStaged() {
		return true, false
	}
	return false, true
}

func isPorcelainXYChar(b byte) bool {
	switch b {
	case '.', 'M', 'A', 'D', 'R', 'C', 'T':
		return true
	default:
		return false
	}
}

func gitFileChangeEqual(a, b *corev1.GitFileChange) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.GetPath() == b.GetPath() &&
		a.GetStatus() == b.GetStatus() &&
		a.GetStaged() == b.GetStaged() &&
		a.GetOldPath() == b.GetOldPath() &&
		a.GetAdditions() == b.GetAdditions() &&
		a.GetDeletions() == b.GetDeletions() &&
		a.GetHasStats() == b.GetHasStats() &&
		a.GetIsBinary() == b.GetIsBinary() &&
		a.GetStagedAdditions() == b.GetStagedAdditions() &&
		a.GetStagedDeletions() == b.GetStagedDeletions() &&
		a.GetHasStagedStats() == b.GetHasStagedStats() &&
		a.GetStagedIsBinary() == b.GetStagedIsBinary()
}

func normalizeRelativeSlashPath(raw string) string {
	cleaned := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	cleaned = strings.TrimPrefix(cleaned, "./")
	cleaned = path.Clean(cleaned)
	if cleaned == "" || cleaned == "." || cleaned == "/" || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return ""
	}
	if cleaned == ".git" || strings.HasPrefix(cleaned, ".git/") {
		return ""
	}
	return cleaned
}

func cloneDiffChangeEvent(root string, ev WorkspaceDiffChangeEvent) *WorkspaceDiffChangeEvent {
	out := &WorkspaceDiffChangeEvent{
		WorkspaceRoot:  root,
		GitChanged:     ev.GitChanged,
		GitMetaChanged: ev.GitMetaChanged,
		Overflow:       ev.Overflow,
	}
	if len(ev.ChangedPaths) > 0 {
		out.ChangedPaths = make([]string, 0, len(ev.ChangedPaths))
		seen := make(map[string]struct{}, len(ev.ChangedPaths))
		for _, raw := range ev.ChangedPaths {
			p := normalizeRelativeSlashPath(raw)
			if p == "" {
				continue
			}
			if _, dup := seen[p]; dup {
				continue
			}
			seen[p] = struct{}{}
			if len(out.ChangedPaths) >= maxCallbackChangedPaths {
				out.Overflow = true
				break
			}
			out.ChangedPaths = append(out.ChangedPaths, p)
		}
	}
	if len(ev.ChangedDirs) > 0 {
		out.ChangedDirs = append([]string(nil), ev.ChangedDirs...)
	}
	return out
}

func mergeDiffChangeEvent(dst *WorkspaceDiffChangeEvent, src WorkspaceDiffChangeEvent) {
	dst.GitChanged = dst.GitChanged || src.GitChanged
	dst.GitMetaChanged = dst.GitMetaChanged || src.GitMetaChanged
	dst.Overflow = dst.Overflow || src.Overflow
	if len(src.ChangedPaths) == 0 {
		return
	}
	seen := make(map[string]struct{}, len(dst.ChangedPaths)+len(src.ChangedPaths))
	for _, p := range dst.ChangedPaths {
		seen[p] = struct{}{}
	}
	for _, raw := range src.ChangedPaths {
		p := normalizeRelativeSlashPath(raw)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; dup {
			continue
		}
		if len(dst.ChangedPaths) >= maxCallbackChangedPaths {
			dst.Overflow = true
			break
		}
		seen[p] = struct{}{}
		dst.ChangedPaths = append(dst.ChangedPaths, p)
	}
}
