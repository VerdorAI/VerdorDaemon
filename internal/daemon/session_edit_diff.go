package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"github.com/fsnotify/fsnotify"
)

// ==============================
// 导出会话级已编辑内容差异追踪协调器（design/0098 §5）
// ==============================

const (
	editDiffToolDebounceDelay     = 80 * time.Millisecond
	editDiffToolMaxWait           = 160 * time.Millisecond
	editDiffWatcherDebounceDelay  = 250 * time.Millisecond
	editDiffFallbackPollInterval  = 15 * time.Second
	editDiffMaxWatchedActiveRepos = 64
	editDiffReconcileTimeout      = 5 * time.Second
	editDiffStartupConcurrency    = 2
	editDiffGitCacheTTL           = 30 * time.Second
)

// SessionEditDiffTrackerConfig 配置 [SessionEditDiffTracker] 的依赖与调度参数。
type SessionEditDiffTrackerConfig struct {
	Store           contracts.Store                                                // 基础存储（用于类型断言 SessionEditDiffStore 及回查检查点/会话汇总）
	NoticeBus       *NoticeBus                                                     // 全局通知总线，用于广播 edit_diff_changed 轻通知
	OnTotalsChanged func(sessionID string, totals contracts.SessionEditDiffTotals) // 汇总变化后的可选内存同步回调（严禁在持 tracker.mu 时触发）
	PollInterval    time.Duration                                                  // 可选覆盖 15s Lstat 兜底巡检间隔（<=0 使用默认 15s）
}

// ToolFileEditsInput 封装单次写文件工具成功完成后的登记参数。
type ToolFileEditsInput struct {
	SessionID    string               // 所属受管会话 ID
	TurnID       string               // 所属回合 ID
	Targets      []ResolvedEditTarget // 已解析的物理 Git 文件目标
	PreSamples   map[string][]byte    // 无 preTurnSnap 时在 Started 阶段内存预采样的原始字节（key=target.Key()，nil 字节表示文件原先不存在）
	EditedUnixMs int64                // 编辑完成毫秒时间戳
}

// TurnSettledFileChangesInput 封装回合结算时由双树检查点产出的权威变更对账输入。
type TurnSettledFileChangesInput struct {
	SessionID        string                          // 所属受管会话 ID
	TurnID           string                          // 刚结束的回合 ID
	TurnStartMs      int64                           // 回合启动毫秒时间戳（用于兄弟会话重叠时间窗判定）
	TurnEndMs        int64                           // 回合结算毫秒时间戳
	Changes          []contracts.TurnMountFileChange // 回合双树逐文件变更明细（maxCheckpoints==0 时为空）
	ToolTouchedPaths map[string]struct{}             // 本会话该轮由实时写工具明确触碰的路径键集（repoRoot + "\x00" + relPath）
}

// SessionEditDiffTracker 协调会话级已编辑内容追踪、按需预脏防 GC 钉扎、双层活跃仓守望与净增量核销（design/0098）。
//
// 严格锁序不变量：
//   - mu 仅保护防抖 Timer、单飞状态、重叠回合时间窗表、活跃仓 fsnotify 句柄表与短 TTL 缓存；
//   - 持有 mu 期间严禁执行 SQLite I/O、派生 Git 子进程、调用 NoticeBus 或获取 DaemonCorePool.mu。
type SessionEditDiffTracker struct {
	store           contracts.Store
	editStore       contracts.SessionEditDiffStore
	noticeBus       *NoticeBus
	onTotalsChanged func(sessionID string, totals contracts.SessionEditDiffTotals)
	pollInterval    time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu                   sync.Mutex
	closed               bool
	sessionTimers        map[string]*time.Timer
	sessionFirstQueued   map[string]time.Time
	sessionLastTriggered map[string]time.Time
	repoTimers           map[string]*time.Timer
	inFlightSessions     map[string]bool
	requeueSessions      map[string]bool
	inFlightRepos        map[string]bool
	requeueRepos         map[string]bool
	repoGitCache         map[string]repoGitLayoutCacheEntry
	turnWindows          map[string]map[string]*peerTurnWindow // repoRoot -> sessionID -> window
	fsw                  *fsnotify.Watcher
	fswStarted           bool
	activeRepoSet        map[string]struct{} // 所有存在活跃编辑追踪记录的物理仓库集合（O(1) 无锁 I/O 快筛）
	activeSessionSet     map[string]struct{} // 所有存在活跃编辑追踪记录的会话集合（O(1) 纯内存快筛）
	watchedRepos         map[string]*watchedActiveRepo
	watcherDirToRepo    map[string]string
	lstatFingerprints   map[string]string
	pollRunning         bool
	pollStopCh          chan struct{}
}

// NewSessionEditDiffTracker 构造会话级已编辑内容差异追踪协调器；若 store 未实现 [contracts.SessionEditDiffStore] 则返回 nil。
func NewSessionEditDiffTracker(cfg SessionEditDiffTrackerConfig) *SessionEditDiffTracker {
	if cfg.Store == nil {
		return nil
	}
	editStore, ok := cfg.Store.(contracts.SessionEditDiffStore)
	if !ok || editStore == nil {
		return nil
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = editDiffFallbackPollInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &SessionEditDiffTracker{
		store:             cfg.Store,
		editStore:         editStore,
		noticeBus:         cfg.NoticeBus,
		onTotalsChanged:   cfg.OnTotalsChanged,
		pollInterval:      pollInterval,
		ctx:               ctx,
		cancel:            cancel,
		sessionTimers:        make(map[string]*time.Timer),
		sessionFirstQueued:   make(map[string]time.Time),
		sessionLastTriggered: make(map[string]time.Time),
		repoTimers:           make(map[string]*time.Timer),
		inFlightSessions:     make(map[string]bool),
		requeueSessions:      make(map[string]bool),
		inFlightRepos:        make(map[string]bool),
		requeueRepos:         make(map[string]bool),
		repoGitCache:         make(map[string]repoGitLayoutCacheEntry),
		turnWindows:          make(map[string]map[string]*peerTurnWindow),
		activeRepoSet:        make(map[string]struct{}),
		activeSessionSet:     make(map[string]struct{}),
		watchedRepos:         make(map[string]*watchedActiveRepo),
		watcherDirToRepo:   make(map[string]string),
		lstatFingerprints:  make(map[string]string),
	}
}

// Close 停止全部防抖定时器、15s 兜底巡检协程与单实例 fsnotify 守望器，并等待后台在途核销收口。
func (t *SessionEditDiffTracker) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	for sid, tm := range t.sessionTimers {
		tm.Stop()
		delete(t.sessionTimers, sid)
	}
	clear(t.sessionFirstQueued)
	clear(t.sessionLastTriggered)
	for repo, tm := range t.repoTimers {
		tm.Stop()
		delete(t.repoTimers, repo)
	}
	fsw := t.fsw
	t.fsw = nil
	pollStop := t.pollStopCh
	t.pollStopCh = nil
	t.pollRunning = false
	t.activeRepoSet = make(map[string]struct{})
	t.activeSessionSet = make(map[string]struct{})
	t.watchedRepos = make(map[string]*watchedActiveRepo)
	t.watcherDirToRepo = make(map[string]string)
	t.mu.Unlock()

	t.cancel()
	if pollStop != nil {
		close(pollStop)
	}
	if fsw != nil {
		_ = fsw.Close()
	}
	t.wg.Wait()
}

// StartStartupReconcile 在非 --ephemeral 常驻守护进程启动后低优错峰核验离线期间可能已提交的活跃仓库（并发度 <= 2）。
func (t *SessionEditDiffTracker) StartStartupReconcile(ctx context.Context) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()

	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		runCtx := t.ctx
		if ctx != nil {
			var cancel context.CancelFunc
			runCtx, cancel = context.WithCancel(t.ctx)
			defer cancel()
			go func() {
				select {
				case <-ctx.Done():
					cancel()
				case <-runCtx.Done():
				}
			}()
		}

		repos, err := t.editStore.ListReposWithActiveEditedFiles(runCtx)
		if err != nil || len(repos) == 0 {
			return
		}
		for _, repo := range repos {
			t.ensureActiveRepoWatched(runCtx, repo)
		}
		t.ensureFallbackPollRunning()

		sem := make(chan struct{}, editDiffStartupConcurrency)
		var swg sync.WaitGroup
		for _, repo := range repos {
			if runCtx.Err() != nil {
				break
			}
			r := repo
			swg.Add(1)
			go func() {
				defer swg.Done()
				select {
				case sem <- struct{}{}:
				case <-runCtx.Done():
					return
				}
				defer func() { <-sem }()
				_ = t.ReconcileRepoNow(runCtx, r)
			}()
		}
		swg.Wait()
	}()
}

// OnTurnRunning 登记指定会话在关联物理仓库集合上进入运行态，供并发重叠时间窗检测使用（design/0098 §5.1）。
func (t *SessionEditDiffTracker) OnTurnRunning(sessionID string, repoRoots []string, startMs int64) {
	if t == nil || strings.TrimSpace(sessionID) == "" || len(repoRoots) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, raw := range repoRoots {
		repo := normalizeRepoKeyFast(raw)
		if repo == "" {
			continue
		}
		peers := t.turnWindows[repo]
		if peers == nil {
			peers = make(map[string]*peerTurnWindow)
			t.turnWindows[repo] = peers
		}
		w := peers[sessionID]
		if w == nil {
			w = &peerTurnWindow{}
			peers[sessionID] = w
		}
		w.runningCount++
		if startMs > 0 {
			w.lastStartMs = startMs
		}
	}
}

// OnTurnEnded 登记指定会话在关联物理仓库集合上结束回合，并记录结束时间戳用于捕获「早半秒刚结束」重叠写盘窗。
func (t *SessionEditDiffTracker) OnTurnEnded(sessionID string, repoRoots []string, endMs int64) {
	if t == nil || strings.TrimSpace(sessionID) == "" || len(repoRoots) == 0 {
		return
	}
	if endMs <= 0 {
		endMs = time.Now().UnixMilli()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, raw := range repoRoots {
		repo := normalizeRepoKeyFast(raw)
		if repo == "" {
			continue
		}
		peers := t.turnWindows[repo]
		if peers == nil {
			peers = make(map[string]*peerTurnWindow)
			t.turnWindows[repo] = peers
		}
		w := peers[sessionID]
		if w == nil {
			w = &peerTurnWindow{}
			peers[sessionID] = w
		}
		if w.runningCount > 0 {
			w.runningCount--
		}
		if endMs > w.lastEndMs {
			w.lastEndMs = endMs
		}
	}
}

// HasOverlappingPeerTurn 判断在 [turnStartMs, now] 时间窗内是否存在其他会话在同物理仓库运行或刚刚结束。
func (t *SessionEditDiffTracker) HasOverlappingPeerTurn(sessionID, repoRoot string, turnStartMs int64) bool {
	if t == nil || strings.TrimSpace(repoRoot) == "" {
		return false
	}
	repo := normalizeRepoKeyFast(repoRoot)
	t.mu.Lock()
	defer t.mu.Unlock()
	peers := t.turnWindows[repo]
	for peerSID, w := range peers {
		if peerSID == sessionID || w == nil {
			continue
		}
		if w.runningCount > 0 {
			return true
		}
		if turnStartMs > 0 && w.lastEndMs >= turnStartMs {
			return true
		}
	}
	return false
}

// RecordToolFileEdits 在写文件工具成功完成后按 pre_turn -> pre_tool -> head_fallback 优先级锁定基线并落库，
// 随后排入 300ms 单会话防抖核销。
func (t *SessionEditDiffTracker) RecordToolFileEdits(ctx context.Context, in ToolFileEditsInput) error {
	if t == nil || strings.TrimSpace(in.SessionID) == "" || len(in.Targets) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	editedMs := in.EditedUnixMs
	if editedMs <= 0 {
		editedMs = time.Now().UnixMilli()
	}

	// 按物理仓库分组。
	byRepo := make(map[string][]ResolvedEditTarget)
	for _, target := range in.Targets {
		if target.RepoRoot == "" || target.RelPath == "" {
			continue
		}
		byRepo[target.RepoRoot] = append(byRepo[target.RepoRoot], target)
	}
	if len(byRepo) == 0 {
		return nil
	}

	// 若当前回合存在活跃工作区双树检查点，优先作为 pre_turn 精确基线源。
	preTurnMounts := t.loadPreTurnGitMounts(ctx, in.SessionID, in.TurnID)

	var (
		upserts      []contracts.SessionEditedFileUpsert
		touchedRepos []string
	)
	for repoRoot, targets := range byRepo {
		layout, ok := t.resolveGitLayoutCached(ctx, repoRoot)
		if !ok {
			continue
		}
		relPaths := make([]string, 0, len(targets))
		for _, tg := range targets {
			relPaths = append(relPaths, tg.RelPath)
		}
		headSHA, headBlobs, _ := workspace.LookupHeadBlobSHAs(ctx, layout.topLevel, relPaths)
		preMount := preTurnMounts[layout.topLevel]

		for _, tg := range targets {
			headBlobSHA := headBlobs[tg.RelPath]
			lastEditedSHA, _, _, _, _ := workspace.HashWorktreeFileBlob(layout.topLevel, tg.RelPath, workspace.DefaultEditDiffMaxFileBytes)
			var (
				baseSource  contracts.SessionEditedBaseSource
				baseBlobSHA string
			)

			switch {
			case preMount != nil && preMount.WorktreeTreeSHA != "" && preMount.GitCommonDir != "":
				baseSource = contracts.SessionEditedBaseSourcePreTurn
				baseBlobSHA, _ = workspace.LookupTreeBlobSHA(ctx, preMount.GitCommonDir, preMount.WorktreeTreeSHA, tg.RelPath)
			case in.PreSamples != nil && hasPreSampleKey(in.PreSamples, tg.Key()):
				baseSource = contracts.SessionEditedBaseSourcePreTool
				sample := in.PreSamples[tg.Key()]
				if sample != nil {
					preSHA := workspace.ComputeGitBlobSHA1(sample)
					if preSHA == lastEditedSHA && lastEditedSHA != "" && lastEditedSHA != headBlobSHA {
						// 无回合检查点且缓冲事件在落盘后到达时，预采样可能拍到写后态，安全降级回 HEAD 基线避免误核销。
						baseBlobSHA = headBlobSHA
						baseSource = contracts.SessionEditedBaseSourceHeadFallback
					} else if preSHA == headBlobSHA {
						baseBlobSHA = preSHA
					} else {
						// 仅确认写入完成且属预脏基线时才写入对象库，杜绝孤儿松散对象（design/0098 §5.1）。
						if written, wErr := workspace.WriteBlobObjectFromBytes(ctx, layout.topLevel, sample); wErr == nil && written != "" {
							baseBlobSHA = written
						} else {
							baseBlobSHA = headBlobSHA
							baseSource = contracts.SessionEditedBaseSourceHeadFallback
						}
					}
				}
			default:
				baseSource = contracts.SessionEditedBaseSourceHeadFallback
				baseBlobSHA = headBlobSHA
			}

			upserts = append(upserts, contracts.SessionEditedFileUpsert{
				SessionID:         in.SessionID,
				RepoRoot:          layout.topLevel,
				RelPath:           tg.RelPath,
				MountKey:          tg.MountKey,
				BaseSource:        baseSource,
				BaseHeadSHA:       headSHA,
				BaseHeadBlobSHA:   headBlobSHA,
				BaseBlobSHA:       baseBlobSHA,
				LastEditedBlobSHA: lastEditedSHA,
				LastTurnID:        in.TurnID,
				EditedUnixMs:      editedMs,
			})
		}
		touchedRepos = append(touchedRepos, layout.topLevel)
	}

	if len(upserts) == 0 {
		return nil
	}
	if err := t.editStore.UpsertSessionEditedFiles(ctx, upserts); err != nil {
		return err
	}
	t.setSessionActiveFlag(in.SessionID, true)
	for _, repo := range touchedRepos {
		t.ensureActiveRepoWatched(ctx, repo)
	}
	t.ensureFallbackPollRunning()
	t.ScheduleReconcileSession(in.SessionID, editDiffToolDebounceDelay)
	return nil
}

// RecordTurnSettledFileChanges 在回合结算（含 WAITING_ASYNC 热交接）时结合重叠时间窗将双树变更写入明细表，
// 并执行一次同步强一致核销，返回最新会话汇总供 turn_settled / 热交接 turn_started 通知携带。
func (t *SessionEditDiffTracker) RecordTurnSettledFileChanges(ctx context.Context, in TurnSettledFileChangesInput) (contracts.SessionEditDiffTotals, bool) {
	if t == nil || strings.TrimSpace(in.SessionID) == "" {
		return contracts.SessionEditDiffTotals{}, false
	}
	if ctx == nil {
		ctx = t.ctx
	}
	endMs := in.TurnEndMs
	if endMs <= 0 {
		endMs = time.Now().UnixMilli()
	}

	byRepo := make(map[string][]contracts.TurnMountFileChange)
	for _, ch := range in.Changes {
		if strings.TrimSpace(ch.RepoRoot) == "" || strings.TrimSpace(ch.RelPath) == "" {
			continue
		}
		layout, ok := t.resolveGitLayoutCached(ctx, ch.RepoRoot)
		if !ok {
			continue
		}
		ch.RepoRoot = layout.topLevel
		byRepo[layout.topLevel] = append(byRepo[layout.topLevel], ch)
	}

	var touchedRepos []string
	for repoRoot, changes := range byRepo {
		overlapping := t.HasOverlappingPeerTurn(in.SessionID, repoRoot, in.TurnStartMs)
		var filtered []contracts.TurnMountFileChange
		if overlapping {
			for _, ch := range changes {
				if _, hit := in.ToolTouchedPaths[repoRoot+"\x00"+ch.RelPath]; hit {
					filtered = append(filtered, ch)
					continue
				}
				if ch.OldPath != "" {
					if _, hit := in.ToolTouchedPaths[repoRoot+"\x00"+ch.OldPath]; hit {
						filtered = append(filtered, ch)
					}
				}
			}
		} else {
			filtered = changes
		}
		if len(filtered) == 0 {
			continue
		}

		pathList := make([]string, 0, len(filtered)*2)
		for _, ch := range filtered {
			pathList = append(pathList, ch.RelPath)
			if ch.OldPath != "" {
				pathList = append(pathList, ch.OldPath)
			}
		}
		headSHA, headBlobs, _ := workspace.LookupHeadBlobSHAs(ctx, repoRoot, pathList)

		var upserts []contracts.SessionEditedFileUpsert
		for _, ch := range filtered {
			if ch.Status == "R" && ch.OldPath != "" && ch.RelPath != "" {
				fallback := contracts.SessionEditedFileUpsert{
					SessionID:         in.SessionID,
					RepoRoot:          repoRoot,
					RelPath:           ch.RelPath,
					MountKey:          ch.MountKey,
					BaseSource:        contracts.SessionEditedBaseSourcePreTurn,
					BaseHeadSHA:       headSHA,
					BaseHeadBlobSHA:   headBlobs[ch.OldPath],
					BaseBlobSHA:       ch.PreBlobSHA,
					LastEditedBlobSHA: ch.PostBlobSHA,
					LastTurnID:        in.TurnID,
					EditedUnixMs:      endMs,
				}
				if err := t.editStore.MigrateEditedFileRename(ctx, in.SessionID, repoRoot, ch.OldPath, ch.RelPath, fallback); err != nil {
					slog.Warn("migrate edited file rename on turn settle failed",
						"session_id", in.SessionID,
						"repo_root", repoRoot,
						"old_path", ch.OldPath,
						"new_path", ch.RelPath,
						"error", err,
					)
				}
				continue
			}

			upserts = append(upserts, contracts.SessionEditedFileUpsert{
				SessionID:         in.SessionID,
				RepoRoot:          repoRoot,
				RelPath:           ch.RelPath,
				MountKey:          ch.MountKey,
				BaseSource:        contracts.SessionEditedBaseSourcePreTurn,
				BaseHeadSHA:       headSHA,
				BaseHeadBlobSHA:   headBlobs[ch.RelPath],
				BaseBlobSHA:       ch.PreBlobSHA,
				LastEditedBlobSHA: ch.PostBlobSHA,
				LastTurnID:        in.TurnID,
				EditedUnixMs:      endMs,
			})
		}

		if len(upserts) > 0 {
			if err := t.editStore.UpsertSessionEditedFiles(ctx, upserts); err != nil {
				slog.Warn("upsert turn settled edited files failed",
					"session_id", in.SessionID,
					"repo_root", repoRoot,
					"error", err,
				)
			}
		}
		touchedRepos = append(touchedRepos, repoRoot)
	}

	for _, repo := range touchedRepos {
		t.ensureActiveRepoWatched(ctx, repo)
	}
	if len(touchedRepos) > 0 {
		t.setSessionActiveFlag(in.SessionID, true)
		t.ensureFallbackPollRunning()
	}

	totals, _, err := t.ReconcileSessionNow(ctx, in.SessionID)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, false
	}
	return totals, true
}

// HasActiveRepo 以 O(1) 纯内存查表判断指定物理仓库或其子目录是否归属当前存在活跃编辑差异的仓库，
// 供工作区 FsChanged 监听快速短路零活跃仓库，避免无谓 SQLite/Git I/O。
func (t *SessionEditDiffTracker) HasActiveRepo(repoOrDir string) bool {
	if t == nil || strings.TrimSpace(repoOrDir) == "" {
		return false
	}
	norm := normalizeRepoKeyFast(repoOrDir)
	if norm == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.activeRepoSet) == 0 {
		return false
	}
	if _, ok := t.activeRepoSet[norm]; ok {
		return true
	}
	if cached, ok := t.repoGitCache[norm]; ok && cached.topLevel != "" {
		if _, hit := t.activeRepoSet[cached.topLevel]; hit {
			return true
		}
	}
	// 容错 repoGitCache 30s TTL 淘汰后仍可纯内存命中活跃 Git 仓库的子目录，避免误短路 WorkspaceFsChangedNotice。
	sep := string(filepath.Separator)
	for activeRepo := range t.activeRepoSet {
		prefix := activeRepo
		if !strings.HasSuffix(prefix, sep) {
			prefix += sep
		}
		if strings.HasPrefix(norm, prefix) {
			return true
		}
	}
	return false
}

// HasActiveSession 以 O(1) 纯内存查表判断指定会话当前是否存在活跃编辑差异追踪记录，
// 供 shell/非只读工具完成时免 I/O 快速决定是否立即刷新该会话差异。
func (t *SessionEditDiffTracker) HasActiveSession(sessionID string) bool {
	if t == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false
	}
	t.mu.Lock()
	_, ok := t.activeSessionSet[sid]
	t.mu.Unlock()
	return ok
}

func (t *SessionEditDiffTracker) setSessionActiveFlag(sessionID string, active bool) {
	if t == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	t.mu.Lock()
	if !t.closed {
		if active {
			t.activeSessionSet[sid] = struct{}{}
		} else {
			delete(t.activeSessionSet, sid)
		}
	}
	t.mu.Unlock()
}

// ScheduleReconcileSession 按前沿即时触发 + 在途即时续跑 + 有界尾沿合并（editDiffToolMaxWait）
// 单飞调度指定会话的跨仓编辑差异核销，确保单次编辑 0ms 即刻响应且高频连改不丢帧不饿死。
func (t *SessionEditDiffTracker) ScheduleReconcileSession(sessionID string, delay time.Duration) {
	if t == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	triggerNowLocked := func(now time.Time) {
		if tm, ok := t.sessionTimers[sid]; ok {
			tm.Stop()
			delete(t.sessionTimers, sid)
		}
		delete(t.sessionFirstQueued, sid)
		if t.inFlightSessions[sid] {
			t.requeueSessions[sid] = true
			t.mu.Unlock()
			return
		}
		t.inFlightSessions[sid] = true
		t.sessionLastTriggered[sid] = now
		t.wg.Add(1)
		t.mu.Unlock()
		go t.runSingleflightSession(sid)
	}
	now := time.Now()
	if delay <= 0 {
		triggerNowLocked(now)
		return
	}
	// 在途核销期间收到新写入：直接标记立即续跑并撤销陈旧定时器，防止 ExpectedLastEditedUnixMs 跳过后空等。
	if t.inFlightSessions[sid] {
		if tm, ok := t.sessionTimers[sid]; ok {
			tm.Stop()
			delete(t.sessionTimers, sid)
		}
		delete(t.sessionFirstQueued, sid)
		t.requeueSessions[sid] = true
		t.mu.Unlock()
		return
	}
	// Leading-edge：无挂起定时器且已超过冷却间隔（或首次编辑）时 0ms 立即执行。
	if _, hasTimer := t.sessionTimers[sid]; !hasTimer {
		if last, hasLast := t.sessionLastTriggered[sid]; !hasLast || now.Sub(last) >= delay {
			triggerNowLocked(now)
			return
		}
	}

	if tm, ok := t.sessionTimers[sid]; ok {
		if first, hasFirst := t.sessionFirstQueued[sid]; hasFirst {
			elapsed := now.Sub(first)
			if elapsed >= editDiffToolMaxWait {
				triggerNowLocked(now)
				return
			}
			if remain := editDiffToolMaxWait - elapsed; remain < delay {
				delay = remain
			}
		}
		// 停止旧 timer 并换装新实例配合指针一致校验，杜绝旧到期回调进锁误删已重置的新 timer。
		tm.Stop()
	} else {
		t.sessionFirstQueued[sid] = now
	}
	var created *time.Timer
	created = time.AfterFunc(delay, func() {
		t.mu.Lock()
		if t.sessionTimers[sid] != created {
			t.mu.Unlock()
			return
		}
		delete(t.sessionTimers, sid)
		delete(t.sessionFirstQueued, sid)
		if t.closed {
			t.mu.Unlock()
			return
		}
		if t.inFlightSessions[sid] {
			t.requeueSessions[sid] = true
			t.mu.Unlock()
			return
		}
		t.inFlightSessions[sid] = true
		t.sessionLastTriggered[sid] = time.Now()
		t.wg.Add(1)
		t.mu.Unlock()
		go t.runSingleflightSession(sid)
	})
	t.sessionTimers[sid] = created
	t.mu.Unlock()
}

// ScheduleReconcileRepo 按 delay 防抖并单飞合并触发指定物理 Git 仓库的全会话编辑差异核销。
func (t *SessionEditDiffTracker) ScheduleReconcileRepo(repoRoot string, delay time.Duration) {
	if t == nil {
		return
	}
	repo := normalizeRepoKeyFast(repoRoot)
	if repo == "" {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	if delay <= 0 {
		if tm, ok := t.repoTimers[repo]; ok {
			tm.Stop()
			delete(t.repoTimers, repo)
		}
		if t.inFlightRepos[repo] {
			t.requeueRepos[repo] = true
			t.mu.Unlock()
			return
		}
		t.inFlightRepos[repo] = true
		t.wg.Add(1)
		t.mu.Unlock()
		go t.runSingleflightRepo(repo)
		return
	}

	if tm, ok := t.repoTimers[repo]; ok {
		tm.Stop()
	}
	var created *time.Timer
	created = time.AfterFunc(delay, func() {
		t.mu.Lock()
		if t.repoTimers[repo] != created {
			t.mu.Unlock()
			return
		}
		delete(t.repoTimers, repo)
		if t.closed {
			t.mu.Unlock()
			return
		}
		if t.inFlightRepos[repo] {
			t.requeueRepos[repo] = true
			t.mu.Unlock()
			return
		}
		t.inFlightRepos[repo] = true
		t.wg.Add(1)
		t.mu.Unlock()
		go t.runSingleflightRepo(repo)
	})
	t.repoTimers[repo] = created
	t.mu.Unlock()
}

// ReconcileRepoNow 同步核销指定物理仓库下的全部活跃追踪记录，原子写回 SQLite，按需同步预脏防 GC 钉扎并广播变更。
func (t *SessionEditDiffTracker) ReconcileRepoNow(ctx context.Context, repoRoot string) error {
	if t == nil || strings.TrimSpace(repoRoot) == "" {
		return nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	callCtx, cancel := context.WithTimeout(ctx, editDiffReconcileTimeout)
	defer cancel()

	// 先将可能传入的子目录/未 EvalSymlinks 路径归一为 Git 顶层目录。
	normalizedRepo := normalizeRepoKeyFast(repoRoot)
	if layout, ok := t.resolveGitLayoutCached(callCtx, repoRoot); ok && layout.topLevel != "" {
		normalizedRepo = layout.topLevel
	}

	records, err := t.editStore.ListActiveEditedFilesByRepo(callCtx, normalizedRepo)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		t.unwatchActiveRepo(normalizedRepo)
		return nil
	}

	patches, err := workspace.ReconcileRepoEditedFiles(callCtx, normalizedRepo, records)
	if err != nil {
		return err
	}
	if len(patches) == 0 {
		return nil
	}

	recsBySession := make(map[string][]contracts.SessionEditedFileRecord)
	for _, r := range records {
		recsBySession[r.SessionID] = append(recsBySession[r.SessionID], r)
	}
	patchesBySession := make(map[string][]contracts.SessionEditedFileReconcilePatch)
	for _, p := range patches {
		patchesBySession[p.SessionID] = append(patchesBySession[p.SessionID], p)
	}

	nowMs := time.Now().UnixMilli()
	remaining := len(records)
	for sid, sPatches := range patchesBySession {
		_, newTotals, rem, changed, aErr := t.editStore.ApplySessionEditedFileReconcile(callCtx, sid, normalizedRepo, sPatches, nowMs)
		if aErr != nil {
			continue
		}
		remaining = rem
		t.setSessionActiveFlag(sid, newTotals.FilesChanged > 0)
		t.syncPreDirtyBasePin(callCtx, sid, normalizedRepo, recsBySession[sid], sPatches)
		if changed {
			t.notifySessionTotalsChanged(sid, newTotals)
		}
	}

	if remaining == 0 {
		t.unwatchActiveRepo(normalizedRepo)
	}
	return nil
}

// ReconcileSessionNow 同步核销指定会话在全部关联仓库中的活跃追踪记录，返回最新会话聚合汇总。
func (t *SessionEditDiffTracker) ReconcileSessionNow(ctx context.Context, sessionID string) (contracts.SessionEditDiffTotals, bool, error) {
	if t == nil || strings.TrimSpace(sessionID) == "" {
		return contracts.SessionEditDiffTotals{}, false, nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	callCtx, cancel := context.WithTimeout(ctx, editDiffReconcileTimeout)
	defer cancel()

	records, err := t.editStore.ListActiveEditedFilesBySession(callCtx, sessionID)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, false, err
	}
	if len(records) == 0 {
		t.setSessionActiveFlag(sessionID, false)
		rec, gErr := t.store.GetSession(callCtx, sessionID)
		if gErr != nil || rec == nil {
			return contracts.SessionEditDiffTotals{}, false, gErr
		}
		return contracts.SessionEditDiffTotals{
			Additions:     rec.EditDiffAdditions,
			Deletions:     rec.EditDiffDeletions,
			FilesChanged:  rec.EditDiffFiles,
			UpdatedUnixMs: rec.EditDiffUpdatedUnixMs,
		}, false, nil
	}

	byRepo := make(map[string][]contracts.SessionEditedFileRecord)
	var repoOrder []string
	for _, r := range records {
		if _, exists := byRepo[r.RepoRoot]; !exists {
			repoOrder = append(repoOrder, r.RepoRoot)
		}
		byRepo[r.RepoRoot] = append(byRepo[r.RepoRoot], r)
	}

	nowMs := time.Now().UnixMilli()
	var (
		latestTotals contracts.SessionEditDiffTotals
		hasTotals    bool
		anyChanged   bool
	)
	for _, repo := range repoOrder {
		repoRecs := byRepo[repo]
		patches, rErr := workspace.ReconcileRepoEditedFiles(callCtx, repo, repoRecs)
		if rErr != nil || len(patches) == 0 {
			continue
		}
		_, newTotals, rem, changed, aErr := t.editStore.ApplySessionEditedFileReconcile(callCtx, sessionID, repo, patches, nowMs)
		if aErr != nil {
			continue
		}
		latestTotals = newTotals
		hasTotals = true
		if changed {
			anyChanged = true
		}
		t.syncPreDirtyBasePin(callCtx, sessionID, repo, repoRecs, patches)
		if rem == 0 {
			t.unwatchActiveRepo(repo)
		}
	}

	if !hasTotals {
		if rec, gErr := t.store.GetSession(callCtx, sessionID); gErr == nil && rec != nil {
			latestTotals = contracts.SessionEditDiffTotals{
				Additions:     rec.EditDiffAdditions,
				Deletions:     rec.EditDiffDeletions,
				FilesChanged:  rec.EditDiffFiles,
				UpdatedUnixMs: rec.EditDiffUpdatedUnixMs,
			}
		}
	}
	if hasTotals {
		t.setSessionActiveFlag(sessionID, latestTotals.FilesChanged > 0)
	}
	if anyChanged {
		t.notifySessionTotalsChanged(sessionID, latestTotals)
	}
	return latestTotals, anyChanged, nil
}

// SettleSessionRepo 在移树回收、直挂主分支或卸载虚拟项目挂载时将指定会话在某仓库的活跃记录全部收口，
// 同步摘除隐藏基线引用、卸载空闲仓库守望并广播最新汇总。
func (t *SessionEditDiffTracker) SettleSessionRepo(ctx context.Context, sessionID, repoRoot string, extraPruneDirs ...string) error {
	if t == nil || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(repoRoot) == "" {
		return nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	normalized := normalizeRepoKeyFast(repoRoot)
	nowMs := time.Now().UnixMilli()

	// 兼容传入原始路径或 EvalSymlinks 后路径，确保都能精准命中落库键。
	candidates := []string{normalized}
	if raw := filepath.Clean(strings.TrimSpace(repoRoot)); raw != "" && raw != normalized {
		candidates = append(candidates, raw)
	}
	for _, cand := range candidates {
		_, newTotals, rem, changed, err := t.editStore.SettleSessionEditedFilesByRepo(ctx, sessionID, cand, nowMs)
		if err != nil {
			continue
		}
		if rem == 0 {
			t.unwatchActiveRepo(cand)
		}
		t.setSessionActiveFlag(sessionID, newTotals.FilesChanged > 0)
		if changed {
			t.notifySessionTotalsChanged(sessionID, newTotals)
		}
	}

	pruneDirs := append([]string{normalized}, extraPruneDirs...)
	_ = workspace.PruneEditBaseRefs(ctx, sessionID, pruneDirs)
	return nil
}

// MigrateSessionRepoRoot 在解档恢复 Worktree 至新物理目录或临时克隆一键转正原位换链后迁移记录并切换活跃仓守望句柄。
//
// 针对转正场景（design/0105 §2.1）：源实体目录原别名此时已被原位替换为指向 newRepoRoot 的软链/Junction，
// 因此严禁先对 oldRepoRoot 调用 EvalSymlinks 再判等短路，而是通过保留预存旧规范键与仅解析父目录的方式
// 精确命中旧 repo_root 行并迁移至 newNorm。
func (t *SessionEditDiffTracker) MigrateSessionRepoRoot(ctx context.Context, sessionID, oldRepoRoot, newRepoRoot string) error {
	if t == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	newNorm := normalizeRepoKeyFast(newRepoRoot)
	if newNorm == "" {
		return nil
	}
	oldCandidates := collectMigrationOldRepoKeys(oldRepoRoot, newNorm)
	if len(oldCandidates) == 0 {
		return nil
	}

	var firstErr error
	for _, oldKey := range oldCandidates {
		if err := t.editStore.MigrateSessionEditedFilesRepoRoot(ctx, sessionID, oldKey, newNorm); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return firstErr
	}

	// 失效旧路径的 Git 布局缓存，防止后续查表误命中换链前快照。
	t.mu.Lock()
	for _, oldKey := range oldCandidates {
		delete(t.repoGitCache, oldKey)
	}
	t.mu.Unlock()

	// 仅当旧仓库下已无其他会话的活跃追踪记录时才摘除监听，避免多会话共享同一仓库时误踢 activeRepoSet。
	for _, oldKey := range oldCandidates {
		if remaining, err := t.editStore.ListActiveEditedFilesByRepo(ctx, oldKey); err == nil && len(remaining) == 0 {
			t.unwatchActiveRepo(oldKey)
		}
	}
	t.ensureActiveRepoWatched(ctx, newNorm)
	t.ensureFallbackPollRunning()
	return nil
}

// UnwatchRepo 立即关闭命中 targetPath 及其子树的全部活跃仓库 fsnotify 句柄、防抖定时器与 Git 布局缓存，
// 供实体临时克隆目录卸载、归档清理及转正前的句柄释放屏障调用（design/0105 §2.1）。
func (t *SessionEditDiffTracker) UnwatchRepo(targetPath string) {
	if t == nil || strings.TrimSpace(targetPath) == "" {
		return
	}
	matchKeys := collectUnwatchTargetKeys(targetPath)
	if len(matchKeys) == 0 {
		return
	}

	matchesAny := func(candidate string) bool {
		if candidate == "" {
			return false
		}
		for _, k := range matchKeys {
			if pathEqualsOrWithinDir(candidate, k) {
				return true
			}
		}
		return false
	}

	t.mu.Lock()
	var (
		dirsToRemove []string
		pollStop     chan struct{}
	)
	for repo, tm := range t.repoTimers {
		if matchesAny(repo) {
			tm.Stop()
			delete(t.repoTimers, repo)
			delete(t.requeueRepos, repo)
		}
	}
	for repo := range t.activeRepoSet {
		if matchesAny(repo) {
			delete(t.activeRepoSet, repo)
		}
	}
	for repo, entry := range t.watchedRepos {
		if matchesAny(repo) || (entry != nil && matchesAny(entry.gitDir)) {
			delete(t.watchedRepos, repo)
			delete(t.lstatFingerprints, repo)
			if entry != nil {
				delete(t.watcherDirToRepo, entry.gitDir)
				dirsToRemove = append(dirsToRemove, entry.gitDir)
				if entry.hasLogs {
					delete(t.watcherDirToRepo, entry.logsDir)
					dirsToRemove = append(dirsToRemove, entry.logsDir)
				}
			}
		}
	}
	for k, cached := range t.repoGitCache {
		if matchesAny(k) || matchesAny(cached.topLevel) || matchesAny(cached.gitDir) {
			delete(t.repoGitCache, k)
		}
	}
	fsw := t.fsw
	if len(t.watchedRepos) == 0 && t.pollRunning {
		pollStop = t.pollStopCh
		t.pollStopCh = nil
		t.pollRunning = false
	}
	t.mu.Unlock()

	if fsw != nil {
		for _, dir := range dirsToRemove {
			_ = fsw.Remove(dir)
		}
	}
	if pollStop != nil {
		close(pollStop)
	}
}

// SettleDetachedProjectRepos 在虚拟项目卸载挂载或热切 Worktree 后，自动收口已脱离当前活跃挂载集合的旧物理仓库。
func (t *SessionEditDiffTracker) SettleDetachedProjectRepos(ctx context.Context, sessionID string, activeMountRoots map[string]struct{}) {
	if t == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	if ctx == nil {
		ctx = t.ctx
	}
	records, err := t.editStore.ListActiveEditedFilesBySession(ctx, sessionID)
	if err != nil || len(records) == 0 {
		return
	}
	seen := make(map[string]struct{})
	for _, r := range records {
		if _, dup := seen[r.RepoRoot]; dup {
			continue
		}
		seen[r.RepoRoot] = struct{}{}
		if _, stillActive := activeMountRoots[r.RepoRoot]; !stillActive {
			_ = t.SettleSessionRepo(ctx, sessionID, r.RepoRoot)
		}
	}
}

// PruneSessionRefsOnDelete 在会话删除前先收集涉及的仓库列表，删后调用以清除全部隐藏基线引用并释放空闲仓监听。
func (t *SessionEditDiffTracker) PruneSessionRefsOnDelete(ctx context.Context, sessionID string, repoRoots []string) {
	if t == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	sid := strings.TrimSpace(sessionID)
	t.mu.Lock()
	delete(t.activeSessionSet, sid)
	if tm, ok := t.sessionTimers[sid]; ok {
		tm.Stop()
		delete(t.sessionTimers, sid)
	}
	delete(t.sessionFirstQueued, sid)
	delete(t.sessionLastTriggered, sid)
	delete(t.requeueSessions, sid)
	for repo, peers := range t.turnWindows {
		delete(peers, sid)
		if len(peers) == 0 {
			delete(t.turnWindows, repo)
		}
	}
	t.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	pruneCtx, cancel := context.WithTimeout(ctx, editDiffReconcileTimeout)
	defer cancel()
	_ = workspace.PruneEditBaseRefs(pruneCtx, sid, repoRoots)
	for _, repo := range repoRoots {
		norm := normalizeRepoKeyFast(repo)
		if norm == "" {
			continue
		}
		if active, err := t.editStore.ListActiveEditedFilesByRepo(pruneCtx, norm); err == nil && len(active) == 0 {
			t.unwatchActiveRepo(norm)
		}
	}
}

// ListSessionTrackedRepos 返回指定会话在 session_edited_files 中曾关联过的全部物理仓库目录。
func (t *SessionEditDiffTracker) ListSessionTrackedRepos(ctx context.Context, sessionID string) []string {
	if t == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = t.ctx
	}
	repos, err := t.editStore.ListEditedFileReposBySession(ctx, sessionID)
	if err != nil {
		return nil
	}
	return repos
}

// ==============================
// 私有单飞调度、活跃仓单实例 fsnotify 与 15s Lstat 兜底巡检
// ==============================

type repoGitLayoutCacheEntry struct {
	isGit        bool
	topLevel     string
	gitDir       string
	gitCommonDir string
	checkedAt    time.Time
}

type peerTurnWindow struct {
	runningCount int
	lastStartMs  int64
	lastEndMs    int64
}

type watchedActiveRepo struct {
	repoRoot string
	gitDir   string
	logsDir  string
	hasLogs  bool
}

func (t *SessionEditDiffTracker) runSingleflightSession(sessionID string) {
	defer t.wg.Done()
	for {
		_, _, _ = t.ReconcileSessionNow(t.ctx, sessionID)
		t.mu.Lock()
		if t.closed || !t.requeueSessions[sessionID] {
			delete(t.inFlightSessions, sessionID)
			delete(t.requeueSessions, sessionID)
			t.mu.Unlock()
			return
		}
		delete(t.requeueSessions, sessionID)
		t.sessionLastTriggered[sessionID] = time.Now()
		t.mu.Unlock()
	}
}

func (t *SessionEditDiffTracker) runSingleflightRepo(repoRoot string) {
	defer t.wg.Done()
	for {
		_ = t.ReconcileRepoNow(t.ctx, repoRoot)
		t.mu.Lock()
		if t.closed || !t.requeueRepos[repoRoot] {
			delete(t.inFlightRepos, repoRoot)
			delete(t.requeueRepos, repoRoot)
			t.mu.Unlock()
			return
		}
		delete(t.requeueRepos, repoRoot)
		t.mu.Unlock()
	}
}

func (t *SessionEditDiffTracker) notifySessionTotalsChanged(sessionID string, totals contracts.SessionEditDiffTotals) {
	if t.onTotalsChanged != nil {
		t.onTotalsChanged(sessionID, totals)
	}
	if t.noticeBus != nil {
		t.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId: sessionID,
			Action:    "edit_diff_changed",
			EditDiff:  totals.ToProto(),
		})
	}
}

func (t *SessionEditDiffTracker) syncPreDirtyBasePin(
	ctx context.Context,
	sessionID string,
	repoRoot string,
	origRecords []contracts.SessionEditedFileRecord,
	patches []contracts.SessionEditedFileReconcilePatch,
) {
	statusByPath := make(map[string]contracts.SessionEditedFileStatus, len(patches))
	for _, p := range patches {
		statusByPath[p.RelPath] = p.Status
	}

	preDirtyByMount := make(map[string][]string)
	hadPinnedMount := make(map[string]bool)
	for _, r := range origRecords {
		mk := strings.TrimSpace(r.MountKey)
		if mk == "" {
			mk = "primary"
		}
		if r.BasePinnedRef != "" {
			hadPinnedMount[mk] = true
		}
		st, patched := statusByPath[r.RelPath]
		if patched && st == contracts.SessionEditedFileStatusSettled {
			continue
		}
		if r.BaseBlobSHA != "" && r.BaseBlobSHA != r.BaseHeadBlobSHA {
			preDirtyByMount[mk] = append(preDirtyByMount[mk], r.BaseBlobSHA)
		}
	}

	mountsToSync := make(map[string]struct{}, len(preDirtyByMount)+len(hadPinnedMount))
	for mk := range preDirtyByMount {
		mountsToSync[mk] = struct{}{}
	}
	for mk := range hadPinnedMount {
		mountsToSync[mk] = struct{}{}
	}
	if len(mountsToSync) == 0 {
		// 95%+ 干净起点零预脏且无旧 ref：完全跳过任何 Git 引用操作（BUG 0162）。
		return
	}

	var latestRef string
	for mk := range mountsToSync {
		shas := preDirtyByMount[mk]
		refName, err := workspace.PinEditBaseBlobs(ctx, repoRoot, sessionID, mk, shas)
		if err != nil {
			slog.Warn("pin pre-dirty edit base blobs failed",
				"session_id", sessionID,
				"repo_root", repoRoot,
				"mount_key", mk,
				"error", err,
			)
			continue
		}
		if refName != "" {
			latestRef = refName
		}
	}
	_ = t.editStore.UpdateSessionEditedFilesPinnedRef(ctx, sessionID, repoRoot, latestRef)
}

func (t *SessionEditDiffTracker) loadPreTurnGitMounts(ctx context.Context, sessionID, turnID string) map[string]*contracts.MountTreeSnapshot {
	if t.store == nil || strings.TrimSpace(turnID) == "" {
		return nil
	}
	cps, err := t.store.ListTurnCheckpoints(ctx, sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil
	}
	for _, cp := range cps {
		if cp.TurnID != turnID || strings.TrimSpace(cp.WorkspaceSnapshotJSON) == "" {
			continue
		}
		var snap contracts.WorkspaceTurnSnapshot
		if json.Unmarshal([]byte(cp.WorkspaceSnapshotJSON), &snap) != nil {
			return nil
		}
		out := make(map[string]*contracts.MountTreeSnapshot, len(snap.Mounts))
		for i := range snap.Mounts {
			ms := snap.Mounts[i]
			if ms.Kind != contracts.MountCheckpointGitCommon || ms.WorktreeTreeSHA == "" {
				continue
			}
			norm := normalizeRepoKeyFast(ms.TargetPath)
			if norm == "" {
				continue
			}
			cpMount := ms
			out[norm] = &cpMount
		}
		return out
	}
	return nil
}

func (t *SessionEditDiffTracker) resolveGitLayoutCached(ctx context.Context, dir string) (repoGitLayoutCacheEntry, bool) {
	key := normalizeRepoKeyFast(dir)
	if key == "" {
		return repoGitLayoutCacheEntry{}, false
	}
	now := time.Now()
	t.mu.Lock()
	if cached, ok := t.repoGitCache[key]; ok && now.Sub(cached.checkedAt) < editDiffGitCacheTTL {
		t.mu.Unlock()
		return cached, cached.isGit
	}
	t.mu.Unlock()

	isGit, topLevel, gitDir, gitCommonDir, err := workspace.ResolveGitRepoDirs(ctx, key)
	if err != nil {
		return repoGitLayoutCacheEntry{}, false
	}
	entry := repoGitLayoutCacheEntry{
		isGit:        isGit,
		topLevel:     topLevel,
		gitDir:       gitDir,
		gitCommonDir: gitCommonDir,
		checkedAt:    now,
	}
	t.mu.Lock()
	if len(t.repoGitCache) > 256 {
		clear(t.repoGitCache)
	}
	t.repoGitCache[key] = entry
	if topLevel != "" && topLevel != key {
		t.repoGitCache[topLevel] = entry
	}
	t.mu.Unlock()
	return entry, entry.isGit
}

func (t *SessionEditDiffTracker) ensureActiveRepoWatched(ctx context.Context, repoRoot string) {
	layout, ok := t.resolveGitLayoutCached(ctx, repoRoot)
	if !ok || layout.topLevel == "" || layout.gitDir == "" {
		return
	}
	repo := layout.topLevel
	gitDir := filepath.Clean(layout.gitDir)
	logsDir := filepath.Join(gitDir, "logs")
	logsExists := false
	if st, err := os.Lstat(logsDir); err == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
		logsExists = true
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.activeRepoSet[repo] = struct{}{}
	if existing, already := t.watchedRepos[repo]; already {
		if !existing.hasLogs && logsExists && t.fsw != nil {
			if err := t.fsw.Add(logsDir); err == nil {
				existing.hasLogs = true
				t.watcherDirToRepo[logsDir] = repo
			}
		}
		return
	}
	if len(t.watchedRepos) >= editDiffMaxWatchedActiveRepos {
		return
	}
	if t.fsw == nil {
		fsw, err := fsnotify.NewWatcher()
		if err != nil {
			slog.Warn("init activeRepoGitWatcher failed; relying on 15s Lstat fallback", "error", err)
			return
		}
		t.fsw = fsw
		if !t.fswStarted {
			t.fswStarted = true
			t.wg.Add(1)
			go t.runActiveRepoGitWatcher(fsw)
		}
	}

	if err := t.fsw.Add(gitDir); err != nil {
		return
	}
	t.watcherDirToRepo[gitDir] = repo
	entry := &watchedActiveRepo{
		repoRoot: repo,
		gitDir:   gitDir,
		logsDir:  logsDir,
	}
	if logsExists {
		if err := t.fsw.Add(logsDir); err == nil {
			entry.hasLogs = true
			t.watcherDirToRepo[logsDir] = repo
		}
	}
	t.watchedRepos[repo] = entry
}

func (t *SessionEditDiffTracker) unwatchActiveRepo(repoRoot string) {
	repo := normalizeRepoKeyFast(repoRoot)
	if repo == "" {
		return
	}
	t.mu.Lock()
	delete(t.activeRepoSet, repo)
	entry, ok := t.watchedRepos[repo]
	if !ok {
		delete(t.lstatFingerprints, repo)
		t.mu.Unlock()
		return
	}
	delete(t.watchedRepos, repo)
	delete(t.lstatFingerprints, repo)
	delete(t.watcherDirToRepo, entry.gitDir)
	if entry.hasLogs {
		delete(t.watcherDirToRepo, entry.logsDir)
	}
	fsw := t.fsw
	noWatched := len(t.watchedRepos) == 0
	var pollStop chan struct{}
	if noWatched && t.pollRunning {
		pollStop = t.pollStopCh
		t.pollStopCh = nil
		t.pollRunning = false
	}
	t.mu.Unlock()

	if fsw != nil {
		_ = fsw.Remove(entry.gitDir)
		if entry.hasLogs {
			_ = fsw.Remove(entry.logsDir)
		}
	}
	if pollStop != nil {
		close(pollStop)
	}
}

func (t *SessionEditDiffTracker) runActiveRepoGitWatcher(fsw *fsnotify.Watcher) {
	defer t.wg.Done()
	for {
		select {
		case <-t.ctx.Done():
			return
		case ev, ok := <-fsw.Events:
			if !ok {
				return
			}
			if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
				continue
			}
			base := filepath.Base(ev.Name)
			parent := filepath.Clean(filepath.Dir(ev.Name))

			// 若空仓首次提交创建了 <gitDir>/logs，即时补挂第二目录监听。
			if base == "logs" && ev.Op&fsnotify.Create != 0 {
				t.mu.Lock()
				repo, found := t.watcherDirToRepo[parent]
				if found && t.fsw == fsw {
					if entry := t.watchedRepos[repo]; entry != nil && !entry.hasLogs {
						if st, err := os.Lstat(entry.logsDir); err == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
							if err := fsw.Add(entry.logsDir); err == nil {
								entry.hasLogs = true
								t.watcherDirToRepo[entry.logsDir] = repo
							}
						}
					}
				}
				t.mu.Unlock()
				if found {
					t.ScheduleReconcileRepo(repo, editDiffWatcherDebounceDelay)
				}
				continue
			}

			if !isRelevantActiveGitMetaName(base) {
				continue
			}
			t.mu.Lock()
			repo := t.watcherDirToRepo[parent]
			t.mu.Unlock()
			if repo != "" {
				t.ScheduleReconcileRepo(repo, editDiffWatcherDebounceDelay)
			}
		case _, ok := <-fsw.Errors:
			if !ok {
				return
			}
		}
	}
}

func (t *SessionEditDiffTracker) ensureFallbackPollRunning() {
	t.mu.Lock()
	if t.closed || t.pollRunning {
		t.mu.Unlock()
		return
	}
	t.pollRunning = true
	stopCh := make(chan struct{})
	t.pollStopCh = stopCh
	t.wg.Add(1)
	t.mu.Unlock()

	go t.runLstatFallbackPoll(stopCh)
}

func (t *SessionEditDiffTracker) runLstatFallbackPoll(stopCh <-chan struct{}) {
	defer t.wg.Done()
	ticker := time.NewTicker(t.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-stopCh:
			return
		case <-ticker.C:
			t.runSingleLstatFallbackSweep()
		}
	}
}

func (t *SessionEditDiffTracker) runSingleLstatFallbackSweep() {
	repos, err := t.editStore.ListReposWithActiveEditedFiles(t.ctx)
	if err != nil {
		return
	}
	if len(repos) == 0 {
		t.mu.Lock()
		stale := make([]string, 0, len(t.watchedRepos))
		for r := range t.watchedRepos {
			stale = append(stale, r)
		}
		var pollStop chan struct{}
		if t.pollRunning {
			pollStop = t.pollStopCh
			t.pollStopCh = nil
			t.pollRunning = false
		}
		t.mu.Unlock()
		for _, r := range stale {
			t.unwatchActiveRepo(r)
		}
		if pollStop != nil {
			close(pollStop)
		}
		return
	}

	for _, repo := range repos {
		if t.ctx.Err() != nil {
			return
		}
		t.ensureActiveRepoWatched(t.ctx, repo)
		recs, lErr := t.editStore.ListActiveEditedFilesByRepo(t.ctx, repo)
		if lErr != nil || len(recs) == 0 {
			continue
		}
		layout, ok := t.resolveGitLayoutCached(t.ctx, repo)
		if !ok {
			continue
		}
		fp := computeRepoLstatFingerprint(layout.topLevel, layout.gitDir, recs)

		t.mu.Lock()
		prev, existed := t.lstatFingerprints[repo]
		t.lstatFingerprints[repo] = fp
		t.mu.Unlock()

		if existed && prev != fp {
			t.ScheduleReconcileRepo(repo, 0)
		}
	}
}

func computeRepoLstatFingerprint(repoRoot, gitDir string, recs []contracts.SessionEditedFileRecord) string {
	h := sha256.New()
	writeStat := func(label, fullPath string) {
		info, err := os.Lstat(fullPath)
		if err != nil {
			fmt.Fprintf(h, "%s:missing\n", label)
			return
		}
		fmt.Fprintf(h, "%s:%d:%d:%d\n", label, info.Mode(), info.Size(), info.ModTime().UnixNano())
	}

	if gitDir != "" {
		writeStat("HEAD", filepath.Join(gitDir, "HEAD"))
		writeStat("index", filepath.Join(gitDir, "index"))
		writeStat("logs/HEAD", filepath.Join(gitDir, "logs", "HEAD"))
	}

	seen := make(map[string]struct{}, len(recs))
	paths := make([]string, 0, len(recs))
	for _, r := range recs {
		if _, dup := seen[r.RelPath]; dup {
			continue
		}
		seen[r.RelPath] = struct{}{}
		paths = append(paths, r.RelPath)
	}
	sort.Strings(paths)

	fsRoot, err := os.OpenRoot(repoRoot)
	if err == nil {
		defer func() { _ = fsRoot.Close() }()
		for _, rel := range paths {
			info, lErr := fsRoot.Lstat(rel)
			if lErr != nil {
				_, _ = h.Write([]byte(rel + ":missing\n"))
				continue
			}
			_, _ = h.Write([]byte(rel + ":" + strconv.FormatInt(info.Size(), 10) + ":" + strconv.FormatInt(info.ModTime().UnixNano(), 10) + "\n"))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func isRelevantActiveGitMetaName(base string) bool {
	switch base {
	case "HEAD", "index", "ORIG_HEAD", "MERGE_HEAD", "COMMIT_EDITMSG", "packed-refs":
		return true
	default:
		return false
	}
}

func hasPreSampleKey(m map[string][]byte, key string) bool {
	_, ok := m[key]
	return ok
}

func normalizeRepoKeyFast(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	cleaned := filepath.Clean(trimmed)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	return cleaned
}

// resolveRepoPathParentOnly 仅对父目录链执行 EvalSymlinks 而保留末段目录名，
// 用于在末段被替换为软链/Junction 后仍能准确还原换链前的物理顶层路径键（design/0105 §2.1）。
func resolveRepoPathParentOnly(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	cleaned := filepath.Clean(filepath.FromSlash(trimmed))
	parent := filepath.Dir(cleaned)
	base := filepath.Base(cleaned)
	if parent == cleaned || base == "" || base == "." || base == string(filepath.Separator) {
		return cleaned
	}
	if evalParent, err := filepath.EvalSymlinks(parent); err == nil && evalParent != "" {
		return filepath.Clean(filepath.Join(evalParent, base))
	}
	return cleaned
}

func collectMigrationOldRepoKeys(oldRepoRoot, newNorm string) []string {
	trimmed := strings.TrimSpace(oldRepoRoot)
	if trimmed == "" {
		return nil
	}
	seen := make(map[string]struct{}, 4)
	var out []string
	add := func(cand string) {
		c := strings.TrimSpace(cand)
		if c == "" || c == newNorm {
			return
		}
		if _, dup := seen[c]; dup {
			return
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	add(resolveRepoPathParentOnly(trimmed))
	add(filepath.Clean(filepath.FromSlash(trimmed)))
	add(filepath.Clean(trimmed))
	if evalOld := normalizeRepoKeyFast(trimmed); evalOld != newNorm {
		add(evalOld)
	}
	return out
}

func collectUnwatchTargetKeys(targetPath string) []string {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return nil
	}
	seen := make(map[string]struct{}, 4)
	var out []string
	add := func(cand string) {
		c := strings.TrimSpace(cand)
		if c == "" {
			return
		}
		if _, dup := seen[c]; dup {
			return
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	add(normalizeRepoKeyFast(trimmed))
	add(resolveRepoPathParentOnly(trimmed))
	add(filepath.Clean(filepath.FromSlash(trimmed)))
	add(filepath.Clean(trimmed))
	return out
}

func pathEqualsOrWithinDir(candidate, ancestor string) bool {
	if candidate == "" || ancestor == "" {
		return false
	}
	if candidate == ancestor {
		return true
	}
	sep := string(filepath.Separator)
	prefix := ancestor
	if !strings.HasSuffix(prefix, sep) {
		prefix += sep
	}
	return strings.HasPrefix(candidate, prefix)
}
