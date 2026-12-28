package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 升级后全自动无感清理 Antigravity 存量垃圾（BUG 0197）
// ==============================

const (
	antigravityReconcileVersionV1     = "antigravity_purge_reconcile_v1"
	storageGCStateFileName            = "storage-gc-state.json"
	storageReconcileStartupDelay      = 8 * time.Second
	storageReconcileOrphanCooldown    = 24 * time.Hour
	storageReconcilePeriodicInterval  = 24 * time.Hour
	storageReconcileMaxOrphanAgeHours = 24
)

// StorageReconcileReport 汇总一次 Antigravity 存量自愈扫描的分类统计，供日志观测与单元测试断言。
type StorageReconcileReport struct {
	Skipped                  bool  // 是否因水印已完成、冷却未到或无受管目录跳过
	ScannedFiles             int   // 扫描到的受管隔离目录 conversations/*.db 常规文件总数
	ProtectedCount           int   // 命中「六不删」保护集合的会话 ID 数
	EnqueuedPurgedOnDisk     int   // 类 1：数据库已标 purged 但仍滞留磁盘的快照数
	EnqueuedArchivedStale    int   // 类 2：已归档会话名下回收的中间预分叉快照数
	EnqueuedOverWindow       int   // 类 3：升级按新默认窄窗裁剪的超窗快照数
	EnqueuedOrphans          int   // 类 4：无主且超过 24h 冷却期的孤儿快照数
	TotalEnqueued            int   // 本次入队发件箱的总条目数
	EstimatedReclaimableByte int64 // 本次入队条目在磁盘上占用的估算总字节数
}

type storageGCState struct {
	CompletedMigrations map[string]int64 `json:"completed_migrations,omitempty"`
	LastOrphanSweepMs   int64            `json:"last_orphan_sweep_ms,omitempty"`
}

type managedAntigravityDir struct {
	accountID string
	geminiDir string
}

type reconcilePurgeProfile struct {
	BinaryPath string `json:"binary_path,omitempty"`
	GeminiDir  string `json:"gemini_dir,omitempty"`
	AccountID  string `json:"account_id,omitempty"`
}

// ReconcileAntigravityStorageNow 立即执行一次受控的 Antigravity 隔离目录存量自愈扫描与入队，
// 供启动后延迟自愈、每日周期巡检及确定性单元测试复用。
func (p *DaemonCorePool) ReconcileAntigravityStorageNow(ctx context.Context, forceFullUpgrade bool) (StorageReconcileReport, error) {
	if p == nil || p.store == nil || p.config == nil {
		return StorageReconcileReport{Skipped: true}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return p.reconcileAntigravityStorage(ctx, time.Now().UnixMilli(), forceFullUpgrade)
}

func (p *DaemonCorePool) runUpgradeStorageReconcile(ctx context.Context) {
	if p == nil || p.skipStartupRecovery || p.store == nil || p.config == nil || ctx.Err() != nil {
		return
	}
	stateDir := strings.TrimSpace(p.config.Paths().StateDir)
	if stateDir == "" {
		return
	}
	gcState := loadStorageGCState(stateDir)
	if gcState.CompletedMigrations[antigravityReconcileVersionV1] > 0 {
		return
	}
	nowMs := time.Now().UnixMilli()
	report, err := p.reconcileAntigravityStorage(ctx, nowMs, true)
	if err != nil {
		slog.Warn("antigravity upgrade storage reconcile failed; will retry on next startup", "error", err)
		return
	}
	if gcState.CompletedMigrations == nil {
		gcState.CompletedMigrations = make(map[string]int64)
	}
	gcState.CompletedMigrations[antigravityReconcileVersionV1] = nowMs
	gcState.LastOrphanSweepMs = nowMs
	if saveErr := saveStorageGCState(stateDir, gcState); saveErr != nil {
		slog.Warn("save storage gc watermark failed", "error", saveErr)
	}
	if report.TotalEnqueued > 0 {
		slog.Info("antigravity upgrade storage reconcile enqueued cleanup",
			"version", antigravityReconcileVersionV1,
			"scanned_files", report.ScannedFiles,
			"protected_ids", report.ProtectedCount,
			"purged_on_disk", report.EnqueuedPurgedOnDisk,
			"archived_checkpoints", report.EnqueuedArchivedStale,
			"over_window", report.EnqueuedOverWindow,
			"orphans", report.EnqueuedOrphans,
			"total_enqueued", report.TotalEnqueued,
			"reclaimable_bytes", report.EstimatedReclaimableByte,
		)
	}
}

func (p *DaemonCorePool) runPeriodicStorageOrphanSweep(ctx context.Context) {
	if p == nil || p.skipStartupRecovery || p.store == nil || p.config == nil || ctx.Err() != nil {
		return
	}
	stateDir := strings.TrimSpace(p.config.Paths().StateDir)
	if stateDir == "" {
		return
	}
	nowMs := time.Now().UnixMilli()
	gcState := loadStorageGCState(stateDir)
	// 若升级自愈水印尚未落盘（例如首次启动阶段中途取消或报错），优先补跑一次升级全量自愈。
	if gcState.CompletedMigrations[antigravityReconcileVersionV1] == 0 {
		p.runUpgradeStorageReconcile(ctx)
		return
	}
	if gcState.LastOrphanSweepMs > 0 && nowMs-gcState.LastOrphanSweepMs < storageReconcilePeriodicInterval.Milliseconds() {
		return
	}
	report, err := p.reconcileAntigravityStorage(ctx, nowMs, false)
	if err != nil {
		slog.Warn("periodic antigravity orphan storage sweep failed", "error", err)
		return
	}
	gcState.LastOrphanSweepMs = nowMs
	_ = saveStorageGCState(stateDir, gcState)
	if report.TotalEnqueued > 0 {
		slog.Info("periodic antigravity storage sweep enqueued cleanup",
			"purged_on_disk", report.EnqueuedPurgedOnDisk,
			"archived_checkpoints", report.EnqueuedArchivedStale,
			"orphans", report.EnqueuedOrphans,
			"total_enqueued", report.TotalEnqueued,
			"reclaimable_bytes", report.EstimatedReclaimableByte,
		)
	}
}

func (p *DaemonCorePool) reconcileAntigravityStorage(
	ctx context.Context,
	nowMs int64,
	includeWindowTrim bool,
) (StorageReconcileReport, error) {
	var report StorageReconcileReport
	rStore, ok := p.store.(contracts.StorageReconcileStore)
	if !ok || rStore == nil {
		report.Skipped = true
		return report, nil
	}
	stateDir := strings.TrimSpace(p.config.Paths().StateDir)
	if stateDir == "" {
		report.Skipped = true
		return report, nil
	}

	// 红线 1：仅扫描 Verdor 自己受管的隔离目录，绝不触碰宿主机原生 ~/.gemini/。
	managedDirs := discoverManagedAntigravityDirs(stateDir)
	if len(managedDirs) == 0 {
		report.Skipped = true
		return report, nil
	}

	settings, _ := p.config.Settings(ctx)
	binPath, explicitMaxCP, effectiveMaxCP := resolveAntigravityReconcileSettings(settings)

	sessions, err := rStore.ListStorageReconcileSessions(ctx)
	if err != nil {
		return report, err
	}
	segIDs, err := rStore.ListStorageReconcileSegmentIDs(ctx)
	if err != nil {
		return report, err
	}
	checkpoints, err := rStore.ListStorageReconcileCheckpoints(ctx)
	if err != nil {
		return report, err
	}

	// 构建「六不删」保护白名单：
	// - 红线 2：全部会话（活跃/休眠/归档）本体 external_session_id
	// - 红线 3：全部跨引擎接续段 session_segments.external_session_id
	// - 红线 4：全部 sessions.redo_stack_json 引用的可重做句柄
	protected := make(map[string]struct{}, len(sessions)+len(segIDs))
	sessByID := make(map[string]contracts.StorageReconcileSession, len(sessions))
	for _, s := range sessions {
		sessByID[s.SessionID] = s
		if id := strings.TrimSpace(s.ExternalSessionID); id != "" {
			protected[id] = struct{}{}
		}
		collectRedoStackProtectedIDs(s.RedoStackJSON, protected)
	}
	for _, sid := range segIDs {
		if id := strings.TrimSpace(sid); id != "" {
			protected[id] = struct{}{}
		}
	}

	// 按会话归纳全部 Antigravity 检查点：区分需保护的窗口内快照 vs 三类数据库确认待回收目标。
	purgedDBIDs := make(map[string]string)   // extID -> originSessionID
	archivedDBIDs := make(map[string]string) // extID -> originSessionID
	overWinDBIDs := make(map[string]string)  // extID -> originSessionID
	clearTurnIDsBySession := make(map[string][]string)

	activeBySession := make(map[string][]contracts.StorageReconcileCheckpoint)
	for _, cp := range checkpoints {
		extID := strings.TrimSpace(cp.PreTurnExternalID)
		if extID == "" {
			continue
		}
		sess, exists := sessByID[cp.SessionID]
		isAgy := !exists || isAntigravityReconcileSession(sess)
		if !isAgy {
			// 非 Antigravity 引擎的检查点 ID 亦一律保护，避免极端跨引擎碰撞。
			if cp.Status != contracts.TurnCheckpointStatusPurged {
				protected[extID] = struct{}{}
			}
			continue
		}

		switch cp.Status {
		case contracts.TurnCheckpointStatusPurged:
			if _, isProt := protected[extID]; !isProt {
				purgedDBIDs[extID] = cp.SessionID
			}
		case contracts.TurnCheckpointStatusSuperseded:
			if exists && sess.ArchivedUnixMs > 0 {
				if _, isProt := protected[extID]; !isProt {
					archivedDBIDs[extID] = cp.SessionID
					clearTurnIDsBySession[cp.SessionID] = append(clearTurnIDsBySession[cp.SessionID], cp.TurnID)
				}
			} else {
				// 活跃会话的 superseded 检查点仍可能参与 /redo，予以保护。
				protected[extID] = struct{}{}
			}
		case contracts.TurnCheckpointStatusActive:
			if exists && sess.ArchivedUnixMs > 0 {
				// 类 2：已归档 Antigravity 会话的历史中间预分叉快照（保留最终本体 external_session_id）。
				if _, isProt := protected[extID]; !isProt {
					archivedDBIDs[extID] = cp.SessionID
					clearTurnIDsBySession[cp.SessionID] = append(clearTurnIDsBySession[cp.SessionID], cp.TurnID)
				}
			} else {
				activeBySession[cp.SessionID] = append(activeBySession[cp.SessionID], cp)
			}
		default:
			protected[extID] = struct{}{}
		}
	}

	// 红线 5 + 类 3：对活跃 Antigravity 会话，按默认窄窗（5 轮，若用户未显式锁死 max_checkpoints）保护最新检查点，
	// 仅在 upgrade 全量自愈时裁剪超出窄窗的历史超窗快照。
	keepWindow := effectiveMaxCP
	if includeWindowTrim && !explicitMaxCP && keepWindow > contracts.DefaultHeavyPreForkRollbackCheckpoints {
		keepWindow = contracts.DefaultHeavyPreForkRollbackCheckpoints
	}
	for sid, list := range activeBySession {
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].TurnSeq != list[j].TurnSeq {
				return list[i].TurnSeq < list[j].TurnSeq
			}
			return list[i].CreatedUnixMs < list[j].CreatedUnixMs
		})
		cut := 0
		if includeWindowTrim && keepWindow >= 0 && len(list) > keepWindow {
			cut = len(list) - keepWindow
		}
		for i, cp := range list {
			extID := strings.TrimSpace(cp.PreTurnExternalID)
			if i < cut {
				if _, isProt := protected[extID]; !isProt {
					overWinDBIDs[extID] = sid
					clearTurnIDsBySession[sid] = append(clearTurnIDsBySession[sid], cp.TurnID)
				}
			} else {
				protected[extID] = struct{}{}
			}
		}
	}

	// 红线 6A：只读扫描每个隔离目录的 conversation_summaries.db，保护所有归属受保护主会话的 SubAgent 子轨迹。
	for _, md := range managedDirs {
		summariesPath := filepath.Join(md.geminiDir, "antigravity-cli", "conversation_summaries.db")
		links, _ := rStore.ReadAntigravityParentLinks(ctx, summariesPath)
		expandProtectedSubagentClosure(links, protected)
	}
	report.ProtectedCount = len(protected)

	// 二次清洗待清映射，确保被 SubAgent 传递闭包新加入 protected 的任何 ID 绝不被误删。
	for id := range protected {
		delete(purgedDBIDs, id)
		delete(archivedDBIDs, id)
		delete(overWinDBIDs, id)
	}

	// 扫描受管隔离目录磁盘文件，仅对真实存在于磁盘上的目标入队发件箱，同步估算可释放字节。
	cooldownMs := storageReconcileOrphanCooldown.Milliseconds()
	purgesBySession := make(map[string][]contracts.PendingExternalPurge)
	var orphanPurges []contracts.PendingExternalPurge
	seenEnqueue := make(map[string]struct{})

	for _, md := range managedDirs {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		convDir := filepath.Join(md.geminiDir, "antigravity-cli", "conversations")
		entries, err := os.ReadDir(convDir)
		if err != nil {
			continue
		}
		profBytes, _ := json.Marshal(reconcilePurgeProfile{
			BinaryPath: binPath,
			GeminiDir:  md.geminiDir,
			AccountID:  md.accountID,
		})
		profJSON := string(profBytes)

		for _, ent := range entries {
			name := ent.Name()
			if !strings.HasSuffix(name, ".db") {
				continue
			}
			fullPath := filepath.Join(convDir, name)
			info, sErr := os.Lstat(fullPath)
			if sErr != nil || info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			extID := strings.TrimSuffix(name, ".db")
			if _, parseErr := uuid.Parse(extID); parseErr != nil {
				continue
			}
			report.ScannedFiles++

			if _, isProt := protected[extID]; isProt {
				continue
			}
			dedupKey := md.geminiDir + "|" + extID
			if _, dup := seenEnqueue[dedupKey]; dup {
				continue
			}

			var (
				originSID string
				matched   bool
			)
			if sid, ok := purgedDBIDs[extID]; ok {
				originSID = sid
				matched = true
				report.EnqueuedPurgedOnDisk++
			} else if sid, ok := archivedDBIDs[extID]; ok {
				originSID = sid
				matched = true
				report.EnqueuedArchivedStale++
			} else if sid, ok := overWinDBIDs[extID]; ok {
				originSID = sid
				matched = true
				report.EnqueuedOverWindow++
			} else {
				// 红线 6B：未登记文件必须超过 24 小时冷却期才按无主孤儿回收，防并发建会或活跃子代理误杀。
				ageMs := nowMs - info.ModTime().UnixMilli()
				if ageMs < cooldownMs {
					continue
				}
				originSID = "storage_reconcile"
				matched = true
				report.EnqueuedOrphans++
			}
			if !matched {
				continue
			}

			seenEnqueue[dedupKey] = struct{}{}
			report.TotalEnqueued++
			report.EstimatedReclaimableByte += info.Size()

			item := contracts.PendingExternalPurge{
				PurgeID:           "purge_" + uuid.NewString(),
				OriginSessionID:   originSID,
				ProviderID:        "antigravity",
				HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ExternalSessionID: extID,
				LaunchProfileJSON: profJSON,
				NextRetryUnixMs:   nowMs,
				CreatedUnixMs:     nowMs,
			}
			if len(clearTurnIDsBySession[originSID]) > 0 {
				purgesBySession[originSID] = append(purgesBySession[originSID], item)
			} else {
				orphanPurges = append(orphanPurges, item)
			}
		}
	}

	// 按会话事务原子清空被回收检查点的外部句柄（保留轻量 Git 快照）并入队发件箱。
	for sid, turnIDs := range clearTurnIDsBySession {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		if err := rStore.ClearTurnCheckpointsExternalOnlyTx(ctx, sid, turnIDs, purgesBySession[sid]); err != nil {
			return report, err
		}
		delete(purgesBySession, sid)
	}
	// 补齐剩余纯发件箱入队项（类 1 滞留 purged 与类 4 超冷却孤儿）。
	for _, list := range purgesBySession {
		orphanPurges = append(orphanPurges, list...)
	}
	if len(orphanPurges) > 0 {
		if err := rStore.EnqueueExternalPurges(ctx, orphanPurges); err != nil {
			return report, err
		}
	}
	if report.TotalEnqueued > 0 {
		p.notifyPurgeWorker()
	}
	return report, nil
}

// ==============================
// 私有隔离目录发现、保护闭包与水印持久化助手
// ==============================

func discoverManagedAntigravityDirs(stateDir string) []managedAntigravityDir {
	trimmed := strings.TrimSpace(stateDir)
	if trimmed == "" {
		return nil
	}
	var out []managedAntigravityDir
	agyClean := filepath.Join(trimmed, "harness-profiles", "agy-clean")
	if info, err := os.Lstat(agyClean); err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
		out = append(out, managedAntigravityDir{accountID: "default", geminiDir: agyClean})
	}
	acctsRoot := filepath.Join(trimmed, "harness-accounts", "antigravity")
	entries, err := os.ReadDir(acctsRoot)
	if err == nil {
		for _, ent := range entries {
			name := ent.Name()
			if !ent.IsDir() || name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
				continue
			}
			acctDir := filepath.Join(acctsRoot, name)
			if info, aErr := os.Lstat(acctDir); aErr != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			gemDir := filepath.Join(acctDir, ".gemini")
			if info, gErr := os.Lstat(gemDir); gErr == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
				out = append(out, managedAntigravityDir{accountID: name, geminiDir: gemDir})
			}
		}
	}
	return out
}

func resolveAntigravityReconcileSettings(settings *contracts.SettingsConfig) (binPath string, explicitMaxCP bool, effectiveMaxCP int) {
	effectiveMaxCP = contracts.DefaultMaxRollbackCheckpoints
	if settings == nil {
		return "", false, effectiveMaxCP
	}
	var agyOpts map[string]string
	if settings.Harnesses != nil {
		if entry, ok := settings.Harnesses["antigravity"]; ok {
			binPath = strings.TrimSpace(entry.BinaryPath)
			agyOpts = entry.Options
		}
	}
	explicitMaxCP = contracts.HasExplicitMaxRollbackCheckpoints(settings.Rollback, agyOpts)
	effectiveMaxCP = contracts.ResolveMaxRollbackCheckpoints(settings.Rollback, agyOpts)
	return binPath, explicitMaxCP, effectiveMaxCP
}

func isAntigravityReconcileSession(s contracts.StorageReconcileSession) bool {
	return s.HarnessKind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY ||
		strings.EqualFold(strings.TrimSpace(s.ProviderID), "antigravity")
}

func collectRedoStackProtectedIDs(rawJSON string, protected map[string]struct{}) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return
	}
	var stack []contracts.RollbackRedoEntry
	if err := json.Unmarshal([]byte(trimmed), &stack); err != nil {
		return
	}
	for _, entry := range stack {
		if id := strings.TrimSpace(entry.Token.PreviousExternalSessionID); id != "" {
			protected[id] = struct{}{}
		}
		if id := strings.TrimSpace(entry.Token.WorkingCopyExternalID); id != "" {
			protected[id] = struct{}{}
		}
		for _, anc := range entry.SupersededAnchors {
			if id := strings.TrimSpace(anc.PreTurnExternalID); id != "" {
				protected[id] = struct{}{}
			}
		}
	}
}

func expandProtectedSubagentClosure(links []contracts.AntigravityParentLink, protected map[string]struct{}) {
	if len(links) == 0 || len(protected) == 0 {
		return
	}
	for changed := true; changed; {
		changed = false
		for _, link := range links {
			if _, already := protected[link.ConversationID]; already {
				continue
			}
			_, parentProt := protected[link.ParentID]
			_, spawnerProt := protected[link.SpawnerID]
			if parentProt || spawnerProt {
				protected[link.ConversationID] = struct{}{}
				changed = true
			}
		}
	}
}

func loadStorageGCState(stateDir string) storageGCState {
	path := filepath.Join(stateDir, storageGCStateFileName)
	info, err := os.Lstat(path)
	if err != nil || info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return storageGCState{}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return storageGCState{}
	}
	var st storageGCState
	if err := json.Unmarshal(raw, &st); err != nil {
		return storageGCState{}
	}
	return st
}

func saveStorageGCState(stateDir string, st storageGCState) error {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(stateDir, storageGCStateFileName)
	if info, err := os.Lstat(path); err == nil && (info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
		return fmt.Errorf("refuse overwriting non-regular storage gc state file %q", path)
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(stateDir, ".storage-gc-state-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if runtime.GOOS != "windows" {
		_ = tmp.Chmod(0o600)
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
