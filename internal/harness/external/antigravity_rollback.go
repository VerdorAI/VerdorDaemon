package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/google/uuid"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Antigravity 外部快照隔离安全销毁实现（design/0040 & design/0042 & BUG 0197）
// ==============================

const antigravityPurgeBatchChunkSize = 16 // 单次 `agy conversations clean --yes <id...>` 批量清理上限

var (
	_ contracts.HarnessStoragePurger      = (*AntigravityDriver)(nil)
	_ contracts.HarnessStorageBatchPurger = (*AntigravityDriver)(nil)
)

type antigravityPurgeProfile struct {
	BinaryPath string `json:"binary_path,omitempty"`
	GeminiDir  string `json:"gemini_dir,omitempty"`
	AccountID  string `json:"account_id,omitempty"`
	Managed    bool   `json:"managed,omitempty"`
}

func buildAntigravityPurgeProfileJSON(binPath, accountID string, isoProfile *AntigravityIsolationProfile) string {
	prof := antigravityPurgeProfile{
		BinaryPath: strings.TrimSpace(binPath),
		AccountID:  strings.TrimSpace(accountID),
	}
	if isoProfile != nil {
		// 仅记录脱敏隔离目录路径（不含任何明文密钥或 Token），用于还原 agy conversations clean 的隔离域。
		for i := 0; i < len(isoProfile.ExtraACPArgs); i++ {
			arg := isoProfile.ExtraACPArgs[i]
			if arg == "--gemini-dir" && i+1 < len(isoProfile.ExtraACPArgs) {
				prof.GeminiDir = strings.TrimSpace(isoProfile.ExtraACPArgs[i+1])
				break
			}
			if strings.HasPrefix(arg, "--gemini-dir=") {
				prof.GeminiDir = strings.TrimSpace(strings.TrimPrefix(arg, "--gemini-dir="))
				break
			}
		}
		if prof.GeminiDir == "" && strings.TrimSpace(isoProfile.ProfileDir) != "" {
			prof.GeminiDir = strings.TrimSpace(isoProfile.ProfileDir)
		}
	}
	raw, err := json.Marshal(prof)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，在无锁后台 Worker 中调用
// `agy conversations clean --yes <externalSessionID>` 物理回收 Antigravity 预分叉快照与废弃会话。
//
// 实机契约（BUG 0197）：`agy conversations clean` 不读取 `GEMINI_DIR` 且不支持 `--gemini-dir`，
// 仅按 `$HOME/.gemini/antigravity-cli/conversations/` 解析目标目录；本实现通过受控 `HOME`
//（对 `acct_*` 直接指向隔离账号根目录，对 `agy-clean` 创建 `0700` 临时单层 `.gemini` 桥接目录）
// 精确路由，并在命令返回后强制通过 `os.Lstat` 复核磁盘文件是否已真正移除，绝不将误查宿主目录的
// `not found` 静默当作幂等成功。
func (d *AntigravityDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	errs := d.PurgeExternalSessionsBatch(ctx, []contracts.HarnessStoragePurgeTarget{target})
	return errs[0]
}

// PurgeExternalSessionsBatch 实现 [contracts.HarnessStorageBatchPurger]，按 `(binaryPath, geminiDir)`
// 聚合多条同域待清理快照并分批执行 `agy conversations clean --yes <id1> <id2> ...`，
// 同步驱动 `agy` 清理 `conversation_summaries.db` FTS5 索引与 `brain/<id>`，并逐条 `os.Lstat` 验盘。
func (d *AntigravityDriver) PurgeExternalSessionsBatch(
	ctx context.Context,
	targets []contracts.HarnessStoragePurgeTarget,
) map[int]error {
	result := make(map[int]error)
	if len(targets) == 0 {
		return result
	}
	if ctx == nil {
		ctx = context.Background()
	}

	type batchItem struct {
		index int
		extID string
	}
	type batchGroupKey struct {
		binPath   string
		geminiDir string
	}

	groups := make(map[batchGroupKey][]batchItem)
	groupOrder := make([]batchGroupKey, 0)
	resolvedDefaultBin := ""
	resolvedDefaultBinDone := false
	var resolvedDefaultBinErr error

	for idx, target := range targets {
		extID := strings.TrimSpace(target.ExternalSessionID)
		if extID == "" {
			continue
		}
		if !isSafeAntigravityConversationID(extID) {
			result[idx] = fmt.Errorf("invalid antigravity conversation id %q", extID)
			continue
		}

		var prof antigravityPurgeProfile
		if trimmed := strings.TrimSpace(target.LaunchProfileJSON); trimmed != "" && trimmed != "{}" {
			_ = json.Unmarshal([]byte(trimmed), &prof)
		}
		// 托管版官方 antigravity-acp 服务器不具备 `agy conversations clean` 子命令，走池级 ACP session/delete。
		if prof.Managed {
			if err := purgeACPSessionFromPool(ctx, d.pool, extID); err != nil {
				result[idx] = err
			}
			continue
		}

		binPath := strings.TrimSpace(prof.BinaryPath)
		if binPath == "" {
			if !resolvedDefaultBinDone {
				resolvedDefaultBin, resolvedDefaultBinErr = resolveAgyBinary(nil, nil)
				resolvedDefaultBinDone = true
			}
			if resolvedDefaultBinErr != nil {
				result[idx] = fmt.Errorf("resolve agy for purge: %w", resolvedDefaultBinErr)
				continue
			}
			binPath = resolvedDefaultBin
		}

		geminiDir, alreadyGone := d.resolvePurgeGeminiDir(prof, extID)
		if alreadyGone {
			continue
		}

		key := batchGroupKey{binPath: binPath, geminiDir: geminiDir}
		if _, exists := groups[key]; !exists {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(groups[key], batchItem{index: idx, extID: extID})
	}

	for _, key := range groupOrder {
		items := groups[key]
		for start := 0; start < len(items); start += antigravityPurgeBatchChunkSize {
			if ctx.Err() != nil {
				for _, rem := range items[start:] {
					result[rem.index] = ctx.Err()
				}
				break
			}
			end := start + antigravityPurgeBatchChunkSize
			if end > len(items) {
				end = len(items)
			}
			chunk := items[start:end]
			ids := make([]string, len(chunk))
			for i, it := range chunk {
				ids[i] = it.extID
			}
			chunkErrs := d.runAntigravityCleanChunk(ctx, key.binPath, key.geminiDir, ids)
			for i, it := range chunk {
				if err := chunkErrs[i]; err != nil {
					result[it.index] = err
				}
			}
		}
	}

	return result
}

// ==============================
// 私有隔离域解析、受控 HOME 桥接与删后磁盘复核
// ==============================

// resolvePurgeGeminiDir 解析本次清理应作用的 Antigravity 隔离目录；
// 当 LaunchProfileJSON 缺失 gemini_dir（例如归档/压缩或旧版发件箱记录）时，按 account_id 与受管状态目录兜底定位，
// 绝不在受管场景下静默误查宿主机 ~/.gemini/。
func (d *AntigravityDriver) resolvePurgeGeminiDir(prof antigravityPurgeProfile, extID string) (geminiDir string, alreadyGone bool) {
	if trimmed := strings.TrimSpace(prof.GeminiDir); trimmed != "" {
		return filepath.Clean(trimmed), false
	}
	stateDir := ""
	if d != nil {
		stateDir = strings.TrimSpace(d.stateDir)
	}
	if stateDir == "" {
		return "", false
	}

	acctID := strings.TrimSpace(prof.AccountID)
	if acctID != "" {
		if strings.EqualFold(acctID, "default") {
			return filepath.Join(stateDir, "harness-profiles", "agy-clean"), false
		}
		if isSafeSinglePathSegment(acctID) {
			return filepath.Join(stateDir, "harness-accounts", "antigravity", acctID, ".gemini"), false
		}
	}

	// 旧版发件箱或历史归档记录可能既无 gemini_dir 也无 account_id：优先在全部受管隔离目录中精准定位。
	for _, candidate := range listManagedAntigravityGeminiDirs(stateDir) {
		if antigravitySnapshotExistsOnDisk(candidate, extID) {
			return candidate, false
		}
	}

	// 若任何受管隔离目录均无该快照，仅当宿主机默认 ~/.gemini 中真实存在时放行默认目录（兼容 passthrough），
	// 否则按幂等已不存在直接返回，避免无意义拉起子进程。
	if homeDir, err := os.UserHomeDir(); err == nil && strings.TrimSpace(homeDir) != "" {
		hostGemini := filepath.Join(homeDir, ".gemini")
		if antigravitySnapshotExistsOnDisk(hostGemini, extID) {
			return hostGemini, false
		}
	}
	return "", true
}

func listManagedAntigravityGeminiDirs(stateDir string) []string {
	trimmed := strings.TrimSpace(stateDir)
	if trimmed == "" {
		return nil
	}
	out := make([]string, 0, 4)
	agyClean := filepath.Join(trimmed, "harness-profiles", "agy-clean")
	if info, err := os.Lstat(agyClean); err == nil && info.IsDir() {
		out = append(out, agyClean)
	}
	acctsRoot := filepath.Join(trimmed, "harness-accounts", "antigravity")
	entries, err := os.ReadDir(acctsRoot)
	if err == nil {
		for _, ent := range entries {
			if !ent.IsDir() || !isSafeSinglePathSegment(ent.Name()) {
				continue
			}
			gemDir := filepath.Join(acctsRoot, ent.Name(), ".gemini")
			if info, sErr := os.Lstat(gemDir); sErr == nil && info.IsDir() {
				out = append(out, gemDir)
			}
		}
	}
	return out
}

func (d *AntigravityDriver) runAntigravityCleanChunk(
	ctx context.Context,
	binPath, geminiDir string,
	ids []string,
) map[int]error {
	errs := make(map[int]error)
	if len(ids) == 0 {
		return errs
	}

	// 批量场景下优先跳过磁盘上已不存在的条目，避免 agy 因单个缺失 ID 提前中止整批删除；
	// 若全批次均不存在于已存在的 conversations 目录中则直接幂等完成；若目录本身尚未创建（如单测 mock），保留原有调用一次。
	var (
		runIndices []int
		runIDs     []string
	)
	convDirExists := false
	if geminiDir != "" {
		if info, err := os.Lstat(filepath.Join(geminiDir, "antigravity-cli", "conversations")); err == nil && info.IsDir() {
			convDirExists = true
		}
	}
	for i, id := range ids {
		if !convDirExists || antigravitySnapshotExistsOnDisk(geminiDir, id) {
			runIndices = append(runIndices, i)
			runIDs = append(runIDs, id)
		}
	}
	if len(runIDs) == 0 {
		return errs
	}

	cmdOut, cmdErr, usedFallbackRemove := d.execAntigravityCleanCommand(ctx, binPath, geminiDir, runIDs)
	if usedFallbackRemove {
		for _, idx := range runIndices {
			if antigravitySnapshotExistsOnDisk(geminiDir, ids[idx]) {
				errs[idx] = fmt.Errorf("fallback cleanup failed to remove antigravity snapshot %s: %w", ids[idx], cmdErr)
			}
		}
		return errs
	}

	// 强制删后磁盘存在性复核（BUG 0197 核心防线）：严禁因 not found 静默吞错而留下滞留 .db。
	var stillRemaining []int
	for _, idx := range runIndices {
		if geminiDir != "" && antigravitySnapshotExistsOnDisk(geminiDir, ids[idx]) {
			stillRemaining = append(stillRemaining, idx)
		}
	}

	// 多 ID 批次遇到部分失败（例如其中某个 ID 在并发期间消失导致 CLI 中止后续删除）时，对滞留项逐一重试。
	if len(stillRemaining) > 0 && len(runIndices) > 1 {
		for _, idx := range stillRemaining {
			singleOut, singleErr, singleFallback := d.execAntigravityCleanCommand(ctx, binPath, geminiDir, []string{ids[idx]})
			if geminiDir != "" && antigravitySnapshotExistsOnDisk(geminiDir, ids[idx]) {
				if singleFallback {
					errs[idx] = fmt.Errorf("fallback cleanup failed to remove antigravity snapshot %s: %w", ids[idx], singleErr)
				} else {
					errs[idx] = fmt.Errorf("agy conversations clean left snapshot %s on disk in %s (err=%v, output=%s)",
						ids[idx], geminiDir, singleErr, strings.TrimSpace(singleOut))
				}
				continue
			}
			if singleErr != nil && !isBenignAgyCleanNotFound(singleOut) {
				errs[idx] = fmt.Errorf("agy conversations clean %s failed: %w (output: %s)", ids[idx], singleErr, strings.TrimSpace(singleOut))
			}
		}
		return errs
	}

	if len(stillRemaining) > 0 {
		for _, idx := range stillRemaining {
			errs[idx] = fmt.Errorf("agy conversations clean left snapshot %s on disk in %s (err=%v, output=%s)",
				ids[idx], geminiDir, cmdErr, strings.TrimSpace(cmdOut))
		}
		return errs
	}

	if cmdErr != nil && !isBenignAgyCleanNotFound(cmdOut) {
		for _, idx := range runIndices {
			errs[idx] = fmt.Errorf("agy conversations clean %s failed: %w (output: %s)", ids[idx], cmdErr, strings.TrimSpace(cmdOut))
		}
	}
	return errs
}

func (d *AntigravityDriver) execAntigravityCleanCommand(
	ctx context.Context,
	binPath, geminiDir string,
	ids []string,
) (output string, err error, usedFallbackRemove bool) {
	var (
		homeOverride string
		cleanupDir   string
	)
	if geminiDir != "" {
		cleaned := filepath.Clean(geminiDir)
		if filepath.Base(cleaned) == ".gemini" {
			homeOverride = filepath.Dir(cleaned)
		} else {
			bridgeHome, bErr := os.MkdirTemp("", "verdor-agy-clean-*")
			if bErr != nil {
				return "", fmt.Errorf("create temp bridge home for agy clean: %w", bErr), false
			}
			if chErr := os.Chmod(bridgeHome, 0o700); chErr != nil && runtime.GOOS != "windows" {
				_ = os.RemoveAll(bridgeHome)
				return "", fmt.Errorf("chmod temp bridge home: %w", chErr), false
			}
			linkPath := filepath.Join(bridgeHome, ".gemini")
			if symErr := os.Symlink(cleaned, linkPath); symErr != nil {
				_ = os.RemoveAll(bridgeHome)
				// Windows 无符号链接权限等受限环境下，降级为受控 os.OpenRoot 白名单物理删除，严禁越界或跟随软链。
				remErr := removeAntigravitySnapshotFilesSafe(cleaned, ids)
				return "", remErr, true
			}
			homeOverride = bridgeHome
			cleanupDir = bridgeHome
		}
	}
	if cleanupDir != "" {
		defer func() { _ = os.RemoveAll(cleanupDir) }()
	}

	args := make([]string, 0, 3+len(ids))
	args = append(args, "conversations", "clean", "--yes")
	args = append(args, ids...)

	cmd := utility.NewHiddenCommandContext(ctx, binPath, args...)
	env := enrichedProcessEnv(applyHarnessProxyBaseEnv(d.networkProxy()), filepath.Dir(binPath))
	if geminiDir != "" {
		env = setEnvVar(env, "GEMINI_DIR", geminiDir)
	}
	if homeOverride != "" {
		env = setEnvVar(env, "HOME", homeOverride)
		if runtime.GOOS == "windows" {
			env = setEnvVar(env, "USERPROFILE", homeOverride)
		}
	}
	cmd.Env = netproxy.FinalizeChildEnv(env)

	out, runErr := cmd.CombinedOutput()
	return string(out), runErr, false
}

// removeAntigravitySnapshotFilesSafe 在无法构造 .gemini 符号链接桥接的受限平台下，
// 通过 os.OpenRoot 将删除范围死锁在 `<geminiDir>/antigravity-cli/conversations/` 内，
// 仅删除严格通过 UUID 校验且非符号链接的 `.db` / `.db-wal` / `.db-shm` 文件。
func removeAntigravitySnapshotFilesSafe(geminiDir string, ids []string) error {
	convDir := filepath.Join(filepath.Clean(geminiDir), "antigravity-cli", "conversations")
	root, err := os.OpenRoot(convDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = root.Close() }()

	var firstErr error
	for _, id := range ids {
		if _, parseErr := uuid.Parse(id); parseErr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("refuse unsafe non-uuid fallback removal for %q", id)
			}
			continue
		}
		for _, suffix := range []string{".db", ".db-wal", ".db-shm"} {
			name := id + suffix
			info, statErr := root.Lstat(name)
			if statErr != nil {
				if errors.Is(statErr, os.ErrNotExist) {
					continue
				}
				if firstErr == nil {
					firstErr = statErr
				}
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
				if firstErr == nil {
					firstErr = fmt.Errorf("refuse removing non-regular snapshot entry %q", name)
				}
				continue
			}
			if rmErr := root.Remove(name); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				if firstErr == nil {
					firstErr = rmErr
				}
			}
		}
	}
	return firstErr
}

func antigravitySnapshotPath(geminiDir, extID string) string {
	if strings.TrimSpace(geminiDir) == "" || !isSafeAntigravityConversationID(extID) {
		return ""
	}
	return filepath.Join(filepath.Clean(geminiDir), "antigravity-cli", "conversations", extID+".db")
}

func antigravitySnapshotExistsOnDisk(geminiDir, extID string) bool {
	p := antigravitySnapshotPath(geminiDir, extID)
	if p == "" {
		return false
	}
	_, err := os.Lstat(p)
	return err == nil
}

func isBenignAgyCleanNotFound(out string) bool {
	lower := strings.ToLower(out)
	return strings.Contains(lower, "not found") ||
		strings.Contains(lower, "no conversations") ||
		strings.Contains(lower, "does not exist") ||
		strings.Contains(lower, "unknown conversation")
}

func isSafeAntigravityConversationID(id string) bool {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		return false
	}
	return !strings.ContainsAny(trimmed, "/\\\x00")
}

func isSafeSinglePathSegment(seg string) bool {
	trimmed := strings.TrimSpace(seg)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		return false
	}
	return !strings.ContainsAny(trimmed, "/\\\x00")
}

func setEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	for i, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}
