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
	BinaryPath    string `json:"binary_path,omitempty"`
	GeminiDir     string `json:"gemini_dir,omitempty"`
	AccountID     string `json:"account_id,omitempty"`
	IsolationMode string `json:"isolation_mode,omitempty"`
	Managed       bool   `json:"managed,omitempty"`
}

func buildAntigravityPurgeProfileJSON(binPath, accountID string, isoProfile *AntigravityIsolationProfile) string {
	prof := antigravityPurgeProfile{
		BinaryPath: strings.TrimSpace(binPath),
		AccountID:  strings.TrimSpace(accountID),
	}
	if isoProfile != nil {
		prof.IsolationMode = strings.TrimSpace(isoProfile.Mode)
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
//（对 `acct_*` 直接指向隔离账号根目录，对 `agy-clean` 创建 `0700` 临时单层 `.gemini` 桥接目录，
// 对 `passthrough` 精确路由宿主机 `~/.gemini`）执行删除，并在命令返回后强制通过 `os.Lstat`
// 复核磁盘文件是否已真正移除，绝不将误查目录的 `not found` 静默当作幂等成功。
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

		geminiDir, alreadyGone, resolveErr := d.resolvePurgeGeminiDir(prof, extID)
		if resolveErr != nil {
			result[idx] = resolveErr
			continue
		}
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

// resolvePurgeGeminiDir 解析本次清理应作用的 Antigravity 配置目录（兼容 verdor_managed 与 passthrough）：
//   - 显式携带 GeminiDir 时必须为绝对路径；
//   - 显式 passthrough 模式直指宿主机 ~/.gemini/，绝不误导向 agy-clean（P1-1）；
//   - 缺省 isolation_mode 且 account_id == "default" 时，优先命中 agy-clean，再兜底探测宿主机 ~/.gemini/；
//   - 独立账号 account_id == "acct_*" 精准路由至 harness-accounts/antigravity/<acct_id>/.gemini。
func (d *AntigravityDriver) resolvePurgeGeminiDir(prof antigravityPurgeProfile, extID string) (geminiDir string, alreadyGone bool, err error) {
	if trimmed := strings.TrimSpace(prof.GeminiDir); trimmed != "" {
		cleaned := filepath.Clean(trimmed)
		if !filepath.IsAbs(cleaned) {
			return "", false, fmt.Errorf("refuse relative antigravity gemini_dir %q", trimmed)
		}
		return cleaned, false, nil
	}
	if strings.EqualFold(strings.TrimSpace(prof.IsolationMode), contracts.HarnessIsolationModePassthrough) {
		if homeDir, hErr := os.UserHomeDir(); hErr == nil && strings.TrimSpace(homeDir) != "" {
			return filepath.Join(homeDir, ".gemini"), false, nil
		}
		return "", false, nil
	}

	stateDir := ""
	if d != nil {
		stateDir = strings.TrimSpace(d.stateDir)
	}
	if stateDir == "" {
		return "", false, nil
	}

	acctID := strings.TrimSpace(prof.AccountID)
	if acctID != "" && !strings.EqualFold(acctID, "default") {
		if !isSafeSinglePathSegment(acctID) {
			return "", false, fmt.Errorf("invalid antigravity account_id %q for purge", acctID)
		}
		return filepath.Join(stateDir, "harness-accounts", "antigravity", acctID, ".gemini"), false, nil
	}

	if strings.EqualFold(acctID, "default") {
		agyClean := filepath.Join(stateDir, "harness-profiles", "agy-clean")
		if isRegularDirChain(stateDir, "harness-profiles", "agy-clean") && antigravitySnapshotExistsOnDisk(agyClean, extID) {
			return agyClean, false, nil
		}
		// 兼容旧版归档/删会话记录（未写 isolation_mode）：若 agy-clean 中不存在而宿主 ~/.gemini 中存在，说明源自 passthrough。
		if homeDir, hErr := os.UserHomeDir(); hErr == nil && strings.TrimSpace(homeDir) != "" {
			hostGemini := filepath.Join(homeDir, ".gemini")
			if antigravitySnapshotExistsOnDisk(hostGemini, extID) {
				return hostGemini, false, nil
			}
		}
		return "", true, nil
	}

	// 既无 gemini_dir 也无 account_id 的极旧发件箱记录：优先在全部受管隔离目录中精准定位。
	for _, candidate := range listManagedAntigravityGeminiDirs(stateDir) {
		if antigravitySnapshotExistsOnDisk(candidate, extID) {
			return candidate, false, nil
		}
	}
	if homeDir, hErr := os.UserHomeDir(); hErr == nil && strings.TrimSpace(homeDir) != "" {
		hostGemini := filepath.Join(homeDir, ".gemini")
		if antigravitySnapshotExistsOnDisk(hostGemini, extID) {
			return hostGemini, false, nil
		}
	}
	return "", true, nil
}

func listManagedAntigravityGeminiDirs(stateDir string) []string {
	trimmed := strings.TrimSpace(stateDir)
	if trimmed == "" || !isRegularDirChain(trimmed) {
		return nil
	}
	out := make([]string, 0, 4)
	if isRegularDirChain(trimmed, "harness-profiles", "agy-clean") {
		out = append(out, filepath.Join(trimmed, "harness-profiles", "agy-clean"))
	}
	if isRegularDirChain(trimmed, "harness-accounts", "antigravity") {
		acctsRoot := filepath.Join(trimmed, "harness-accounts", "antigravity")
		entries, err := os.ReadDir(acctsRoot)
		if err == nil {
			for _, ent := range entries {
				if !ent.IsDir() || !isSafeSinglePathSegment(ent.Name()) {
					continue
				}
				if isRegularDirChain(acctsRoot, ent.Name(), ".gemini") {
					out = append(out, filepath.Join(acctsRoot, ent.Name(), ".gemini"))
				}
			}
		}
	}
	return out
}

func isRegularDirChain(base string, parts ...string) bool {
	cur := filepath.Clean(base)
	info, err := os.Lstat(cur)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return false
	}
	for _, part := range parts {
		cur = filepath.Join(cur, part)
		info, err = os.Lstat(cur)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return false
		}
	}
	return true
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

	var (
		runIndices []int
		runIDs     []string
	)
	convDirExists := false
	if geminiDir != "" && isRegularDirChain(geminiDir, "antigravity-cli", "conversations") {
		convDirExists = true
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

	// 仅在多 ID 批次取得部分进展或因单个缺失 ID 中断（not found）时降级逐条补删，
	// 系统性故障（全批失败且非 not found）直接上报失败，避免 17 倍串行子进程重试风暴（P1-4.2）。
	shouldRetryIndividually := len(stillRemaining) > 0 && len(runIndices) > 1 &&
		(len(stillRemaining) < len(runIndices) || isBenignAgyCleanNotFound(cmdOut))
	if shouldRetryIndividually {
		for _, idx := range stillRemaining {
			if ctx.Err() != nil {
				errs[idx] = ctx.Err()
				continue
			}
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
		if !filepath.IsAbs(cleaned) {
			return "", fmt.Errorf("refuse relative antigravity gemini_dir %q", geminiDir), false
		}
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
		env = overlayProcessEnvKey(env, "GEMINI_DIR", geminiDir)
	}
	if homeOverride != "" {
		env = overlayProcessEnvKey(env, "HOME", homeOverride)
		if runtime.GOOS == "windows" {
			env = overlayProcessEnvKey(env, "USERPROFILE", homeOverride)
		}
	}
	cmd.Env = netproxy.FinalizeChildEnv(env)

	out, runErr := cmd.CombinedOutput()
	return string(out), runErr, false
}

// removeAntigravitySnapshotFilesSafe 在无法构造 .gemini 符号链接桥接的受限平台下，
// 通过 os.OpenRoot 将删除范围死锁在 `<geminiDir>/antigravity-cli/conversations/` 与 `brain/` 内，
// 仅删除严格通过 UUID 校验且非符号链接的 `.db` / `.db-wal` / `.db-shm` 文件与对应 brain 目录。
func removeAntigravitySnapshotFilesSafe(geminiDir string, ids []string) error {
	cleaned := filepath.Clean(geminiDir)
	if !filepath.IsAbs(cleaned) {
		return fmt.Errorf("refuse non-absolute geminiDir %q", geminiDir)
	}
	convDir := filepath.Join(cleaned, "antigravity-cli", "conversations")
	root, err := os.OpenRoot(convDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = root.Close() }()

	var brainRoot *os.Root
	brainDir := filepath.Join(cleaned, "antigravity-cli", "brain")
	if isRegularDirChain(cleaned, "antigravity-cli", "brain") {
		if br, bErr := os.OpenRoot(brainDir); bErr == nil {
			brainRoot = br
			defer func() { _ = brainRoot.Close() }()
		}
	}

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
		if brainRoot != nil {
			if bInfo, bErr := brainRoot.Lstat(id); bErr == nil && bInfo.IsDir() && bInfo.Mode()&os.ModeSymlink == 0 {
				_ = brainRoot.RemoveAll(id)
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
