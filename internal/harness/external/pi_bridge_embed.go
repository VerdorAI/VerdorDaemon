package external

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 Pi 内嵌桥接扩展资产释放函数
// ==============================

//go:embed assets/verdor_bridge.mjs
var verdorBridgeMJS []byte

// EnsurePiBridgeExtension 将随二进制内嵌的零依赖桥接扩展 `verdor_bridge.mjs` 按内容哈希原子释放至
// `<stateDir>/harness-profiles/pi-bridge/verdor-bridge-<sha8>.mjs`（权限 `0600`），
// 拒绝覆盖或穿透任何符号链接，并顺带清理同目录下的旧哈希版本文件。
func EnsurePiBridgeExtension(stateDir string) (string, error) {
	trimmedState := strings.TrimSpace(stateDir)
	if trimmedState == "" {
		return "", fmt.Errorf("%w: state directory is required to materialize pi bridge extension", contracts.ErrPreconditionFailed)
	}
	if len(verdorBridgeMJS) == 0 {
		return "", fmt.Errorf("embedded pi bridge extension asset is empty")
	}

	bridgeDir := filepath.Join(trimmedState, "harness-profiles", "pi-bridge")
	profileMu := lockAntigravityProfileDir(bridgeDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	if err := ensureRealDirUnderRoot(trimmedState, bridgeDir); err != nil {
		return "", fmt.Errorf("prepare pi bridge dir %q: %w", bridgeDir, err)
	}

	sum := sha256.Sum256(verdorBridgeMJS)
	shortHash := hex.EncodeToString(sum[:])[:8]
	targetName := fmt.Sprintf("verdor-bridge-%s.mjs", shortHash)
	targetPath := filepath.Join(bridgeDir, targetName)

	// 先清理同目录旧版本或陈旧符号链接（仅单层 os.Lstat + os.Remove，绝不追随软链）。
	entries, err := os.ReadDir(bridgeDir)
	if err != nil {
		return "", fmt.Errorf("read pi bridge dir %q: %w", bridgeDir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "verdor-bridge-") || !strings.HasSuffix(name, ".mjs") {
			continue
		}
		if name == targetName {
			continue
		}
		entryPath := filepath.Join(bridgeDir, name)
		_ = removeEntryNoFollow(entryPath)
	}

	// 若目标路径已存在：符号链接直接单层摘除，内容完全一致的普通文件直接复用。
	if st, lerr := os.Lstat(targetPath); lerr == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			if rmErr := os.Remove(targetPath); rmErr != nil {
				return "", fmt.Errorf("remove symlink at pi bridge target %q: %w", targetPath, rmErr)
			}
		} else if st.Mode().IsRegular() {
			if existing, rerr := os.ReadFile(targetPath); rerr == nil && string(existing) == string(verdorBridgeMJS) {
				_ = os.Chmod(targetPath, 0o600)
				return targetPath, nil
			}
		} else if st.IsDir() {
			return "", fmt.Errorf("pi bridge target %q is unexpectedly a directory", targetPath)
		}
	} else if !os.IsNotExist(lerr) {
		return "", fmt.Errorf("lstat pi bridge target %q: %w", targetPath, lerr)
	}

	tmpFile, err := os.CreateTemp(bridgeDir, ".verdor-bridge-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp pi bridge file in %q: %w", bridgeDir, err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}

	if err := tmpFile.Chmod(0o600); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("chmod temp pi bridge file %q: %w", tmpPath, err)
	}
	if _, err := tmpFile.Write(verdorBridgeMJS); err != nil {
		cleanupTmp()
		return "", fmt.Errorf("write temp pi bridge file %q: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("close temp pi bridge file %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("atomic rename pi bridge file to %q: %w", targetPath, err)
	}
	return targetPath, nil
}
