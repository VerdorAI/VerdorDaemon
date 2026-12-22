package plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// ==============================
// 插件私有凭据隔离读写（0600，拒软链）
// ==============================

const secretsFileName = "secrets.json"

var secretPlaceholderRegex = regexp.MustCompile(`\$\{SECRET:([A-Za-z_][A-Za-z0-9_]*)\}`)

type pluginSecretsFile struct {
	SchemaVersion int               `json:"schema_version"`
	Values        map[string]string `json:"values"`
}

// SavePluginSecrets 将插件敏感环境变量以 0600 权限原子写入 `<pluginDataDir>/secrets.json`。
//
// 依据 spec/0005 与 design/0028 严格校验目标目录与文件非符号链接，防止通过软链覆盖宿主敏感文件。
func SavePluginSecrets(pluginDataDir string, values map[string]string) error {
	dir := strings.TrimSpace(pluginDataDir)
	if dir == "" {
		return errors.New("plugin data directory is empty")
	}
	if err := ensurePrivateRealDir(dir); err != nil {
		return err
	}

	target := filepath.Join(dir, secretsFileName)
	if st, err := os.Lstat(target); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			return fmt.Errorf("secrets file %q must be a regular file (symlinks forbidden)", target)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat secrets file %q: %w", target, err)
	}

	clean := make(map[string]string, len(values))
	for k, v := range values {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		clean[key] = v
	}

	payload, err := json.MarshalIndent(pluginSecretsFile{
		SchemaVersion: 1,
		Values:        clean,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal plugin secrets: %w", err)
	}
	payload = append(payload, '\n')

	tmp, err := os.CreateTemp(dir, ".secrets-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp secrets file: %w", err)
	}
	tmpName := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp secrets file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp secrets file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp secrets file: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("rename temp secrets file: %w", err)
	}
	cleanupTmp = false
	return nil
}

// LoadPluginSecrets 读取 `<pluginDataDir>/secrets.json` 中的插件凭据映射；文件不存在时返回空映射。
// 同时兼容新版带 `schema_version` + `values` 的信封格式与早期扁平 JSON 键值对格式。
func LoadPluginSecrets(pluginDataDir string) (map[string]string, error) {
	vals, _, err := LoadPluginSecretsWithMeta(pluginDataDir)
	return vals, err
}

// LoadPluginSecretsWithMeta 读取 `<pluginDataDir>/secrets.json` 中的插件凭据映射与文件最近修改毫秒时间戳。
// 文件不存在时返回空映射与 0 时间戳；严格拒绝符号链接与非常规文件。
func LoadPluginSecretsWithMeta(pluginDataDir string) (map[string]string, int64, error) {
	dir := strings.TrimSpace(pluginDataDir)
	if dir == "" {
		return map[string]string{}, 0, nil
	}
	target := filepath.Join(dir, secretsFileName)
	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]string{}, 0, nil
		}
		return nil, 0, fmt.Errorf("stat secrets file %q: %w", target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("secrets file %q must be a regular file (symlinks forbidden)", target)
	}

	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, 0, fmt.Errorf("read secrets file %q: %w", target, err)
	}
	vals, err := parsePluginSecretsPayload(raw)
	if err != nil {
		return nil, 0, fmt.Errorf("parse secrets file %q: %w", target, err)
	}
	return vals, info.ModTime().UnixMilli(), nil
}

func parsePluginSecretsPayload(raw []byte) (map[string]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return map[string]string{}, nil
	}

	// 优先检测同时包含 schema_version 与 values 的新版信封格式。
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, err
	}
	if _, hasVer := probe["schema_version"]; hasVer {
		if _, hasVals := probe["values"]; hasVals {
			var env pluginSecretsFile
			if err := json.Unmarshal(raw, &env); err != nil {
				return nil, err
			}
			if env.Values == nil {
				return map[string]string{}, nil
			}
			return env.Values, nil
		}
	}

	// 向后兼容历史扁平 map[string]string 格式。
	var flat map[string]string
	if err := json.Unmarshal(raw, &flat); err != nil {
		return nil, err
	}
	if flat == nil {
		return map[string]string{}, nil
	}
	return flat, nil
}

// ResolveSecretPlaceholders 将输入字符串中的 `${SECRET:KEY}` 占位符替换为 secrets 对应值，
// 并返回未能解析的缺失键名列表。
func ResolveSecretPlaceholders(input string, secrets map[string]string) (string, []string) {
	if !strings.Contains(input, "${SECRET:") {
		return input, nil
	}
	var missing []string
	seenMissing := make(map[string]struct{})
	resolved := secretPlaceholderRegex.ReplaceAllStringFunc(input, func(match string) string {
		sub := secretPlaceholderRegex.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		key := sub[1]
		val, ok := secrets[key]
		if !ok || strings.TrimSpace(val) == "" {
			if _, exists := seenMissing[key]; !exists {
				seenMissing[key] = struct{}{}
				missing = append(missing, key)
			}
			return ""
		}
		return val
	})
	return resolved, missing
}

// ==============================
// 私有目录安全检查辅助
// ==============================

func ensurePrivateRealDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create private dir %q: %w", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat private dir %q: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("private dir %q must be a real directory (symlinks forbidden)", dir)
	}
	return nil
}
