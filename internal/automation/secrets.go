package automation

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出独立 Webhook 密钥存储（0600 原子落盘，绝不入 SQLite）
// ==============================

// SecretStore 管理 <DaemonDir>/automation-secrets.json 中每条 Webhook 自动化计划的独立 HMAC 密钥。
// 密钥明文仅保存在 0600 独立文件（拒绝符号链接），严禁写入 SQLite 或通过 RPC 回显。
type SecretStore struct {
	mu       sync.RWMutex
	filePath string
}

type secretFilePayload struct {
	Secrets map[string]string `json:"secrets"`
}

// NewSecretStore 基于 daemonDir 构造独立密钥存储；若 daemonDir 为空则退回纯内存模式（仅测试场景）。
func NewSecretStore(daemonDir string) *SecretStore {
	var filePath string
	if trimmed := strings.TrimSpace(daemonDir); trimmed != "" {
		filePath = filepath.Join(trimmed, "automation-secrets.json")
	}
	return &SecretStore{filePath: filePath}
}

// GenerateAndSave 为指定 scheduleID 生成 32 字节安全随机十六进制密钥并原子落盘，
// 返回一次性明文、SHA-256 哈希、脱敏末 4 位提示与引用键。
func (s *SecretStore) GenerateAndSave(scheduleID string) (plaintext, hashHex, hint, keyRef string, err error) {
	sid := strings.TrimSpace(scheduleID)
	if sid == "" {
		return "", "", "", "", fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	raw := make([]byte, 32)
	if _, err = rand.Read(raw); err != nil {
		return "", "", "", "", fmt.Errorf("automation: generate webhook secret: %w", err)
	}
	plaintext = "vwh_" + hex.EncodeToString(raw)
	hashHex, hint = HashAndHintSecret(plaintext)
	keyRef = "automation_webhook:" + sid

	if err = s.Set(sid, plaintext); err != nil {
		return "", "", "", "", err
	}
	return plaintext, hashHex, hint, keyRef, nil
}

// Set 将 scheduleID 对应的明文密钥原子写入 0600 密钥文件。
func (s *SecretStore) Set(scheduleID, plaintext string) error {
	if s == nil {
		return fmt.Errorf("%w: secret store is nil", contracts.ErrInvalidArgument)
	}
	sid := strings.TrimSpace(scheduleID)
	if sid == "" || strings.TrimSpace(plaintext) == "" {
		return fmt.Errorf("%w: schedule_id and secret are required", contracts.ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := s.readUnlocked()
	if err != nil {
		return err
	}
	data[sid] = plaintext
	return s.writeUnlocked(data)
}

// Get 读取 scheduleID 对应的明文密钥（供独立 Webhook 验签使用）；不存在返回空串与 false。
func (s *SecretStore) Get(scheduleID string) (string, bool, error) {
	if s == nil {
		return "", false, nil
	}
	sid := strings.TrimSpace(scheduleID)
	if sid == "" {
		return "", false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	data, err := s.readUnlocked()
	if err != nil {
		return "", false, err
	}
	val, ok := data[sid]
	return val, ok && val != "", nil
}

// Delete 移除 scheduleID 对应的密钥条目。
func (s *SecretStore) Delete(scheduleID string) error {
	if s == nil {
		return nil
	}
	sid := strings.TrimSpace(scheduleID)
	if sid == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := s.readUnlocked()
	if err != nil {
		return err
	}
	if _, exists := data[sid]; !exists {
		return nil
	}
	delete(data, sid)
	return s.writeUnlocked(data)
}

// HashAndHintSecret 计算密钥 SHA-256 十六进制摘要及脱敏末 4 位展示提示。
func HashAndHintSecret(plaintext string) (hashHex, hint string) {
	sum := sha256.Sum256([]byte(plaintext))
	hashHex = hex.EncodeToString(sum[:])
	if len(plaintext) <= 4 {
		hint = "••••"
	} else {
		hint = "••••" + plaintext[len(plaintext)-4:]
	}
	return hashHex, hint
}

// ==============================
// 私有原子读写与符号链接拒绝
// ==============================

func (s *SecretStore) readUnlocked() (map[string]string, error) {
	if s.filePath == "" {
		return make(map[string]string), nil
	}
	if err := rejectSymlink(s.filePath); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(s.filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]string), nil
		}
		return nil, fmt.Errorf("automation: read secrets file: %w", err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return make(map[string]string), nil
	}
	var payload secretFilePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("automation: decode secrets file: %w", err)
	}
	if payload.Secrets == nil {
		payload.Secrets = make(map[string]string)
	}
	return payload.Secrets, nil
}

func (s *SecretStore) writeUnlocked(secrets map[string]string) error {
	if s.filePath == "" {
		return nil
	}
	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("automation: ensure secrets dir: %w", err)
	}
	if err := rejectSymlink(dir); err != nil {
		return err
	}
	if err := rejectSymlink(s.filePath); err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(secretFilePayload{Secrets: secrets}, "", "  ")
	if err != nil {
		return fmt.Errorf("automation: encode secrets: %w", err)
	}
	encoded = append(encoded, '\n')

	tmp, err := os.CreateTemp(dir, ".automation-secrets-*.tmp")
	if err != nil {
		return fmt.Errorf("automation: create temp secrets file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("automation: chmod temp secrets file: %w", err)
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("automation: write temp secrets file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("automation: sync temp secrets file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("automation: close temp secrets file: %w", err)
	}
	if err := os.Rename(tmpPath, s.filePath); err != nil {
		return fmt.Errorf("automation: rename secrets file: %w", err)
	}
	cleanup = false
	return nil
}

func rejectSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("automation: lstat %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: refusing symlink at %s", contracts.ErrConfigInvalid, path)
	}
	return nil
}
