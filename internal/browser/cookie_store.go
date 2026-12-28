package browser

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ==============================
// 导出 Cookie 模型
// ==============================

// CookieRecord 描述共享 Cookie Store 中的单条 HTTP/HTTPS Cookie 记录。
type CookieRecord struct {
	Name     string  `json:"name"`
	Value    string  `json:"value"`
	Domain   string  `json:"domain"`
	Path     string  `json:"path"`
	Secure   bool    `json:"secure"`
	HTTPOnly bool    `json:"httpOnly"`
	SameSite string  `json:"sameSite,omitempty"`
	Expires  float64 `json:"expires,omitempty"`
}

// ==============================
// 私有轻量持久化 Cookie Store
// ==============================

type persistedCookieFile struct {
	Version int            `json:"version"`
	Cookies []CookieRecord `json:"cookies"`
}

// cookieStore 维护 Daemon 侧唯一逻辑 Cookie Store，以 0700/0600 原子落盘并拒绝符号链接，
// 为内部链接预览服务提供亚毫秒级精确域名 Cookie 读取。
type cookieStore struct {
	mu       sync.RWMutex
	filePath string
	items    map[string]CookieRecord
}

func newCookieStore(daemonDir string) *cookieStore {
	s := &cookieStore{
		items: make(map[string]CookieRecord),
	}
	if strings.TrimSpace(daemonDir) != "" {
		s.filePath = filepath.Join(daemonDir, "plugin-data", "verdor-browser", "cookies.json")
		s.loadBestEffort()
	}
	return s
}

func cookieRecordKey(rec CookieRecord) string {
	host := strings.ToLower(strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(rec.Domain), "."), "."))
	path := strings.TrimSpace(rec.Path)
	if path == "" {
		path = "/"
	}
	return host + "\x00" + path + "\x00" + strings.TrimSpace(rec.Name)
}

func sanitizeCookieRecord(rec CookieRecord, nowUnix float64) (CookieRecord, bool) {
	name := strings.TrimSpace(rec.Name)
	domain := strings.TrimSpace(rec.Domain)
	if name == "" || domain == "" || strings.ContainsAny(name, " \t\r\n;=") || strings.ContainsAny(rec.Value, "\r\n;") {
		return CookieRecord{}, false
	}
	if rec.Expires > 0 && rec.Expires <= nowUnix {
		return CookieRecord{}, false
	}
	path := strings.TrimSpace(rec.Path)
	if path == "" {
		path = "/"
	}
	rec.Name = name
	rec.Domain = domain
	rec.Path = path
	rec.SameSite = strings.TrimSpace(rec.SameSite)
	return rec, true
}

// ReplaceAll 用清洗后的 Cookie 列表全量替换内存与磁盘快照，并返回实际保留的有效条数。
func (s *cookieStore) ReplaceAll(records []CookieRecord, now time.Time) (int, error) {
	nowUnix := float64(now.Unix())
	next := make(map[string]CookieRecord, len(records))
	for _, raw := range records {
		rec, ok := sanitizeCookieRecord(raw, nowUnix)
		if !ok {
			continue
		}
		next[cookieRecordKey(rec)] = rec
	}

	s.mu.Lock()
	s.items = next
	snapshot := s.snapshotLocked(nowUnix)
	s.mu.Unlock()

	if err := s.persist(snapshot); err != nil {
		return len(snapshot), err
	}
	return len(snapshot), nil
}

// Upsert 清洗并增量合并 Cookie 记录至内存与磁盘快照，返回本次成功合并的条数。
func (s *cookieStore) Upsert(records []CookieRecord, now time.Time) (int, error) {
	nowUnix := float64(now.Unix())
	added := 0

	s.mu.Lock()
	for _, raw := range records {
		rec, ok := sanitizeCookieRecord(raw, nowUnix)
		if !ok {
			continue
		}
		s.items[cookieRecordKey(rec)] = rec
		added++
	}
	snapshot := s.snapshotLocked(nowUnix)
	s.mu.Unlock()

	if err := s.persist(snapshot); err != nil {
		return added, err
	}
	return added, nil
}

// Clear 清空内存 Cookie 缓存并安全删除非符号链接的磁盘持久化文件。
func (s *cookieStore) Clear() error {
	s.mu.Lock()
	s.items = make(map[string]CookieRecord)
	s.mu.Unlock()
	if s.filePath == "" {
		return nil
	}
	if info, err := os.Lstat(s.filePath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("browser: cookie store path %q must not be a symlink", s.filePath)
		}
		if err := os.Remove(s.filePath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("browser: remove cookie store: %w", err)
		}
	}
	return nil
}

// Snapshot 返回在 now 时刻未过期的全部有序 Cookie 副本。
func (s *cookieStore) Snapshot(now time.Time) []CookieRecord {
	nowUnix := float64(now.Unix())
	s.mu.RLock()
	out := s.snapshotLocked(nowUnix)
	s.mu.RUnlock()
	return out
}

func (s *cookieStore) snapshotLocked(nowUnix float64) []CookieRecord {
	if len(s.items) == 0 {
		return nil
	}
	out := make([]CookieRecord, 0, len(s.items))
	for _, rec := range s.items {
		if rec.Expires > 0 && rec.Expires <= nowUnix {
			continue
		}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		return cookieRecordKey(out[i]) < cookieRecordKey(out[j])
	})
	return out
}

func (s *cookieStore) loadBestEffort() {
	if s.filePath == "" {
		return
	}
	info, err := os.Lstat(s.filePath)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return
	}
	raw, err := os.ReadFile(s.filePath)
	if err != nil || len(raw) == 0 {
		return
	}
	var payload persistedCookieFile
	if err := json.Unmarshal(raw, &payload); err != nil {
		return
	}
	nowUnix := float64(time.Now().Unix())
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range payload.Cookies {
		if rec, ok := sanitizeCookieRecord(c, nowUnix); ok {
			s.items[cookieRecordKey(rec)] = rec
		}
	}
}

func (s *cookieStore) persist(records []CookieRecord) error {
	if s.filePath == "" {
		return nil
	}
	dir := filepath.Dir(s.filePath)
	if err := ensurePrivateBrowserDir(dir); err != nil {
		return err
	}
	if info, err := os.Lstat(s.filePath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("browser: cookie store path %q must not be a symlink", s.filePath)
		}
	}
	data, err := json.Marshal(persistedCookieFile{
		Version: 1,
		Cookies: records,
	})
	if err != nil {
		return fmt.Errorf("browser: marshal cookie store: %w", err)
	}

	tmpPath := s.filePath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		return fmt.Errorf("browser: write temp cookie store: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.filePath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("browser: commit cookie store: %w", err)
	}
	return nil
}

func ensurePrivateBrowserDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return fmt.Errorf("browser: empty private directory path")
	}
	if info, err := os.Lstat(dir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("browser: private directory %q must not be a symlink", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("browser: path %q is not a directory", dir)
		}
		return os.Chmod(dir, 0o700)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("browser: create private directory %q: %w", dir, err)
	}
	if info, err := os.Lstat(dir); err != nil || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("browser: private directory %q symlink check failed", dir)
	}
	return os.Chmod(dir, 0o700)
}
