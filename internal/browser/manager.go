package browser

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出共享 Cookie 管理器配置与实现
// ==============================

// ManagerOptions 配置 Daemon 共享 Cookie 管理器 [Manager]。
type ManagerOptions struct {
	ConfigManager    contracts.ConfigManager // 读写 settings.browser.allow_internal_cookies 与路径布局
	OnCookiesMutated func()                  // Cookie 变更/清空或开关切换后通知预览缓存失效
	Now              func() time.Time        // 可选时钟注入（测试用）
}

// Manager 管理 Daemon 侧受控共享 Cookie Store 与精确域名复用门禁。
//
// 安全不变式：
//   - 当 `settings.browser.allow_internal_cookies` 为 false（默认）时：
//     1. [Manager.ExactHostCookies] 恒返回 nil；
//     2. [Manager.BrowserImportCookies] 拒收同步并清空任何残留 Cookie；
//     3. [Manager.OnBrowserSettingsChanged] 在开关关闭时立即清空内存与磁盘 Cookie 并失效预览缓存。
//   - 当开关开启时：仅向宿主内生预览服务返回精确匹配目标主机名、路径匹配、未过期且满足 Secure 约束的 Cookie。
type Manager struct {
	cfgMgr          contracts.ConfigManager
	cookies         *cookieStore
	nowFn           func() time.Time
	mu              sync.Mutex
	onCookiesChange func()
}

// NewManager 构造轻量共享 Cookie 管理器 [Manager]。
func NewManager(opts ManagerOptions) *Manager {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	var daemonDir string
	if opts.ConfigManager != nil {
		daemonDir = opts.ConfigManager.Paths().DaemonDir
	}
	return &Manager{
		cfgMgr:          opts.ConfigManager,
		cookies:         newCookieStore(daemonDir),
		nowFn:           nowFn,
		onCookiesChange: opts.OnCookiesMutated,
	}
}

// SetOnCookiesMutated 注册 Cookie 变更或开关切换时的预览缓存失效回调。
func (m *Manager) SetOnCookiesMutated(fn func()) {
	m.mu.Lock()
	m.onCookiesChange = fn
	m.mu.Unlock()
}

// OnBrowserSettingsChanged 实现 config.BrowserSettingsHook：
// 当开关切换为关闭时立即清空 Daemon 侧持久化的共享 Cookie，并在任意变更后失效鉴权预览缓存。
func (m *Manager) OnBrowserSettingsChanged(ctx context.Context) {
	if !m.AllowInternalCookies(ctx) {
		_ = m.cookies.Clear()
	}
	m.notifyCookiesMutated()
}

// AllowInternalCookies 实现 preview.InternalCookieProvider，检查 `settings.browser.allow_internal_cookies` 是否显式开启。
func (m *Manager) AllowInternalCookies(ctx context.Context) bool {
	if m.cfgMgr == nil {
		return false
	}
	settings, err := m.cfgMgr.Settings(ctx)
	if err != nil || settings == nil {
		return false
	}
	return contracts.ResolveAllowBrowserInternalCookies(settings.Browser)
}

// ExactHostCookies 实现 preview.InternalCookieProvider，提取与 targetURL 精确主机名匹配、
// 路径匹配、未过期且满足 Secure（仅 https）约束的内部浏览器 Cookie 列表。
func (m *Manager) ExactHostCookies(ctx context.Context, targetURL *url.URL) ([]*http.Cookie, error) {
	if targetURL == nil || !m.AllowInternalCookies(ctx) {
		return nil, nil
	}
	scheme := strings.ToLower(strings.TrimSpace(targetURL.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, nil
	}
	targetHost := strings.ToLower(strings.TrimSuffix(targetURL.Hostname(), "."))
	if targetHost == "" {
		return nil, nil
	}
	now := m.nowFn()
	return FilterExactHostCookies(m.cookies.Snapshot(now), targetURL, now), nil
}

// BrowserImportCookies 接收桌面原生内置浏览器实时快照同步或显式导入 Cookie。
// 当 `settings.browser.allow_internal_cookies` 关闭时，直接清空残留并返回 0，绝不在关闭态留存用户 Cookie。
func (m *Manager) BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error) {
	if req == nil {
		return &corev1.BrowserImportCookiesResponse{}, nil
	}
	if !m.AllowInternalCookies(ctx) {
		_ = m.cookies.Clear()
		m.notifyCookiesMutated()
		return &corev1.BrowserImportCookiesResponse{
			ImportedCount: 0,
			SkippedCount:  uint32(len(req.GetCookies())),
		}, nil
	}

	source := strings.TrimSpace(req.GetSource())
	replaceAll := source == "electron-sync-snapshot"
	if len(req.GetCookies()) == 0 && !replaceAll {
		return &corev1.BrowserImportCookiesResponse{}, nil
	}

	valid := make([]CookieRecord, 0, len(req.GetCookies()))
	var skipped uint32
	for _, c := range req.GetCookies() {
		name := strings.TrimSpace(c.GetName())
		domain := strings.TrimSpace(c.GetDomain())
		if name == "" || domain == "" || strings.ContainsAny(name, " \t\r\n;=") || strings.ContainsAny(c.GetValue(), "\r\n;") {
			skipped++
			continue
		}
		path := strings.TrimSpace(c.GetPath())
		if path == "" {
			path = "/"
		}
		valid = append(valid, CookieRecord{
			Name:     name,
			Value:    c.GetValue(),
			Domain:   domain,
			Path:     path,
			Secure:   c.GetSecure(),
			HTTPOnly: c.GetHttpOnly(),
			SameSite: strings.TrimSpace(c.GetSameSite()),
			Expires:  c.GetExpirationUnixSec(),
		})
	}

	now := m.nowFn()
	var imported int
	var storeErr error
	if replaceAll {
		imported, storeErr = m.cookies.ReplaceAll(valid, now)
	} else if len(valid) > 0 {
		imported, storeErr = m.cookies.Upsert(valid, now)
	}
	if storeErr != nil {
		return nil, status.Errorf(codes.Internal, "persist browser cookies: %v", storeErr)
	}

	m.notifyCookiesMutated()
	return &corev1.BrowserImportCookiesResponse{
		ImportedCount: uint32(imported),
		SkippedCount:  skipped,
	}, nil
}

// Close 实现生命周期清理接口（无外部子进程，空操作安全返回）。
func (m *Manager) Close() error {
	return nil
}

// FilterExactHostCookies 对原始 Cookie 记录执行精确主机名、路径、有效期与 Secure 过滤。
func FilterExactHostCookies(records []CookieRecord, targetURL *url.URL, now time.Time) []*http.Cookie {
	if targetURL == nil || len(records) == 0 {
		return nil
	}
	scheme := strings.ToLower(strings.TrimSpace(targetURL.Scheme))
	targetHost := strings.ToLower(strings.TrimSuffix(targetURL.Hostname(), "."))
	targetPath := targetURL.Path
	if targetPath == "" {
		targetPath = "/"
	}
	nowUnix := float64(now.Unix())

	out := make([]*http.Cookie, 0)
	for _, rec := range records {
		name := strings.TrimSpace(rec.Name)
		if name == "" || strings.ContainsAny(name, " \t\r\n;=") || strings.ContainsAny(rec.Value, "\r\n;") {
			continue
		}
		if rec.Expires > 0 && rec.Expires <= nowUnix {
			continue
		}
		if rec.Secure && scheme != "https" {
			continue
		}
		cookieHost := strings.ToLower(strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(rec.Domain), "."), "."))
		if cookieHost == "" || cookieHost != targetHost {
			continue
		}
		cookiePath := strings.TrimSpace(rec.Path)
		if cookiePath == "" {
			cookiePath = "/"
		}
		if !cookiePathMatches(targetPath, cookiePath) {
			continue
		}
		out = append(out, &http.Cookie{
			Name:  name,
			Value: rec.Value,
		})
	}
	return out
}

func (m *Manager) notifyCookiesMutated() {
	m.mu.Lock()
	cb := m.onCookiesChange
	m.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func cookiePathMatches(reqPath, cookiePath string) bool {
	if cookiePath == "/" || cookiePath == "" {
		return true
	}
	if reqPath == cookiePath {
		return true
	}
	if !strings.HasPrefix(reqPath, cookiePath) {
		return false
	}
	if strings.HasSuffix(cookiePath, "/") {
		return true
	}
	return len(reqPath) > len(cookiePath) && reqPath[len(cookiePath)] == '/'
}
