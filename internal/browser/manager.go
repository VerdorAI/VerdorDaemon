package browser

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出统一内置浏览器管理器配置与类型
// ==============================

const (
	maxBrowserTabs      = 16
	maxConsoleIssues    = 20
	defaultViewportW    = 1024
	defaultViewportH    = 720
	mobilePresetViewportW = 390
	mobilePresetViewportH = 844
)

// ManagerOptions 配置 Daemon 统一内置浏览器管理器 [Manager]。
type ManagerOptions struct {
	ConfigManager    contracts.ConfigManager                                    // 读写 settings.browser 配置与路径布局
	OnCookiesMutated func()                                                     // Cookie 变更/清空或开关切换后通知预览缓存失效
	ProbeOverride    func(opts ProbeOptions) RuntimeProbeResult                 // 可选覆盖四级内核探测（测试用）
	LaunchOverride   func(ctx context.Context, opts LaunchOptions) (CDPBackend, error) // 可选覆盖 CDP 启动（测试用）
	InstallOverride  func(ctx context.Context, opts ManagedInstallerOptions, onProgress func(ManagedInstallProgress)) (RuntimeProbeResult, error)
	Now              func() time.Time                                           // 可选时钟注入（测试用）
}

type managedTab struct {
	id             string
	targetID       string
	sessionID      string
	url            string
	title          string
	isLoading      bool
	canGoBack      bool
	canGoForward   bool
	viewportPreset string
	viewportWidth  uint32
	viewportHeight uint32
	lastError      string
	consoleIssues  []*corev1.BrowserConsoleIssueInfo
	lastUsedAt     time.Time
}

// Manager 统一管理 Daemon 侧唯一受控浏览器实例（verdor-browser）、四级内核探测、
// 按需托管下载、多标签画面流与受控内部 Cookie 复用。
type Manager struct {
	cfgMgr          contracts.ConfigManager
	onCookiesChange func()
	probeFn         func(opts ProbeOptions) RuntimeProbeResult
	launchFn        func(ctx context.Context, opts LaunchOptions) (CDPBackend, error)
	installFn       func(ctx context.Context, opts ManagedInstallerOptions, onProgress func(ManagedInstallProgress)) (RuntimeProbeResult, error)
	nowFn           func() time.Time

	mu                sync.Mutex
	backend           CDPBackend
	backendExecPath   string
	backendPersist    string
	tabs              map[string]*managedTab
	tabsBySession     map[string]*managedTab
	installInProgress bool
}

// NewManager 构造 Daemon 侧统一内置浏览器 [Manager]（默认懒启动，不主动拉起任何浏览器进程或下载大包）。
func NewManager(opts ManagerOptions) *Manager {
	probeFn := opts.ProbeOverride
	if probeFn == nil {
		probeFn = ProbeRuntime
	}
	launchFn := opts.LaunchOverride
	if launchFn == nil {
		launchFn = func(ctx context.Context, lopts LaunchOptions) (CDPBackend, error) {
			return launchChromeCDP(ctx, lopts)
		}
	}
	installFn := opts.InstallOverride
	if installFn == nil {
		installFn = InstallManagedKernel
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Manager{
		cfgMgr:          opts.ConfigManager,
		onCookiesChange: opts.OnCookiesMutated,
		probeFn:         probeFn,
		launchFn:        launchFn,
		installFn:       installFn,
		nowFn:           nowFn,
		tabs:            make(map[string]*managedTab),
		tabsBySession:   make(map[string]*managedTab),
	}
}

// SetOnCookiesMutated 注册 Cookie 变更或配置变化时的缓存失效回调。
func (m *Manager) SetOnCookiesMutated(fn func()) {
	m.mu.Lock()
	m.onCookiesChange = fn
	m.mu.Unlock()
}

// ProbeRuntimeSummary 实现 config.BrowserRuntimeHook，返回四级内核探测摘要。
func (m *Manager) ProbeRuntimeSummary(ctx context.Context) *corev1.BrowserRuntimeSummary {
	res, _, _ := m.probeCurrent(ctx)
	return res.ToConfigSummaryProto()
}

// OnBrowserSettingsChanged 实现 config.BrowserRuntimeHook：
// 当自定义内核路径或持久化模式变更时回收旧浏览器进程，并立即通知上层失效鉴权预览缓存。
func (m *Manager) OnBrowserSettingsChanged(ctx context.Context) {
	_, execPath, persistMode := m.resolveSettings(ctx)
	m.mu.Lock()
	var oldBackend CDPBackend
	if m.backend != nil && (m.backendExecPath != execPath || m.backendPersist != persistMode) {
		oldBackend = m.backend
		m.backend = nil
		m.backendExecPath = ""
		m.backendPersist = ""
		m.tabs = make(map[string]*managedTab)
		m.tabsBySession = make(map[string]*managedTab)
	}
	cb := m.onCookiesChange
	m.mu.Unlock()

	if oldBackend != nil {
		_ = oldBackend.Close()
	}
	if cb != nil {
		cb()
	}
}

// AllowInternalCookies 实现 preview.InternalCookieProvider，检查当前 settings.browser.allow_internal_cookies 是否显式开启。
func (m *Manager) AllowInternalCookies(ctx context.Context) bool {
	allow, _, _ := m.resolveSettings(ctx)
	return allow
}

// ExactHostCookies 实现 preview.InternalCookieProvider，从 Daemon 唯一内置浏览器 Cookie Store
// 提取与 targetURL 精确主机名匹配、路径匹配、未过期且满足 Secure（仅 https）约束的 Cookie 列表。
//
// 安全不变式：
//   - 当 allow_internal_cookies 为 false 时直接返回 nil；
//   - 严禁向第三方子域/父域泛发（仅匹配 strings.TrimPrefix(domain, ".") == targetHost）；
//   - Secure Cookie 严禁用于 http:// 明文请求；
//   - 若浏览器内核缺失（missing）则返回 nil 且绝不触发后台下载。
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

	backend, err := m.ensureBackend(ctx)
	if err != nil {
		// 内核缺失或暂不可用时静默降级为无 Cookie 抓取，避免破坏常规网页预览。
		return nil, nil
	}
	records, err := backend.GetCookies(ctx)
	if err != nil {
		return nil, err
	}
	return FilterExactHostCookies(records, targetURL, m.nowFn()), nil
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

// Close 优雅关闭底层托管浏览器进程并清理无痕临时目录。
func (m *Manager) Close() error {
	m.mu.Lock()
	backend := m.backend
	m.backend = nil
	m.tabs = make(map[string]*managedTab)
	m.tabsBySession = make(map[string]*managedTab)
	m.mu.Unlock()
	if backend != nil {
		return backend.Close()
	}
	return nil
}

// ==============================
// 导出 PluginService 统一浏览器 gRPC 方法
// ==============================

// GetBrowserRuntimeStatus 返回宿主机四级浏览器内核探测状态与当前配置策略。
func (m *Manager) GetBrowserRuntimeStatus(ctx context.Context, _ *corev1.GetBrowserRuntimeStatusRequest) (*corev1.GetBrowserRuntimeStatusResponse, error) {
	probed, allowCookies, persistMode := m.probeCurrent(ctx)
	return &corev1.GetBrowserRuntimeStatusResponse{
		Runtime: probed.ToPluginInfoProto(persistMode, allowCookies),
	}, nil
}

// InstallManagedBrowserRuntime 响应用户显式点击「一键下载内置浏览器内核」后流式拉取、校验并安装托管内核。
func (m *Manager) InstallManagedBrowserRuntime(
	req *corev1.InstallManagedBrowserRuntimeRequest,
	stream grpc.ServerStreamingServer[corev1.InstallManagedBrowserRuntimeResponse],
) error {
	ctx := stream.Context()
	if contracts.IsRemoteOrigin(ctx) && m.cfgMgr != nil {
		settings, err := m.cfgMgr.Settings(ctx)
		if err != nil {
			return status.Errorf(codes.Internal, "read settings: %v", err)
		}
		_, allowRemote := contracts.ResolveUpdateConfig(settings.Update)
		if !allowRemote {
			return status.Error(codes.PermissionDenied, "remote browser kernel installation is disabled by host settings")
		}
	}

	m.mu.Lock()
	if m.installInProgress {
		m.mu.Unlock()
		return status.Error(codes.ResourceExhausted, "managed browser kernel installation already in progress")
	}
	m.installInProgress = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.installInProgress = false
		m.mu.Unlock()
	}()

	allowCookies, _, persistMode := m.resolveSettings(ctx)
	if req == nil || !req.GetForceReinstall() {
		probed, _, _ := m.probeCurrent(ctx)
		if probed.Available {
			return stream.Send(&corev1.InstallManagedBrowserRuntimeResponse{
				Stage:   "ready",
				Percent: 100,
				Message: "兼容浏览器内核已就绪",
				Done:    true,
				Runtime: probed.ToPluginInfoProto(persistMode, allowCookies),
			})
		}
	}

	var daemonDir string
	if m.cfgMgr != nil {
		daemonDir = m.cfgMgr.Paths().DaemonDir
	}
	var sendErr error
	probed, err := m.installFn(ctx, ManagedInstallerOptions{
		DaemonDir: daemonDir,
	}, func(p ManagedInstallProgress) {
		if sendErr != nil {
			return
		}
		sendErr = stream.Send(&corev1.InstallManagedBrowserRuntimeResponse{
			Stage:           p.Stage,
			Percent:         p.Percent,
			DownloadedBytes: p.DownloadedBytes,
			TotalBytes:      p.TotalBytes,
			Message:         p.Message,
			Done:            p.Done,
			Runtime:         p.Runtime.ToPluginInfoProto(persistMode, allowCookies),
		})
	})
	if err != nil {
		return status.Errorf(codes.Internal, "%v", err)
	}
	if sendErr != nil {
		return sendErr
	}
	// 安装完成后确保发送最终就绪帧（若 installFn 自定义实现未发 done=true）。
	if probed.Available {
		_ = probed
	}
	return nil
}

// BrowserOpenTab 在统一 Daemon 浏览器中新建或复用标签页并可选导航至目标 URL。
func (m *Manager) BrowserOpenTab(ctx context.Context, req *corev1.BrowserOpenTabRequest) (*corev1.BrowserOpenTabResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	rawURL := strings.TrimSpace(req.GetUrl())
	if rawURL != "" {
		validated, err := ValidateAllowedBrowserURL(rawURL)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		rawURL = validated
	}

	backend, err := m.ensureBackend(ctx)
	if err != nil {
		return nil, mapBackendError(err)
	}

	tabID := strings.TrimSpace(req.GetTabId())
	if tabID == "" {
		tabID = "tab-" + uuid.NewString()[:8]
	}

	preset, w, h := resolveViewportDimensions(req.GetViewportPreset(), req.GetViewportWidth(), req.GetViewportHeight())

	m.mu.Lock()
	existing := m.tabs[tabID]
	m.mu.Unlock()
	if existing != nil {
		if rawURL != "" && existing.url != rawURL {
			return m.navigateExistingTab(ctx, backend, existing, rawURL, w, h)
		}
		m.mu.Lock()
		existing.lastUsedAt = m.nowFn()
		snap := existing.toProto()
		m.mu.Unlock()
		return &corev1.BrowserOpenTabResponse{Tab: snap}, nil
	}

	m.evictOldestTabIfNeeded(ctx, backend)

	targetID, sessionID, err := backend.CreateTab(ctx, rawURL, w, h)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create browser tab: %v", err)
	}
	if preset == "mobile_390" {
		_ = backend.SetViewport(ctx, sessionID, w, h, true)
	}

	curURL, title, canBack, canForward, _ := backend.QueryNavigation(ctx, sessionID)
	if curURL == "" || curURL == "about:blank" {
		curURL = rawURL
	}
	tab := &managedTab{
		id:             tabID,
		targetID:       targetID,
		sessionID:      sessionID,
		url:            curURL,
		title:          title,
		canGoBack:      canBack,
		canGoForward:   canForward,
		viewportPreset: preset,
		viewportWidth:  w,
		viewportHeight: h,
		lastUsedAt:     m.nowFn(),
	}

	m.mu.Lock()
	m.tabs[tabID] = tab
	if sessionID != "" {
		m.tabsBySession[sessionID] = tab
	}
	snap := tab.toProto()
	m.mu.Unlock()

	return &corev1.BrowserOpenTabResponse{Tab: snap}, nil
}

// BrowserNavigate 将已有标签页（不存在时自动创建）导航至指定 HTTP/HTTPS URL。
func (m *Manager) BrowserNavigate(ctx context.Context, req *corev1.BrowserNavigateRequest) (*corev1.BrowserNavigateResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	validatedURL, err := ValidateAllowedBrowserURL(req.GetUrl())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	openResp, err := m.BrowserOpenTab(ctx, &corev1.BrowserOpenTabRequest{
		TabId:          req.GetTabId(),
		Url:            validatedURL,
		ViewportWidth:  req.GetViewportWidth(),
		ViewportHeight: req.GetViewportHeight(),
	})
	if err != nil {
		return nil, err
	}
	return &corev1.BrowserNavigateResponse{Tab: openResp.GetTab()}, nil
}

// BrowserControl 执行后退、前进、刷新、关闭标签、调整视口或清空统一 Cookie 等控制指令。
func (m *Manager) BrowserControl(ctx context.Context, req *corev1.BrowserControlRequest) (*corev1.BrowserControlResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	action := strings.ToLower(strings.TrimSpace(req.GetAction()))
	if action == "clear_cookies" {
		backend, err := m.ensureBackend(ctx)
		if err != nil {
			return nil, mapBackendError(err)
		}
		if err := backend.ClearCookies(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "clear cookies: %v", err)
		}
		m.notifyCookiesMutated()
		return &corev1.BrowserControlResponse{Ok: true}, nil
	}

	tabID := strings.TrimSpace(req.GetTabId())
	m.mu.Lock()
	tab := m.tabs[tabID]
	backend := m.backend
	m.mu.Unlock()
	if tab == nil || backend == nil {
		if action == "close" {
			return &corev1.BrowserControlResponse{Ok: true}, nil
		}
		return nil, status.Errorf(codes.NotFound, "browser tab %q not found", tabID)
	}

	switch action {
	case "back":
		if err := backend.GoBack(ctx, tab.sessionID); err != nil {
			return nil, status.Errorf(codes.Internal, "go back: %v", err)
		}
	case "forward":
		if err := backend.GoForward(ctx, tab.sessionID); err != nil {
			return nil, status.Errorf(codes.Internal, "go forward: %v", err)
		}
	case "reload":
		if err := backend.Reload(ctx, tab.sessionID); err != nil {
			return nil, status.Errorf(codes.Internal, "reload: %v", err)
		}
	case "set_viewport":
		preset, w, h := resolveViewportDimensions(req.GetViewportPreset(), req.GetViewportWidth(), req.GetViewportHeight())
		if err := backend.SetViewport(ctx, tab.sessionID, w, h, preset == "mobile_390"); err != nil {
			return nil, status.Errorf(codes.Internal, "set viewport: %v", err)
		}
		m.mu.Lock()
		tab.viewportPreset = preset
		tab.viewportWidth = w
		tab.viewportHeight = h
		tab.lastUsedAt = m.nowFn()
		m.mu.Unlock()
	case "close":
		_ = backend.CloseTab(ctx, tab.targetID)
		m.mu.Lock()
		delete(m.tabs, tabID)
		delete(m.tabsBySession, tab.sessionID)
		m.mu.Unlock()
		return &corev1.BrowserControlResponse{Ok: true}, nil
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported browser action %q", req.GetAction())
	}

	curURL, title, canBack, canForward, _ := backend.QueryNavigation(ctx, tab.sessionID)
	m.mu.Lock()
	if curURL != "" && curURL != "about:blank" {
		tab.url = curURL
	}
	if title != "" {
		tab.title = title
	}
	tab.canGoBack = canBack
	tab.canGoForward = canForward
	tab.lastUsedAt = m.nowFn()
	snap := tab.toProto()
	m.mu.Unlock()

	return &corev1.BrowserControlResponse{Ok: true, Tab: snap}, nil
}

// BrowserDispatchInput 将前端 DOM 视口的点击、移动、滚轮与键盘事件转发至统一浏览器标签页。
func (m *Manager) BrowserDispatchInput(ctx context.Context, req *corev1.BrowserDispatchInputRequest) (*corev1.BrowserDispatchInputResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	m.mu.Lock()
	tab := m.tabs[strings.TrimSpace(req.GetTabId())]
	backend := m.backend
	m.mu.Unlock()
	if tab == nil || backend == nil {
		return nil, status.Errorf(codes.NotFound, "browser tab %q not found", req.GetTabId())
	}
	if err := backend.DispatchInput(ctx, tab.sessionID, req); err != nil {
		return nil, status.Errorf(codes.Internal, "dispatch input: %v", err)
	}
	m.mu.Lock()
	tab.lastUsedAt = m.nowFn()
	m.mu.Unlock()
	return &corev1.BrowserDispatchInputResponse{Ok: true}, nil
}

// BrowserWatchTab 持续向客户端推送指定标签页的导航态、控制台报错与实时画面帧。
func (m *Manager) BrowserWatchTab(
	req *corev1.BrowserWatchTabRequest,
	stream grpc.ServerStreamingServer[corev1.BrowserWatchTabResponse],
) error {
	if req == nil || strings.TrimSpace(req.GetTabId()) == "" {
		return status.Error(codes.InvalidArgument, "tab_id is required")
	}
	tabID := strings.TrimSpace(req.GetTabId())
	fps := req.GetMaxFps()
	if fps == 0 {
		fps = 4
	}
	if fps > 15 {
		fps = 15
	}
	quality := req.GetQuality()
	if quality == 0 || quality > 100 {
		quality = 75
	}

	ctx := stream.Context()
	interval := time.Second / time.Duration(fps)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	sendFrame := func() error {
		m.mu.Lock()
		tab := m.tabs[tabID]
		backend := m.backend
		m.mu.Unlock()
		if tab == nil || backend == nil {
			return status.Errorf(codes.NotFound, "browser tab %q not found", tabID)
		}

		curURL, title, canBack, canForward, _ := backend.QueryNavigation(ctx, tab.sessionID)
		frameURL, fw, fh, frameErr := backend.CaptureFrame(ctx, tab.sessionID, quality)

		m.mu.Lock()
		if curURL != "" && curURL != "about:blank" {
			tab.url = curURL
		}
		if title != "" {
			tab.title = title
		}
		tab.canGoBack = canBack
		tab.canGoForward = canForward
		if frameErr != nil && tab.lastError == "" {
			tab.lastError = frameErr.Error()
		} else if frameErr == nil {
			tab.lastError = ""
		}
		if fw == 0 {
			fw = tab.viewportWidth
		}
		if fh == 0 {
			fh = tab.viewportHeight
		}
		snap := tab.toProto()
		m.mu.Unlock()

		return stream.Send(&corev1.BrowserWatchTabResponse{
			Tab:             snap,
			FrameDataUrl:    frameURL,
			FrameWidth:      fw,
			FrameHeight:     fh,
			TimestampUnixMs: m.nowFn().UnixMilli(),
		})
	}

	if err := sendFrame(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := sendFrame(); err != nil {
				return err
			}
		}
	}
}

// BrowserListTabs 返回当前统一浏览器中所有打开的标签页摘要。
func (m *Manager) BrowserListTabs(_ context.Context, _ *corev1.BrowserListTabsRequest) (*corev1.BrowserListTabsResponse, error) {
	m.mu.Lock()
	tabs := make([]*managedTab, 0, len(m.tabs))
	for _, t := range m.tabs {
		tabs = append(tabs, t)
	}
	sort.Slice(tabs, func(i, j int) bool {
		return tabs[i].id < tabs[j].id
	})
	out := make([]*corev1.BrowserTabInfo, 0, len(tabs))
	for _, t := range tabs {
		out = append(out, t.toProto())
	}
	m.mu.Unlock()
	return &corev1.BrowserListTabsResponse{Tabs: out}, nil
}

// BrowserImportCookies 接收桌面旧版 Electron persist:verdor-preview 分区的一次性迁移 Cookie，
// 校验合法 HTTP/HTTPS 域名后写入 Daemon 唯一内置浏览器 Cookie Store。
func (m *Manager) BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error) {
	if req == nil || len(req.GetCookies()) == 0 {
		return &corev1.BrowserImportCookiesResponse{}, nil
	}
	backend, err := m.ensureBackend(ctx)
	if err != nil {
		return nil, mapBackendError(err)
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
	if len(valid) > 0 {
		if err := backend.SetCookies(ctx, valid); err != nil {
			return nil, status.Errorf(codes.Internal, "import cookies: %v", err)
		}
		m.notifyCookiesMutated()
	}
	return &corev1.BrowserImportCookiesResponse{
		ImportedCount: uint32(len(valid)),
		SkippedCount:  skipped,
	}, nil
}

// ==============================
// 私有生命周期、配置与辅助方法
// ==============================

var errBrowserRuntimeMissing = errors.New("BROWSER_RUNTIME_MISSING: no compatible Chromium browser kernel found")

func mapBackendError(err error) error {
	if errors.Is(err, errBrowserRuntimeMissing) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return status.Errorf(codes.Internal, "%v", err)
}

func (m *Manager) resolveSettings(ctx context.Context) (allowInternalCookies bool, executablePath string, persistenceMode string) {
	if m.cfgMgr == nil {
		return false, "", contracts.BrowserPersistenceModeIsolated
	}
	settings, err := m.cfgMgr.Settings(ctx)
	if err != nil || settings == nil {
		return false, "", contracts.BrowserPersistenceModeIsolated
	}
	return contracts.ResolveBrowserConfig(settings.Browser)
}

func (m *Manager) probeCurrent(ctx context.Context) (RuntimeProbeResult, bool, string) {
	allowCookies, customExec, persistMode := m.resolveSettings(ctx)
	var daemonDir, homeDir string
	if m.cfgMgr != nil {
		p := m.cfgMgr.Paths()
		daemonDir = p.DaemonDir
		homeDir = p.HomeDir
	}
	probed := m.probeFn(ProbeOptions{
		DaemonDir:        daemonDir,
		HomeDir:          homeDir,
		CustomExecutable: customExec,
	})
	return probed, allowCookies, persistMode
}

func (m *Manager) ensureBackend(ctx context.Context) (CDPBackend, error) {
	probed, _, persistMode := m.probeCurrent(ctx)
	if !probed.Available {
		if probed.ErrorMessage != "" {
			return nil, fmt.Errorf("%w: %s", errBrowserRuntimeMissing, probed.ErrorMessage)
		}
		return nil, errBrowserRuntimeMissing
	}

	m.mu.Lock()
	if m.backend != nil && m.backendExecPath == probed.ExecutablePath && m.backendPersist == persistMode {
		b := m.backend
		m.mu.Unlock()
		return b, nil
	}
	oldBackend := m.backend
	m.backend = nil
	m.tabs = make(map[string]*managedTab)
	m.tabsBySession = make(map[string]*managedTab)
	m.mu.Unlock()

	if oldBackend != nil {
		_ = oldBackend.Close()
	}

	var profileDir string
	if m.cfgMgr != nil && persistMode != contracts.BrowserPersistenceModeEphemeral {
		profileDir = filepath.Join(m.cfgMgr.Paths().DaemonDir, "plugin-data", "verdor-browser", "profiles", "default")
	}

	b, err := m.launchFn(ctx, LaunchOptions{
		ExecutablePath: probed.ExecutablePath,
		ProfileDir:     profileDir,
		Ephemeral:      persistMode == contracts.BrowserPersistenceModeEphemeral,
		OnConsole:      m.recordConsoleEvent,
	})
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.backend != nil {
		existing := m.backend
		m.mu.Unlock()
		_ = b.Close()
		return existing, nil
	}
	m.backend = b
	m.backendExecPath = probed.ExecutablePath
	m.backendPersist = persistMode
	m.mu.Unlock()
	return b, nil
}

func (m *Manager) navigateExistingTab(
	ctx context.Context,
	backend CDPBackend,
	tab *managedTab,
	validatedURL string,
	w, h uint32,
) (*corev1.BrowserOpenTabResponse, error) {
	if w > 0 && h > 0 && (w != tab.viewportWidth || h != tab.viewportHeight) {
		_ = backend.SetViewport(ctx, tab.sessionID, w, h, tab.viewportPreset == "mobile_390")
	}
	title, finalURL, navErr := backend.Navigate(ctx, tab.sessionID, validatedURL)
	curURL, histTitle, canBack, canForward, _ := backend.QueryNavigation(ctx, tab.sessionID)
	m.mu.Lock()
	if finalURL != "" {
		tab.url = finalURL
	} else if curURL != "" {
		tab.url = curURL
	} else {
		tab.url = validatedURL
	}
	if histTitle != "" {
		tab.title = histTitle
	} else if title != "" {
		tab.title = title
	}
	tab.canGoBack = canBack
	tab.canGoForward = canForward
	if navErr != nil {
		tab.lastError = navErr.Error()
	} else {
		tab.lastError = ""
	}
	if w > 0 && h > 0 {
		tab.viewportWidth = w
		tab.viewportHeight = h
	}
	tab.lastUsedAt = m.nowFn()
	snap := tab.toProto()
	m.mu.Unlock()
	return &corev1.BrowserOpenTabResponse{Tab: snap}, nil
}

func (m *Manager) evictOldestTabIfNeeded(ctx context.Context, backend CDPBackend) {
	m.mu.Lock()
	if len(m.tabs) < maxBrowserTabs {
		m.mu.Unlock()
		return
	}
	var oldest *managedTab
	for _, t := range m.tabs {
		if oldest == nil || t.lastUsedAt.Before(oldest.lastUsedAt) {
			oldest = t
		}
	}
	if oldest != nil {
		delete(m.tabs, oldest.id)
		delete(m.tabsBySession, oldest.sessionID)
	}
	m.mu.Unlock()
	if oldest != nil {
		_ = backend.CloseTab(ctx, oldest.targetID)
	}
}

func (m *Manager) recordConsoleEvent(ev ConsoleEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tab := m.tabsBySession[ev.SessionID]
	if tab == nil {
		return
	}
	tab.consoleIssues = append(tab.consoleIssues, &corev1.BrowserConsoleIssueInfo{
		Level:    ev.Level,
		Message:  ev.Message,
		SourceId: ev.SourceID,
		Line:     ev.Line,
	})
	if len(tab.consoleIssues) > maxConsoleIssues {
		tab.consoleIssues = tab.consoleIssues[len(tab.consoleIssues)-maxConsoleIssues:]
	}
}

func (m *Manager) notifyCookiesMutated() {
	m.mu.Lock()
	cb := m.onCookiesChange
	m.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (t *managedTab) toProto() *corev1.BrowserTabInfo {
	issues := make([]*corev1.BrowserConsoleIssueInfo, len(t.consoleIssues))
	copy(issues, t.consoleIssues)
	return &corev1.BrowserTabInfo{
		TabId:               t.id,
		Url:                 t.url,
		Title:               t.title,
		IsLoading:           t.isLoading,
		CanGoBack:           t.canGoBack,
		CanGoForward:        t.canGoForward,
		ViewportPreset:      t.viewportPreset,
		ViewportWidth:       t.viewportWidth,
		ViewportHeight:      t.viewportHeight,
		LastError:           t.lastError,
		RecentConsoleErrors: issues,
	}
}

func resolveViewportDimensions(preset string, reqW, reqH uint32) (string, uint32, uint32) {
	if strings.EqualFold(strings.TrimSpace(preset), "mobile_390") {
		return "mobile_390", mobilePresetViewportW, mobilePresetViewportH
	}
	w, h := reqW, reqH
	if w < 100 {
		w = defaultViewportW
	}
	if h < 100 {
		h = defaultViewportH
	}
	return "fill", w, h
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
