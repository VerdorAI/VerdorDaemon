package browser

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/coder/websocket"
)

// ==============================
// 导出 CDP 后端抽象与 Cookie 模型
// ==============================

// CookieRecord 描述浏览器内部 Cookie Store 中的单条 Cookie 记录。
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

// ConsoleEvent 描述通过 CDP 捕获的单条页面控制台告警或错误。
type ConsoleEvent struct {
	SessionID string
	Level     string
	Message   string
	SourceID  string
	Line      uint32
}

// CDPBackend 抽象底层 Chromium DevTools Protocol 会话，便于主流程复用与单测隔离注入。
type CDPBackend interface {
	CreateTab(ctx context.Context, initialURL string, width, height uint32) (targetID, sessionID string, err error)
	CloseTab(ctx context.Context, targetID string) error
	Navigate(ctx context.Context, sessionID, rawURL string) (title, finalURL string, err error)
	GoBack(ctx context.Context, sessionID string) error
	GoForward(ctx context.Context, sessionID string) error
	Reload(ctx context.Context, sessionID string) error
	SetViewport(ctx context.Context, sessionID string, width, height uint32, mobile bool) error
	DispatchInput(ctx context.Context, sessionID string, req *corev1.BrowserDispatchInputRequest) error
	CaptureFrame(ctx context.Context, sessionID string, quality uint32) (dataURL string, width, height uint32, err error)
	QueryNavigation(ctx context.Context, sessionID string) (currentURL, title string, canBack, canForward bool, err error)
	GetCookies(ctx context.Context) ([]CookieRecord, error)
	SetCookies(ctx context.Context, cookies []CookieRecord) error
	ClearCookies(ctx context.Context) error
	Close() error
}

// LaunchOptions 配置真实 Chromium CDP 进程启动参数。
type LaunchOptions struct {
	ExecutablePath string
	ProfileDir     string
	Ephemeral      bool
	OnConsole      func(ConsoleEvent)
}

// ==============================
// 私有真实 Chromium CDP 客户端实现
// ==============================

type chromeCDPBackend struct {
	cmd       *exec.Cmd
	conn      *websocket.Conn
	tempDir   string
	onConsole func(ConsoleEvent)

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[int64]chan cdpResponse

	closeOnce sync.Once
	closedCh  chan struct{}
}

type cdpRequest struct {
	ID        int64  `json:"id"`
	Method    string `json:"method"`
	Params    any    `json:"params,omitempty"`
	SessionID string `json:"sessionId,omitempty"`
}

type cdpResponse struct {
	ID        int64           `json:"id,omitempty"`
	SessionID string          `json:"sessionId,omitempty"`
	Method    string          `json:"method,omitempty"`
	Params    json.RawMessage `json:"params,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *cdpError       `json:"error,omitempty"`
}

type cdpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *cdpError) Error() string {
	return fmt.Sprintf("cdp error %d: %s", e.Code, e.Message)
}

func launchChromeCDP(ctx context.Context, opts LaunchOptions) (*chromeCDPBackend, error) {
	if strings.TrimSpace(opts.ExecutablePath) == "" {
		return nil, errors.New("browser: executable path is required")
	}

	profileDir := strings.TrimSpace(opts.ProfileDir)
	tempDir := ""
	if opts.Ephemeral || profileDir == "" {
		td, err := os.MkdirTemp("", "verdor-browser-ephemeral-*")
		if err != nil {
			return nil, fmt.Errorf("browser: create ephemeral profile dir: %w", err)
		}
		_ = os.Chmod(td, 0o700)
		profileDir = td
		tempDir = td
	} else {
		if err := ensurePrivateBrowserDir(profileDir); err != nil {
			return nil, err
		}
	}

	args := []string{
		"--remote-debugging-port=0",
		"--remote-debugging-address=127.0.0.1",
		"--user-data-dir=" + profileDir,
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-background-networking",
		"--disable-sync",
		"--disable-default-apps",
		"--mute-audio",
	}
	baseLower := strings.ToLower(filepath.Base(opts.ExecutablePath))
	if !strings.Contains(baseLower, "headless-shell") {
		args = append([]string{"--headless=new"}, args...)
	}
	if os.Geteuid() == 0 {
		args = append(args, "--no-sandbox")
	}
	args = append(args, "about:blank")

	cmd := exec.Command(opts.ExecutablePath, args...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, fmt.Errorf("browser: pipe stderr: %w", err)
	}
	cmd.Stdout = io.Discard

	if err := cmd.Start(); err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, fmt.Errorf("browser: start chromium process: %w", err)
	}

	wsURL, err := waitForDevToolsWSURL(ctx, stderr, 15*time.Second)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, err
	}
	// 持续排空 stderr，防止子进程管道写满阻塞。
	go func() {
		_, _ = io.Copy(io.Discard, stderr)
	}()

	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(dialCtx, wsURL, nil)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, fmt.Errorf("browser: dial cdp websocket: %w", err)
	}
	conn.SetReadLimit(16 << 20) // 16 MiB 单帧读取上限，满足高分辨率截图

	b := &chromeCDPBackend{
		cmd:       cmd,
		conn:      conn,
		tempDir:   tempDir,
		onConsole: opts.OnConsole,
		pending:   make(map[int64]chan cdpResponse),
		closedCh:  make(chan struct{}),
	}
	go b.readLoop()
	return b, nil
}

func waitForDevToolsWSURL(ctx context.Context, r io.Reader, timeout time.Duration) (string, error) {
	type result struct {
		ws  string
		err error
	}
	ch := make(chan result, 1)
	go func() {
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 0, 16*1024), 256*1024)
		for scanner.Scan() {
			line := scanner.Text()
			const prefix = "DevTools listening on "
			if idx := strings.Index(line, prefix); idx >= 0 {
				ws := strings.TrimSpace(line[idx+len(prefix):])
				if strings.HasPrefix(ws, "ws://") || strings.HasPrefix(ws, "wss://") {
					ch <- result{ws: ws}
					return
				}
			}
		}
		if err := scanner.Err(); err != nil {
			ch <- result{err: fmt.Errorf("browser: read chromium stderr: %w", err)}
			return
		}
		ch <- result{err: errors.New("browser: chromium exited before exposing DevTools endpoint")}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.ws, res.err
	case <-timer.C:
		return "", errors.New("browser: timed out waiting for Chromium DevTools endpoint")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (b *chromeCDPBackend) readLoop() {
	defer b.Close()
	for {
		_, data, err := b.conn.Read(context.Background())
		if err != nil {
			return
		}
		var msg cdpResponse
		if json.Unmarshal(data, &msg) != nil {
			continue
		}
		if msg.ID > 0 {
			b.pendingMu.Lock()
			ch, ok := b.pending[msg.ID]
			if ok {
				delete(b.pending, msg.ID)
			}
			b.pendingMu.Unlock()
			if ok {
				ch <- msg
			}
			continue
		}
		if msg.Method != "" && b.onConsole != nil {
			b.handleEvent(msg)
		}
	}
}

func (b *chromeCDPBackend) handleEvent(msg cdpResponse) {
	switch msg.Method {
	case "Runtime.consoleAPICalled":
		var payload struct {
			Type string `json:"type"`
			Args []struct {
				Value       any    `json:"value"`
				Description string `json:"description"`
			} `json:"args"`
			StackTrace struct {
				CallFrames []struct {
					URL        string `json:"url"`
					LineNumber int    `json:"lineNumber"`
				} `json:"callFrames"`
			} `json:"stackTrace"`
		}
		if json.Unmarshal(msg.Params, &payload) != nil {
			return
		}
		level := ""
		switch payload.Type {
		case "warning":
			level = "warning"
		case "error", "assert":
			level = "error"
		default:
			return
		}
		parts := make([]string, 0, len(payload.Args))
		for _, a := range payload.Args {
			if a.Description != "" {
				parts = append(parts, a.Description)
			} else if a.Value != nil {
				parts = append(parts, fmt.Sprint(a.Value))
			}
		}
		ev := ConsoleEvent{
			SessionID: msg.SessionID,
			Level:     level,
			Message:   strings.TrimSpace(strings.Join(parts, " ")),
		}
		if len(payload.StackTrace.CallFrames) > 0 {
			ev.SourceID = payload.StackTrace.CallFrames[0].URL
			if payload.StackTrace.CallFrames[0].LineNumber >= 0 {
				ev.Line = uint32(payload.StackTrace.CallFrames[0].LineNumber + 1)
			}
		}
		if ev.Message != "" {
			b.onConsole(ev)
		}
	case "Log.entryAdded":
		var payload struct {
			Entry struct {
				Level      string `json:"level"`
				Text       string `json:"text"`
				URL        string `json:"url"`
				LineNumber int    `json:"lineNumber"`
			} `json:"entry"`
		}
		if json.Unmarshal(msg.Params, &payload) != nil {
			return
		}
		level := strings.ToLower(payload.Entry.Level)
		if level != "warning" && level != "error" {
			return
		}
		ev := ConsoleEvent{
			SessionID: msg.SessionID,
			Level:     level,
			Message:   strings.TrimSpace(payload.Entry.Text),
			SourceID:  payload.Entry.URL,
		}
		if payload.Entry.LineNumber >= 0 {
			ev.Line = uint32(payload.Entry.LineNumber + 1)
		}
		if ev.Message != "" {
			b.onConsole(ev)
		}
	}
}

func (b *chromeCDPBackend) call(ctx context.Context, sessionID, method string, params any, out any) error {
	id := b.nextID.Add(1)
	ch := make(chan cdpResponse, 1)
	b.pendingMu.Lock()
	select {
	case <-b.closedCh:
		b.pendingMu.Unlock()
		return errors.New("browser: cdp connection closed")
	default:
		b.pending[id] = ch
	}
	b.pendingMu.Unlock()

	raw, err := json.Marshal(cdpRequest{
		ID:        id,
		Method:    method,
		Params:    params,
		SessionID: sessionID,
	})
	if err != nil {
		b.removePending(id)
		return err
	}

	b.writeMu.Lock()
	writeErr := b.conn.Write(ctx, websocket.MessageText, raw)
	b.writeMu.Unlock()
	if writeErr != nil {
		b.removePending(id)
		return writeErr
	}

	select {
	case resp := <-ch:
		if resp.Error != nil {
			return resp.Error
		}
		if out != nil && len(resp.Result) > 0 {
			if err := json.Unmarshal(resp.Result, out); err != nil {
				return fmt.Errorf("browser: decode cdp %s result: %w", method, err)
			}
		}
		return nil
	case <-b.closedCh:
		b.removePending(id)
		return errors.New("browser: cdp connection closed")
	case <-ctx.Done():
		b.removePending(id)
		return ctx.Err()
	}
}

func (b *chromeCDPBackend) removePending(id int64) {
	b.pendingMu.Lock()
	delete(b.pending, id)
	b.pendingMu.Unlock()
}

func (b *chromeCDPBackend) CreateTab(ctx context.Context, initialURL string, width, height uint32) (string, string, error) {
	openURL := initialURL
	if strings.TrimSpace(openURL) == "" {
		openURL = "about:blank"
	}
	var created struct {
		TargetID string `json:"targetId"`
	}
	if err := b.call(ctx, "", "Target.createTarget", map[string]any{"url": openURL}, &created); err != nil {
		return "", "", err
	}
	var attached struct {
		SessionID string `json:"sessionId"`
	}
	if err := b.call(ctx, "", "Target.attachToTarget", map[string]any{
		"targetId": created.TargetID,
		"flatten":  true,
	}, &attached); err != nil {
		_ = b.CloseTab(ctx, created.TargetID)
		return "", "", err
	}
	_ = b.call(ctx, attached.SessionID, "Page.enable", nil, nil)
	_ = b.call(ctx, attached.SessionID, "Runtime.enable", nil, nil)
	_ = b.call(ctx, attached.SessionID, "Log.enable", nil, nil)
	if width > 0 && height > 0 {
		_ = b.SetViewport(ctx, attached.SessionID, width, height, false)
	}
	return created.TargetID, attached.SessionID, nil
}

func (b *chromeCDPBackend) CloseTab(ctx context.Context, targetID string) error {
	if strings.TrimSpace(targetID) == "" {
		return nil
	}
	return b.call(ctx, "", "Target.closeTarget", map[string]any{"targetId": targetID}, nil)
}

func (b *chromeCDPBackend) Navigate(ctx context.Context, sessionID, rawURL string) (string, string, error) {
	var navRes struct {
		ErrorText string `json:"errorText"`
	}
	if err := b.call(ctx, sessionID, "Page.navigate", map[string]any{"url": rawURL}, &navRes); err != nil {
		return "", "", err
	}
	if navRes.ErrorText != "" {
		return "", rawURL, errors.New(navRes.ErrorText)
	}
	curURL, title, _, _, _ := b.QueryNavigation(ctx, sessionID)
	if curURL == "" {
		curURL = rawURL
	}
	return title, curURL, nil
}

func (b *chromeCDPBackend) GoBack(ctx context.Context, sessionID string) error {
	return b.stepHistory(ctx, sessionID, -1)
}

func (b *chromeCDPBackend) GoForward(ctx context.Context, sessionID string) error {
	return b.stepHistory(ctx, sessionID, 1)
}

func (b *chromeCDPBackend) stepHistory(ctx context.Context, sessionID string, delta int) error {
	var hist struct {
		CurrentIndex int `json:"currentIndex"`
		Entries      []struct {
			ID int `json:"id"`
		} `json:"entries"`
	}
	if err := b.call(ctx, sessionID, "Page.getNavigationHistory", nil, &hist); err != nil {
		return err
	}
	targetIdx := hist.CurrentIndex + delta
	if targetIdx < 0 || targetIdx >= len(hist.Entries) {
		return nil
	}
	return b.call(ctx, sessionID, "Page.navigateToHistoryEntry", map[string]any{
		"entryId": hist.Entries[targetIdx].ID,
	}, nil)
}

func (b *chromeCDPBackend) Reload(ctx context.Context, sessionID string) error {
	return b.call(ctx, sessionID, "Page.reload", map[string]any{"ignoreCache": false}, nil)
}

func (b *chromeCDPBackend) SetViewport(ctx context.Context, sessionID string, width, height uint32, mobile bool) error {
	if width < 100 {
		width = 1024
	}
	if height < 100 {
		height = 720
	}
	return b.call(ctx, sessionID, "Emulation.setDeviceMetricsOverride", map[string]any{
		"width":             width,
		"height":            height,
		"deviceScaleFactor": 1,
		"mobile":            mobile,
	}, nil)
}

func (b *chromeCDPBackend) DispatchInput(ctx context.Context, sessionID string, req *corev1.BrowserDispatchInputRequest) error {
	if req == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(req.GetKind())) {
	case "click":
		btn := normalizeMouseButton(req.GetButton())
		clicks := req.GetClickCount()
		if clicks == 0 {
			clicks = 1
		}
		if err := b.call(ctx, sessionID, "Input.dispatchMouseEvent", map[string]any{
			"type":       "mousePressed",
			"x":          req.GetX(),
			"y":          req.GetY(),
			"button":     btn,
			"clickCount": clicks,
			"modifiers":  req.GetModifiers(),
		}, nil); err != nil {
			return err
		}
		return b.call(ctx, sessionID, "Input.dispatchMouseEvent", map[string]any{
			"type":       "mouseReleased",
			"x":          req.GetX(),
			"y":          req.GetY(),
			"button":     btn,
			"clickCount": clicks,
			"modifiers":  req.GetModifiers(),
		}, nil)
	case "mouse_down", "mouse_up", "mouse_move":
		cdpType := map[string]string{
			"mouse_down": "mousePressed",
			"mouse_up":   "mouseReleased",
			"mouse_move": "mouseMoved",
		}[strings.ToLower(strings.TrimSpace(req.GetKind()))]
		return b.call(ctx, sessionID, "Input.dispatchMouseEvent", map[string]any{
			"type":       cdpType,
			"x":          req.GetX(),
			"y":          req.GetY(),
			"button":     normalizeMouseButton(req.GetButton()),
			"clickCount": req.GetClickCount(),
			"modifiers":  req.GetModifiers(),
		}, nil)
	case "wheel":
		return b.call(ctx, sessionID, "Input.dispatchMouseEvent", map[string]any{
			"type":      "mouseWheel",
			"x":         req.GetX(),
			"y":         req.GetY(),
			"deltaX":    req.GetDeltaX(),
			"deltaY":    req.GetDeltaY(),
			"modifiers": req.GetModifiers(),
		}, nil)
	case "key_down", "key_up":
		cdpType := "keyDown"
		if strings.ToLower(strings.TrimSpace(req.GetKind())) == "key_up" {
			cdpType = "keyUp"
		}
		params := map[string]any{
			"type":      cdpType,
			"key":       req.GetKey(),
			"code":      req.GetCode(),
			"modifiers": req.GetModifiers(),
		}
		if req.GetText() != "" {
			params["text"] = req.GetText()
		}
		return b.call(ctx, sessionID, "Input.dispatchKeyEvent", params, nil)
	case "insert_text":
		return b.call(ctx, sessionID, "Input.insertText", map[string]any{
			"text": req.GetText(),
		}, nil)
	default:
		return fmt.Errorf("browser: unsupported input kind %q", req.GetKind())
	}
}

func (b *chromeCDPBackend) CaptureFrame(ctx context.Context, sessionID string, quality uint32) (string, uint32, uint32, error) {
	if quality == 0 || quality > 100 {
		quality = 75
	}
	var shot struct {
		Data string `json:"data"`
	}
	if err := b.call(ctx, sessionID, "Page.captureScreenshot", map[string]any{
		"format":  "jpeg",
		"quality": quality,
	}, &shot); err != nil {
		return "", 0, 0, err
	}
	if shot.Data == "" {
		return "", 0, 0, nil
	}
	return "data:image/jpeg;base64," + shot.Data, 0, 0, nil
}

func (b *chromeCDPBackend) QueryNavigation(ctx context.Context, sessionID string) (string, string, bool, bool, error) {
	var hist struct {
		CurrentIndex int `json:"currentIndex"`
		Entries      []struct {
			URL   string `json:"url"`
			Title string `json:"title"`
		} `json:"entries"`
	}
	if err := b.call(ctx, sessionID, "Page.getNavigationHistory", nil, &hist); err != nil {
		return "", "", false, false, err
	}
	if hist.CurrentIndex < 0 || hist.CurrentIndex >= len(hist.Entries) {
		return "", "", false, false, nil
	}
	cur := hist.Entries[hist.CurrentIndex]
	return cur.URL, cur.Title, hist.CurrentIndex > 0, hist.CurrentIndex < len(hist.Entries)-1, nil
}

func (b *chromeCDPBackend) GetCookies(ctx context.Context) ([]CookieRecord, error) {
	var res struct {
		Cookies []CookieRecord `json:"cookies"`
	}
	if err := b.call(ctx, "", "Storage.getCookies", nil, &res); err != nil {
		return nil, err
	}
	return res.Cookies, nil
}

func (b *chromeCDPBackend) SetCookies(ctx context.Context, cookies []CookieRecord) error {
	if len(cookies) == 0 {
		return nil
	}
	params := make([]map[string]any, 0, len(cookies))
	for _, c := range cookies {
		item := map[string]any{
			"name":     c.Name,
			"value":    c.Value,
			"domain":   c.Domain,
			"path":     c.Path,
			"secure":   c.Secure,
			"httpOnly": c.HTTPOnly,
		}
		if c.SameSite != "" {
			item["sameSite"] = c.SameSite
		}
		if c.Expires > 0 {
			item["expires"] = c.Expires
		}
		params = append(params, item)
	}
	return b.call(ctx, "", "Storage.setCookies", map[string]any{"cookies": params}, nil)
}

func (b *chromeCDPBackend) ClearCookies(ctx context.Context) error {
	return b.call(ctx, "", "Storage.clearCookies", nil, nil)
}

func (b *chromeCDPBackend) Close() error {
	b.closeOnce.Do(func() {
		close(b.closedCh)
		if b.conn != nil {
			_ = b.conn.Close(websocket.StatusNormalClosure, "shutdown")
		}
		if b.cmd != nil && b.cmd.Process != nil {
			_ = b.cmd.Process.Kill()
			_ = b.cmd.Wait()
		}
		if b.tempDir != "" {
			_ = os.RemoveAll(b.tempDir)
		}
	})
	return nil
}

func normalizeMouseButton(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "right":
		return "right"
	case "middle":
		return "middle"
	case "none":
		return "none"
	default:
		return "left"
	}
}

// ValidateAllowedBrowserURL 仅放行标准 http:// 与 https:// 地址，拒绝 file:/javascript:/chrome: 等协议。
func ValidateAllowedBrowserURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("browser url is empty")
	}
	if strings.ContainsAny(trimmed, "\r\n\x00") {
		return "", errors.New("browser url contains invalid control characters")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" {
		return "", errors.New("browser url must be a valid HTTP or HTTPS URL")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("browser scheme %q is not allowed (only http and https)", parsed.Scheme)
	}
	return parsed.String(), nil
}
