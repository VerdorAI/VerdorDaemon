package external

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// TestHelperMockACPAuthProcess 是子进程入口，模拟支持 agent/terminal 认证、URL Elicitation 与 Logout 的 ACP 代理。
func TestHelperMockACPAuthProcess(t *testing.T) {
	mode := os.Getenv("VERDOR_TEST_MOCK_ACP_AUTH_MODE")
	if mode == "" {
		return
	}
	stateFile := os.Getenv("VERDOR_TEST_MOCK_ACP_AUTH_STATE")
	agent := &mockAuthACPAgent{mode: mode, stateFile: stateFile}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	agent.conn = conn
	<-conn.Done()
	os.Exit(0)
}

type mockAuthACPAgent struct {
	mode      string
	stateFile string
	conn      *acp.AgentSideConnection
}

func (a *mockAuthACPAgent) isAuthenticated() bool {
	if a.stateFile == "" {
		return false
	}
	b, err := os.ReadFile(a.stateFile)
	return err == nil && string(b) == "ok"
}

func (a *mockAuthACPAgent) setAuthenticated(ok bool) {
	if a.stateFile == "" {
		return
	}
	if ok {
		_ = os.WriteFile(a.stateFile, []byte("ok"), 0o600)
	} else {
		_ = os.Remove(a.stateFile)
	}
}

func (a *mockAuthACPAgent) Initialize(_ context.Context, _ acp.InitializeRequest) (acp.InitializeResponse, error) {
	var methods []acp.AuthMethod
	var logoutCap *acp.LogoutCapabilities
	switch a.mode {
	case "agent":
		desc := "Sign in via browser"
		methods = []acp.AuthMethod{
			{Agent: &acp.AuthMethodAgent{Id: "oauth-web", Name: "Browser OAuth", Description: &desc}},
		}
		logoutCap = &acp.LogoutCapabilities{}
	case "terminal":
		desc := "Interactive CLI login"
		methods = []acp.AuthMethod{
			{Terminal: &acp.AuthMethodTerminalInline{
				Id:          "cli-login",
				Name:        "CLI Login",
				Description: &desc,
				Args:        []string{"login"},
				Env:         map[string]string{"MOCK_AUTH_FLAG": "1"},
			}},
		}
	}
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		AuthMethods:     methods,
		AgentCapabilities: acp.AgentCapabilities{
			Auth: acp.AgentAuthCapabilities{
				Logout: logoutCap,
			},
		},
	}, nil
}

func (a *mockAuthACPAgent) Authenticate(ctx context.Context, _ acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	if a.conn != nil {
		// 主动发起 Request-scoped URL Elicitation，验证 Coordinator 立刻回传 URL_REQUIRED 且不发生死锁。
		reqID := acp.RequestIdStr("auth-req-1")
		_, _ = a.conn.CreateElicitation(ctx, acp.CreateElicitationRequest{
			Url: &acp.CreateElicitationUrl{
				ElicitationId: "elicit-1",
				Mode:          "url",
				Url:           "https://auth.example.test/oauth?code=123",
				Message:       "Open browser to finish sign-in",
				Request:       &acp.ElicitationRequestScope{RequestId: acp.RequestId{Str: &reqID}},
			},
		})
	}
	a.setAuthenticated(true)
	return acp.AuthenticateResponse{}, nil
}

func (a *mockAuthACPAgent) Logout(_ context.Context, _ acp.LogoutRequest) (acp.LogoutResponse, error) {
	a.setAuthenticated(false)
	return acp.LogoutResponse{}, nil
}

func (a *mockAuthACPAgent) NewSession(_ context.Context, _ acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	if !a.isAuthenticated() {
		return acp.NewSessionResponse{}, acp.NewAuthRequired(nil)
	}
	return acp.NewSessionResponse{SessionId: "mock-sess-1"}, nil
}

func (a *mockAuthACPAgent) Cancel(_ context.Context, _ acp.CancelNotification) error { return nil }
func (a *mockAuthACPAgent) Prompt(_ context.Context, _ acp.PromptRequest) (acp.PromptResponse, error) {
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}
func (a *mockAuthACPAgent) SetSessionMode(_ context.Context, _ acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, nil
}
func (a *mockAuthACPAgent) CloseSession(_ context.Context, _ acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}
func (a *mockAuthACPAgent) DeleteSession(_ context.Context, _ acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}
func (a *mockAuthACPAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}
func (a *mockAuthACPAgent) ResumeSession(_ context.Context, _ acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, nil
}
func (a *mockAuthACPAgent) SetSessionConfigOption(_ context.Context, _ acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	return acp.SetSessionConfigOptionResponse{}, nil
}

type fakeAuthTerminalRunner struct {
	stateFile string
	lastSpec  contracts.AuthPtySpec
}

func (f *fakeAuthTerminalRunner) StartAuthPty(_ context.Context, spec contracts.AuthPtySpec) (string, <-chan contracts.AuthPtyExit, error) {
	f.lastSpec = spec
	ch := make(chan contracts.AuthPtyExit, 1)
	go func() {
		defer close(ch)
		_ = os.WriteFile(f.stateFile, []byte("ok"), 0o600)
		ch <- contracts.AuthPtyExit{ExitCode: 0}
	}()
	return "bg_auth_test_1", ch, nil
}

func TestACPAuthCoordinator_AgentElicitationAndLogout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper wrapper uses /bin/sh")
	}
	testBin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(t.TempDir(), "auth-state")
	wrapper := filepath.Join(t.TempDir(), "mock-agent-auth.sh")
	script := "#!/bin/sh\nVERDOR_TEST_MOCK_ACP_AUTH_MODE=agent VERDOR_TEST_MOCK_ACP_AUTH_STATE='" + stateFile + "' exec '" + testBin + "' -test.run=^TestHelperMockACPAuthProcess$\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	drv := NewCustomACPProfileDriver("mock-oauth", contracts.CustomACPProviderSpec{
		DisplayName: "Mock OAuth Agent",
		Command:     wrapper,
	}, t.TempDir())
	reg := harness.NewRegistry(harness.DriverDeps{}, drv)
	coord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{Registry: reg})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var frames []*corev1.StartHarnessAuthResponse
	if err := coord.StartHarnessAuth(ctx, "custom:mock-oauth", "", func(f *corev1.StartHarnessAuthResponse) error {
		frames = append(frames, f)
		return nil
	}); err != nil {
		t.Fatalf("StartHarnessAuth(agent) failed: %v", err)
	}

	sawURL := false
	sawCompleted := false
	for _, f := range frames {
		if f.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_URL_REQUIRED && f.GetAuthUrl() == "https://auth.example.test/oauth?code=123" {
			sawURL = true
		}
		if f.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED && f.GetCompleted() {
			sawCompleted = true
		}
	}
	if !sawURL || !sawCompleted {
		t.Fatalf("expected URL_REQUIRED and COMPLETED frames, got %+v", frames)
	}

	// 验证标准 Logout 生效。
	logoutResp, err := coord.LogoutHarness(ctx, "custom:mock-oauth")
	if err != nil || !logoutResp.GetLoggedOut() {
		t.Fatalf("expected LogoutHarness success, resp=%+v err=%v", logoutResp, err)
	}
	if _, statErr := os.Stat(stateFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected state file cleared by logout")
	}
}

func TestACPAuthCoordinator_TerminalFlowAndVerify(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper wrapper uses /bin/sh")
	}
	testBin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(t.TempDir(), "auth-term-state")
	wrapper := filepath.Join(t.TempDir(), "mock-term-auth.sh")
	script := "#!/bin/sh\nVERDOR_TEST_MOCK_ACP_AUTH_MODE=terminal VERDOR_TEST_MOCK_ACP_AUTH_STATE='" + stateFile + "' exec '" + testBin + "' -test.run=^TestHelperMockACPAuthProcess$\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	drv := NewCustomACPProfileDriver("mock-term", contracts.CustomACPProviderSpec{
		DisplayName: "Mock Term Agent",
		Command:     wrapper,
	}, t.TempDir())
	reg := harness.NewRegistry(harness.DriverDeps{}, drv)
	fakeTerm := &fakeAuthTerminalRunner{stateFile: stateFile}
	coord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{
		Registry:     reg,
		AuthTerminal: fakeTerm,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var frames []*corev1.StartHarnessAuthResponse
	if err := coord.StartHarnessAuth(ctx, "custom:mock-term", "cli-login", func(f *corev1.StartHarnessAuthResponse) error {
		frames = append(frames, f)
		return nil
	}); err != nil {
		t.Fatalf("StartHarnessAuth(terminal) failed: %v", err)
	}

	sawTerm := false
	sawCompleted := false
	for _, f := range frames {
		if f.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_TERMINAL_REQUIRED && f.GetPtyTaskId() == "bg_auth_test_1" {
			sawTerm = true
		}
		if f.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED && f.GetCompleted() {
			sawCompleted = true
		}
	}
	if !sawTerm || !sawCompleted {
		t.Fatalf("expected TERMINAL_REQUIRED and COMPLETED frames, got %+v", frames)
	}
	if len(fakeTerm.lastSpec.Args) != 1 || fakeTerm.lastSpec.Args[0] != "login" {
		t.Fatalf("expected terminal args [login], got %v", fakeTerm.lastSpec.Args)
	}

	// 不支持 Logout 的代理返回 logged_out=false 且不报错。
	logoutResp, err := coord.LogoutHarness(ctx, "custom:mock-term")
	if err != nil || logoutResp.GetLoggedOut() {
		t.Fatalf("expected unsupported logout graceful response, resp=%+v err=%v", logoutResp, err)
	}
}

func TestAntigravityAuthMethodSelectionAndLoginStatusParser(t *testing.T) {
	methods := []contracts.AuthMethodSpec{
		{ID: "oauth-personal", Type: "agent", Name: "Continue with Google"},
		{ID: "terminal-login", Type: "terminal", Name: "Log in from the terminal", Args: []string{"--login"}},
	}

	// Antigravity 默认必须优先选 terminal-login，避免 oauth-personal 弹本地 127.0.0.1/onboarding。
	selected, ok := selectAuthMethodForProvider("antigravity", methods, "")
	if !ok || selected.ID != "terminal-login" || selected.Type != "terminal" {
		t.Fatalf("expected antigravity default method terminal-login, got %+v ok=%v", selected, ok)
	}
	// 其他引擎保持 agent 优先。
	other, ok := selectAuthMethodForProvider("custom:mock-oauth", methods, "")
	if !ok || other.ID != "oauth-personal" || other.Type != "agent" {
		t.Fatalf("expected non-antigravity default method oauth-personal, got %+v ok=%v", other, ok)
	}
	// 显式指定 methodID 时严格尊重调用方选择。
	explicit, ok := selectAuthMethodForProvider("antigravity", methods, "oauth-personal")
	if !ok || explicit.ID != "oauth-personal" {
		t.Fatalf("expected explicit oauth-personal, got %+v ok=%v", explicit, ok)
	}

	// 验证托管清单 terminal 认证前缀提取（避免漏传 acp 子命令或误伤独立 ACP 入口）。
	if got := deriveAntigravityAuthPrefixArgs([]string{"acp", "--stdio"}); len(got) != 1 || got[0] != "acp" {
		t.Fatalf("expected [acp] prefix for agy acp args, got %v", got)
	}
	if got := deriveAntigravityAuthPrefixArgs([]string{"--stdio"}); len(got) != 0 {
		t.Fatalf("expected nil prefix for standalone acp entry args, got %v", got)
	}
	if got := deriveAntigravityAuthPrefixArgs(nil); len(got) != 0 {
		t.Fatalf("expected nil prefix for empty args, got %v", got)
	}

	// 验证 `agy login --status` 邮箱提取辅助函数。
	if got := extractEmailFromAgyLoginStatus("Signed in as alice@example.com (Google OAuth)."); got != "alice@example.com" {
		t.Fatalf("unexpected extracted email: %q", got)
	}
	if got := extractEmailFromAgyLoginStatus("Error: not signed in; run 'agy login' to sign in"); got != "" {
		t.Fatalf("expected empty email for signed-out output, got %q", got)
	}
}

func TestAntigravityAccountEnv_ForceFileTokenStorageForIsolatedAccountOnly(t *testing.T) {
	isoDir := t.TempDir()
	baseEnv := []string{"HOME=/real/user/home", "PATH=/usr/bin"}
	nonDefault := &contracts.ResolvedHarnessAccount{
		ProviderID:  "antigravity",
		AccountID:   "acct_secondary",
		Label:       "我的副号",
		Kind:        contracts.HarnessAccountKindManagedIsolated,
		AuthMode:    contracts.HarnessAccountAuthModeOAuth,
		IsolatedDir: isoDir,
	}
	defaultAcct := &contracts.ResolvedHarnessAccount{
		ProviderID: "antigravity",
		AccountID:  contracts.DefaultHarnessAccountID,
		Label:      "本机默认账号",
		Kind:       contracts.HarnessAccountKindHostDefault,
		AuthMode:   contracts.HarnessAccountAuthModeOAuth,
	}

	// 工作期运行环境：非默认账号保持真实 HOME，同时强制开启文件令牌存储与隔离 GEMINI_DIR。
	rtEnv := buildAntigravityAccountRuntimeEnv(baseEnv, nonDefault)
	if got := optionValueFromEnvSlice(rtEnv, "HOME"); got != "/real/user/home" {
		t.Fatalf("runtime env must preserve host HOME, got %q", got)
	}
	if got := optionValueFromEnvSlice(rtEnv, agyEnvForceFileTokenStorage); got != "1" {
		t.Fatalf("runtime env must set %s=1 for isolated account, got %q", agyEnvForceFileTokenStorage, got)
	}
	if got := optionValueFromEnvSlice(rtEnv, "GEMINI_DIR"); got != filepath.Join(isoDir, ".gemini") {
		t.Fatalf("runtime env GEMINI_DIR mismatch: got %q", got)
	}

	// 短命管理环境（agy login / usage / logout）：同时隔离 HOME、GEMINI_DIR 并启用文件令牌存储。
	shortEnv := buildAntigravityShortLivedEnv(baseEnv, nonDefault)
	if got := optionValueFromEnvSlice(shortEnv, "HOME"); got != isoDir {
		t.Fatalf("short-lived env must isolate HOME to %q, got %q", isoDir, got)
	}
	if got := optionValueFromEnvSlice(shortEnv, agyEnvForceFileTokenStorage); got != "1" {
		t.Fatalf("short-lived env must set %s=1 for isolated account, got %q", agyEnvForceFileTokenStorage, got)
	}

	// 本机默认账号绝不强制开启文件令牌存储，保持沿用系统钥匙串与宿主登录态。
	defRtEnv := buildAntigravityAccountRuntimeEnv(baseEnv, defaultAcct)
	if got := optionValueFromEnvSlice(defRtEnv, agyEnvForceFileTokenStorage); got != "" {
		t.Fatalf("default account runtime env must not force file token storage, got %q", got)
	}
	defShortEnv := buildAntigravityShortLivedEnv(baseEnv, defaultAcct)
	if got := optionValueFromEnvSlice(defShortEnv, agyEnvForceFileTokenStorage); got != "" {
		t.Fatalf("default account short-lived env must not force file token storage, got %q", got)
	}

	// Pi 不支持内置登录认证，调用 StartHarnessAccountAuth 必须立即返回失败帧。
	coord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{})
	var piFrames []*corev1.StartHarnessAuthResponse
	if err := coord.StartHarnessAccountAuth(context.Background(), "pi", "default", "", func(f *corev1.StartHarnessAuthResponse) error {
		piFrames = append(piFrames, f)
		return nil
	}); err != nil {
		t.Fatalf("unexpected error for pi auth: %v", err)
	}
	if len(piFrames) != 1 || piFrames[0].GetStage() != corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED || piFrames[0].GetErrorCode() != AuthErrNoAuthMethods {
		t.Fatalf("expected single NO_AUTH_METHODS failed frame for pi, got %+v", piFrames)
	}
}
