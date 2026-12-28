package computer

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 内存测试替身：FakeAttachStream / FakeTokenIssuer / FakeDesktopClient
// ==============================

// FakeAttachStream 实现纯内存 Bidirectional gRPC Stream，供 FakeDesktopClient 与集成测试驱动 BridgeHub。
type FakeAttachStream struct {
	grpc.ServerStream
	ctx       context.Context
	cancel    context.CancelFunc
	recvCh    chan *corev1.ComputerClientFrame
	sendCh    chan *corev1.ComputerDaemonFrame
	closeOnce sync.Once
}

// NewFakeAttachStream 创建绑定指定 Origin 与 LocalPeerInfo 上下文的内存双向流。
func NewFakeAttachStream(parent context.Context, origin contracts.RequestOrigin, peer contracts.LocalPeerInfo) *FakeAttachStream {
	if parent == nil {
		parent = context.Background()
	}
	ctx := contracts.WithRequestOrigin(parent, origin)
	if peer != (contracts.LocalPeerInfo{}) {
		ctx = contracts.WithLocalPeerInfo(ctx, peer)
	}
	ctx, cancel := context.WithCancel(ctx)
	return &FakeAttachStream{
		ctx:    ctx,
		cancel: cancel,
		recvCh: make(chan *corev1.ComputerClientFrame, 128),
		sendCh: make(chan *corev1.ComputerDaemonFrame, 128),
	}
}

// Context 返回绑定了请求来源与本地节点信息的测试流上下文。
func (s *FakeAttachStream) Context() context.Context { return s.ctx }

// SetHeader 实现 grpc.ServerStream 接口（测试空操作）。
func (s *FakeAttachStream) SetHeader(metadata.MD) error { return nil }

// SendHeader 实现 grpc.ServerStream 接口（测试空操作）。
func (s *FakeAttachStream) SendHeader(metadata.MD) error { return nil }

// SetTrailer 实现 grpc.ServerStream 接口（测试空操作）。
func (s *FakeAttachStream) SetTrailer(metadata.MD) {}

// SendMsg 实现 grpc.ServerStream 接口，将下行消息转发至 [FakeAttachStream.Send]。
func (s *FakeAttachStream) SendMsg(m any) error {
	f, ok := m.(*corev1.ComputerDaemonFrame)
	if !ok {
		return fmt.Errorf("unexpected daemon frame %T", m)
	}
	return s.Send(f)
}

// RecvMsg 实现 grpc.ServerStream 接口，从上行通道读取帧并合并至目标消息。
func (s *FakeAttachStream) RecvMsg(m any) error {
	f, err := s.Recv()
	if err != nil {
		return err
	}
	dst, ok := m.(*corev1.ComputerClientFrame)
	if !ok {
		return fmt.Errorf("unexpected client frame %T", m)
	}
	proto.Reset(dst)
	proto.Merge(dst, f)
	return nil
}

// Send 由 BridgeHub 写协程调用，向下行测试通道投递帧。
func (s *FakeAttachStream) Send(frame *corev1.ComputerDaemonFrame) error {
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case s.sendCh <- frame:
		return nil
	}
}

// Recv 由 BridgeHub 读循环调用，读取桌面端发送的上行帧。
func (s *FakeAttachStream) Recv() (*corev1.ComputerClientFrame, error) {
	select {
	case <-s.ctx.Done():
		return nil, io.EOF
	case f, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return f, nil
	}
}

// SendToHub 从模拟桌面端向 BridgeHub 发送一帧数据。
func (s *FakeAttachStream) SendToHub(frame *corev1.ComputerClientFrame) error {
	select {
	case <-s.ctx.Done():
		return io.ErrClosedPipe
	case s.recvCh <- frame:
		return nil
	}
}

// RecvFromHub 从 BridgeHub 接收一帧下行消息。
func (s *FakeAttachStream) RecvFromHub(ctx context.Context) (*corev1.ComputerDaemonFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case f, ok := <-s.sendCh:
		if !ok {
			return nil, io.EOF
		}
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close 关闭模拟双向流，模拟本地桌面客户端主动断连。
func (s *FakeAttachStream) Close() {
	s.closeOnce.Do(func() {
		s.cancel()
		close(s.recvCh)
	})
}

// ==============================
// 独立 ConfigManager / TokenIssuer / TurnStarter 测试替身
// ==============================

// FakeConfigManager 提供可动态切换总开关与截图开关的轻量 ConfigManager 替身。
type FakeConfigManager struct {
	mu            sync.RWMutex
	enabled       bool
	imagesEnabled bool
	allowedApps   []string
}

// NewFakeConfigManager 创建带初始总开关与截图开关状态的测试配置管理器。
func NewFakeConfigManager(enabled, imagesEnabled bool) *FakeConfigManager {
	return &FakeConfigManager{enabled: enabled, imagesEnabled: imagesEnabled}
}

// SetEnabled 动态切换 Computer Use 总开关与单窗截图开关。
func (m *FakeConfigManager) SetEnabled(enabled, imagesEnabled bool) {
	m.mu.Lock()
	m.enabled = enabled
	m.imagesEnabled = imagesEnabled
	m.mu.Unlock()
}

// SetAllowedApps 覆盖当前已授权允许 AI 操作的应用标识白名单。
func (m *FakeConfigManager) SetAllowedApps(apps []string) {
	m.mu.Lock()
	m.allowedApps = append([]string(nil), apps...)
	m.mu.Unlock()
}

// Paths 实现 [contracts.ConfigManager]，返回零值路径集合。
func (m *FakeConfigManager) Paths() contracts.Paths {
	return contracts.Paths{}
}

// Identity 实现 [contracts.ConfigManager]，返回空宿主机身份快照。
func (m *FakeConfigManager) Identity(context.Context) (*contracts.HostIdentity, error) {
	return &contracts.HostIdentity{}, nil
}

// Settings 实现 [contracts.ConfigManager]，返回当前内存态 Computer Use 配置快照。
func (m *FakeConfigManager) Settings(context.Context) (*contracts.SettingsConfig, error) {
	m.mu.RLock()
	enabled := m.enabled
	images := m.imagesEnabled
	allowed := append([]string(nil), m.allowedApps...)
	m.mu.RUnlock()
	return &contracts.SettingsConfig{
		ComputerUse: &contracts.ComputerUseConfig{
			Enabled:       &enabled,
			ImagesEnabled: &images,
			AllowedApps:   &allowed,
		},
	}, nil
}

// Models 实现 [contracts.ConfigManager]，返回空模型配置。
func (m *FakeConfigManager) Models(context.Context) (*contracts.ModelsConfig, error) {
	return &contracts.ModelsConfig{}, nil
}

// Auth 实现 [contracts.ConfigManager]，返回空认证配置。
func (m *FakeConfigManager) Auth(context.Context) (*contracts.AuthConfig, error) {
	return &contracts.AuthConfig{}, nil
}

// ResolveModelAuth 实现 [contracts.ConfigManager]，测试替身返回 nil。
func (m *FakeConfigManager) ResolveModelAuth(context.Context, string) (*contracts.ModelProviderAuthConfig, error) {
	return nil, nil
}

// DirectTLSConfig 实现 [contracts.ConfigManager]，测试替身返回 nil。
func (m *FakeConfigManager) DirectTLSConfig(context.Context) (*contracts.DirectTLSBundle, error) {
	return nil, nil
}

// ResolveInstruction 实现 [contracts.ConfigManager]，测试替身返回 nil。
func (m *FakeConfigManager) ResolveInstruction(context.Context) (*contracts.InstructionSnapshot, error) {
	return nil, nil
}

// ConfigSummary 实现 [contracts.ConfigManager]，返回含当前 Computer Use 开关与白名单的配置摘要。
func (m *FakeConfigManager) ConfigSummary(context.Context) (*corev1.GetConfigSummaryResponse, error) {
	m.mu.RLock()
	enabled := m.enabled
	images := m.imagesEnabled
	allowed := append([]string(nil), m.allowedApps...)
	m.mu.RUnlock()
	return &corev1.GetConfigSummaryResponse{
		ComputerUseEnabled:       &enabled,
		ComputerUseImagesEnabled: &images,
		ComputerUseAllowedApps:   &corev1.ComputerAllowedApps{AppIds: allowed},
	}, nil
}

// UpdateSettings 实现 [contracts.ConfigManager]，按局部补丁更新内存态 Computer Use 开关与白名单。
func (m *FakeConfigManager) UpdateSettings(_ context.Context, patch contracts.SettingsPatch) (*contracts.SettingsConfig, error) {
	m.mu.Lock()
	if patch.ComputerUse != nil {
		if patch.ComputerUse.Enabled != nil {
			m.enabled = *patch.ComputerUse.Enabled
		}
		if patch.ComputerUse.ImagesEnabled != nil {
			m.imagesEnabled = *patch.ComputerUse.ImagesEnabled
		}
		if patch.ComputerUse.AllowedApps != nil {
			m.allowedApps = append([]string(nil), (*patch.ComputerUse.AllowedApps)...)
		}
	}
	m.mu.Unlock()
	return m.Settings(context.Background())
}

// UpsertModelProvider 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) UpsertModelProvider(context.Context, string, contracts.ModelProviderConfig) (*contracts.ModelProviderConfig, error) {
	return nil, nil
}

// DeleteModelProvider 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) DeleteModelProvider(context.Context, string, bool) (*contracts.DeleteModelProviderResult, error) {
	return &contracts.DeleteModelProviderResult{}, nil
}

// SetProviderAuth 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) SetProviderAuth(context.Context, string, contracts.ModelProviderAuthConfig) error {
	return nil
}

// DeleteProviderAuth 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) DeleteProviderAuth(context.Context, string) (bool, error) {
	return false, nil
}

// UpdateHarnessConfig 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) UpdateHarnessConfig(context.Context, corev1.HarnessKind, contracts.HarnessConfigPatch) (*contracts.HarnessConfigEntry, error) {
	return nil, nil
}

// ListMcpServers 实现 [contracts.ConfigManager]（测试空操作）。
func (m *FakeConfigManager) ListMcpServers(context.Context) ([]contracts.McpServerConfig, error) {
	return nil, nil
}

// Diagnostics 实现 [contracts.ConfigManager]，返回空诊断响应。
func (m *FakeConfigManager) Diagnostics(context.Context, contracts.Store) (*corev1.GetDiagnosticsResponse, error) {
	return &corev1.GetDiagnosticsResponse{}, nil
}

// FakeTokenIssuer 提供用于包级单测的逐轮 MCP 令牌签发器，验证签发与撤销闭环。
type FakeTokenIssuer struct {
	mu     sync.Mutex
	tokens map[string]contracts.ComputerTurnTokenBinding // key: sessionID + "|" + turnID
	nextN  uint64
}

// NewFakeTokenIssuer 创建一个空的内存逐轮令牌签发器。
func NewFakeTokenIssuer() *FakeTokenIssuer {
	return &FakeTokenIssuer{tokens: make(map[string]contracts.ComputerTurnTokenBinding)}
}

// IssueComputerTurnToken 实现 [contracts.MCPTurnTokenIssuer]，为指定绑定生成唯一测试令牌并记录在内存表。
func (f *FakeTokenIssuer) IssueComputerTurnToken(binding contracts.ComputerTurnTokenBinding) (contracts.ComputerTurnCredential, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextN++
	tok := fmt.Sprintf("cu_tok_%d_%s", f.nextN, uuid.NewString())
	f.tokens[binding.SessionID+"|"+binding.TurnID] = binding
	return contracts.ComputerTurnCredential{
		Token:       tok,
		EndpointURL: "http://127.0.0.1:0/mcp",
		Binding:     binding,
	}, nil
}

// RevokeComputerTurnToken 实现 [contracts.MCPTurnTokenIssuer]，撤销指定会话与轮次的逐轮令牌。
func (f *FakeTokenIssuer) RevokeComputerTurnToken(sessionID, turnID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tokens, sessionID+"|"+turnID)
}

// RevokeSessionComputerTurnTokens 实现 [contracts.MCPTurnTokenIssuer]，撤销指定会话名下的全部逐轮令牌。
func (f *FakeTokenIssuer) RevokeSessionComputerTurnTokens(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix := sessionID + "|"
	for k := range f.tokens {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			delete(f.tokens, k)
		}
	}
}

// HasActiveToken 返回指定会话与轮次当前是否仍持有未撤销的逐轮令牌。
func (f *FakeTokenIssuer) HasActiveToken(sessionID, turnID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.tokens[sessionID+"|"+turnID]
	return ok
}

// GetBinding 读取当前保存的逐轮绑定信息。
func (f *FakeTokenIssuer) GetBinding(sessionID, turnID string) (contracts.ComputerTurnTokenBinding, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.tokens[sessionID+"|"+turnID]
	return b, ok
}

// FakeTurnStarter 模拟顶层受控回合启动器。
type FakeTurnStarter struct {
	mu          sync.Mutex
	HarnessKind string
	StartErr    error
	NextSeq     uint64
	LastCred    *contracts.ComputerTurnCredential
	Calls       []ComputerStartTurnInput
	Hook        func(ctx context.Context, req ComputerStartTurnInput) error
}

// StartComputerTurn 实现 [ComputerTurnStarter]，记录调用、触发回调分配逐轮凭据并返回模拟轮次结果。
func (f *FakeTurnStarter) StartComputerTurn(ctx context.Context, req ComputerStartTurnInput) (ComputerStartTurnResult, error) {
	f.mu.Lock()
	f.Calls = append(f.Calls, req)
	hook := f.Hook
	startErr := f.StartErr
	harnessKind := f.HarnessKind
	if harnessKind == "" {
		harnessKind = "bamboo"
	}
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, req); err != nil {
			return ComputerStartTurnResult{}, err
		}
	}

	turnID := "turn_cu_" + uuid.NewString()
	cred, err := req.OnTurnAllocated(ctx, turnID, harnessKind)
	if err != nil {
		return ComputerStartTurnResult{}, err
	}
	if startErr != nil {
		return ComputerStartTurnResult{}, startErr
	}

	f.mu.Lock()
	f.NextSeq++
	seq := f.NextSeq
	f.LastCred = cred
	f.mu.Unlock()

	return ComputerStartTurnResult{
		TurnID: turnID,
		Seq:    seq,
	}, nil
}

// ==============================
// FakeDesktopClient 高层测试驱动
// ==============================

// FakeDesktopClient 封装可信桌面客户端握手、心跳、Prepare/StartTurn 与指令应答操作。
type FakeDesktopClient struct {
	Stream *FakeAttachStream
	Done   chan error
}

// DefaultVerifiedPeerInfo 返回通过本地 UDS 图形会话校验的测试节点信息。
func DefaultVerifiedPeerInfo() contracts.LocalPeerInfo {
	return contracts.LocalPeerInfo{
		Verified:                 true,
		PID:                      4242,
		UID:                      501,
		GID:                      20,
		ExecutablePath:           "/Applications/Verdor.app/Contents/MacOS/Verdor",
		GraphicalSessionVerified: true,
		SessionType:              "aqua",
		ScreenLocked:             false,
	}
}

// ConnectFakeDesktop 启动 AttachStream 后台协程并完成首帧 Hello 握手。
func ConnectFakeDesktop(ctx context.Context, hub *BridgeHub, origin contracts.RequestOrigin, peer contracts.LocalPeerInfo, hello *corev1.ComputerClientHello) (*FakeDesktopClient, error) {
	stream := NewFakeAttachStream(ctx, origin, peer)
	done := make(chan error, 1)
	go func() {
		done <- hub.AttachStream(stream)
	}()

	if hello == nil {
		hello = &corev1.ComputerClientHello{
			ProtocolVersion: contracts.ProtocolVersion,
			ClientId:        "desktop-test-1",
			Capabilities: &corev1.ComputerCapabilities{
				Platform:             "darwin",
				Arch:                 "arm64",
				SemanticRead:         true,
				SemanticWrite:        true,
				SingleWindowImage:    true,
				IndependentStopReady: true,
				HumanInputDetection:  true,
			},
		}
	}
	if err := stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_Hello{Hello: hello},
	}); err != nil {
		stream.Close()
		return nil, err
	}
	return &FakeDesktopClient{Stream: stream, Done: done}, nil
}

// SendHeartbeat 向 [BridgeHub] 上报一次模拟桌面端心跳帧。
func (c *FakeDesktopClient) SendHeartbeat(leaseID string, epoch uint64, state corev1.ComputerControlState, screenLocked, stopReady bool) error {
	return c.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_Heartbeat{
			Heartbeat: &corev1.ComputerClientHeartbeat{
				ActiveLeaseId:        leaseID,
				ControlEpoch:         epoch,
				State:                state,
				IndependentStopReady: stopReady,
				ScreenLocked:         screenLocked,
			},
		},
	})
}

// PrepareTurn 发送 PrepareTurn 预备请求并阻塞等待匹配的预备响应帧。
func (c *FakeDesktopClient) PrepareTurn(ctx context.Context, req *corev1.ComputerPrepareTurnRequest) (*corev1.ComputerPrepareTurnResponse, error) {
	if req.PrepareId == "" {
		req.PrepareId = "prep_" + uuid.NewString()
	}
	if err := c.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_PrepareTurn{PrepareTurn: req},
	}); err != nil {
		return nil, err
	}
	for {
		frame, err := c.Stream.RecvFromHub(ctx)
		if err != nil {
			return nil, err
		}
		if r := frame.GetPrepareTurnResponse(); r != nil && r.GetPrepareId() == req.PrepareId {
			return r, nil
		}
	}
}

// StartTurn 发送 StartTurn 起轮请求并阻塞等待匹配的起轮响应帧。
func (c *FakeDesktopClient) StartTurn(ctx context.Context, req *corev1.ComputerStartTurnRequest) (*corev1.ComputerStartTurnResponse, error) {
	if req.StartId == "" {
		req.StartId = "start_" + uuid.NewString()
	}
	if err := c.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_StartTurn{StartTurn: req},
	}); err != nil {
		return nil, err
	}
	for {
		frame, err := c.Stream.RecvFromHub(ctx)
		if err != nil {
			return nil, err
		}
		if r := frame.GetStartTurnResponse(); r != nil && r.GetStartId() == req.StartId {
			return r, nil
		}
	}
}

// RecvFrame 从 [BridgeHub] 读取下一帧下行消息。
func (c *FakeDesktopClient) RecvFrame(ctx context.Context) (*corev1.ComputerDaemonFrame, error) {
	return c.Stream.RecvFromHub(ctx)
}

// SendLeaseState 向 [BridgeHub] 上报当前租约控制态变更（如人工接管或目标窗口关闭）。
func (c *FakeDesktopClient) SendLeaseState(leaseID, sessionID, turnID string, epoch uint64, state corev1.ComputerControlState, reason string, targetAlive bool) error {
	return c.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_LeaseState{
			LeaseState: &corev1.ComputerLeaseStateUpdate{
				LeaseId:      leaseID,
				SessionId:    sessionID,
				TurnId:       turnID,
				ControlEpoch: epoch,
				State:        state,
				Reason:       reason,
				TargetAlive:  targetAlive,
			},
		},
	})
}

// SendCommandResponse 向 [BridgeHub] 回传一条模拟受控指令执行结果帧。
func (c *FakeDesktopClient) SendCommandResponse(resp *corev1.ComputerCommandResponse) error {
	return c.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_CommandResponse{CommandResponse: resp},
	})
}

// Disconnect 关闭底层内存双向流以模拟桌面客户端断开连接。
func (c *FakeDesktopClient) Disconnect() {
	c.Stream.Close()
}

// AdvanceClockWithHeartbeats 在 FakeClock 推进总时长 total 时周期性发送心跳，避免触发 6s 断连看门狗。
func AdvanceClockWithHeartbeats(clk *FakeClock, client *FakeDesktopClient, step time.Duration, total time.Duration, leaseID string, epoch uint64) error {
	if step <= 0 {
		step = 2 * time.Second
	}
	elapsed := time.Duration(0)
	for elapsed < total {
		delta := step
		if elapsed+delta > total {
			delta = total - elapsed
		}
		clk.Advance(delta)
		elapsed += delta
		if elapsed < total && client != nil {
			if err := client.SendHeartbeat(leaseID, epoch, corev1.ComputerControlState_COMPUTER_CONTROL_STATE_ACTIVE, false, true); err != nil {
				return err
			}
			// 让 BridgeHub 读循环处理完刚刚发送的心跳并重置看门狗定时器。
			time.Sleep(2 * time.Millisecond)
		}
	}
	return nil
}
