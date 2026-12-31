package daemon

import (
	"context"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DefaultDaemonCapabilities 列出 [NodeServer.Handshake] 在未覆写配置时默认对外宣称的守护进程能力标识。
var DefaultDaemonCapabilities = []string{
	"core.v1",
	"pty.v1",
	"approval.v1",
	"worktree.v1",
	"multi_harness.v1",
	"daemon_update.v1",
	"session_continuation.v1",
	contracts.CapabilityHarnessMultiAccountV1,
	contracts.CapabilityArtifactsV1,
	contracts.CapabilitySessionPlansV1,
	contracts.CapabilityQuickShellV1,
	contracts.CapabilityTempCloneWorktreeV1,
}

// InstallInfo 描述当前 VerdorDaemon 宿主安装形态、路径可写性与外部监督自省结果。
type InstallInfo struct {
	InstallKind         corev1.DaemonInstallKind // 宿主安装与托管形态枚举
	Updatable           bool                     // 当前进程在路径权限与运行模式上是否允许原地自更新
	UpdateBlockedReason string                   // Updatable 为 false 时的机器可读原因码
	Supervised          bool                     // 是否由 systemd / launchd / 显式外部监督器托管
	ExecutablePath      string                   // 经符号链接解析后的真实可执行文件路径
}

// DaemonUpdateOps 为服务端构造期注入的自更新运行时选项（仅供装配与单元测试覆盖，绝不从任何 RPC 请求读取）。
type DaemonUpdateOps struct {
	BaseURL         string        // 可选 VerdorIndex 基地址覆盖（为空时走官方默认或环境变量）
	PublicKeyBase64 string        // 可选 Ed25519 公钥覆盖（为空时走官方内置公钥或 VERDOR_UPDATE_PUBKEY）
	HTTPClient      *http.Client  // 可选自定义 HTTP 客户端
	TargetBinary    string        // 可选目标替换二进制路径覆盖（为空时回落 ExecutablePath / os.Executable）
	RestartDelay    time.Duration // 广播 RESTARTING 后触发重启回调的延迟（默认 150ms）
	DaemonOS        string        // 可选 OS 覆盖（为空时取 runtime.GOOS 归一化值）
	DaemonArch      string        // 可选架构覆盖（为空时取 runtime.GOARCH 归一化值）
}

// NodeServerConfig 定义构造 [NodeServer] 所需的宿主身份、自省探针、负载统计与安全更新依赖。
type NodeServerConfig struct {
	Config               contracts.ConfigManager                                 // 配置管理器，用于加载宿主身份与 settings.update 配置
	Harnesses            contracts.HarnessProvider                               // Harness 探测与会话工厂接口；为 nil 时 ListHarnesses 返回空列表
	NoticeBus            *NoticeBus                                              // 全局通知总线，用于广播 DaemonUpdateNotice
	DaemonID             string                                                  // 守护进程永久节点标识
	DaemonEpoch          string                                                  // 当前守护进程启动纪元标识
	Hostname             string                                                  // 宿主机名称；为空时尝试通过 os.Hostname 与配置回退解析
	HomeDir              string                                                  // 可选宿主机用户主目录覆写（为空时经 utility.ResolveCanonicalHomeDir 解析，design/0102）
	DaemonVersion        string                                                  // 守护进程版本号；为空时回退为 "0.1.0-dev"
	Ephemeral            bool                                                    // 标识当前是否运行在 Electron 临时边车模式（--ephemeral）
	Capabilities         []string                                                // 自定义能力标识列表；为空时使用 [DefaultDaemonCapabilities] 副本
	InstallInfo          InstallInfo                                             // 可选静态宿主安装态快照（当 InstallProbe 为 nil 时生效）
	InstallProbe         func() InstallInfo                                      // 可选动态宿主安装态探测函数
	ActiveTurnCounter    func() uint32                                           // 可选活跃 AI 对话回合数只读统计回调
	RunningTaskCounter   func() uint32                                           // 可选运行中后台 PTY 任务数只读统计回调
	RestartFunc          func(ctx context.Context) error                         // 可选安全自举重启回调（在 UpdateDaemon 替换完成后异步调用）
	OnAuthChanged        func(ctx context.Context, providerID string)            // 可选智能体登录/注销变更回调（用于即时清理配额身份缓存）
	OnAccountAuthChanged func(ctx context.Context, providerID, accountID string) // 可选账号级登录/注销变更回调（design/0068，精确清理单账号配额缓存）
	UpdateOps            DaemonUpdateOps                                         // 可选服务端构造期自更新运行选项
	DirectController     DirectRuntimeController                                 // 可选直连 TLS 热启停与离线配对槽控制桥（design/0085）
	RuntimeMonitor       contracts.RuntimeMonitor                                // 可选原生任务管理器只读运行时监控器（由 internal/app 注入，design/0101）
}

// NodeServer 实现 [corev1.NodeServiceServer]，对外提供握手自省、Harness 探测、直连凭据及受控生命周期更新服务。
type NodeServer struct {
	corev1.UnimplementedNodeServiceServer

	config               contracts.ConfigManager
	harnesses            contracts.HarnessProvider
	noticeBus            *NoticeBus
	daemonID             string
	daemonEpoch          string
	hostname             string
	homeDir              string
	daemonVersion        string
	ephemeral            bool
	capabilities         []string
	installInfo          InstallInfo
	installProbe         func() InstallInfo
	activeTurnCounter    func() uint32
	runningTaskCounter   func() uint32
	restartFunc          func(ctx context.Context) error
	onAuthChanged        func(ctx context.Context, providerID string)
	onAccountAuthChanged func(ctx context.Context, providerID, accountID string)
	updateOps            DaemonUpdateOps
	directCtrl           DirectRuntimeController
	runtimeMonitor       contracts.RuntimeMonitor

	updating atomic.Bool // 进程级更新互斥标志，确保同一时刻最多执行一次 UpdateDaemon
}

// NewNodeServer 根据 cfg 构造 [NodeServer] 实例。
//
// 会深拷贝能力切片并在 Hostname 或 DaemonVersion 为空时提供默认回退值。
func NewNodeServer(cfg NodeServerConfig) *NodeServer {
	caps := cfg.Capabilities
	if len(caps) == 0 {
		caps = append([]string(nil), DefaultDaemonCapabilities...)
	} else {
		caps = append([]string(nil), caps...)
	}
	hostname := cfg.Hostname
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	ver := cfg.DaemonVersion
	if ver == "" {
		ver = "0.1.0-dev"
	}
	return &NodeServer{
		config:               cfg.Config,
		harnesses:            cfg.Harnesses,
		noticeBus:            cfg.NoticeBus,
		daemonID:             cfg.DaemonID,
		daemonEpoch:          cfg.DaemonEpoch,
		hostname:             hostname,
		homeDir:              strings.TrimSpace(cfg.HomeDir),
		daemonVersion:        ver,
		ephemeral:            cfg.Ephemeral,
		capabilities:         caps,
		installInfo:          cfg.InstallInfo,
		installProbe:         cfg.InstallProbe,
		activeTurnCounter:    cfg.ActiveTurnCounter,
		runningTaskCounter:   cfg.RunningTaskCounter,
		restartFunc:          cfg.RestartFunc,
		onAuthChanged:        cfg.OnAuthChanged,
		onAccountAuthChanged: cfg.OnAccountAuthChanged,
		updateOps:            cfg.UpdateOps,
		directCtrl:           cfg.DirectController,
		runtimeMonitor:       cfg.RuntimeMonitor,
	}
}

// Handshake 返回协议版本、节点标识、运行纪元、能力清单、宿主平台与安装态自省信息及实时活跃负载数。
//
// 若构造阶段 DaemonID 或 Hostname 为空且已注入配置管理器，将尝试从配置身份信息补全。
func (s *NodeServer) Handshake(ctx context.Context, _ *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	daemonID := s.daemonID
	hostname := s.hostname
	if (daemonID == "" || hostname == "") && s.config != nil {
		if ident, err := s.config.Identity(ctx); err == nil && ident != nil {
			if daemonID == "" {
				daemonID = ident.DaemonID
			}
			if hostname == "" {
				hostname = ident.Hostname
			}
		}
	}

	releaseChannel, remoteUpdateAllowed := s.resolveUpdateSettings(ctx)
	install := s.resolveInstallInfo()

	return &corev1.HandshakeResponse{
		ProtocolVersion:     contracts.ProtocolVersion,
		DaemonId:            daemonID,
		DaemonEpoch:         s.daemonEpoch,
		Hostname:            hostname,
		Capabilities:        append([]string(nil), s.capabilities...),
		Ephemeral:           s.ephemeral,
		DaemonVersion:       s.daemonVersion,
		DaemonOs:            s.daemonOS(),
		DaemonArch:          s.daemonArch(),
		ReleaseChannel:      releaseChannel,
		InstallKind:         install.InstallKind,
		Updatable:           install.Updatable,
		UpdateBlockedReason: install.UpdateBlockedReason,
		RemoteUpdateAllowed: remoteUpdateAllowed,
		ActiveTurnCount:     s.activeTurnCount(),
		RunningTaskCount:    s.runningTaskCount(),
		HomeDir:             utility.ResolveCanonicalHomeDir(s.homeDir),
	}, nil
}

// ListHarnesses 委托给已配置的 [contracts.HarnessProvider] 探测并返回各执行引擎信息。
//
// 若尚未注入 HarnessProvider，返回空响应而不报错；探测失败时返回 [codes.Internal]。
func (s *NodeServer) ListHarnesses(ctx context.Context, req *corev1.ListHarnessesRequest) (*corev1.ListHarnessesResponse, error) {
	if s.harnesses == nil {
		return &corev1.ListHarnessesResponse{}, nil
	}
	forceProbe := false
	excludeUnavailable := false
	if req != nil {
		forceProbe = req.GetForceProbe()
		excludeUnavailable = req.GetExcludeUnavailableCatalog()
	}
	var (
		list []*corev1.HarnessInfo
		err  error
	)
	if optProv, ok := s.harnesses.(interface {
		ListHarnessesWithOptions(ctx context.Context, forceProbe, excludeUnavailableCatalog bool) ([]*corev1.HarnessInfo, error)
	}); ok {
		list, err = optProv.ListHarnessesWithOptions(ctx, forceProbe, excludeUnavailable)
	} else {
		list, err = s.harnesses.ListHarnesses(ctx, forceProbe)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list harnesses: %v", err)
	}
	return &corev1.ListHarnessesResponse{Harnesses: list}, nil
}

// WarmupHarness 触发建会前无副作用的引擎预热探测，返回实时可用模型列表、思考深度与运行模式配置项。
func (s *NodeServer) WarmupHarness(ctx context.Context, req *corev1.WarmupHarnessRequest) (*corev1.WarmupHarnessResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	reqKind := req.GetHarnessKind()
	reqProviderID := contracts.NormalizeProviderID(req.GetProviderId())
	if reqProviderID == "" && reqKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "harness_kind or provider_id is required")
	}
	if reqProviderID != "" && reqKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		expectedKind := contracts.HarnessKindForProviderID(reqProviderID)
		if expectedKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED && expectedKind != reqKind {
			return nil, status.Errorf(codes.InvalidArgument, "provider_id %q conflicts with harness_kind %s", reqProviderID, reqKind.String())
		}
	}
	if contracts.IsRemoteOrigin(ctx) {
		if badKey := contracts.FindDisallowedRemoteHarnessOptionKey(req.GetHarnessOptions()); badKey != "" {
			_, allowRemote := s.resolveUpdateSettings(ctx)
			if !allowRemote {
				return nil, status.Errorf(codes.PermissionDenied, "remote override of harness option %q is disabled by host settings (update.allow_remote_update=false)", badKey)
			}
		}
	}
	if reqKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED && reqProviderID != "" {
		reqKind = contracts.HarnessKindForProviderID(reqProviderID)
	}
	effectiveProviderID := contracts.ResolveEffectiveProviderID(reqProviderID, reqKind)

	reqAccountID := strings.TrimSpace(req.GetAccountId())
	if s.harnesses == nil {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: reqKind,
			ProviderId:  effectiveProviderID,
			AccountId:   contracts.NormalizeAccountID(reqAccountID),
			Ready:       false,
		}, nil
	}
	var (
		res *contracts.WarmupResult
		err error
	)
	if byAcct, ok := s.harnesses.(contracts.HarnessAccountProviderByID); ok && effectiveProviderID != "" {
		res, err = byAcct.WarmupHarnessAccount(ctx, effectiveProviderID, reqAccountID, reqKind, req.GetHarnessOptions(), req.GetForceRefresh())
	} else if byID, ok := s.harnesses.(contracts.HarnessProviderByID); ok && effectiveProviderID != "" {
		res, err = byID.WarmupHarnessByProvider(ctx, effectiveProviderID, reqKind, req.GetHarnessOptions(), req.GetForceRefresh())
	} else if warmupProvider, ok := s.harnesses.(contracts.HarnessWarmupProvider); ok {
		res, err = warmupProvider.WarmupHarness(ctx, reqKind, req.GetHarnessOptions(), req.GetForceRefresh())
	} else {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: reqKind,
			ProviderId:  effectiveProviderID,
			AccountId:   contracts.NormalizeAccountID(reqAccountID),
			Ready:       true,
		}, nil
	}
	if err != nil {
		return nil, mapDomainError(err)
	}
	if res == nil {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: reqKind,
			ProviderId:  effectiveProviderID,
			AccountId:   contracts.NormalizeAccountID(reqAccountID),
			Ready:       true,
		}, nil
	}
	respProviderID := contracts.NormalizeProviderID(res.ProviderID)
	if respProviderID == "" {
		respProviderID = effectiveProviderID
	}
	respAccountID := strings.TrimSpace(res.AccountID)
	if respAccountID == "" {
		respAccountID = contracts.NormalizeAccountID(reqAccountID)
	}
	var respCaps *corev1.HarnessCapabilities
	if res.Capabilities != nil {
		respCaps = proto.Clone(res.Capabilities).(*corev1.HarnessCapabilities)
	}
	return &corev1.WarmupHarnessResponse{
		HarnessKind:   res.HarnessKind,
		ProviderId:    respProviderID,
		AccountId:     respAccountID,
		Ready:         res.Ready,
		AuthRequired:  res.AuthRequired,
		ErrorMessage:  res.ErrorMessage,
		ConfigOptions: contracts.CloneSessionConfigOptions(res.ConfigOptions),
		FromCache:     res.FromCache,
		AuthMethods:   res.AuthMethods,
		Capabilities:  respCaps,
	}, nil
}

// ==============================
// 私有宿主平台、自省与负载统计助手
// ==============================

func (s *NodeServer) daemonOS() string {
	raw := strings.TrimSpace(s.updateOps.DaemonOS)
	if raw == "" {
		raw = runtime.GOOS
	}
	return normalizeDaemonOS(raw)
}

func (s *NodeServer) daemonArch() string {
	raw := strings.TrimSpace(s.updateOps.DaemonArch)
	if raw == "" {
		raw = runtime.GOARCH
	}
	return normalizeDaemonArch(raw)
}

func normalizeDaemonOS(goos string) string {
	switch strings.ToLower(strings.TrimSpace(goos)) {
	case "darwin", "macos":
		return "darwin"
	case "linux":
		return "linux"
	case "windows", "win32":
		return "windows"
	default:
		return strings.ToLower(strings.TrimSpace(goos))
	}
}

func normalizeDaemonArch(goarch string) string {
	switch strings.ToLower(strings.TrimSpace(goarch)) {
	case "arm64", "aarch64":
		return "arm64"
	case "amd64", "x86_64", "x64":
		return "amd64"
	default:
		return strings.ToLower(strings.TrimSpace(goarch))
	}
}

func (s *NodeServer) resolveUpdateSettings(ctx context.Context) (channel string, allowRemote bool) {
	if s.config == nil {
		return contracts.DefaultUpdateChannel, false
	}
	settings, err := s.config.Settings(ctx)
	if err != nil || settings == nil {
		return contracts.DefaultUpdateChannel, false
	}
	return contracts.ResolveUpdateConfig(settings.Update)
}

func (s *NodeServer) resolveInstallInfo() InstallInfo {
	if s.installProbe != nil {
		return s.installProbe()
	}
	if s.installInfo.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_UNSPECIFIED {
		return s.installInfo
	}
	if s.ephemeral {
		return InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL,
			Updatable:           false,
			UpdateBlockedReason: "managed_by_desktop_ephemeral",
		}
	}
	return InstallInfo{
		InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
		Updatable:   true,
	}
}

func (s *NodeServer) activeTurnCount() uint32 {
	if s.activeTurnCounter == nil {
		return 0
	}
	return s.activeTurnCounter()
}

func (s *NodeServer) runningTaskCount() uint32 {
	if s.runningTaskCounter == nil {
		return 0
	}
	return s.runningTaskCounter()
}
