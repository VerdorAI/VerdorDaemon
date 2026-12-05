package daemon

import (
	"context"
	"os"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DefaultDaemonCapabilities 列出 [NodeServer.Handshake] 在未覆写配置时默认对外宣称的守护进程能力标识。
var DefaultDaemonCapabilities = []string{
	"core.v1",
	"pty.v1",
	"approval.v1",
	"worktree.v1",
	"multi_harness.v1",
}

// NodeServerConfig 定义构造 [NodeServer] 所需的宿主身份与运行时参数。
type NodeServerConfig struct {
	Config        contracts.ConfigManager   // 配置管理器，用于在构造期未提供 DaemonID 或 Hostname 时兜底读取宿主身份
	Harnesses     contracts.HarnessProvider // Harness 探测与会话工厂接口；为 nil 时 ListHarnesses 返回空列表
	DaemonID      string                    // 守护进程永久节点标识
	DaemonEpoch   string                    // 当前守护进程启动纪元标识
	Hostname      string                    // 宿主机名称；为空时尝试通过 os.Hostname 与配置回退解析
	DaemonVersion string                    // 守护进程版本号；为空时回退为 "0.1.0-dev"
	Ephemeral     bool                      // 标识当前是否运行在 Electron 临时边车模式（--ephemeral）
	Capabilities  []string                  // 自定义能力标识列表；为空时使用 [DefaultDaemonCapabilities] 副本
}

// NodeServer 实现 [corev1.NodeServiceServer]，对外提供握手信息与可用 Harness 能力探测。
type NodeServer struct {
	corev1.UnimplementedNodeServiceServer

	config        contracts.ConfigManager   // 配置管理器（用于兜底加载宿主身份）
	harnesses     contracts.HarnessProvider // Harness 探测接口
	daemonID      string                    // 守护进程节点 ID
	daemonEpoch   string                    // 当前运行纪元标识
	hostname      string                    // 宿主机名称
	daemonVersion string                    // 守护进程版本字符串
	ephemeral     bool                      // 是否为临时边车实例
	capabilities  []string                  // 对外宣称的能力标识列表
}

// NewNodeServer 根据 cfg 构造 [NodeServer] 实例。
//
// 会深拷贝能力切片并在 Hostname 或 DaemonVersion 为空时提供默认回退值。
func NewNodeServer(cfg NodeServerConfig) *NodeServer {
	caps := cfg.Capabilities
	if len(caps) == 0 {
		caps = append([]string(nil), DefaultDaemonCapabilities...)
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
		config:        cfg.Config,
		harnesses:     cfg.Harnesses,
		daemonID:      cfg.DaemonID,
		daemonEpoch:   cfg.DaemonEpoch,
		hostname:      hostname,
		daemonVersion: ver,
		ephemeral:     cfg.Ephemeral,
		capabilities:  caps,
	}
}

// Handshake 返回协议版本、守护进程节点标识、运行纪元、主机名、能力清单、临时模式标记与版本号。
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
	return &corev1.HandshakeResponse{
		ProtocolVersion: contracts.ProtocolVersion,
		DaemonId:        daemonID,
		DaemonEpoch:     s.daemonEpoch,
		Hostname:        hostname,
		Capabilities:    append([]string(nil), s.capabilities...),
		Ephemeral:       s.ephemeral,
		DaemonVersion:   s.daemonVersion,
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
	if req != nil {
		forceProbe = req.GetForceProbe()
	}
	list, err := s.harnesses.ListHarnesses(ctx, forceProbe)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list harnesses: %v", err)
	}
	return &corev1.ListHarnessesResponse{Harnesses: list}, nil
}

// WarmupHarness 触发建会前无副作用的引擎预热探测，返回实时可用模型列表、思考深度与运行模式配置项。
func (s *NodeServer) WarmupHarness(ctx context.Context, req *corev1.WarmupHarnessRequest) (*corev1.WarmupHarnessResponse, error) {
	if req == nil || req.GetHarnessKind() == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "harness_kind is required")
	}
	if s.harnesses == nil {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: req.GetHarnessKind(),
			Ready:       false,
		}, nil
	}
	warmupProvider, ok := s.harnesses.(contracts.HarnessWarmupProvider)
	if !ok {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: req.GetHarnessKind(),
			Ready:       true,
		}, nil
	}
	res, err := warmupProvider.WarmupHarness(ctx, req.GetHarnessKind(), req.GetHarnessOptions(), req.GetForceRefresh())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if res == nil {
		return &corev1.WarmupHarnessResponse{
			HarnessKind: req.GetHarnessKind(),
			Ready:       true,
		}, nil
	}
	return &corev1.WarmupHarnessResponse{
		HarnessKind:   res.HarnessKind,
		Ready:         res.Ready,
		AuthRequired:  res.AuthRequired,
		ErrorMessage:  res.ErrorMessage,
		ConfigOptions: contracts.CloneSessionConfigOptions(res.ConfigOptions),
		FromCache:     res.FromCache,
	}, nil
}
