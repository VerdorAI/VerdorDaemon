package contracts

import (
	"crypto/ecdsa"
	"crypto/tls"
	"fmt"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// Paths 描述按用户家目录与宿主机哈希解析完成的 ~/.verdor/daemon/ 绝对路径布局。
type Paths struct {
	HomeDir           string // 解析并规范化后的用户家目录绝对路径
	RootDir           string // Verdor 根配置目录，通常为 ~/.verdor
	DaemonDir         string // 守护进程配置根目录，通常为 ~/.verdor/daemon
	HostDir           string // 当前宿主机隔离目录，通常为 ~/.verdor/daemon/hosts/<hosthash>
	StateDir          string // 宿主机运行状态目录，通常为 ~/.verdor/daemon/hosts/<hosthash>/state
	LogsDir           string // 宿主机日志目录，通常为 ~/.verdor/daemon/hosts/<hosthash>/logs
	ModelsFile        string // 模型目录配置文件路径，通常为 ~/.verdor/daemon/models.json
	AuthFile          string // 分区凭据文件绝对路径，通常为 ~/.verdor/daemon/auth.json
	SettingsFile      string // 全局设置文件绝对路径，通常为 ~/.verdor/daemon/settings.json
	DatabaseFile      string // SQLite 持久化数据库文件路径，通常为 ~/.verdor/daemon/database.sqlite3
	AgentsFile        string // Verdor 优先全局指令文件路径，通常为 ~/.verdor/daemon/AGENTS.md
	DefaultSocketPath string // 默认 Unix 域套接字路径，通常为 ~/.verdor/daemon/d-<hosthash>.sock
	IdentityFile      string // 宿主机静态身份文件绝对路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/identity.json
	LockFile          string // 宿主机单实例互斥锁文件路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/daemon.lock
	EndpointFile      string // 守护进程活跃端点发布文件路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/endpoint.json
	DirectCertFile    string // 直连 TLS 自签名公钥证书路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/direct-cert.pem
	DirectKeyFile     string // 直连 TLS 自签名私钥文件路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/direct-key.pem
	DirectStateFile   string // 直连持久化自动分配高位端口状态文件路径，通常为 ~/.verdor/daemon/hosts/<hosthash>/direct_state.json
	PluginsDir        string // Verdor 用户级插件发现目录，通常为 ~/.verdor/daemon/plugins
	PluginDataDir     string // Verdor 插件隔离数据目录，通常为 ~/.verdor/daemon/plugin-data
	ProjectsDir       string // 虚拟项目软链投影根目录，通常为 ~/.verdor/daemon/p
	ArtifactsDir      string // 产物子系统独立 CAS 内容根目录，通常为 ~/.verdor/daemon/artifacts
	HostHash          string // 机器标识 SHA-256 摘要的 16 字符小写十六进制前缀
}

// HostIdentity 记录并持久化在 daemon/hosts/<hosthash>/identity.json 中的宿主机静态身份与 X25519 密钥对。
type HostIdentity struct {
	SchemaVersion              int    `json:"schema_version"`                   // 身份文件格式版本号
	DaemonID                   string `json:"daemon_id"`                        // 守护进程在当前宿主机上的持久化 UUID
	HostHash                   string `json:"host_hash"`                        // 宿主机哈希前缀，须与所属目录名称一致
	Hostname                   string `json:"hostname"`                         // 宿主机主机名
	MachineFingerprint         string `json:"machine_fingerprint"`              // 机器标识的完整 SHA-256 十六进制指纹
	StaticPublicKeyHex         string `json:"static_public_key_hex"`            // X25519 静态公钥的 32 字节十六进制编码
	StaticPrivateKeyHex        string `json:"static_private_key_hex,omitempty"` // X25519 静态私钥的 32 字节十六进制编码，严禁向外网序列化暴露
	StaticPublicKeyFingerprint string `json:"static_public_key_fingerprint"`    // 静态公钥 DER/原始字节的 SHA-256 十六进制指纹
	CreatedUnixMs              int64  `json:"created_unix_ms"`                  // 身份记录首次创建时的 Unix 毫秒时间戳
}

// EndpointRecord 记录守护进程启动后原子发布到 daemon/hosts/<hosthash>/endpoint.json 的活跃监听端点。
type EndpointRecord struct {
	SchemaVersion int    `json:"schema_version"`  // 端点记录格式版本号
	DaemonID      string `json:"daemon_id"`       // 所属守护进程的持久化标识
	DaemonEpoch   string `json:"daemon_epoch"`    // 当前守护进程启动代次标识，用于接管清理防误删校验
	PID           int    `json:"pid"`             // 当前监听进程的操作系统 PID
	Transport     string `json:"transport"`       // 传输类型，通常为 "unix" 或 "npipe"
	Address       string `json:"address"`         // 监听地址（UDS 绝对路径或命名管道路径）
	StartedUnixMs int64  `json:"started_unix_ms"` // 端点发布时的 Unix 毫秒时间戳
}

// InstructionSnapshot 保存按固定优先级解析得到的用户级全局指令文件快照。
type InstructionSnapshot struct {
	Source   corev1.InstructionSource `json:"source"`            // 命中的指令来源枚举（如 VERDOR、CLAUDE、AGENTS 或 NONE）
	Path     string                   `json:"path"`              // 命中指令文件的绝对路径；未命中时为空
	Content  string                   `json:"content,omitempty"` // 指令文件 UTF-8 原文内容；脱敏摘要场景下不对外输出
	SHA256   string                   `json:"sha256"`            // 指令内容的 SHA-256 小写十六进制摘要
	ByteSize uint64                   `json:"byte_size"`         // 指令内容的原始字节长度
}

// Meta 将指令快照转换为不含正文内容的非敏感 Protobuf 元数据视图。
func (s InstructionSnapshot) Meta() *corev1.InstructionSnapshotMeta {
	return &corev1.InstructionSnapshotMeta{
		Source:   s.Source,
		Path:     s.Path,
		Sha256:   s.SHA256,
		ByteSize: s.ByteSize,
	}
}

// DirectTLSBundle 封装已加载或自动生成的直连 TLS 1.3 服务端配置、证书 SHA-256 指纹与 P-256 公钥 SPKI DER。
type DirectTLSBundle struct {
	TLSConfig   *tls.Config // 强制最低版本为 TLS 1.3 的标准库 TLS 服务端配置
	CertSHA256  string      // 叶子证书原始 DER 字节的 64 位小写十六进制 SHA-256 指纹
	CertSPKIDER []byte      // 叶子证书公钥的标准 X.509 SubjectPublicKeyInfo DER 字节（用于直连元数据验签）
	CertPath    string      // 磁盘证书文件路径
	KeyPath     string      // 磁盘私钥文件路径
}

// ECDSAPrivateKey 从当前直连证书配置束中提取用于签署直连元数据的 ECDSA P-256 私钥。
func (b *DirectTLSBundle) ECDSAPrivateKey() (*ecdsa.PrivateKey, error) {
	if b == nil || b.TLSConfig == nil || len(b.TLSConfig.Certificates) == 0 {
		return nil, fmt.Errorf("%w: direct TLS bundle missing certificate", ErrConfigInvalid)
	}
	key, ok := b.TLSConfig.Certificates[0].PrivateKey.(*ecdsa.PrivateKey)
	if !ok || key == nil {
		return nil, fmt.Errorf("%w: direct TLS private key is not ECDSA", ErrConfigInvalid)
	}
	return key, nil
}

// DirectEndpoint 描述宿主机网卡发现或用户配置的单个候选直连地址（design/0085）。
type DirectEndpoint struct {
	Kind string `json:"kind"` // "lan" | "tailscale" | "custom"
	Addr string `json:"addr"` // "ip:port" 或 "[ipv6]:port"
}

// SignedDirectMetadata 封装带 ECDSA P-256 签名的直连候选端点与叶证书指纹快照，供 HubConnector 上报。
type SignedDirectMetadata struct {
	Endpoints  []DirectEndpoint // 候选直连端点列表（最多 8 条）
	CertSHA256 string           // 叶证书 SHA-256（小写 64 hex）
	TsMs       int64            // 签名时间戳（Unix 毫秒）
	Sig        []byte           // ECDSA P-256 ASN.1 签名原始字节
}

// DirectStateRecord 描述 daemon/hosts/<hosthash>/direct_state.json 持久化的自动分配高位端口状态（design/0085）。
type DirectStateRecord struct {
	AutoListenPort int `json:"auto_listen_port"` // 持久化保存的自动分配直连监听高位端口（49152..65535）
}
