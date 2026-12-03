package contracts

import (
	"crypto/tls"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

// Paths 描述按用户家目录与宿主机哈希解析完成的 ~/.zephyr/daemon/ 绝对路径布局。
type Paths struct {
	HomeDir             string // 解析并规范化后的用户家目录绝对路径
	RootDir             string // Zephyr 根配置目录，通常为 ~/.zephyr
	DaemonDir           string // 守护进程配置根目录，通常为 ~/.zephyr/daemon
	HostDir             string // 当前宿主机隔离目录，通常为 ~/.zephyr/daemon/hosts/<hosthash>
	StateDir            string // 宿主机运行状态目录，通常为 ~/.zephyr/daemon/hosts/<hosthash>/state
	LogsDir             string // 宿主机日志目录，通常为 ~/.zephyr/daemon/hosts/<hosthash>/logs
	ModelsFile          string // 模型目录配置文件路径，通常为 ~/.zephyr/daemon/models.json
	AuthFile            string // 分区凭据文件绝对路径，通常为 ~/.zephyr/daemon/auth.json
	SettingsFile        string // 全局设置文件绝对路径，通常为 ~/.zephyr/daemon/settings.json
	DatabaseFile        string // SQLite 持久化数据库文件路径，通常为 ~/.zephyr/daemon/database.sqlite3
	AgentsFile          string // Zephyr 优先全局指令文件路径，通常为 ~/.zephyr/daemon/AGENTS.md
	DefaultSocketPath   string // 默认 Unix 域套接字路径，通常为 ~/.zephyr/daemon/d-<hosthash>.sock
	IdentityFile        string // 宿主机静态身份文件绝对路径，通常为 ~/.zephyr/daemon/hosts/<hosthash>/identity.json
	LockFile            string // 宿主机单实例互斥锁文件路径，通常为 ~/.zephyr/daemon/hosts/<hosthash>/daemon.lock
	EndpointFile        string // 守护进程活跃端点发布文件路径，通常为 ~/.zephyr/daemon/hosts/<hosthash>/endpoint.json
	DirectCertFile      string // 直连 TLS 自签名公钥证书路径，通常为 ~/.zephyr/daemon/hosts/<hosthash>/direct-cert.pem
	DirectKeyFile       string // 直连 TLS 自签名私钥文件路径，通常为 ~/.zephyr/daemon/hosts/<hosthash>/direct-key.pem
	PluginsDir          string // Zephyr 用户级插件发现目录，通常为 ~/.zephyr/daemon/plugins
	PluginDataDir       string // Zephyr 插件隔离数据目录，通常为 ~/.zephyr/daemon/plugin-data
	VerdorPluginsDir    string // Verdor 体系共享用户级插件发现目录，通常为 ~/.verdor/daemon/plugins
	VerdorPluginDataDir string // Verdor 体系共享插件隔离数据目录，通常为 ~/.verdor/daemon/plugin-data
	HostHash            string // 机器标识 SHA-256 摘要的 16 字符小写十六进制前缀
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
	Transport     string `json:"transport"`       // 传输类型，通常为 "unix" 或 "named_pipe"
	Address       string `json:"address"`         // 监听地址（UDS 绝对路径或命名管道路径）
	StartedUnixMs int64  `json:"started_unix_ms"` // 端点发布时的 Unix 毫秒时间戳
}

// InstructionSnapshot 保存按固定优先级解析得到的用户级全局指令文件快照。
type InstructionSnapshot struct {
	Source   corev1.InstructionSource `json:"source"`            // 命中的指令来源枚举（如 ZEPHYR、CLAUDE、AGENTS 或 NONE）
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

// DirectTLSBundle 封装已加载或自动生成的直连 TLS 1.3 服务端配置及证书 SHA-256 指纹。
type DirectTLSBundle struct {
	TLSConfig  *tls.Config // 强制最低版本为 TLS 1.3 的标准库 TLS 服务端配置
	CertSHA256 string      // 叶子证书原始 DER 字节的 64 位小写十六进制 SHA-256 指纹
	CertPath   string      // 磁盘证书文件路径
	KeyPath    string      // 磁盘私钥文件路径
}
