package contracts

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 外部智能体多账号纯契约（design/0068）
// ==============================

// 多账号核心标识与枚举常量。
const (
	// DefaultHarnessAccountID 表示隐式宿主机默认账号的规范标识。
	DefaultHarnessAccountID = "default"
	// DefaultHarnessAccountLabel 表示宿主机默认账号的默认面向用户展示别名。
	DefaultHarnessAccountLabel = "本机默认账号"

	// HarnessAccountKindHostDefault 沿用宿主机既有默认登录态与净化目录。
	HarnessAccountKindHostDefault = "host_default"
	// HarnessAccountKindManagedIsolated 使用幽篁受管独立隔离目录（OAuth / 交互终端登录）。
	HarnessAccountKindManagedIsolated = "managed_isolated"
	// HarnessAccountKindEnvProfile 使用独立隔离目录与 0600 auth.json 环境变量凭据（API 密钥 / 代理网关）。
	HarnessAccountKindEnvProfile = "env_profile"

	// HarnessAccountAuthModeOAuth 表示通过外部 CLI 浏览器 OAuth 或交互终端完成认证。
	HarnessAccountAuthModeOAuth = "oauth"
	// HarnessAccountAuthModeEnvProfile 表示通过 API 密钥或自定义环境变量完成认证。
	HarnessAccountAuthModeEnvProfile = "env_profile"

	// CapabilityHarnessMultiAccountV1 用于 HandshakeResponse.capabilities 声明支持多账号协议。
	CapabilityHarnessMultiAccountV1 = "harness_multi_account.v1"
)

var managedAccountIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,31}$`)

// NormalizeAccountID 将账号标识归一化：空字符串与 "default"（不区分大小写）统一归为 "default"。
func NormalizeAccountID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || s == DefaultHarnessAccountID {
		return DefaultHarnessAccountID
	}
	return s
}

// IsDefaultAccountID 报告 raw 归一化后是否为隐式宿主机默认账号 "default"。
func IsDefaultAccountID(raw string) bool {
	return NormalizeAccountID(raw) == DefaultHarnessAccountID
}

// ValidateManagedAccountID 校验非默认托管账号 ID 的字符集与路径安全性。
func ValidateManagedAccountID(raw string) error {
	id := NormalizeAccountID(raw)
	if id == DefaultHarnessAccountID {
		return fmt.Errorf("%w: account_id %q is reserved for host default account", ErrInvalidArgument, DefaultHarnessAccountID)
	}
	if strings.ContainsAny(raw, `/\`) || strings.Contains(raw, "..") {
		return fmt.Errorf("%w: account_id %q contains illegal path characters", ErrInvalidArgument, raw)
	}
	if !managedAccountIDPattern.MatchString(id) {
		return fmt.Errorf("%w: invalid account_id %q (must match ^[a-z0-9][a-z0-9_-]{1,31}$)", ErrInvalidArgument, raw)
	}
	return nil
}

// AccountScopeKey 生成正交二层作用域复合键。
// default 账号返回规范 providerID（与存量单账号键完全一致）；其余账号返回 providerID + "@" + accountID。
func AccountScopeKey(providerID, accountID string) string {
	pid := NormalizeProviderID(providerID)
	aid := NormalizeAccountID(accountID)
	if pid == "" {
		return aid
	}
	if aid == DefaultHarnessAccountID {
		return pid
	}
	return pid + "@" + aid
}

// HarnessAccountKindToProto 将内部账号形态字符串映射为线协议枚举。
func HarnessAccountKindToProto(kind string) corev1.HarnessAccountKind {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case HarnessAccountKindHostDefault:
		return corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_HOST_DEFAULT
	case HarnessAccountKindEnvProfile:
		return corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_ENV_PROFILE
	case HarnessAccountKindManagedIsolated:
		return corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_MANAGED_ISOLATED
	default:
		return corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_UNSPECIFIED
	}
}

// HarnessAccountKindFromProto 将线协议账号形态枚举映射为内部 snake_case 字符串。
func HarnessAccountKindFromProto(kind corev1.HarnessAccountKind) string {
	switch kind {
	case corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_HOST_DEFAULT:
		return HarnessAccountKindHostDefault
	case corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_ENV_PROFILE:
		return HarnessAccountKindEnvProfile
	case corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_MANAGED_ISOLATED:
		return HarnessAccountKindManagedIsolated
	default:
		return ""
	}
}

// HarnessAccountConfig 描述 settings.json 中 harnesses.<provider_id>.accounts[] 的单条非密账号配置。
type HarnessAccountConfig struct {
	AccountID      string            `json:"account_id"`                  // 不可变规范账号 ID（"default" 或 "acct_*"）
	Label          string            `json:"label"`                       // 面向用户的可修改别名
	Kind           string            `json:"kind"`                        // "host_default" | "managed_isolated" | "env_profile"
	AuthMode       string            `json:"auth_mode,omitempty"`         // "oauth" | "env_profile"
	Enabled        bool              `json:"enabled"`                     // 是否在选择器与刷新队列中启用
	MaskedIdentity string            `json:"masked_identity,omitempty"`   // 只读脱敏身份摘要（如 x***@gmail.com）
	PlanLabel      string            `json:"plan_label,omitempty"`        // 只读订阅档位标签（如 Google AI Ultra）
	Options        map[string]string `json:"options,omitempty"`           // 可选账号级扩展非密选项
	CreatedUnixMs  int64             `json:"created_unix_ms,omitempty"`   // 创建时间戳（Unix 毫秒）
	LastUsedUnixMs int64             `json:"last_used_unix_ms,omitempty"` // 最近使用时间戳（Unix 毫秒）
}

// HarnessAccountAuthConfig 描述 auth.json 中 harness_accounts.<provider_id>.<account_id> 的 0600 秘密凭据分区。
type HarnessAccountAuthConfig struct {
	Env map[string]string `json:"env,omitempty"` // 注入隔离外部 CLI 子进程的环境变量（支持 ${ENV_VAR}，严禁经 RPC 回传明文）
}

// ResolvedHarnessAccount 承载供驱动、认证与配额探针使用的内存态已解析账号运行时上下文。
// Env 仅存于内存栈且标记 json:"-"，严禁序列化落盘或输出至日志。
type ResolvedHarnessAccount struct {
	ProviderID  string            `json:"provider_id"`            // 规范化智能体标识
	AccountID   string            `json:"account_id"`             // 规范化账号标识（"default" 或 "acct_*"）
	Label       string            `json:"label"`                  // 账号可读别名
	Kind        string            `json:"kind"`                   // 账号形态（host_default / managed_isolated / env_profile）
	AuthMode    string            `json:"auth_mode"`              // 鉴权方式（oauth / env_profile）
	IsolatedDir string            `json:"isolated_dir,omitempty"` // 托管账号专属的 0700 隔离目录绝对路径
	Env         map[string]string `json:"-"`                      // 展开后的内存态子进程环境变量（严禁落盘或打印）
}

// CreateHarnessAccountSpec 描述创建托管独立账号的规范参数。
type CreateHarnessAccountSpec struct {
	ProviderID         string            // 目标引擎规范标识
	Label              string            // 面向用户展示的新账号别名
	Kind               string            // 账号形态（managed_isolated / env_profile）
	AuthMode           string            // 认证方式（oauth / env_profile）
	Env                map[string]string // env_profile 模式初始写入的加密环境变量映射
	CopyModelsTemplate bool              // 是否从宿主默认配置复制模型模板（不含敏感凭据）
	SetAsDefault       bool              // 创建成功后是否立即设为该引擎默认账号
}

// UpdateHarnessAccountSpec 描述增量更新账号别名、启停或环境变量凭据的规范参数。
type UpdateHarnessAccountSpec struct {
	ProviderID   string            // 目标引擎规范标识
	AccountID    string            // 待更新账号标识
	Label        *string           // 可选更新展示别名
	Enabled      *bool             // 可选更新启用开关
	Env          map[string]string // 可选合并写入的新增或覆盖环境变量键值
	UnsetEnvKeys []string          // 可选从 auth.json 中移除的环境变量键列表
}

// HarnessAccountConfigManager 是可选扩展接口，供支持多账号配置与托管迁移的 ConfigManager 实现（design/0068）。
type HarnessAccountConfigManager interface {
	// ListHarnessAccounts 返回指定引擎的默认账号 ID 与完整账号列表（始终含规范 "default" 宿主账号）。
	ListHarnessAccounts(ctx context.Context, providerID string) (defaultAccountID string, accounts []HarnessAccountConfig, err error)

	// CreateHarnessAccount 生成新 acct_* ID、创建 0700 隔离目录并持久化至 settings.json（及按需写入 auth.json）。
	CreateHarnessAccount(ctx context.Context, spec CreateHarnessAccountSpec) (*HarnessAccountConfig, []string, string, error)

	// UpdateHarnessAccount 更新指定账号的别名、启停状态或 env_profile 密钥（仅返回脱敏 env_keys 与 auth_hint）。
	UpdateHarnessAccount(ctx context.Context, spec UpdateHarnessAccountSpec) (*HarnessAccountConfig, []string, string, error)

	// DeleteHarnessAccount 移除指定非默认托管账号的配置与 auth.json 凭据，若其曾为默认账号则回落 "default"。
	DeleteHarnessAccount(ctx context.Context, providerID, accountID string) (deleted bool, fallbackDefaultID string, isolatedDir string, err error)

	// SetDefaultHarnessAccount 将指定账号设为该引擎的默认建会账号。
	SetDefaultHarnessAccount(ctx context.Context, providerID, accountID string) (string, error)

	// ResolveHarnessAccountRuntime 解析指定 (providerID, accountID) 的运行时隔离目录与展开后的内存环境变量。
	ResolveHarnessAccountRuntime(ctx context.Context, providerID, accountID string) (*ResolvedHarnessAccount, error)

	// UpdateHarnessAccountObservedIdentity 回写登录或探针观测到的脱敏身份与套餐标签，并刷新最近使用时间。
	UpdateHarnessAccountObservedIdentity(ctx context.Context, providerID, accountID, maskedIdentity, planLabel string) error

	// HarnessAccountAuthSummary 返回指定账号在 auth.json 中的脱敏 env_keys 列表与掩码提示。
	HarnessAccountAuthSummary(ctx context.Context, providerID, accountID string) (envKeys []string, authHint string, configured bool, err error)

	// MigrateManagedHarnessConfigToSystem 在卸载托管版切换至本机版时保留引擎既有配置并清理托管优先项。
	MigrateManagedHarnessConfigToSystem(ctx context.Context, providerID, managedDir string) (migratedFields []string, err error)
}

// HarnessAccountProviderByID 为支持按 (providerID, accountID) 预热与精准失效的注册表提供可选扩展接口。
type HarnessAccountProviderByID interface {
	// WarmupHarnessAccount 按 (providerID, accountID) 执行并发单飞预热探测。
	WarmupHarnessAccount(ctx context.Context, providerID, accountID string, kind corev1.HarnessKind, opts map[string]string, forceRefresh bool) (*WarmupResult, error)

	// InvalidateAccount 仅精准驱逐单个账号的预热缓存与复用池桶，零误伤同引擎其他账号。
	InvalidateAccount(providerID, accountID string)
}

// HarnessAccountAuthProvider 为支持按 (providerID, accountID) 执行隔离认证与登出的协调器提供可选扩展接口。
type HarnessAccountAuthProvider interface {
	// StartHarnessAccountAuth 在目标账号的隔离环境中流式执行 OAuth 或终端交互认证。
	StartHarnessAccountAuth(ctx context.Context, providerID, accountID, methodID string, emit func(*corev1.StartHarnessAuthResponse) error) error

	// LogoutHarnessAccount 退出目标账号的登录态并精准驱逐该账号的缓存与连接桶。
	LogoutHarnessAccount(ctx context.Context, providerID, accountID string) (*corev1.LogoutHarnessResponse, error)
}

// HarnessThirdPartyModelsManager 是可选扩展接口，供支持读写外部引擎原生第三方模型配置
// （Codex `config.toml` / Claude Code `settings.json`）并双向同步的配置管理器实现（BUG 0160）。
type HarnessThirdPartyModelsManager interface {
	// GetHarnessThirdPartyModels 读取指定引擎与账号的原生第三方提供商及自定义模型配置（严格脱敏）。
	GetHarnessThirdPartyModels(ctx context.Context, providerID, accountID string) (*corev1.HarnessThirdPartyModelsConfig, error)

	// SaveHarnessThirdPartyModels 双向原位写回目标引擎与账号的原生配置文件并返回刷新后的脱敏视图。
	SaveHarnessThirdPartyModels(ctx context.Context, req *corev1.SaveHarnessThirdPartyModelsRequest) (*corev1.HarnessThirdPartyModelsConfig, error)
}

// HarnessMigrationInstallerProvider 为支持 UninstallHarness 携带配置迁移标志的下载器提供可选扩展接口。
type HarnessMigrationInstallerProvider interface {
	// UninstallHarnessWithOptions 按需执行「迁移配置至本机版 + 安全删除托管版」或常规卸载。
	UninstallHarnessWithOptions(ctx context.Context, req *corev1.UninstallHarnessRequest) (*corev1.UninstallHarnessResponse, error)
}
