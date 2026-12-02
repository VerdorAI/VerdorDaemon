// Package contracts freezes the internal Go domain models and cross-module
// interfaces shared across ZephyrDaemon packages (storage, config, workspace,
// runtime, transport, and harness drivers).
package contracts

import (
	"context"
	"crypto/tls"
	"errors"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

// Domain sentinel errors translated into gRPC status codes at the RPC boundary.
var (
	ErrNotFound           = errors.New("resource not found")
	ErrAlreadyExists      = errors.New("resource already exists")
	ErrInvalidArgument    = errors.New("invalid argument")
	ErrUnsupported        = errors.New("operation not supported by harness")
	ErrPreconditionFailed = errors.New("precondition failed")
	ErrDirtyWorktree      = errors.New("git worktree has uncommitted changes")
	ErrAlreadyResolved    = errors.New("approval already resolved")
	ErrConfigInvalid      = errors.New("configuration is invalid")
	ErrInstructionLoad    = errors.New("failed to load global instruction")
	ErrSocketPathTooLong  = errors.New("unix socket path exceeds platform byte limit")
	ErrDaemonLocked       = errors.New("another daemon instance holds the host lock")
)

// MetadataKeys defines standard gRPC incoming metadata headers per design/0001.
const (
	MetadataAuthorization = "authorization"
	MetadataClientKind    = "x-zephyr-client-kind"
	MetadataClientID      = "x-zephyr-client-id"
)

// ProtocolVersion is the current zephyr.core.v1 wire protocol version.
const ProtocolVersion uint32 = 1

// Paths describes resolved absolute paths under ~/.zephyr/daemon/.
type Paths struct {
	HomeDir           string
	RootDir           string // ~/.zephyr
	DaemonDir         string // ~/.zephyr/daemon
	HostDir           string // ~/.zephyr/daemon/hosts/<hosthash>
	StateDir          string // ~/.zephyr/daemon/hosts/<hosthash>/state
	LogsDir           string // ~/.zephyr/daemon/hosts/<hosthash>/logs
	ModelsFile        string // ~/.zephyr/daemon/models.json
	AuthFile          string // ~/.zephyr/daemon/auth.json
	SettingsFile      string // ~/.zephyr/daemon/settings.json
	DatabaseFile      string // ~/.zephyr/daemon/database.sqlite3
	AgentsFile        string // ~/.zephyr/daemon/AGENTS.md
	DefaultSocketPath string // ~/.zephyr/daemon/d-<hosthash>.sock
	IdentityFile      string // ~/.zephyr/daemon/hosts/<hosthash>/identity.json
	LockFile          string // ~/.zephyr/daemon/hosts/<hosthash>/daemon.lock
	EndpointFile      string // ~/.zephyr/daemon/hosts/<hosthash>/endpoint.json
	DirectCertFile      string // ~/.zephyr/daemon/hosts/<hosthash>/direct-cert.pem
	DirectKeyFile       string // ~/.zephyr/daemon/hosts/<hosthash>/direct-key.pem
	PluginsDir          string // ~/.zephyr/daemon/plugins
	PluginDataDir       string // ~/.zephyr/daemon/plugin-data
	VerdorPluginsDir    string // ~/.verdor/daemon/plugins
	VerdorPluginDataDir string // ~/.verdor/daemon/plugin-data
	HostHash            string // 16-char lowercase hex prefix of machine SHA-256
}

// HostIdentity is persisted in daemon/hosts/<hosthash>/identity.json.
type HostIdentity struct {
	SchemaVersion              int    `json:"schema_version"`
	DaemonID                   string `json:"daemon_id"`
	HostHash                   string `json:"host_hash"`
	Hostname                   string `json:"hostname"`
	MachineFingerprint         string `json:"machine_fingerprint"`
	StaticPublicKeyHex         string `json:"static_public_key_hex"`
	StaticPrivateKeyHex        string `json:"static_private_key_hex,omitempty"`
	StaticPublicKeyFingerprint string `json:"static_public_key_fingerprint"`
	CreatedUnixMs              int64  `json:"created_unix_ms"`
}

// EndpointRecord is atomically published to daemon/hosts/<hosthash>/endpoint.json.
type EndpointRecord struct {
	SchemaVersion int    `json:"schema_version"`
	DaemonID      string `json:"daemon_id"`
	DaemonEpoch   string `json:"daemon_epoch"`
	PID           int    `json:"pid"`
	Transport     string `json:"transport"` // "unix" | "named_pipe"
	Address       string `json:"address"`
	StartedUnixMs int64  `json:"started_unix_ms"`
}

// InstructionSnapshot holds the resolved user-level global instruction snapshot.
type InstructionSnapshot struct {
	Source   corev1.InstructionSource `json:"source"`
	Path     string                   `json:"path"`
	Content  string                   `json:"content,omitempty"`
	SHA256   string                   `json:"sha256"`
	ByteSize uint64                   `json:"byte_size"`
}

// Meta converts the snapshot to non-sensitive protobuf metadata without body text.
func (s InstructionSnapshot) Meta() *corev1.InstructionSnapshotMeta {
	return &corev1.InstructionSnapshotMeta{
		Source:   s.Source,
		Path:     s.Path,
		Sha256:   s.SHA256,
		ByteSize: s.ByteSize,
	}
}

// UsageTotals represents cumulative token and USD usage.
type UsageTotals struct {
	InputTokens      uint64  `json:"input_tokens"`
	OutputTokens     uint64  `json:"output_tokens"`
	CacheReadTokens  uint64  `json:"cache_read_tokens"`
	CacheWriteTokens uint64  `json:"cache_write_tokens"`
	CostUSD          float64 `json:"cost_usd"`
}

// ToProto converts UsageTotals into a corev1.UsageMetrics message.
func (u UsageTotals) ToProto() *corev1.UsageMetrics {
	return &corev1.UsageMetrics{
		InputTokens:      u.InputTokens,
		OutputTokens:     u.OutputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		CostUsd:          u.CostUSD,
	}
}

// SessionRecord is the persisted metadata row for a managed session.
type SessionRecord struct {
	SessionID           string
	Title               string
	WorkspaceRoot       string
	EffectiveCWD        string
	WorktreePath        string
	WorktreeBranch      string
	HarnessKind         corev1.HarnessKind
	HarnessCapabilities *corev1.HarnessCapabilities
	ExternalSessionID   string
	Instruction         InstructionSnapshot
	ModelProvider       string
	ModelID             string
	LatestSeq           uint64
	ActiveTurnID        string
	TurnStatus          corev1.TurnStatus
	UndoCount           uint32
	Usage               UsageTotals
	CreatedUnixMs       int64
	UpdatedUnixMs       int64
}

// ToSummary converts SessionRecord into its wire summary representation.
func (r *SessionRecord) ToSummary() *corev1.SessionSummary {
	if r == nil {
		return nil
	}
	return &corev1.SessionSummary{
		SessionId:           r.SessionID,
		Title:               r.Title,
		WorkspaceRoot:       r.WorkspaceRoot,
		EffectiveCwd:        r.EffectiveCWD,
		WorktreePath:        r.WorktreePath,
		WorktreeBranch:      r.WorktreeBranch,
		HarnessKind:         r.HarnessKind,
		HarnessCapabilities: r.HarnessCapabilities,
		ExternalSessionId:   r.ExternalSessionID,
		InstructionMeta:     r.Instruction.Meta(),
		LatestSeq:           r.LatestSeq,
		ActiveTurnId:        r.ActiveTurnID,
		TurnStatus:          r.TurnStatus,
		CreatedUnixMs:       r.CreatedUnixMs,
		UpdatedUnixMs:       r.UpdatedUnixMs,
		ModelProvider:       r.ModelProvider,
		ModelId:             r.ModelID,
		UndoCount:           r.UndoCount,
	}
}

// StoredEvent is a persisted, strictly ordered session frame.
type StoredEvent struct {
	SessionID       string
	Seq             uint64
	TurnID          string
	EventType       string
	TimestampUnixMs int64
	Frame           *corev1.SessionServerFrame
	PayloadBytes    []byte
}

// StoredMessage preserves structured content blocks (text, thinking, tool_use, tool_result).
type StoredMessage struct {
	MessageID     string
	SessionID     string
	TurnID        string
	Role          corev1.MessageRole
	Blocks        []*corev1.ContentBlock
	Seq           uint64
	CreatedUnixMs int64
}

// ToProto converts StoredMessage into its protobuf wire representation.
func (m *StoredMessage) ToProto() *corev1.StoredMessage {
	if m == nil {
		return nil
	}
	return &corev1.StoredMessage{
		MessageId:     m.MessageID,
		SessionId:     m.SessionID,
		TurnId:        m.TurnID,
		Role:          m.Role,
		Blocks:        m.Blocks,
		Seq:           m.Seq,
		CreatedUnixMs: m.CreatedUnixMs,
	}
}

// ApprovalRecord tracks a HITL tool approval lifecycle in SQLite.
type ApprovalRecord struct {
	ApprovalID         string
	SessionID          string
	TurnID             string
	ToolCallID         string
	ToolName           string
	InputJSON          string
	Reason             string
	SupportsRewrite    bool
	Status             string // "pending" | "resolved"
	Decision           corev1.ApprovalDecisionKind
	UpdatedInputJSON   string
	DecisionReason     string
	ResolvedByClientID string
	CreatedUnixMs      int64
	ResolvedUnixMs     int64
}

// ToPendingProto converts an ApprovalRecord to PendingApproval wire format.
func (a *ApprovalRecord) ToPendingProto() *corev1.PendingApproval {
	if a == nil {
		return nil
	}
	return &corev1.PendingApproval{
		ApprovalId:      a.ApprovalID,
		SessionId:       a.SessionID,
		TurnId:          a.TurnID,
		ToolCallId:      a.ToolCallID,
		ToolName:        a.ToolName,
		InputJson:       a.InputJSON,
		Reason:          a.Reason,
		SupportsRewrite: a.SupportsRewrite,
		CreatedUnixMs:   a.CreatedUnixMs,
	}
}

// SessionStatusUpdate optionally updates mutable session state inside AppendEventTx.
type SessionStatusUpdate struct {
	ActiveTurnID      *string
	TurnStatus        *corev1.TurnStatus
	ExternalSessionID *string
	UndoCount         *uint32
	UsageDelta        *UsageTotals
	UpdatedUnixMs     int64
}

// CommitTurnParams bundles the atomic write performed when accepting a user turn.
type CommitTurnParams struct {
	SessionID       string
	TurnID          string
	ClientCmdID     string
	ClientID        string
	Message         *StoredMessage
	Event           *StoredEvent
	TimestampUnixMs int64
}

// SessionSnapshotData aggregates consistent snapshot state read from SQLite.
type SessionSnapshotData struct {
	Session          *SessionRecord
	LatestSeq        uint64
	Messages         []*StoredMessage
	PendingApprovals []*ApprovalRecord
	RecentEvents     []*StoredEvent
}

// Store is the single-owner SQLite persistence contract for ZephyrDaemon.
type Store interface {
	CreateSession(ctx context.Context, rec *SessionRecord) error
	GetSession(ctx context.Context, sessionID string) (*SessionRecord, error)
	ListSessions(ctx context.Context, workspaceRoot string, limit, offset uint32) ([]*SessionRecord, uint32, error)
	UpdateSessionMeta(ctx context.Context, rec *SessionRecord) error
	DeleteSession(ctx context.Context, sessionID string) error

	// AppendEventTx atomically assigns the next monotonic seq for sessionID,
	// writes the event (and optional message / session status update), and returns the assigned seq.
	AppendEventTx(ctx context.Context, sessionID string, event *StoredEvent, msg *StoredMessage, statusUpdate *SessionStatusUpdate) (uint64, error)

	// CommitTurnTx atomically persists a newly accepted user turn (message + UserTurnCommittedEvent + running status).
	CommitTurnTx(ctx context.Context, params CommitTurnParams) (uint64, error)

	ListEventsAfter(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*StoredEvent, error)
	GetSnapshotData(ctx context.Context, sessionID string, recentEventLimit uint32) (*SessionSnapshotData, error)

	RecordApproval(ctx context.Context, rec *ApprovalRecord) error
	// ResolveApproval atomically transitions a pending approval to resolved.
	// Returns the final ApprovalRecord and alreadyResolved=true if another client won first.
	ResolveApproval(ctx context.Context, approvalID string, decision ApprovalDecision, resolvedByClientID string, resolvedUnixMs int64) (*ApprovalRecord, bool, error)
	ListPendingApprovals(ctx context.Context, sessionID string) ([]*ApprovalRecord, error)

	UpsertPluginGrant(ctx context.Context, rec *PluginGrantRecord) error
	GetPluginGrant(ctx context.Context, workspaceRoot, pluginID string) (*PluginGrantRecord, error)
	ListPluginGrants(ctx context.Context, workspaceRoot string) ([]*PluginGrantRecord, error)
	DeletePluginGrant(ctx context.Context, workspaceRoot, pluginID string) error

	IntegrityCheck(ctx context.Context) error
	Close() error
}

// PluginGrantRecord persists hash-pinned trust approvals and granted permissions
// for workspace (.verdor/plugins/) and global plugins in SQLite.
type PluginGrantRecord struct {
	WorkspaceRoot      string
	PluginID           string
	ManifestHash       string
	GrantedPermissions []string
	Trusted            bool
	Enabled            bool
	TrustedUnixMs      int64
	UpdatedUnixMs      int64
}

// PluginsConfig controls the daemon plugin framework feature flag and per-plugin disables.
type PluginsConfig struct {
	Enabled         *bool    `json:"enabled,omitempty"`
	DisabledPlugins []string `json:"disabled_plugins,omitempty"`
}

// IsEnabled returns true unless explicitly disabled in settings.json.
func (c *PluginsConfig) IsEnabled() bool {
	if c == nil || c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// PluginToolSpec describes one AI tool exposed by an authorized plugin (plugin__<id>__<tool>).
type PluginToolSpec struct {
	PluginID         string
	ToolName         string
	QualifiedName    string
	Description      string
	RequiresApproval bool
	InputSchemaJSON  string
}

// PluginToolRuntime allows harness drivers and SessionActors to discover and execute
// authorized plugin tools without importing internal/plugin directly.
type PluginToolRuntime interface {
	ListAITools(ctx context.Context, workspaceRoot string) ([]PluginToolSpec, error)
	ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error)
}

// SettingsConfig maps ~/.zephyr/daemon/settings.json (strictly snake_case, non-secret).
type SettingsConfig struct {
	DefaultProvider      string                        `json:"default_provider,omitempty"`
	DefaultModel         string                        `json:"default_model,omitempty"`
	DefaultThinkingLevel string                        `json:"default_thinking_level,omitempty"`
	SocketPath           string                        `json:"socket_path,omitempty"`
	Direct               *DirectConfig                 `json:"direct,omitempty"`
	Hub                  *HubConfig                    `json:"hub,omitempty"`
	Harnesses            map[string]HarnessConfigEntry `json:"harnesses,omitempty"`
	McpServers           []McpServerConfig             `json:"mcp_servers,omitempty"`
	Plugins              *PluginsConfig                `json:"plugins,omitempty"`
}

// DirectConfig configures optional direct TLS TCP access (Tailscale / frp).
type DirectConfig struct {
	Enabled       bool   `json:"enabled"`
	ListenAddr    string `json:"listen_addr,omitempty"`
	CredentialRef string `json:"credential_ref,omitempty"`
}

// HubConfig configures optional zero-knowledge ZephyrHub relay connection.
type HubConfig struct {
	Endpoint      string `json:"endpoint,omitempty"`
	CredentialRef string `json:"credential_ref,omitempty"`
}

// HarnessConfigEntry holds per-harness configuration in settings.json.
type HarnessConfigEntry struct {
	Enabled               bool              `json:"enabled"`
	BinaryPath            string            `json:"binary_path,omitempty"`
	DefaultPermissionMode string            `json:"default_permission_mode,omitempty"`
	InjectZephyrAPI       bool              `json:"inject_zephyr_api,omitempty"`
	Options               map[string]string `json:"options,omitempty"`
}

// McpServerConfig describes a configured MCP server entry.
type McpServerConfig struct {
	Name      string            `json:"name"`
	Transport string            `json:"transport"` // "stdio" | "sse" | "http"
	Command   string            `json:"command,omitempty"`
	Args      []string          `json:"args,omitempty"`
	URL       string            `json:"url,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Enabled   bool              `json:"enabled"`
}

// ModelsConfig maps ~/.zephyr/daemon/models.json (Pi structure with snake_case keys).
type ModelsConfig struct {
	Providers map[string]ModelProviderConfig `json:"providers"`
}

// ModelProviderConfig defines a model provider and its catalog entries.
type ModelProviderConfig struct {
	BaseURL        string                       `json:"base_url,omitempty"`
	API            string                       `json:"api,omitempty"`
	APIKey         string                       `json:"api_key,omitempty"`
	AuthHeader     bool                         `json:"auth_header,omitempty"`
	Headers        map[string]string            `json:"headers,omitempty"`
	Models         []ModelEntryConfig           `json:"models,omitempty"`
	ModelOverrides map[string]map[string]any    `json:"model_overrides,omitempty"`
	Extra          map[string]any               `json:"-"` // Preserved unknown fields during round-trip
}

// ModelEntryConfig defines a single model entry inside a provider.
type ModelEntryConfig struct {
	ID            string          `json:"id"`
	Name          string          `json:"name,omitempty"`
	Reasoning     bool            `json:"reasoning,omitempty"`
	Input         []string        `json:"input,omitempty"`
	ContextWindow uint64          `json:"context_window,omitempty"`
	MaxTokens     uint64          `json:"max_tokens,omitempty"`
	Cost          *ModelCostEntry `json:"cost,omitempty"`
	API           string          `json:"api,omitempty"`
	BaseURL       string          `json:"base_url,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
}

// ModelCostEntry represents USD per 1M tokens.
type ModelCostEntry struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cache_read"`
	CacheWrite float64 `json:"cache_write"`
}

// AuthConfig maps ~/.zephyr/daemon/auth.json with partitioned credentials.
type AuthConfig struct {
	Relay          *RelayAuthConfig                   `json:"relay,omitempty"`
	Direct         *DirectAuthConfig                  `json:"direct,omitempty"`
	ModelsProvider map[string]ModelProviderAuthConfig `json:"models_provider,omitempty"`
}

// RelayAuthConfig stores the ZephyrHub relay node credential.
type RelayAuthConfig struct {
	NodeCredential string `json:"node_credential,omitempty"`
}

// DirectAuthConfig stores the bearer token required by direct TLS TCP listeners.
type DirectAuthConfig struct {
	BearerToken string `json:"bearer_token,omitempty"`
}

// ModelProviderAuthConfig stores Pi-style API key or OAuth credentials for one provider.
type ModelProviderAuthConfig struct {
	Type    string            `json:"type"` // "api_key" | "oauth"
	Key     string            `json:"key,omitempty"`
	Access  string            `json:"access,omitempty"`
	Refresh string            `json:"refresh,omitempty"`
	Expires int64             `json:"expires,omitempty"` // Unix milliseconds
	Extra   map[string]string `json:"extra,omitempty"`
}

// DirectTLSBundle contains the generated or loaded TLS configuration and certificate SHA-256 fingerprint.
type DirectTLSBundle struct {
	TLSConfig  *tls.Config
	CertSHA256 string
	CertPath   string
	KeyPath    string
}

// SettingsPatch applies selective non-nil field updates to settings.json.
type SettingsPatch struct {
	DefaultProvider      *string
	DefaultModel         *string
	DefaultThinkingLevel *string
	DirectListenAddr     *string
	DirectEnabled        *bool
	HubEndpoint          *string
	SocketPath           *string
}

// HarnessConfigPatch applies selective updates to a harness config entry.
type HarnessConfigPatch struct {
	Enabled               *bool
	BinaryPath            *string
	DefaultPermissionMode *string
	InjectZephyrAPI       *bool
	Options               map[string]string
}

// ConfigManager owns ~/.zephyr/daemon/ files, identity, TLS certs and global instruction resolution.
type ConfigManager interface {
	Paths() Paths
	Identity(ctx context.Context) (*HostIdentity, error)
	Settings(ctx context.Context) (*SettingsConfig, error)
	Models(ctx context.Context) (*ModelsConfig, error)
	Auth(ctx context.Context) (*AuthConfig, error)
	ResolveModelAuth(ctx context.Context, providerID string) (*ModelProviderAuthConfig, error)
	DirectTLSConfig(ctx context.Context) (*DirectTLSBundle, error)
	ResolveInstruction(ctx context.Context) (*InstructionSnapshot, error)

	ConfigSummary(ctx context.Context) (*corev1.GetConfigSummaryResponse, error)
	UpdateSettings(ctx context.Context, patch SettingsPatch) (*SettingsConfig, error)
	UpsertModelProvider(ctx context.Context, providerID string, cfg ModelProviderConfig) (*ModelProviderConfig, error)
	SetProviderAuth(ctx context.Context, providerID string, auth ModelProviderAuthConfig) error
	DeleteProviderAuth(ctx context.Context, providerID string) (bool, error)
	UpdateHarnessConfig(ctx context.Context, kind corev1.HarnessKind, patch HarnessConfigPatch) (*HarnessConfigEntry, error)
	ListMcpServers(ctx context.Context) ([]McpServerConfig, error)
	Diagnostics(ctx context.Context, store Store) (*corev1.GetDiagnosticsResponse, error)
}

// WorkspaceManager handles workspace boundary validation, @mention completion, Git status, worktrees and skills.
type WorkspaceManager interface {
	ValidateRoot(ctx context.Context, workspaceRoot string) (string, error)
	CompleteMention(ctx context.Context, workspaceRoot, query string, limit uint32) ([]*corev1.MentionCandidate, error)
	GitStatus(ctx context.Context, workspaceRoot string) (*corev1.GetGitStatusResponse, error)
	ListWorktrees(ctx context.Context, workspaceRoot string) ([]*corev1.WorktreeInfo, error)
	CreateWorktree(ctx context.Context, workspaceRoot, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error)
	RemoveWorktree(ctx context.Context, workspaceRoot, worktreePath string, force bool) error
	IsDirty(ctx context.Context, dir string) (bool, error)
	ListSkills(ctx context.Context, workspaceRoot string) ([]*corev1.SkillInfo, error)
}

// OpenSessionOptions provides session-scoped execution parameters when opening a harness session.
type OpenSessionOptions struct {
	SessionID         string
	WorkspaceRoot     string
	EffectiveCWD      string
	HarnessKind       corev1.HarnessKind
	ExternalSessionID string
	ModelProvider     string
	ModelID           string
	Instruction       InstructionSnapshot
	HarnessOptions    map[string]string
	PluginTools       []PluginToolSpec
	PluginRuntime     PluginToolRuntime
}

// TurnInput represents one user turn submitted into a HarnessSession.
type TurnInput struct {
	TurnID        string
	Prompt        string
	Mentions      []string
	ModelProvider string
	ModelID       string
}

// TurnHandle identifies an accepted turn started inside a HarnessSession.
type TurnHandle struct {
	TurnID            string
	ExternalSessionID string
}

// ApprovalDecision carries a user's resolution for a pending tool approval.
type ApprovalDecision struct {
	Kind             corev1.ApprovalDecisionKind
	UpdatedInputJSON string
	Reason           string
}

// CanonicalEventKind enumerates normalized events emitted by all HarnessSession drivers.
type CanonicalEventKind string

const (
	CanonicalEventTextDelta         CanonicalEventKind = "text_delta"
	CanonicalEventThinkingDelta     CanonicalEventKind = "thinking_delta"
	CanonicalEventToolCallStarted   CanonicalEventKind = "tool_call_started"
	CanonicalEventToolCallDelta     CanonicalEventKind = "tool_call_delta"
	CanonicalEventToolCallCompleted CanonicalEventKind = "tool_call_completed"
	CanonicalEventApprovalRequested CanonicalEventKind = "approval_requested"
	CanonicalEventUsageUpdated      CanonicalEventKind = "usage_updated"
	CanonicalEventTurnSettled       CanonicalEventKind = "turn_settled"
	CanonicalEventSystemNotice      CanonicalEventKind = "system_notice"
)

// CanonicalEvent is the harness-agnostic event stream projected by SessionActor into SessionServerFrame.
type CanonicalEvent struct {
	Kind              CanonicalEventKind
	TurnID            string
	ItemID            string
	TextDelta         string
	ThinkingDelta     string
	ToolCallID        string
	ToolName          string
	InputJSON         string
	OutputDelta       string
	Output            string
	IsStderr          bool
	IsError           bool
	DurationMs        int64
	ApprovalID        string
	ApprovalReason    string
	SupportsRewrite   bool
	Usage             *UsageTotals
	TurnStatus        corev1.TurnStatus
	ErrorMessage      string
	UndoCount         uint32
	NoticeLevel       string
	NoticeCode        string
	NoticeMessage     string
	ExternalSessionID string
	TimestampUnixMs   int64
}

// HarnessSession is a live execution driver bound to a single SessionActor.
type HarnessSession interface {
	Kind() corev1.HarnessKind
	Capabilities() *corev1.HarnessCapabilities
	ExternalSessionID() string
	StartTurn(ctx context.Context, input TurnInput) (TurnHandle, error)
	Steer(ctx context.Context, text string) error
	FollowUp(ctx context.Context, text string) error
	Interrupt(ctx context.Context, turnID string, reason string) error
	ResolveApproval(ctx context.Context, approvalID string, decision ApprovalDecision) error
	Events() <-chan CanonicalEvent
	Close(ctx context.Context) error
}

// HarnessProvider probes available harnesses and opens HarnessSession instances.
type HarnessProvider interface {
	ListHarnesses(ctx context.Context, forceProbe bool) ([]*corev1.HarnessInfo, error)
	OpenSession(ctx context.Context, opts OpenSessionOptions) (HarnessSession, error)
}
