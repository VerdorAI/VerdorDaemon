package contracts

// ==============================
// 全局结构化错误原因码权威注册表（design/0079 §3.3）
// ==============================

// 既有已上线的全局错误原因码（严格原名冻结，严禁破坏性改名）。
const (
	ReasonMountOutcomeUnknown             ErrorReason = "MOUNT_OUTCOME_UNKNOWN"
	ReasonPresetRevisionMismatch          ErrorReason = "PRESET_REVISION_MISMATCH"
	ReasonPresetNameTaken                 ErrorReason = "PRESET_NAME_TAKEN"
	ReasonSubSessionPresetForbidden       ErrorReason = "SUBSESSION_PRESET_FORBIDDEN"
	ReasonComputerUsePermissionDenied     ErrorReason = "COMPUTER_USE_PERMISSION_DENIED"
	ReasonComputerUsePreconditionFailed   ErrorReason = "COMPUTER_USE_PRECONDITION_FAILED"
	ReasonComputerUseUnavailable          ErrorReason = "COMPUTER_USE_UNAVAILABLE"
	ReasonPermissionDenied                ErrorReason = "PERMISSION_DENIED"
	ReasonNotFound                        ErrorReason = "NOT_FOUND"
	ReasonAlreadyExists                   ErrorReason = "ALREADY_EXISTS"
	ReasonConfigInvalid                   ErrorReason = "CONFIG_INVALID"
	ReasonInvalidArgument                 ErrorReason = "INVALID_ARGUMENT"
	ReasonUnsupported                     ErrorReason = "UNSUPPORTED"
	ReasonWorktreeDirty                   ErrorReason = "WORKTREE_DIRTY"
	ReasonWorkspaceExternalDrift          ErrorReason = "WORKSPACE_EXTERNAL_DRIFT"
	ReasonInstructionLoadFailed           ErrorReason = "INSTRUCTION_LOAD_FAILED"
	ReasonHarnessIsolationProfileConflict ErrorReason = "HARNESS_ISOLATION_PROFILE_CONFLICT"
	ReasonPreconditionFailed              ErrorReason = "PRECONDITION_FAILED"
	ReasonCanceled                        ErrorReason = "CANCELED"
	ReasonDeadlineExceeded                ErrorReason = "DEADLINE_EXCEEDED"
	ReasonInternal                        ErrorReason = "INTERNAL"
	ReasonUnknown                         ErrorReason = "UNKNOWN"

	// 既有会话与流控冻结原因码。
	ReasonSessionRunning              ErrorReason = "SESSION_RUNNING"
	ReasonTurnChanged                 ErrorReason = "TURN_CHANGED"
	ReasonSessionArchivedReadOnly     ErrorReason = "SESSION_ARCHIVED_READ_ONLY"
	ReasonSessionBusyConfirmRequired  ErrorReason = "SESSION_BUSY_CONFIRM_REQUIRED"
	ReasonSessionHasPendingDeliveries ErrorReason = "SESSION_HAS_PENDING_DELIVERIES"
	ReasonSessionNeedsAttention       ErrorReason = "SESSION_NEEDS_ATTENTION"
	ReasonWorktreeMissing             ErrorReason = "WORKTREE_MISSING"

	// 既有归档与快照冻结原因码。
	ReasonArchiveParentRequired           ErrorReason = "ARCHIVE_PARENT_REQUIRED"
	ReasonArchiveTurnStopTimeout          ErrorReason = "ARCHIVE_TURN_STOP_TIMEOUT"
	ReasonArchiveBatchTimeout             ErrorReason = "ARCHIVE_BATCH_TIMEOUT"
	ReasonArchiveDirUnavailable           ErrorReason = "ARCHIVE_DIR_UNAVAILABLE"
	ReasonArchiveMountChanged             ErrorReason = "ARCHIVE_MOUNT_CHANGED"
	ReasonArchiveMountNotFound            ErrorReason = "ARCHIVE_MOUNT_NOT_FOUND"
	ReasonArchivePatchInvalidUTF8         ErrorReason = "ARCHIVE_PATCH_INVALID_UTF8"
	ReasonArchivePatchTooLarge            ErrorReason = "ARCHIVE_PATCH_TOO_LARGE"
	ReasonArchivePatchUnavailable         ErrorReason = "ARCHIVE_PATCH_UNAVAILABLE"
	ReasonArchiveReclaimNotEligible       ErrorReason = "ARCHIVE_RECLAIM_NOT_ELIGIBLE"
	ReasonArchiveReclaimUnavailable       ErrorReason = "ARCHIVE_RECLAIM_UNAVAILABLE"
	ReasonArchiveSkippedFilesBlockReclaim ErrorReason = "ARCHIVE_SKIPPED_FILES_BLOCK_RECLAIM"
	ReasonArchiveSnapshotFailed           ErrorReason = "ARCHIVE_SNAPSHOT_FAILED"
	ReasonArchiveSnapshotMissingDir       ErrorReason = "ARCHIVE_SNAPSHOT_MISSING_DIR"
	ReasonArchiveSnapshotNestedRepo       ErrorReason = "ARCHIVE_SNAPSHOT_NESTED_REPO"
	ReasonArchiveSnapshotPatchTooLarge    ErrorReason = "ARCHIVE_SNAPSHOT_PATCH_TOO_LARGE"
	ReasonArchiveSnapshotTimeout          ErrorReason = "ARCHIVE_SNAPSHOT_TIMEOUT"
	ReasonArchiveSnapshotUnsupportedFile  ErrorReason = "ARCHIVE_SNAPSHOT_UNSUPPORTED_FILE"
	ReasonArchiveVerifyFailed             ErrorReason = "ARCHIVE_VERIFY_FAILED"
	ReasonArchiveWorktreeContainsRepo     ErrorReason = "ARCHIVE_WORKTREE_CONTAINS_REPO"
	ReasonArchiveWorktreeDirty            ErrorReason = "ARCHIVE_WORKTREE_DIRTY"
	ReasonArchiveWorktreeShared           ErrorReason = "ARCHIVE_WORKTREE_SHARED"
	ReasonArchiveWorktreeUnmanaged        ErrorReason = "ARCHIVE_WORKTREE_UNMANAGED"
	ReasonArchiveWorktreeConflict         ErrorReason = "ARCHIVE_WORKTREE_CONFLICT"
	ReasonArchiveWorktreeUnbornHead       ErrorReason = "ARCHIVE_WORKTREE_UNBORN_HEAD"
	ReasonArchiveForceConfirmRequired     ErrorReason = "ARCHIVE_FORCE_CONFIRM_REQUIRED"
	ReasonArchiveAIForceForbidden         ErrorReason = "ARCHIVE_AI_FORCE_FORBIDDEN"
	ReasonArchiveSnapshotExpired          ErrorReason = "ARCHIVE_SNAPSHOT_EXPIRED"
	ReasonArchiveTempCloneDirty           ErrorReason = "ARCHIVE_TEMP_CLONE_DIRTY"
)

// 新增业务域细粒度错误原因码（遵循 <DOMAIN>_<SUBJECT>_<CONDITION> 命名约定）。
const (
	// Project 域。
	ReasonProjectPathContainsVerdorRoot ErrorReason = "PROJECT_PATH_CONTAINS_VERDOR_ROOT"
	ReasonProjectPathInsideVerdorRoot   ErrorReason = "PROJECT_PATH_INSIDE_VERDOR_ROOT"
	ReasonProjectPathNotFound           ErrorReason = "PROJECT_PATH_NOT_FOUND"
	ReasonProjectPathNotDirectory       ErrorReason = "PROJECT_PATH_NOT_DIRECTORY"
	ReasonProjectPathSymlinkForbidden   ErrorReason = "PROJECT_PATH_SYMLINK_FORBIDDEN"
	ReasonProjectPathImmutable          ErrorReason = "PROJECT_PATH_IMMUTABLE"
	ReasonProjectRepoInUse              ErrorReason = "PROJECT_REPO_IN_USE"
	ReasonProjectNotGitRepo             ErrorReason = "PROJECT_NOT_GIT_REPO"
	ReasonProjectDisplayNameRequired    ErrorReason = "PROJECT_DISPLAY_NAME_REQUIRED"
	ReasonProjectRepoNotFound                 ErrorReason = "PROJECT_REPO_NOT_FOUND"
	ReasonProjectRepoAlreadyExists            ErrorReason = "PROJECT_REPO_ALREADY_EXISTS"
	ReasonProjectTempCloneInvalidURL          ErrorReason = "PROJECT_TEMP_CLONE_INVALID_URL"
	ReasonProjectTempCloneFailed              ErrorReason = "PROJECT_TEMP_CLONE_FAILED"
	ReasonProjectTempCloneDirty               ErrorReason = "PROJECT_TEMP_CLONE_DIRTY"
	ReasonProjectTempCloneDiskLow             ErrorReason = "PROJECT_TEMP_CLONE_DISK_LOW"
	ReasonProjectTempCloneBusy                ErrorReason = "PROJECT_TEMP_CLONE_BUSY"
	ReasonProjectTempCloneSwitchForbidden     ErrorReason = "PROJECT_TEMP_CLONE_SWITCH_FORBIDDEN"
	ReasonProjectTempCloneSubSessionForbidden ErrorReason = "PROJECT_TEMP_CLONE_SUBSESSION_FORBIDDEN"
	ReasonProjectPromoteTargetInvalid         ErrorReason = "PROJECT_PROMOTE_TARGET_INVALID"
	ReasonProjectPromoteFailed                ErrorReason = "PROJECT_PROMOTE_FAILED"

	// Git 域。
	ReasonGitBranchAlreadyExists ErrorReason = "GIT_BRANCH_ALREADY_EXISTS"
	ReasonGitBranchNotFound      ErrorReason = "GIT_BRANCH_NOT_FOUND"
	ReasonGitBranchInvalidName   ErrorReason = "GIT_BRANCH_INVALID_NAME"
	ReasonGitRemoteFailed        ErrorReason = "GIT_REMOTE_FAILED"
	ReasonGitConflict            ErrorReason = "GIT_CONFLICT"

	// Session 域新增。
	ReasonSessionPendingQuestionTextOnly     ErrorReason = "SESSION_PENDING_QUESTION_TEXT_ONLY"
	ReasonSessionNotFound                    ErrorReason = "SESSION_NOT_FOUND"
	ReasonSessionModeSwitchRequiresRestart   ErrorReason = "SESSION_MODE_SWITCH_REQUIRES_RESTART"
	ReasonSessionModelSwitchRequiresRestart  ErrorReason = "SESSION_MODEL_SWITCH_REQUIRES_RESTART"
	ReasonSessionEffortSwitchRequiresRestart ErrorReason = "SESSION_EFFORT_SWITCH_REQUIRES_RESTART"
	ReasonSessionAuthRequired                ErrorReason = "SESSION_AUTH_REQUIRED"

	// Plugin 域。
	ReasonPluginSecretRequired       ErrorReason = "PLUGIN_SECRET_REQUIRED"
	ReasonPluginPermissionDenied     ErrorReason = "PLUGIN_PERMISSION_DENIED"
	ReasonPluginNotFound             ErrorReason = "PLUGIN_NOT_FOUND"
	ReasonPluginDisabled             ErrorReason = "PLUGIN_DISABLED"
	ReasonPluginUntrusted            ErrorReason = "PLUGIN_UNTRUSTED"
	ReasonPluginManifestHashMismatch ErrorReason = "PLUGIN_MANIFEST_HASH_MISMATCH"
	ReasonPluginAuthDeviceExpired    ErrorReason = "PLUGIN_AUTH_DEVICE_EXPIRED"
	ReasonPluginAuthDeviceDenied     ErrorReason = "PLUGIN_AUTH_DEVICE_DENIED"
	ReasonPluginGitRefForbidden      ErrorReason = "PLUGIN_GIT_REF_FORBIDDEN"
	ReasonPluginRateLimited          ErrorReason = "PLUGIN_RATE_LIMITED"
	ReasonPluginDataQueryFailed      ErrorReason = "PLUGIN_DATA_QUERY_FAILED"
	ReasonPluginWindowQuotaExceeded  ErrorReason = "PLUGIN_WINDOW_QUOTA_EXCEEDED"
	ReasonPluginWindowRateLimited    ErrorReason = "PLUGIN_WINDOW_RATE_LIMITED"
	ReasonPluginWindowForbidden      ErrorReason = "PLUGIN_WINDOW_FORBIDDEN"
	ReasonPluginWindowNotFound       ErrorReason = "PLUGIN_WINDOW_NOT_FOUND"
	ReasonPluginAssetTooLarge        ErrorReason = "PLUGIN_ASSET_TOO_LARGE"

	// Market 扩展市场与远程包下载域（BUG 0168）。
	ReasonMarketArtifactNotFound        ErrorReason = "MARKET_ARTIFACT_NOT_FOUND"
	ReasonMarketArtifactAuthFailed      ErrorReason = "MARKET_ARTIFACT_AUTH_FAILED"
	ReasonMarketArtifactRateLimited     ErrorReason = "MARKET_ARTIFACT_RATE_LIMITED"
	ReasonMarketArtifactDownloadTimeout ErrorReason = "MARKET_ARTIFACT_DOWNLOAD_TIMEOUT"
	ReasonMarketArtifactTooLarge        ErrorReason = "MARKET_ARTIFACT_TOO_LARGE"
	ReasonMarketArtifactDownloadFailed  ErrorReason = "MARKET_ARTIFACT_DOWNLOAD_FAILED"

	// Config 域新增。
	ReasonConfigSocketPathTooLong           ErrorReason = "CONFIG_SOCKET_PATH_TOO_LONG"
	ReasonConfigRemoteUpdateForbidden       ErrorReason = "CONFIG_REMOTE_UPDATE_FORBIDDEN"
	ReasonConfigDefaultModelMissingProvider ErrorReason = "CONFIG_DEFAULT_MODEL_MISSING_PROVIDER"
	ReasonConfigRollbackLimitOutOfRange     ErrorReason = "CONFIG_ROLLBACK_LIMIT_OUT_OF_RANGE"
	ReasonConfigArchiveRetentionOutOfRange  ErrorReason = "CONFIG_ARCHIVE_RETENTION_OUT_OF_RANGE"
	ReasonConfigAutomationLimitOutOfRange   ErrorReason = "CONFIG_AUTOMATION_LIMIT_OUT_OF_RANGE"
	ReasonConfigCapabilityDisabled          ErrorReason = "CONFIG_CAPABILITY_DISABLED"
	ReasonConfigDaemonLocked                ErrorReason = "CONFIG_DAEMON_LOCKED"

	// Task / Background 域（design/0081 只读安全硬门禁与历史清理）。
	ReasonTaskReadOnlyNotInteractive  ErrorReason = "TASK_READ_ONLY_NOT_INTERACTIVE"
	ReasonTaskViewportNotResizable    ErrorReason = "TASK_VIEWPORT_NOT_RESIZABLE"
	ReasonTaskNotDirectlyStoppable    ErrorReason = "TASK_NOT_DIRECTLY_STOPPABLE"
	ReasonTaskStillActiveCannotDelete ErrorReason = "TASK_STILL_ACTIVE_CANNOT_DELETE"

	// Artifact & Comment 域（design/0071 产物子系统与统一评论线程）。
	ReasonArtifactNotFound             ErrorReason = "ARTIFACT_NOT_FOUND"
	ReasonArtifactVersionConflict      ErrorReason = "ARTIFACT_VERSION_CONFLICT"
	ReasonArtifactHeldByTurn           ErrorReason = "ARTIFACT_HELD_BY_TURN"
	ReasonArtifactInvalidPath          ErrorReason = "ARTIFACT_INVALID_PATH"
	ReasonArtifactSizeLimitExceeded    ErrorReason = "ARTIFACT_SIZE_LIMIT_EXCEEDED"
	ReasonArtifactBlobChecksumMismatch ErrorReason = "ARTIFACT_BLOB_CHECKSUM_MISMATCH"
	ReasonArtifactTypeUnavailable      ErrorReason = "ARTIFACT_TYPE_UNAVAILABLE"
	ReasonCommentThreadNotFound        ErrorReason = "COMMENT_THREAD_NOT_FOUND"
	ReasonCommentLimitExceeded         ErrorReason = "COMMENT_LIMIT_EXCEEDED"

	// Direct 直连与离线配对域（design/0085 多设备智能选路与零配置直连）。
	ReasonDirectCredentialOriginForbidden ErrorReason = "DIRECT_CREDENTIAL_ORIGIN_FORBIDDEN"
	ReasonDirectCredentialExpired         ErrorReason = "DIRECT_CREDENTIAL_EXPIRED"
	ReasonDirectPairCodeInvalid           ErrorReason = "DIRECT_PAIR_CODE_INVALID"
	ReasonDirectTLSUnavailable            ErrorReason = "DIRECT_TLS_UNAVAILABLE"

	// Marketplace 全局发现与只读外部扩展域（design/0087）。
	ReasonDiscoveryDirRelativeForbidden             ErrorReason = "DISCOVERY_DIR_RELATIVE_FORBIDDEN"
	ReasonDiscoveryDirSymlinkForbidden              ErrorReason = "DISCOVERY_DIR_SYMLINK_FORBIDDEN"
	ReasonDiscoveryDirForbiddenPath                 ErrorReason = "DISCOVERY_DIR_FORBIDDEN_PATH"
	ReasonDiscoveryDirNotFound                      ErrorReason = "DISCOVERY_DIR_NOT_FOUND"
	ReasonDiscoveryDirNotDirectory                  ErrorReason = "DISCOVERY_DIR_NOT_DIRECTORY"
	ReasonDiscoveryDirLimitExceeded                 ErrorReason = "DISCOVERY_DIR_LIMIT_EXCEEDED"
	ReasonExternalCapabilityHashMismatch            ErrorReason = "EXTERNAL_CAPABILITY_HASH_MISMATCH"
	ReasonExternalCapabilityReadonlyUninstallForbid ErrorReason = "EXTERNAL_CAPABILITY_READONLY_UNINSTALL_FORBIDDEN"

	// Proxy 网络代理与连通探测域（design/0089）。
	ReasonProxyInvalidMode         ErrorReason = "PROXY_INVALID_MODE"
	ReasonProxyInvalidProtocol     ErrorReason = "PROXY_INVALID_PROTOCOL"
	ReasonProxyInvalidHost         ErrorReason = "PROXY_INVALID_HOST"
	ReasonProxyInvalidPort         ErrorReason = "PROXY_INVALID_PORT"
	ReasonProxyInvalidBypassRule   ErrorReason = "PROXY_INVALID_BYPASS_RULE"
	ReasonProxyAuthReenterRequired ErrorReason = "PROXY_AUTH_REENTER_REQUIRED"
	ReasonProxyAuthRequired        ErrorReason = "PROXY_AUTH_REQUIRED"
	ReasonProxyUnreachable         ErrorReason = "PROXY_UNREACHABLE"
	ReasonProxyTimeout             ErrorReason = "PROXY_TIMEOUT"
	ReasonProxyTargetRejected      ErrorReason = "PROXY_TARGET_REJECTED"

	// Quick Shell 快捷终端执行与溯源域（design/0104）。
	ReasonQuickShellEmptyCommand      ErrorReason = "QUICK_SHELL_EMPTY_COMMAND"
	ReasonQuickShellCommandTooLarge   ErrorReason = "QUICK_SHELL_COMMAND_TOO_LARGE"
	ReasonQuickShellInvalidCWD        ErrorReason = "QUICK_SHELL_INVALID_CWD"
	ReasonQuickShellConcurrencyLimit  ErrorReason = "QUICK_SHELL_CONCURRENCY_LIMIT"
	ReasonQuickShellTaskStillRunning  ErrorReason = "QUICK_SHELL_TASK_STILL_RUNNING"
	ReasonQuickShellAlreadyContinued  ErrorReason = "QUICK_SHELL_ALREADY_CONTINUED"
	ReasonQuickShellTranscriptEvicted ErrorReason = "QUICK_SHELL_TRANSCRIPT_EVICTED"
)

// AllErrorReasons 返回本仓统一登记的全部结构化错误原因码副本，供 CI 与 i18n 词典对称性测试对账。
func AllErrorReasons() []ErrorReason {
	return append([]ErrorReason(nil), allRegisteredErrorReasons...)
}

// ==============================
// 私有注册清单
// ==============================

var allRegisteredErrorReasons = []ErrorReason{
	ReasonMountOutcomeUnknown,
	ReasonPresetRevisionMismatch,
	ReasonPresetNameTaken,
	ReasonSubSessionPresetForbidden,
	ReasonComputerUsePermissionDenied,
	ReasonComputerUsePreconditionFailed,
	ReasonComputerUseUnavailable,
	ReasonPermissionDenied,
	ReasonNotFound,
	ReasonAlreadyExists,
	ReasonConfigInvalid,
	ReasonInvalidArgument,
	ReasonUnsupported,
	ReasonWorktreeDirty,
	ReasonWorkspaceExternalDrift,
	ReasonInstructionLoadFailed,
	ReasonHarnessIsolationProfileConflict,
	ReasonPreconditionFailed,
	ReasonCanceled,
	ReasonDeadlineExceeded,
	ReasonInternal,
	ReasonUnknown,
	ReasonSessionRunning,
	ReasonTurnChanged,
	ReasonSessionArchivedReadOnly,
	ReasonSessionBusyConfirmRequired,
	ReasonSessionHasPendingDeliveries,
	ReasonSessionNeedsAttention,
	ReasonWorktreeMissing,
	ReasonArchiveParentRequired,
	ReasonArchiveTurnStopTimeout,
	ReasonArchiveBatchTimeout,
	ReasonArchiveDirUnavailable,
	ReasonArchiveMountChanged,
	ReasonArchiveMountNotFound,
	ReasonArchivePatchInvalidUTF8,
	ReasonArchivePatchTooLarge,
	ReasonArchivePatchUnavailable,
	ReasonArchiveReclaimNotEligible,
	ReasonArchiveReclaimUnavailable,
	ReasonArchiveSkippedFilesBlockReclaim,
	ReasonArchiveSnapshotFailed,
	ReasonArchiveSnapshotMissingDir,
	ReasonArchiveSnapshotNestedRepo,
	ReasonArchiveSnapshotPatchTooLarge,
	ReasonArchiveSnapshotTimeout,
	ReasonArchiveSnapshotUnsupportedFile,
	ReasonArchiveVerifyFailed,
	ReasonArchiveWorktreeContainsRepo,
	ReasonArchiveWorktreeDirty,
	ReasonArchiveWorktreeShared,
	ReasonArchiveWorktreeUnmanaged,
	ReasonArchiveWorktreeConflict,
	ReasonArchiveWorktreeUnbornHead,
	ReasonArchiveForceConfirmRequired,
	ReasonArchiveAIForceForbidden,
	ReasonArchiveSnapshotExpired,
	ReasonArchiveTempCloneDirty,
	ReasonProjectPathContainsVerdorRoot,
	ReasonProjectPathInsideVerdorRoot,
	ReasonProjectPathNotFound,
	ReasonProjectPathNotDirectory,
	ReasonProjectPathSymlinkForbidden,
	ReasonProjectPathImmutable,
	ReasonProjectRepoInUse,
	ReasonProjectNotGitRepo,
	ReasonProjectDisplayNameRequired,
	ReasonProjectRepoNotFound,
	ReasonProjectRepoAlreadyExists,
	ReasonProjectTempCloneInvalidURL,
	ReasonProjectTempCloneFailed,
	ReasonProjectTempCloneDirty,
	ReasonProjectTempCloneDiskLow,
	ReasonProjectTempCloneBusy,
	ReasonProjectTempCloneSwitchForbidden,
	ReasonProjectTempCloneSubSessionForbidden,
	ReasonProjectPromoteTargetInvalid,
	ReasonProjectPromoteFailed,
	ReasonGitBranchAlreadyExists,
	ReasonGitBranchNotFound,
	ReasonGitBranchInvalidName,
	ReasonGitRemoteFailed,
	ReasonGitConflict,
	ReasonSessionPendingQuestionTextOnly,
	ReasonSessionNotFound,
	ReasonSessionModeSwitchRequiresRestart,
	ReasonSessionModelSwitchRequiresRestart,
	ReasonSessionEffortSwitchRequiresRestart,
	ReasonSessionAuthRequired,
	ReasonPluginSecretRequired,
	ReasonPluginPermissionDenied,
	ReasonPluginNotFound,
	ReasonPluginDisabled,
	ReasonPluginUntrusted,
	ReasonPluginManifestHashMismatch,
	ReasonPluginAuthDeviceExpired,
	ReasonPluginAuthDeviceDenied,
	ReasonPluginGitRefForbidden,
	ReasonPluginRateLimited,
	ReasonPluginDataQueryFailed,
	ReasonPluginWindowQuotaExceeded,
	ReasonPluginWindowRateLimited,
	ReasonPluginWindowForbidden,
	ReasonPluginWindowNotFound,
	ReasonPluginAssetTooLarge,
	ReasonMarketArtifactNotFound,
	ReasonMarketArtifactAuthFailed,
	ReasonMarketArtifactRateLimited,
	ReasonMarketArtifactDownloadTimeout,
	ReasonMarketArtifactTooLarge,
	ReasonMarketArtifactDownloadFailed,
	ReasonConfigSocketPathTooLong,
	ReasonConfigRemoteUpdateForbidden,
	ReasonConfigDefaultModelMissingProvider,
	ReasonConfigRollbackLimitOutOfRange,
	ReasonConfigArchiveRetentionOutOfRange,
	ReasonConfigAutomationLimitOutOfRange,
	ReasonConfigCapabilityDisabled,
	ReasonConfigDaemonLocked,
	ReasonTaskReadOnlyNotInteractive,
	ReasonTaskViewportNotResizable,
	ReasonTaskNotDirectlyStoppable,
	ReasonTaskStillActiveCannotDelete,
	ReasonArtifactNotFound,
	ReasonArtifactVersionConflict,
	ReasonArtifactHeldByTurn,
	ReasonArtifactInvalidPath,
	ReasonArtifactSizeLimitExceeded,
	ReasonArtifactBlobChecksumMismatch,
	ReasonArtifactTypeUnavailable,
	ReasonCommentThreadNotFound,
	ReasonCommentLimitExceeded,
	ReasonDirectCredentialOriginForbidden,
	ReasonDirectCredentialExpired,
	ReasonDirectPairCodeInvalid,
	ReasonDirectTLSUnavailable,
	ReasonDiscoveryDirRelativeForbidden,
	ReasonDiscoveryDirSymlinkForbidden,
	ReasonDiscoveryDirForbiddenPath,
	ReasonDiscoveryDirNotFound,
	ReasonDiscoveryDirNotDirectory,
	ReasonDiscoveryDirLimitExceeded,
	ReasonExternalCapabilityHashMismatch,
	ReasonExternalCapabilityReadonlyUninstallForbid,
	ReasonProxyInvalidMode,
	ReasonProxyInvalidProtocol,
	ReasonProxyInvalidHost,
	ReasonProxyInvalidPort,
	ReasonProxyInvalidBypassRule,
	ReasonProxyAuthReenterRequired,
	ReasonProxyAuthRequired,
	ReasonProxyUnreachable,
	ReasonProxyTimeout,
	ReasonProxyTargetRejected,
	ReasonQuickShellEmptyCommand,
	ReasonQuickShellCommandTooLarge,
	ReasonQuickShellInvalidCWD,
	ReasonQuickShellConcurrencyLimit,
	ReasonQuickShellTaskStillRunning,
	ReasonQuickShellAlreadyContinued,
	ReasonQuickShellTranscriptEvicted,
}
