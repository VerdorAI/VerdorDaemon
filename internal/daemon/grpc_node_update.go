package daemon

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/updater"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出更新检查与流式自更新 RPC 实现
// ==============================

// UpdateDaemon 流式错误码常量，与 proto/verdor/core/v1/node.proto 契约对齐。
const (
	UpdateErrRemoteDisabled  = "REMOTE_UPDATE_DISABLED"
	UpdateErrNotUpdatable    = "NOT_UPDATABLE"
	UpdateErrBusyActiveTurns = "BUSY_ACTIVE_TURNS"
	UpdateErrInProgress      = "UPDATE_IN_PROGRESS"
	UpdateErrIntegrityFailed = "INTEGRITY_FAILED"
	UpdateErrCheckFailed     = "CHECK_FAILED"
	UpdateErrDownloadFailed  = "DOWNLOAD_FAILED"
	UpdateErrReplaceFailed   = "REPLACE_FAILED"
	UpdateErrRestartUnavail  = "RESTART_UNAVAILABLE"
)

const defaultUpdateRestartDelay = 150 * time.Millisecond

// CheckDaemonUpdate 由守护进程代为向官方更新索引执行只读版本检查，并附带宿主自省与实时活跃负载数。
//
// 频道优先采用 req.Channel（兼容 preview/rc 归一为 beta），为空时回退至 settings.update.channel（默认 stable）。
func (s *NodeServer) CheckDaemonUpdate(ctx context.Context, req *corev1.CheckDaemonUpdateRequest) (*corev1.CheckDaemonUpdateResponse, error) {
	cfgChannel, allowRemote := s.resolveUpdateSettings(ctx)
	channel := cfgChannel
	if req != nil && strings.TrimSpace(req.GetChannel()) != "" {
		normalized, err := contracts.NormalizeUpdateChannel(req.GetChannel())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		channel = normalized
	}

	checked, err := updater.CheckUpdate(ctx, updater.Options{
		BaseURL:        s.updateOps.BaseURL,
		Channel:        channel,
		CurrentVersion: s.daemonVersion,
		CoreProtocol:   contracts.ProtocolVersion,
		HTTPClient:     s.updateOps.HTTPClient,
	})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "check daemon update failed: %v", err)
	}

	effectiveChannel := channel
	if strings.TrimSpace(checked.Channel) != "" {
		if norm, nErr := contracts.NormalizeUpdateChannel(checked.Channel); nErr == nil {
			effectiveChannel = norm
		}
	}

	install := s.resolveInstallInfo()
	return &corev1.CheckDaemonUpdateResponse{
		CurrentVersion:      s.daemonVersion,
		LatestVersion:       checked.LatestVersion,
		HasUpdate:           checked.HasUpdate,
		Mandatory:           checked.Mandatory,
		UpdateUrgency:       checked.UpdateUrgency,
		ReleaseNotes:        checked.ReleaseNotes,
		HtmlUrl:             checked.HTMLURL,
		PublishedAt:         checked.PublishedAt,
		DaemonOs:            s.daemonOS(),
		DaemonArch:          s.daemonArch(),
		Channel:             effectiveChannel,
		InstallKind:         install.InstallKind,
		Updatable:           install.Updatable,
		UpdateBlockedReason: install.UpdateBlockedReason,
		RemoteUpdateAllowed: allowRemote,
		ActiveTurnCount:     s.activeTurnCount(),
		RunningTaskCount:    s.runningTaskCount(),
		MinCoreProtocol:     checked.MinCoreProtocol,
	}, nil
}

// UpdateDaemon 执行受控、可观测的守护进程原地升级流水线（design/0036），按阶段流式推送进度并向同节点其他客户端广播通知。
//
// 安全守卫顺序：
//  1. 进程级原子互斥锁（并发调用立即发送 FAILED + UPDATE_IN_PROGRESS）；
//  2. 来源鉴权（远程通道在 allow_remote_update=false 时发送 FAILED + REMOTE_UPDATE_DISABLED）；
//  3. 可更新性校验（updatable=false 时发送 FAILED + NOT_UPDATABLE）；
//  4. 活跃任务守卫（存在活跃 Turn 或后台任务且 force_when_busy=false 时发送 BLOCKED_BUSY + BUSY_ACTIVE_TURNS）；
//  5. 官方基址检查、多源白名单下载、强制 SHA-256 + Ed25519 验签（绝不从请求接收 URL 或公钥）、原子替换及可选延迟锁接力重启。
func (s *NodeServer) UpdateDaemon(req *corev1.UpdateDaemonRequest, stream corev1.NodeService_UpdateDaemonServer) error {
	ctx := stream.Context()
	clientID := ExtractClientIdentity(ctx).ID

	// 1. 进程级互斥锁：防止并发更新踩踏临时目录与二进制替换。
	if !s.updating.CompareAndSwap(false, true) {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			ErrorCode:      UpdateErrInProgress,
			Message:        "another daemon update is already in progress",
		})
	}
	keepLock := false
	defer func() {
		if !keepLock {
			s.updating.Store(false)
		}
	}()

	// 2. 来源与远程开关校验：远端通道必须显式在宿主机 settings.json 开启 allow_remote_update=true。
	cfgChannel, allowRemote := s.resolveUpdateSettings(ctx)
	if contracts.IsRemoteOrigin(ctx) && !allowRemote {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			ErrorCode:      UpdateErrRemoteDisabled,
			Message:        "remote daemon update is disabled by host settings (update.allow_remote_update=false)",
		})
	}

	// 3. 宿主安装态与目录可写性校验。
	install := s.resolveInstallInfo()
	if !install.Updatable {
		msg := "daemon is not updatable in current installation mode"
		if install.UpdateBlockedReason != "" {
			msg = fmt.Sprintf("%s (%s)", msg, install.UpdateBlockedReason)
		}
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			ErrorCode:      UpdateErrNotUpdatable,
			Message:        msg,
		})
	}

	// 4. 频道解析与校验。
	channel := cfgChannel
	if req != nil && strings.TrimSpace(req.GetChannel()) != "" {
		normalized, err := contracts.NormalizeUpdateChannel(req.GetChannel())
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		channel = normalized
	}

	// 5. 活跃任务守卫（Busy Guard）：未显式 force_when_busy 时绝不中断活跃对话或后台任务。
	activeTurns := s.activeTurnCount()
	runningTasks := s.runningTaskCount()
	if (activeTurns > 0 || runningTasks > 0) && (req == nil || !req.GetForceWhenBusy()) {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:            corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY,
			CurrentVersion:   s.daemonVersion,
			ActiveTurnCount:  activeTurns,
			RunningTaskCount: runningTasks,
			ErrorCode:        UpdateErrBusyActiveTurns,
			Message:          fmt.Sprintf("daemon has %d active turn(s) and %d running task(s); retry with force_when_busy=true to proceed", activeTurns, runningTasks),
		})
	}

	// 6. CHECKING：仅向官方（或服务端构造期指定）基址拉取清单，严禁从请求注入 URL/公钥。
	if err := stream.Send(&corev1.UpdateDaemonResponse{
		Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_CHECKING,
		ProgressPercent: 0,
		CurrentVersion:  s.daemonVersion,
		Message:         fmt.Sprintf("checking updates on %s channel", channel),
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}

	checked, err := updater.CheckUpdate(ctx, updater.Options{
		BaseURL:        s.updateOps.BaseURL,
		Channel:        channel,
		CurrentVersion: s.daemonVersion,
		CoreProtocol:   contracts.ProtocolVersion,
		HTTPClient:     s.updateOps.HTTPClient,
	})
	if err != nil {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			ErrorCode:      UpdateErrCheckFailed,
			Message:        fmt.Sprintf("check update failed: %v", err),
		})
	}
	if !checked.HasUpdate || checked.Asset == nil {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_UP_TO_DATE,
			ProgressPercent: 100,
			CurrentVersion:  s.daemonVersion,
			TargetVersion:   checked.LatestVersion,
			Message:         fmt.Sprintf("daemon is already up to date (%s)", checked.LatestVersion),
		})
	}

	targetVersion := checked.LatestVersion
	if err := updater.ValidateRawBinaryAsset(checked.Asset, s.daemonOS(), s.daemonArch()); err != nil {
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrIntegrityFailed,
			Message:        fmt.Sprintf("invalid release asset metadata: %v", err),
		})
	}

	// 7. DOWNLOADING：多源白名单下载并实时流式上报进度，同步向 NoticeBus 广播升级态。
	broadcasted := false
	terminalBroadcasted := false
	publishTerminalNotice := func(stage corev1.DaemonUpdateStage, message string) {
		if !broadcasted || terminalBroadcasted {
			return
		}
		terminalBroadcasted = true
		s.publishUpdateNotice(stage, targetVersion, clientID, message)
	}
	defer func() {
		if broadcasted && !terminalBroadcasted {
			abortMsg := fmt.Sprintf("daemon update to %s aborted", targetVersion)
			if err := ctx.Err(); err != nil {
				abortMsg = fmt.Sprintf("daemon update to %s canceled: %v", targetVersion, err)
			}
			publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, abortMsg)
		}
	}()

	if err := stream.Send(&corev1.UpdateDaemonResponse{
		Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING,
		ProgressPercent: 0,
		CurrentVersion:  s.daemonVersion,
		TargetVersion:   targetVersion,
		Message:         fmt.Sprintf("downloading daemon %s", targetVersion),
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}
	s.publishUpdateNotice(
		corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING,
		targetVersion,
		clientID,
		fmt.Sprintf("downloading daemon %s", targetVersion),
	)
	broadcasted = true

	sources := checked.Asset.Sources
	if len(sources) == 0 && checked.Asset.URL != "" {
		sources = []updater.SourceEntry{{Kind: "primary", Priority: 1, URL: checked.Asset.URL}}
	}

	tmpDir, err := os.MkdirTemp("", "verdor-daemon-update-*")
	if err != nil {
		failMsg := fmt.Sprintf("create update staging directory failed: %v", err)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrDownloadFailed,
			Message:        failMsg,
		})
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	downloadedPath := filepath.Join(tmpDir, strings.TrimSpace(checked.Asset.Filename))
	var streamSendErr error
	var lastSentPct uint32
	_, dlErr := updater.DownloadWithFallbackProgressForOrigin(
		ctx,
		s.updateOps.BaseURL,
		sources,
		downloadedPath,
		s.updateOps.HTTPClient,
		checked.Asset.Size,
		func(_, _ int64, pct uint32) {
			if streamSendErr != nil || pct <= lastSentPct {
				return
			}
			lastSentPct = pct
			streamSendErr = stream.Send(&corev1.UpdateDaemonResponse{
				Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING,
				ProgressPercent: pct,
				CurrentVersion:  s.daemonVersion,
				TargetVersion:   targetVersion,
				Message:         fmt.Sprintf("downloading daemon %s (%d%%)", targetVersion, pct),
			})
		},
	)
	if streamSendErr != nil {
		return normalizeStreamError(ctx, streamSendErr)
	}
	if dlErr != nil {
		if ctx.Err() != nil {
			return mapDomainError(ctx.Err())
		}
		failMsg := fmt.Sprintf("download daemon binary failed: %v", dlErr)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return normalizeStreamError(ctx, stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrDownloadFailed,
			Message:        failMsg,
		}))
	}

	// 8. VERIFYING：强制校验 SHA-256 与内置 Ed25519 公钥签名，严禁静默跳过。
	if err := stream.Send(&corev1.UpdateDaemonResponse{
		Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_VERIFYING,
		ProgressPercent: 100,
		CurrentVersion:  s.daemonVersion,
		TargetVersion:   targetVersion,
		Message:         fmt.Sprintf("verifying SHA-256 and Ed25519 signature for %s", targetVersion),
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}

	pubKey, pubErr := updater.ResolvePublicKey(s.updateOps.PublicKeyBase64)
	if pubErr != nil || len(pubKey) != ed25519.PublicKeySize {
		failMsg := "ed25519 verification public key is missing or invalid"
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrIntegrityFailed,
			Message:        failMsg,
		})
	}
	if err := updater.VerifyFileIntegrity(downloadedPath, checked.Asset.SHA256, checked.Asset.Signature, pubKey); err != nil {
		failMsg := fmt.Sprintf("integrity verification failed: %v", err)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrIntegrityFailed,
			Message:        failMsg,
		})
	}

	// 8.5. 二次活跃任务复核（Post-Verify Busy Re-check）：
	// 防止检查时空闲但在下载验签期间新启动会话或后台任务，落盘替换前必须再次确认未处于繁忙态。
	recheckTurns := s.activeTurnCount()
	recheckTasks := s.runningTaskCount()
	if (recheckTurns > 0 || recheckTasks > 0) && (req == nil || !req.GetForceWhenBusy()) {
		busyMsg := fmt.Sprintf("daemon became busy during update (%d active turn(s) and %d running task(s)); retry with force_when_busy=true to proceed", recheckTurns, recheckTasks)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY, busyMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:            corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY,
			CurrentVersion:   s.daemonVersion,
			TargetVersion:    targetVersion,
			ActiveTurnCount:  recheckTurns,
			RunningTaskCount: recheckTasks,
			ErrorCode:        UpdateErrBusyActiveTurns,
			Message:          busyMsg,
		})
	}

	// 9. STAGING：原子替换目标二进制。
	if err := stream.Send(&corev1.UpdateDaemonResponse{
		Stage:           corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING,
		ProgressPercent: 100,
		CurrentVersion:  s.daemonVersion,
		TargetVersion:   targetVersion,
		Message:         fmt.Sprintf("staging verified binary for %s", targetVersion),
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}

	targetBinary, err := s.resolveTargetBinary(install)
	if err != nil {
		failMsg := fmt.Sprintf("resolve target binary failed: %v", err)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrReplaceFailed,
			Message:        failMsg,
		})
	}
	if err := updater.AtomicReplaceBinary(downloadedPath, targetBinary); err != nil {
		failMsg := fmt.Sprintf("replace daemon binary failed: %v", err)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:          corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			CurrentVersion: s.daemonVersion,
			TargetVersion:  targetVersion,
			ErrorCode:      UpdateErrReplaceFailed,
			Message:        failMsg,
		})
	}

	// 10. 若未要求立即重启，通知调用方与同节点观察端磁盘已替换完成并正常结束流。
	if req == nil || !req.GetRestart() {
		stagedMsg := fmt.Sprintf("daemon binary updated to %s on disk; restart daemon to take effect", targetVersion)
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING, stagedMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:            corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING,
			ProgressPercent:  100,
			CurrentVersion:   s.daemonVersion,
			TargetVersion:    targetVersion,
			RestartScheduled: false,
			Message:          stagedMsg,
		})
	}

	if s.restartFunc == nil {
		failMsg := "daemon binary replaced on disk, but automatic restart handler is unavailable"
		publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED, failMsg)
		return stream.Send(&corev1.UpdateDaemonResponse{
			Stage:            corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED,
			ProgressPercent:  100,
			CurrentVersion:   s.daemonVersion,
			TargetVersion:    targetVersion,
			RestartScheduled: false,
			ErrorCode:        UpdateErrRestartUnavail,
			Message:          failMsg,
		})
	}

	// 11. RESTARTING：下发终态响应与全局 Notice，随后延迟 150ms 异步触发安全锁接力重启。
	restartMsg := fmt.Sprintf("daemon updated to %s; restarting now", targetVersion)
	if err := stream.Send(&corev1.UpdateDaemonResponse{
		Stage:            corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_RESTARTING,
		ProgressPercent:  100,
		CurrentVersion:   s.daemonVersion,
		TargetVersion:    targetVersion,
		RestartScheduled: true,
		Message:          restartMsg,
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}
	publishTerminalNotice(corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_RESTARTING, restartMsg)

	delay := s.updateOps.RestartDelay
	if delay <= 0 {
		delay = defaultUpdateRestartDelay
	}
	keepLock = true
	go func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		<-timer.C
		if rErr := s.restartFunc(context.Background()); rErr != nil {
			slog.Error("daemon update restart handler failed", "target_version", targetVersion, "error", rErr)
			s.updating.Store(false)
		}
	}()

	return nil
}

// ==============================
// 私有更新目标解析与通知辅助
// ==============================

func (s *NodeServer) publishUpdateNotice(
	stage corev1.DaemonUpdateStage,
	targetVersion string,
	triggeredByClientID string,
	message string,
) {
	if s.noticeBus == nil {
		return
	}
	s.noticeBus.PublishDaemonUpdate(s.daemonEpoch, stage, targetVersion, triggeredByClientID, message)
}

func (s *NodeServer) resolveTargetBinary(install InstallInfo) (string, error) {
	if p := strings.TrimSpace(s.updateOps.TargetBinary); p != "" {
		return p, nil
	}
	if p := strings.TrimSpace(install.ExecutablePath); p != "" {
		return p, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, evalErr := filepath.EvalSymlinks(exe); evalErr == nil && resolved != "" {
		return resolved, nil
	}
	return exe, nil
}
