package market

import (
	"archive/zip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出下载校验、安全解压与原子落盘安装入口
// ==============================

// InstallItem 执行完整的四步市场安装流水线：
//  1. 预审条目与目标平台资产并检查同名异源冲突；
//  2. 下载包体至 `<stateDir>/market-staging/<rand>/`（上限 128 MiB，支持 mirror_url 降级），强校验 SHA-256 与可选 Ed25519 签名；
//  3. 安全解压 `.zip`（严禁路径穿越与符号链接逃逸）或物化 `remote_mcp`/`npm_pkg`/`pypi_pkg`/`oci_pkg` 为标准 `runtime.kind = "assets"` 清单，
//     生成合规 `manifest.json` 与 `.verdor-market.json` 锁文件；
//  4. 通过宿主 `ValidateStaged` 校验与隔离密钥落盘后，使用同文件系统 `os.Rename` 原子落盘至 `<pluginsDir>/<pluginID>/`。
//
// 任何阶段失败均立即清理 staging 临时目录，不破坏既有已安装版本。
func (s *Service) InstallItem(ctx context.Context, req *corev1.InstallMarketItemRequest) (*InstallResult, error) {
	if req == nil || strings.TrimSpace(req.GetListingId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "listing_id is required")
	}
	pluginsDir := strings.TrimSpace(s.cfg.PluginsDir)
	if pluginsDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "global plugins directory is not configured")
	}
	if err := ensurePrivateRealDir(pluginsDir); err != nil {
		return nil, status.Errorf(codes.Internal, "prepare plugins directory: %v", err)
	}

	if src, findErr := s.findSource(ctx, req.GetSourceId()); findErr == nil && src != nil && IsAgentMarketplaceKind(src.Kind) {
		return s.installAgentMarketItem(ctx, *src, req)
	}

	res, err := s.inspectResolved(ctx, req.GetSourceId(), strings.TrimSpace(req.GetListingId()), strings.TrimSpace(req.GetVersion()))
	if err != nil {
		return nil, err
	}
	if res.artifact == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "no compatible artifact found for platform %s", s.platformTarget())
	}

	pluginID := strings.TrimSpace(req.GetPluginId())
	if pluginID == "" {
		pluginID = res.proto.GetSuggestedPluginId()
	}
	if !pluginIDRegex.MatchString(pluginID) || isReservedPluginID(pluginID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid or reserved plugin_id %q", pluginID)
	}

	// 同名不同 (sourceId, listingId) 冲突守卫：严禁静默覆盖他人/他源插件。
	targetDir := filepath.Join(pluginsDir, pluginID)
	if st, statErr := os.Lstat(targetDir); statErr == nil {
		if isSymlinkOrReparsePoint(targetDir, st) || !st.IsDir() {
			return nil, status.Errorf(codes.FailedPrecondition, "existing plugin path %q is not a regular directory", targetDir)
		}
		existingOrigin, _ := LoadMarketOrigin(targetDir)
		sameOrigin := existingOrigin != nil && existingOrigin.SourceID == res.source.ID && existingOrigin.ListingID == res.listing.ID
		if !sameOrigin && !req.GetOverwriteExisting() {
			return nil, status.Errorf(codes.AlreadyExists,
				"plugin %q already exists from a different source; choose suggested_plugin_id %q or set overwrite_existing=true",
				pluginID, res.proto.GetSuggestedPluginId())
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "stat target plugin dir: %v", statErr)
	}

	format := strings.ToLower(strings.TrimSpace(res.artifact.Format))
	if format == "" {
		format = inferDefaultFormat(res.listing.Kind)
	}

	// 在 <stateDir>/market-staging/<rand>/ 中下载并执行 SHA-256 / Ed25519 硬校验。
	downloadRoot := s.resolveStagingRoot()
	if err := ensurePrivateRealDir(downloadRoot); err != nil {
		return nil, status.Errorf(codes.Internal, "prepare market staging root: %v", err)
	}
	downloadDir := filepath.Join(downloadRoot, pluginID+"-"+randomHex(6))
	if err := ensurePrivateRealDir(downloadDir); err != nil {
		return nil, status.Errorf(codes.Internal, "create download staging dir: %v", err)
	}
	defer func() {
		_ = os.RemoveAll(downloadDir)
	}()

	var downloadedArchivePath string
	verifiedSHA256 := strings.ToLower(strings.TrimSpace(req.GetExpectedSha256()))

	switch format {
	case "vpkg_zip", "skill_zip", "mcpb":
		expectedHex := strings.ToLower(strings.TrimSpace(req.GetExpectedSha256()))
		if !sha256HexRegex.MatchString(expectedHex) {
			return nil, status.Error(codes.InvalidArgument, "expected_sha256 (64-char hex) is required for downloadable market packages")
		}
		if manifestSHA := strings.ToLower(strings.TrimSpace(res.artifact.SHA256)); manifestSHA != "" && manifestSHA != expectedHex {
			return nil, status.Errorf(codes.FailedPrecondition,
				"expected_sha256 %s does not match market catalog sha256 %s", expectedHex, manifestSHA)
		}
		archivePath := filepath.Join(downloadDir, "package.zip")
		if dlErr := s.downloadArtifactWithFallback(ctx, res.source, res.artifact, archivePath); dlErr != nil {
			return nil, classifyMarketUpstreamError(ctx, dlErr, "download market artifact")
		}
		actualHex, vErr := VerifySHA256(archivePath, expectedHex)
		if vErr != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "%v", vErr)
		}
		if len(res.source.PinnedPubkeys) > 0 && strings.TrimSpace(res.artifact.Signature) != "" {
			rawPkg, rErr := os.ReadFile(archivePath)
			if rErr != nil {
				return nil, status.Errorf(codes.Internal, "read artifact for signature check: %v", rErr)
			}
			if sigErr := VerifyEd25519Signature(rawPkg, res.artifact.Signature, res.source.PinnedPubkeys); sigErr != nil {
				return nil, status.Errorf(codes.FailedPrecondition, "market signature verification failed: %v", sigErr)
			}
		}
		verifiedSHA256 = actualHex
		downloadedArchivePath = archivePath

	case "remote_mcp", "npm_pkg", "pypi_pkg", "oci_pkg":
		// 声明式或包管理器 MCP 不下载归档；若清单与请求均携带 sha256 仍需一致。
		if manifestSHA := strings.ToLower(strings.TrimSpace(res.artifact.SHA256)); manifestSHA != "" {
			if verifiedSHA256 != "" && verifiedSHA256 != manifestSHA {
				return nil, status.Errorf(codes.FailedPrecondition,
					"expected_sha256 %s does not match market catalog sha256 %s", verifiedSHA256, manifestSHA)
			}
			verifiedSHA256 = manifestSHA
		}
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported market artifact format %q", format)
	}

	// 在 <pluginsDir>/.staging-<pluginID>-<rand>/ 中物化解压与生成清单（同文件系统保障 os.Rename 原子性）。
	installStagingDir := filepath.Join(pluginsDir, ".staging-"+pluginID+"-"+randomHex(6))
	if err := ensurePrivateRealDir(installStagingDir); err != nil {
		return nil, status.Errorf(codes.Internal, "create plugin staging dir: %v", err)
	}
	cleanupInstallStaging := true
	defer func() {
		if cleanupInstallStaging {
			_ = os.RemoveAll(installStagingDir)
		}
	}()

	// 合并已有隔离凭据与本次传入的 env_values，供 manifest 占位符绑定与隔离落盘。
	mergedEnv := make(map[string]string)
	if s.cfg.LoadSecrets != nil {
		if existing, lErr := s.cfg.LoadSecrets(pluginID); lErr == nil {
			for k, v := range existing {
				mergedEnv[k] = v
			}
		}
	}
	for k, v := range req.GetEnvValues() {
		key := strings.TrimSpace(k)
		if key != "" && strings.TrimSpace(v) != "" {
			mergedEnv[key] = v
		}
	}

	effectiveTrustTier := res.proto.GetTrustTier()

	if downloadedArchivePath != "" {
		if uErr := extractZipSafely(downloadedArchivePath, installStagingDir); uErr != nil {
			var sizeErr *marketSizeLimitError
			if errors.As(uErr, &sizeErr) {
				return nil, classifyMarketUpstreamError(ctx, uErr, "extract market archive safely")
			}
			return nil, status.Errorf(codes.FailedPrecondition, "extract market archive safely: %v", uErr)
		}
		// 针对 skill_zip：若根目录直接含 SKILL.md，规范归入 skills/<pluginID>/SKILL.md。
		if format == "skill_zip" {
			if nErr := normalizeSkillZipLayout(installStagingDir, pluginID); nErr != nil {
				return nil, status.Errorf(codes.FailedPrecondition, "normalize skill layout: %v", nErr)
			}
		}
		// 解压后二次检测是否存在 scripts/ 目录：即使清单未声明 hasScripts，也强制升级为 T3。
		if hasScriptsDirectory(installStagingDir) {
			effectiveTrustTier = TrustTierT3
		}
	}

	if err := ensureStagedManifest(installStagingDir, pluginID, targetDir, format, res, mergedEnv); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "prepare plugin manifest: %v", err)
	}

	// 宿主 LoadManifest 校验门禁。
	var validation StagedValidationResult
	if s.cfg.ValidateStaged != nil {
		var vErr error
		validation, vErr = s.cfg.ValidateStaged(installStagingDir)
		if vErr != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "staged plugin failed manifest validation: %v", vErr)
		}
		if strings.EqualFold(validation.RuntimeKind, "grpc") {
			effectiveTrustTier = TrustTierT3
		} else if strings.EqualFold(validation.RuntimeKind, "wasm") {
			effectiveTrustTier = maxTrustTier(effectiveTrustTier, TrustTierT2)
		}
	}

	origin := MarketOriginFile{
		SchemaVersion:    1,
		SourceID:         res.source.ID,
		ListingID:        res.listing.ID,
		Section:          normalizeSection(res.listing.Section, res.listing.Kind),
		Kind:             res.listing.Kind,
		InstalledVersion: res.version.Version,
		ArtifactTarget:   utility.FirstNonBlank(res.artifact.Target, "any"),
		ArtifactSHA256:   verifiedSHA256,
		TrustTier:        effectiveTrustTier,
		InstalledAt:      time.Now().UTC().Format(time.RFC3339),
	}
	if err := WriteMarketOrigin(installStagingDir, origin); err != nil {
		return nil, status.Errorf(codes.Internal, "write %s: %v", MarketOriginFileName, err)
	}

	// 敏感 env_values 仅写入隔离 secrets.json，绝不写入 manifest.json。
	if len(mergedEnv) > 0 && s.cfg.SaveSecrets != nil && strings.TrimSpace(s.cfg.PluginDataDir) != "" {
		pluginDataPath := filepath.Join(s.cfg.PluginDataDir, pluginID)
		if sErr := s.cfg.SaveSecrets(pluginDataPath, mergedEnv); sErr != nil {
			return nil, status.Errorf(codes.Internal, "save plugin secrets: %v", sErr)
		}
	}

	// 同文件系统原子切入（若存在旧目录先移至 .backup-*，切入失败立即回滚）。
	var backupDir string
	if _, statErr := os.Lstat(targetDir); statErr == nil {
		backupDir = filepath.Join(pluginsDir, ".backup-"+pluginID+"-"+randomHex(6))
		if rErr := os.Rename(targetDir, backupDir); rErr != nil {
			return nil, status.Errorf(codes.Internal, "backup existing plugin dir: %v", rErr)
		}
	}
	if rErr := os.Rename(installStagingDir, targetDir); rErr != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, targetDir)
		}
		return nil, status.Errorf(codes.Internal, "activate installed plugin dir: %v", rErr)
	}
	cleanupInstallStaging = false
	hardenPrivateDir(targetDir)
	if backupDir != "" {
		_ = os.RemoveAll(backupDir)
	}

	res.proto.TrustTier = effectiveTrustTier
	requiresApproval := res.proto.GetRequiresExecutionApproval() || effectiveTrustTier == TrustTierT3
	res.proto.RequiresExecutionApproval = requiresApproval

	return &InstallResult{
		PluginID:                  pluginID,
		PluginDir:                 targetDir,
		Origin:                    origin,
		Inspection:                res.proto,
		EffectiveTrustTier:        effectiveTrustTier,
		RequiresExecutionApproval: requiresApproval,
		ManifestHash:              validation.ManifestHash,
		DeclaredPermissions:       validation.DeclaredPermissions,
	}, nil
}

// ==============================
// 私有下载降级、安全 Zip 解压与清单物化辅助
// ==============================

func (s *Service) downloadArtifactWithFallback(ctx context.Context, src contracts.MarketSourceConfig, art *ArtifactWire, dstPath string) error {
	urls := make([]string, 0, 2)
	if u := strings.TrimSpace(art.URL); u != "" {
		urls = append(urls, u)
	}
	if m := strings.TrimSpace(art.MirrorURL); m != "" && m != strings.TrimSpace(art.URL) {
		urls = append(urls, m)
	}
	if len(urls) == 0 {
		return errors.New("artifact has no download url or mirror_url")
	}

	var lastErr error
	for _, rawURL := range urls {
		if err := validateSourceURL(rawURL); err != nil {
			lastErr = err
			continue
		}
		if err := s.downloadSingleFile(ctx, src, rawURL, dstPath); err != nil {
			lastErr = err
			_ = os.Remove(dstPath)
			continue
		}
		return nil
	}
	return lastErr
}

func (s *Service) downloadSingleFile(ctx context.Context, src contracts.MarketSourceConfig, rawURL, dstPath string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "VerdorDaemon-Market/1")
	if tok := s.bearerTokenForSource(src); tok != "" && sameOriginHost(src.URL, rawURL) {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := s.currentDownloadClient().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &marketHTTPStatusError{StatusCode: resp.StatusCode, URL: rawURL}
	}
	if resp.ContentLength > MaxArtifactDownloadBytes {
		return &marketSizeLimitError{Actual: resp.ContentLength, Limit: MaxArtifactDownloadBytes}
	}

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, privateFilePerm)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()

	written, err := io.Copy(out, io.LimitReader(resp.Body, MaxArtifactDownloadBytes+1))
	if err != nil {
		return err
	}
	if written > MaxArtifactDownloadBytes {
		return &marketSizeLimitError{Actual: written, Limit: MaxArtifactDownloadBytes}
	}
	if err := out.Close(); err != nil {
		return err
	}
	if st, sErr := os.Lstat(dstPath); sErr == nil {
		hardenPrivateFile(dstPath, st)
	}
	return nil
}

func sameOriginHost(sourceURL, targetURL string) bool {
	su, err1 := url.Parse(strings.TrimSpace(sourceURL))
	tu, err2 := url.Parse(strings.TrimSpace(targetURL))
	if err1 != nil || err2 != nil || su == nil || tu == nil {
		return false
	}
	if su.User != nil || tu.User != nil {
		return false
	}
	srcScheme := strings.ToLower(strings.TrimSpace(su.Scheme))
	dstScheme := strings.ToLower(strings.TrimSpace(tu.Scheme))
	if (srcScheme != "http" && srcScheme != "https") || (dstScheme != "http" && dstScheme != "https") {
		return false
	}
	// https 源严禁向 http 目标注入 Authorization 头，阻断明文降级凭据泄漏。
	if srcScheme == "https" && dstScheme != "https" {
		return false
	}
	if strings.TrimSpace(su.Host) == "" || strings.TrimSpace(tu.Host) == "" || su.Hostname() == "" || tu.Hostname() == "" {
		return false
	}
	return strings.EqualFold(su.Host, tu.Host)
}

func hardenRedirectAuthClient(base *http.Client, defaultTimeout time.Duration) *http.Client {
	var cloned http.Client
	if base != nil {
		cloned = *base
	} else {
		cloned = http.Client{Timeout: defaultTimeout}
	}
	origCheck := cloned.CheckRedirect
	cloned.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 0 && req != nil && req.URL != nil {
			prev := via[len(via)-1]
			first := via[0]
			if (prev.URL != nil && !sameOriginHost(prev.URL.String(), req.URL.String())) ||
				(first.URL != nil && !sameOriginHost(first.URL.String(), req.URL.String())) {
				req.Header.Del("Authorization")
			}
		}
		if origCheck != nil {
			return origCheck(req, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
	return &cloned
}

type marketHTTPStatusError struct {
	StatusCode int
	URL        string
}

// Error 实现 [error]，格式化上游市场源的非预期 HTTP 状态码与请求地址。
func (e *marketHTTPStatusError) Error() string {
	return fmt.Sprintf("http %d from %s", e.StatusCode, e.URL)
}

type marketSizeLimitError struct {
	Actual int64
	Limit  int64
}

// Error 实现 [error]，格式化分发产物超出体积上限的诊断描述。
func (e *marketSizeLimitError) Error() string {
	return fmt.Sprintf("artifact size %d exceeds %d bytes limit", e.Actual, e.Limit)
}

var upstreamHTTPCodeRE = regexp.MustCompile(`(?i)\bhttp\s+(\d{3})\b`)

func classifyMarketUpstreamError(ctx context.Context, err error, prefix string) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unavailable && st.Code() != codes.Unknown {
		return rpcerr.ToStatus(ctx, err)
	}
	fallback := strings.TrimSpace(prefix)
	if fallback != "" {
		fallback = fallback + ": " + err.Error()
	} else {
		fallback = err.Error()
	}

	if errors.Is(err, context.Canceled) {
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(context.Canceled, contracts.ReasonCanceled, err, fallback, nil))
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(context.DeadlineExceeded, contracts.ReasonMarketArtifactDownloadTimeout, err, fallback, nil))
	}
	var sizeErr *marketSizeLimitError
	if errors.As(err, &sizeErr) {
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonMarketArtifactTooLarge, err, fallback, nil))
	}

	httpCode := 0
	var httpStatusErr *marketHTTPStatusError
	if errors.As(err, &httpStatusErr) {
		httpCode = httpStatusErr.StatusCode
	} else if m := upstreamHTTPCodeRE.FindStringSubmatch(err.Error()); len(m) == 2 {
		if parsed, convErr := strconv.Atoi(m[1]); convErr == nil {
			httpCode = parsed
		}
	}
	if httpCode > 0 {
		switch {
		case httpCode == http.StatusNotFound || httpCode == http.StatusGone:
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrNotFound, contracts.ReasonMarketArtifactNotFound, err, fallback, nil))
		case httpCode == http.StatusUnauthorized || httpCode == http.StatusForbidden:
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPermissionDenied, contracts.ReasonMarketArtifactAuthFailed, err, fallback, nil))
		case httpCode == http.StatusTooManyRequests:
			return marketRateLimitedStatus(ctx, fallback)
		case httpCode == http.StatusRequestEntityTooLarge:
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonMarketArtifactTooLarge, err, fallback, nil))
		case httpCode == http.StatusRequestTimeout || httpCode == http.StatusGatewayTimeout:
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(context.DeadlineExceeded, contracts.ReasonMarketArtifactDownloadTimeout, err, fallback, nil))
		default:
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonMarketArtifactDownloadFailed, err, fallback, nil))
		}
	}

	lower := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, errListingNotFound) ||
		(strings.Contains(lower, "repository") && strings.Contains(lower, "not found")) ||
		(strings.Contains(lower, "remote branch") && strings.Contains(lower, "not found")) ||
		strings.Contains(lower, "does not exist") ||
		strings.Contains(lower, "returned error: 404") ||
		strings.Contains(lower, "returned error: 410") ||
		strings.Contains(lower, "not found in local marketplace"):
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrNotFound, contracts.ReasonMarketArtifactNotFound, err, fallback, nil))
	case strings.Contains(lower, "authentication failed") ||
		strings.Contains(lower, "could not read username") ||
		strings.Contains(lower, "permission denied (publickey)") ||
		strings.Contains(lower, "access denied") ||
		strings.Contains(lower, "returned error: 401") ||
		strings.Contains(lower, "returned error: 403"):
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPermissionDenied, contracts.ReasonMarketArtifactAuthFailed, err, fallback, nil))
	case strings.Contains(lower, "returned error: 429") ||
		strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "too many requests"):
		return marketRateLimitedStatus(ctx, fallback)
	case strings.Contains(lower, "exceeds") && strings.Contains(lower, "bytes"):
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonMarketArtifactTooLarge, err, fallback, nil))
	default:
		return rpcerr.ToStatus(ctx, contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonMarketArtifactDownloadFailed, err, fallback, nil))
	}
}

func marketRateLimitedStatus(ctx context.Context, fallback string) error {
	st := status.New(codes.ResourceExhausted, fallback)
	if detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: string(contracts.ReasonMarketArtifactRateLimited),
		Domain: contracts.ErrorDomainVerdor,
	}); err == nil {
		return rpcerr.ToStatus(ctx, detailed.Err())
	}
	return rpcerr.ToStatus(ctx, st.Err())
}

// extractZipSafely 将 zipPath 安全解压至 dstDir，严格拦截路径穿越、符号链接条目与超限膨胀。
func extractZipSafely(zipPath, dstDir string) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return fmt.Errorf("open zip archive: %w", err)
	}
	defer func() { _ = zr.Close() }()

	if len(zr.File) > MaxExtractedFiles {
		return fmt.Errorf("zip archive contains %d entries (exceeds limit %d)", len(zr.File), MaxExtractedFiles)
	}

	cleanDst, err := filepath.Abs(dstDir)
	if err != nil {
		return err
	}

	var totalWritten int64
	for _, f := range zr.File {
		// 严格拒绝符号链接或特殊设备条目。
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return fmt.Errorf("zip entry %q is a symlink (symlinks forbidden)", f.Name)
		}
		if mode&(os.ModeDevice|os.ModeCharDevice|os.ModeNamedPipe|os.ModeSocket) != 0 {
			return fmt.Errorf("zip entry %q has forbidden special file mode", f.Name)
		}

		safeRel, pErr := validateZipEntryPath(f.Name)
		if pErr != nil {
			return pErr
		}
		if safeRel == "" {
			continue
		}

		targetPath := filepath.Join(cleanDst, filepath.FromSlash(safeRel))
		relCheck, relErr := filepath.Rel(cleanDst, targetPath)
		if relErr != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) || filepath.IsAbs(relCheck) {
			return fmt.Errorf("zip entry %q escapes staging directory", f.Name)
		}

		if f.FileInfo().IsDir() {
			if err := ensurePrivateRealDir(targetPath); err != nil {
				return err
			}
			continue
		}

		if err := ensurePrivateRealDir(filepath.Dir(targetPath)); err != nil {
			return err
		}
		// 再次确保目标路径不存在已有软链。
		if st, sErr := os.Lstat(targetPath); sErr == nil && isSymlinkOrReparsePoint(targetPath, st) {
			return fmt.Errorf("target path %q is a symlink", targetPath)
		}

		rc, oErr := f.Open()
		if oErr != nil {
			return fmt.Errorf("open zip entry %q: %w", f.Name, oErr)
		}

		perm := privateFilePerm
		if mode.Perm()&0o100 != 0 {
			perm = privateExecPerm
		}
		outFile, cErr := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if cErr != nil {
			_ = rc.Close()
			return fmt.Errorf("create extracted file %q: %w", safeRel, cErr)
		}

		remaining := MaxExtractedTotalBytes - totalWritten
		n, copyErr := io.Copy(outFile, io.LimitReader(rc, remaining+1))
		closeOutErr := outFile.Close()
		_ = rc.Close()
		if copyErr != nil {
			return fmt.Errorf("extract zip entry %q: %w", f.Name, copyErr)
		}
		if closeOutErr != nil {
			return fmt.Errorf("close extracted file %q: %w", safeRel, closeOutErr)
		}
		totalWritten += n
		if totalWritten > MaxExtractedTotalBytes {
			return &marketSizeLimitError{Actual: totalWritten, Limit: MaxExtractedTotalBytes}
		}
		if st, sErr := os.Lstat(targetPath); sErr == nil {
			hardenPrivateFile(targetPath, st)
		}
	}
	return nil
}

func validateZipEntryPath(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	// 同时拦截正反斜杠穿越、绝对路径与 Windows 盘符前缀。
	if strings.ContainsRune(raw, '\x00') {
		return "", fmt.Errorf("zip entry %q contains NUL byte", raw)
	}
	slash := strings.ReplaceAll(raw, "\\", "/")
	if strings.HasPrefix(slash, "/") {
		return "", fmt.Errorf("zip entry %q uses absolute path (forbidden)", raw)
	}
	if len(slash) >= 2 && slash[1] == ':' {
		return "", fmt.Errorf("zip entry %q uses drive-letter prefix (forbidden)", raw)
	}
	for _, seg := range strings.Split(slash, "/") {
		if seg == ".." {
			return "", fmt.Errorf("zip entry %q contains path traversal '..' (forbidden)", raw)
		}
	}
	cleaned := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(slash)), "./")
	if cleaned == "." {
		return "", nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("zip entry %q escapes extraction root", raw)
	}
	return cleaned, nil
}

func normalizeSkillZipLayout(stagingDir, pluginID string) error {
	rootSkill := filepath.Join(stagingDir, "SKILL.md")
	st, err := os.Lstat(rootSkill)
	if err != nil || !st.Mode().IsRegular() {
		return nil
	}
	// 若 zip 根目录直接放置 SKILL.md（无 manifest.json），将其连同 references/assets/scripts 规范归入 skills/<pluginID>/。
	if _, mErr := os.Lstat(filepath.Join(stagingDir, "manifest.json")); mErr == nil {
		return nil
	}
	entries, err := os.ReadDir(stagingDir)
	if err != nil {
		return err
	}
	skillTargetDir := filepath.Join(stagingDir, "skills", pluginID)
	if err := ensurePrivateRealDir(skillTargetDir); err != nil {
		return err
	}
	for _, ent := range entries {
		name := ent.Name()
		if name == "skills" || strings.HasPrefix(name, ".") {
			continue
		}
		if err := os.Rename(filepath.Join(stagingDir, name), filepath.Join(skillTargetDir, name)); err != nil {
			return err
		}
	}
	return nil
}

func hasScriptsDirectory(root string) bool {
	found := false
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || found {
			return nil
		}
		if d.IsDir() && strings.EqualFold(d.Name(), "scripts") {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

type generatedManifestJSON struct {
	SchemaVersion int                      `json:"schemaVersion"`
	ID            string                   `json:"id"`
	DisplayName   string                   `json:"displayName"`
	Version       string                   `json:"version"`
	Description   string                   `json:"description,omitempty"`
	Icon          string                   `json:"icon,omitempty"`
	Runtime       generatedRuntimeJSON     `json:"runtime"`
	SkillDirs     []string                 `json:"skillDirs,omitempty"`
	McpServers    []generatedMcpServerJSON `json:"mcpServers,omitempty"`
	Abilities     map[string][]string      `json:"abilities"`
	Permissions   []string                 `json:"permissions,omitempty"`
}

type generatedRuntimeJSON struct {
	Kind string `json:"kind"`
}

type generatedMcpServerJSON struct {
	ID                string            `json:"id"`
	Name              string            `json:"name"`
	Transport         string            `json:"transport"`
	Command           string            `json:"command,omitempty"`
	Args              []string          `json:"args,omitempty"`
	Cwd               string            `json:"cwd,omitempty"`
	URL               string            `json:"url,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
	Env               map[string]string `json:"env,omitempty"`
	StartupTimeoutSec int               `json:"startupTimeoutSec,omitempty"`
	ToolTimeoutSec    int               `json:"toolTimeoutSec,omitempty"`
}

func ensureStagedManifest(
	stagingDir string,
	pluginID string,
	finalTargetDir string,
	format string,
	res *resolvedInspection,
	mergedEnv map[string]string,
) error {
	manifestPath := filepath.Join(stagingDir, "manifest.json")
	if st, err := os.Lstat(manifestPath); err == nil {
		if isSymlinkOrReparsePoint(manifestPath, st) || !st.Mode().IsRegular() {
			return errors.New("manifest.json in package must be a regular file")
		}
		raw, rErr := os.ReadFile(manifestPath)
		if rErr != nil {
			return rErr
		}
		var doc map[string]any
		if uErr := json.Unmarshal(raw, &doc); uErr != nil {
			return fmt.Errorf("parse package manifest.json: %w", uErr)
		}
		// 若是合法 Verdor manifest（schemaVersion == 1），仅按需同步冲突消解后的 pluginID。
		if sv, ok := doc["schemaVersion"].(float64); ok && int(sv) == 1 {
			if curID, _ := doc["id"].(string); curID != pluginID {
				doc["id"] = pluginID
				updated, mErr := json.MarshalIndent(doc, "", "  ")
				if mErr != nil {
					return mErr
				}
				updated = append(updated, '\n')
				return writePrivateFileAtomic(stagingDir, "manifest.json", updated)
			}
			return nil
		}
	}

	// 包内无标准 Verdor manifest.json（如 skill_zip、remote_mcp、npm_pkg/pypi_pkg/oci_pkg、非 Verdor .mcpb）：自动生成标准 runtime.kind="assets" 清单。
	var skillDirs []string
	if st, err := os.Lstat(filepath.Join(stagingDir, "skills")); err == nil && st.IsDir() {
		skillDirs = append(skillDirs, "skills")
	}

	mcpConfigs, derivedPerms := buildStagedMcpServers(pluginID, finalTargetDir, format, res, mergedEnv)
	perms := append([]string(nil), res.listing.Permissions...)
	for _, p := range derivedPerms {
		if !slices.Contains(perms, p) {
			perms = append(perms, p)
		}
	}

	abilities := map[string][]string{}
	if res.listing.Abilities != nil {
		if len(res.listing.Abilities.Provides) > 0 {
			abilities["provides"] = append([]string(nil), res.listing.Abilities.Provides...)
		}
		if len(res.listing.Abilities.Uses) > 0 {
			abilities["uses"] = append([]string(nil), res.listing.Abilities.Uses...)
		}
	}

	m := generatedManifestJSON{
		SchemaVersion: 1,
		ID:            pluginID,
		DisplayName:   utility.FirstNonBlank(res.listing.DisplayName, pluginID),
		Version:       utility.FirstNonBlank(res.version.Version, "0.1.0"),
		Description:   res.listing.Summary,
		Runtime:       generatedRuntimeJSON{Kind: "assets"},
		SkillDirs:     skillDirs,
		McpServers:    mcpConfigs,
		Abilities:     abilities,
		Permissions:   perms,
	}
	payload, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal generated manifest.json: %w", err)
	}
	payload = append(payload, '\n')
	return writePrivateFileAtomic(stagingDir, "manifest.json", payload)
}

func buildStagedMcpServers(
	pluginID string,
	finalTargetDir string,
	format string,
	res *resolvedInspection,
	mergedEnv map[string]string,
) ([]generatedMcpServerJSON, []string) {
	var out []generatedMcpServerJSON
	var perms []string

	replaceToSecretPlaceholder := func(val string) string {
		s := strings.ReplaceAll(val, "${VERDOR_PLUGIN_ROOT}", finalTargetDir)
		return envPlaceholderRegex.ReplaceAllStringFunc(s, func(match string) string {
			sub := envPlaceholderRegex.FindStringSubmatch(match)
			if len(sub) < 2 {
				return match
			}
			varName := sub[1]
			defVal := ""
			if len(sub) >= 3 {
				defVal = sub[2]
			}
			if _, ok := mergedEnv[varName]; ok || defVal == "" {
				return "${SECRET:" + varName + "}"
			}
			return defVal
		})
	}

	if len(res.listing.McpServers) > 0 {
		for idx, srv := range res.listing.McpServers {
			srvID := sanitizeIdentifier(utility.FirstNonBlank(srv.ID, srv.Name, fmt.Sprintf("%s-%d", pluginID, idx+1)))
			srvID = strings.ReplaceAll(srvID, "__", "-")
			tr := strings.ToLower(strings.TrimSpace(srv.Transport))
			if tr == "" {
				if strings.TrimSpace(srv.Command) != "" {
					tr = "stdio"
				} else {
					tr = "http"
				}
			}
			entry := generatedMcpServerJSON{
				ID:                srvID,
				Name:              utility.FirstNonBlank(srv.Name, srvID),
				Transport:         tr,
				Command:           strings.ReplaceAll(srv.Command, "${VERDOR_PLUGIN_ROOT}", finalTargetDir),
				URL:               replaceToSecretPlaceholder(srv.URL),
				Cwd:               strings.ReplaceAll(srv.Cwd, "${VERDOR_PLUGIN_ROOT}", finalTargetDir),
				StartupTimeoutSec: srv.StartupTimeoutSec,
				ToolTimeoutSec:    srv.ToolTimeoutSec,
			}
			for _, a := range srv.Args {
				entry.Args = append(entry.Args, replaceToSecretPlaceholder(a))
			}
			if len(srv.Headers) > 0 {
				entry.Headers = make(map[string]string, len(srv.Headers))
				for k, v := range srv.Headers {
					entry.Headers[k] = replaceToSecretPlaceholder(v)
				}
			}
			if len(srv.Env) > 0 {
				entry.Env = make(map[string]string, len(srv.Env))
				for k, v := range srv.Env {
					entry.Env[k] = replaceToSecretPlaceholder(v)
				}
			}
			out = append(out, entry)
			if tr == "stdio" {
				perms = append(perms, "mcp:stdio:"+srvID)
			} else {
				perms = append(perms, "mcp:remote:"+srvID)
			}
		}
		return out, perms
	}

	// 若未内联 mcpServers，则按包格式自动合成标准受管 MCP 声明。
	srvID := strings.ReplaceAll(sanitizeIdentifier(pluginID), "__", "-")
	pkgRef := utility.FirstNonBlank(res.artifact.PackageRef, res.artifact.URL)

	switch format {
	case "remote_mcp":
		tr := "http"
		if strings.HasSuffix(strings.ToLower(pkgRef), "/sse") {
			tr = "sse"
		}
		out = append(out, generatedMcpServerJSON{
			ID:        srvID,
			Name:      utility.FirstNonBlank(res.listing.DisplayName, pluginID),
			Transport: tr,
			URL:       pkgRef,
		})
		perms = append(perms, "mcp:remote:"+srvID)
	case "npm_pkg":
		out = append(out, generatedMcpServerJSON{
			ID:        srvID,
			Name:      utility.FirstNonBlank(res.listing.DisplayName, pluginID),
			Transport: "stdio",
			Command:   "npx",
			Args:      []string{"-y", pkgRef},
			Env:       buildSecretEnvMap(res.listing.EnvRequirements, mergedEnv),
		})
		perms = append(perms, "mcp:stdio:"+srvID)
	case "pypi_pkg":
		out = append(out, generatedMcpServerJSON{
			ID:        srvID,
			Name:      utility.FirstNonBlank(res.listing.DisplayName, pluginID),
			Transport: "stdio",
			Command:   "uvx",
			Args:      []string{pkgRef},
			Env:       buildSecretEnvMap(res.listing.EnvRequirements, mergedEnv),
		})
		perms = append(perms, "mcp:stdio:"+srvID)
	case "oci_pkg":
		out = append(out, generatedMcpServerJSON{
			ID:        srvID,
			Name:      utility.FirstNonBlank(res.listing.DisplayName, pluginID),
			Transport: "stdio",
			Command:   "docker",
			Args:      []string{"run", "-i", "--rm", pkgRef},
			Env:       buildSecretEnvMap(res.listing.EnvRequirements, mergedEnv),
		})
		perms = append(perms, "mcp:stdio:"+srvID)
	}
	return out, perms
}

func buildSecretEnvMap(reqs []EnvRequirementWire, mergedEnv map[string]string) map[string]string {
	env := make(map[string]string)
	for _, r := range reqs {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			continue
		}
		if _, ok := mergedEnv[name]; ok || r.Required {
			env[name] = "${SECRET:" + name + "}"
		}
	}
	if len(env) == 0 {
		return nil
	}
	return env
}

func inferDefaultFormat(kind string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "skill":
		return "skill_zip"
	case "mcp_server":
		return "remote_mcp"
	default:
		return "vpkg_zip"
	}
}
