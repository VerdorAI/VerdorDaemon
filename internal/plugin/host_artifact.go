package plugin

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	artifactUploadOwnerTTL = 30 * time.Minute
	pluginUploadedBlobTTL  = 30 * time.Minute
)

type artifactUploadOwnerRecord struct {
	pluginID  string
	updatedAt time.Time
}

// rejectArtifactInDraftScope 在显式携带草稿项目挂载的欢迎态返回 FAILED_PRECONDITION；
// 无挂载空草稿或未绑定独立产物查看器则由后续 requireArtifact(Read)Scope 返回 SCOPE_MISMATCH 严格拦截。
func rejectArtifactInDraftScope(auth *PluginSessionAuth) error {
	if auth != nil && auth.Scope.IsDraftScope && len(auth.Scope.DraftMounts) > 0 {
		return rejectIfDraftScope(auth)
	}
	return nil
}

// ==============================
// 导出 host.artifact@v1 全 Unary 作用域回调处理器（design/0071 · spec/0005 §4.3）
// ==============================

// 安全不变量：
//   1. gRPC 子进程、WASM 线性内存桥与进程内内置插件（inProcessHostCallbackClient）100% 复用同一套 *ForAuth 逻辑；
//   2. 全部 10 个 RPC 保持严格 Unary（单片读写 ≤ 1 MiB），永久不暴露 EraseArtifact 不可逆硬抹除；
//   3. 严格执行 Default-Deny 敏感权限（artifact:read / artifact:write / artifact:comment）与 grant_revision 实时撤权；
//   4. 严格执行 InvocationScope 隔离（空作用域、跨项目、跨会话或跨产物哈希撞库一律返回 SCOPE_MISMATCH）；
//   5. 关联工作区文件的产物禁止通过 UpdatePluginArtifact 静默写回真实工作区，必须走宿主两阶段审批屏障。

// ListScopedArtifacts 校验 gRPC 入站令牌后委托 [HostCallbackHub.ListScopedArtifactsForAuth]。
func (h *HostCallbackHub) ListScopedArtifacts(ctx context.Context, req *pluginv1.ListScopedArtifactsRequest) (*pluginv1.ListScopedArtifactsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListScopedArtifactsForAuth(ctx, auth, req)
}

// ListScopedArtifactsForAuth 列举当前授权作用域（ProjectID / BoundSessionID）内的未删除产物摘要列表。
func (h *HostCallbackHub) ListScopedArtifactsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedArtifactsRequest) (*pluginv1.ListScopedArtifactsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:read permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, err := requireArtifactScope(auth)
	if err != nil {
		return nil, err
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	coreReq := &corev1.ListArtifactsRequest{
		TypeName:       strings.TrimSpace(req.GetTypeName()),
		IncludeDeleted: false,
		OnlyDeleted:    false,
		PageSize:       clampLimit(req.GetPageSize(), 30, 100),
		Cursor:         strings.TrimSpace(req.GetCursor()),
	}
	if scopeProj != "" {
		coreReq.ProjectId = scopeProj
	} else {
		coreReq.SessionId = scopeSess
	}

	resp, err := facade.ListArtifacts(ctx, coreReq)
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}

	out := make([]*pluginv1.PluginArtifactSummary, 0, len(resp.GetArtifacts()))
	for _, item := range resp.GetArtifacts() {
		if item == nil || item.GetDeletedUnixMs() > 0 {
			continue
		}
		if !artifactMatchesScope(item, scopeProj, scopeSess) {
			// 单仓会话按 session_id 列举时，仓储已通过 artifact_session_links 返回分叉继承的同仓无项目产物。
			if !(scopeProj == "" && scopeSess != "" && strings.TrimSpace(item.GetProjectId()) == "") {
				continue
			}
		}
		out = append(out, coreArtifactSummaryToPlugin(item))
	}
	return &pluginv1.ListScopedArtifactsResponse{
		Artifacts:  out,
		NextCursor: resp.GetNextCursor(),
	}, nil
}

// GetScopedArtifact 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetScopedArtifactForAuth]。
func (h *HostCallbackHub) GetScopedArtifact(ctx context.Context, req *pluginv1.GetScopedArtifactRequest) (*pluginv1.GetScopedArtifactResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetScopedArtifactForAuth(ctx, auth, req)
}

// GetScopedArtifactForAuth 核验目标产物属于当前授权作用域后返回摘要、最新版本元数据与文件清单。
func (h *HostCallbackHub) GetScopedArtifactForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetScopedArtifactRequest) (*pluginv1.GetScopedArtifactResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:read permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, targetArtID, err := requireArtifactReadScope(auth)
	if err != nil {
		return nil, err
	}
	artifactID := strings.TrimSpace(req.GetArtifactId())
	if artifactID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "artifact_id is required")
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	artResp, err := h.requireScopedArtifact(ctx, facade, artifactID, scopeProj, scopeSess, targetArtID)
	if err != nil {
		return nil, err
	}
	return &pluginv1.GetScopedArtifactResponse{
		Artifact:    coreArtifactSummaryToPlugin(artResp.GetArtifact()),
		HeadVersion: coreArtifactVersionToPlugin(artResp.GetHeadVersionMeta()),
		HeadFiles:   coreArtifactFilesToPlugin(artResp.GetHeadFiles()),
	}, nil
}

// GetScopedArtifactVersion 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetScopedArtifactVersionForAuth]。
func (h *HostCallbackHub) GetScopedArtifactVersion(ctx context.Context, req *pluginv1.GetScopedArtifactVersionRequest) (*pluginv1.GetScopedArtifactVersionResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetScopedArtifactVersionForAuth(ctx, auth, req)
}

// GetScopedArtifactVersionForAuth 核验目标产物归属当前授权作用域后返回指定版本的元数据与文件清单。
func (h *HostCallbackHub) GetScopedArtifactVersionForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetScopedArtifactVersionRequest) (*pluginv1.GetScopedArtifactVersionResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:read permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, targetArtID, err := requireArtifactReadScope(auth)
	if err != nil {
		return nil, err
	}
	artifactID := strings.TrimSpace(req.GetArtifactId())
	if artifactID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "artifact_id is required")
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}
	if _, err := h.requireScopedArtifact(ctx, facade, artifactID, scopeProj, scopeSess, targetArtID); err != nil {
		return nil, err
	}

	verResp, err := facade.GetArtifactVersion(ctx, &corev1.GetArtifactVersionRequest{
		ArtifactId: artifactID,
		Version:    req.GetVersion(),
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	return &pluginv1.GetScopedArtifactVersionResponse{
		VersionMeta: coreArtifactVersionToPlugin(verResp.GetVersionMeta()),
		Files:       coreArtifactFilesToPlugin(verResp.GetFiles()),
	}, nil
}

// ReadArtifactBlobChunk 校验 gRPC 入站令牌后委托 [HostCallbackHub.ReadArtifactBlobChunkForAuth]。
func (h *HostCallbackHub) ReadArtifactBlobChunk(ctx context.Context, req *pluginv1.ReadArtifactBlobChunkRequest) (*pluginv1.ReadArtifactBlobChunkResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ReadArtifactBlobChunkForAuth(ctx, auth, req)
}

// ReadArtifactBlobChunkForAuth 以全 Unary 分页方式读取指定产物的 CAS Blob 字节片（单片 ≤ 1 MiB）。
//
// 读取前必须完成两层防越权核验：
//  1. artifact_id 必须归属当前 InvocationScope；
//  2. 请求的 blob_sha256 必须真实隶属于该 artifact_id 的某一版本文件清单，彻底封堵跨产物凭哈希撞库读取。
func (h *HostCallbackHub) ReadArtifactBlobChunkForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadArtifactBlobChunkRequest) (*pluginv1.ReadArtifactBlobChunkResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:read permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, targetArtID, err := requireArtifactReadScope(auth)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "read artifact blob chunk request is required")
	}
	artifactID := strings.TrimSpace(req.GetArtifactId())
	blobSHA := strings.ToLower(strings.TrimSpace(req.GetBlobSha256()))
	if artifactID == "" || blobSHA == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "artifact_id and blob_sha256 are required")
	}
	maxBytes := int(req.GetMaxBytes())
	if maxBytes == 0 {
		maxBytes = contracts.ArtifactDefaultPullChunkBytes
	}
	if maxBytes > contracts.ArtifactMaxUploadChunkBytes {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("max_bytes %d exceeds maximum allowed chunk size of %d bytes", maxBytes, contracts.ArtifactMaxUploadChunkBytes))
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	artResp, err := h.requireScopedArtifact(ctx, facade, artifactID, scopeProj, scopeSess, targetArtID)
	if err != nil {
		return nil, err
	}
	owned, err := artifactOwnsBlobSHA(ctx, facade, artifactID, artResp, blobSHA)
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	if !owned {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			fmt.Sprintf("blob %q does not belong to authorized artifact %q", blobSHA, artifactID))
	}

	chunk, totalBytes, eof, err := facade.ReadArtifactBlobSlice(ctx, blobSHA, req.GetOffset(), maxBytes)
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	if len(chunk) > maxBytes {
		chunk = chunk[:maxBytes]
		eof = false
	}
	return &pluginv1.ReadArtifactBlobChunkResponse{
		BlobSha256: blobSHA,
		Offset:     req.GetOffset(),
		TotalBytes: totalBytes,
		Chunk:      chunk,
		Eof:        eof,
	}, nil
}

// UploadPluginArtifactBlobChunk 校验 gRPC 入站令牌后委托 [HostCallbackHub.UploadPluginArtifactBlobChunkForAuth]。
func (h *HostCallbackHub) UploadPluginArtifactBlobChunk(ctx context.Context, req *pluginv1.UploadPluginArtifactBlobChunkRequest) (*pluginv1.UploadPluginArtifactBlobChunkResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.UploadPluginArtifactBlobChunkForAuth(ctx, auth, req)
}

// UploadPluginArtifactBlobChunkForAuth 以全 Unary 幂等分片方式向 CAS 上传大对象字节片（单片 ≤ 1 MiB）。
func (h *HostCallbackHub) UploadPluginArtifactBlobChunkForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UploadPluginArtifactBlobChunkRequest) (*pluginv1.UploadPluginArtifactBlobChunkResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:write") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:write permission (host.artifact@v1)", auth.PluginID))
	}
	if _, _, _, err := requireArtifactReadScope(auth); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "upload blob chunk request is required")
	}
	if len(req.GetChunk()) > contracts.ArtifactMaxUploadChunkBytes {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("upload chunk size %d exceeds maximum allowed %d bytes", len(req.GetChunk()), contracts.ArtifactMaxUploadChunkBytes))
	}
	if req.GetTotalBytes() > uint64(contracts.ArtifactDiskFileMaxBytes) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("declared total_bytes %d exceeds maximum allowed %d bytes", req.GetTotalBytes(), contracts.ArtifactDiskFileMaxBytes))
	}
	uploadID := strings.TrimSpace(req.GetUploadId())
	if uploadID != "" {
		if err := h.checkArtifactUploadOwner(auth.PluginID, uploadID); err != nil {
			return nil, err
		}
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	resp, err := facade.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		UploadId:       uploadID,
		Offset:         req.GetOffset(),
		Chunk:          req.GetChunk(),
		TotalBytes:     req.GetTotalBytes(),
		ExpectedSha256: strings.TrimSpace(req.GetExpectedSha256()),
		IsFinal:        req.GetIsFinal(),
	})
	if err != nil {
		if uploadID != "" {
			h.clearArtifactUploadOwner(uploadID)
		}
		return nil, mapArtifactDomainErr(err)
	}
	if uid := strings.TrimSpace(resp.GetUploadId()); uid != "" {
		if resp.GetFinalized() {
			h.clearArtifactUploadOwner(uid)
		} else {
			h.recordArtifactUploadOwner(uid, auth.PluginID)
		}
	}
	if resp.GetFinalized() {
		if sha := strings.TrimSpace(resp.GetBlobSha256()); sha != "" {
			h.recordPluginUploadedBlob(auth.PluginID, sha)
		}
	}
	return &pluginv1.UploadPluginArtifactBlobChunkResponse{
		UploadId:      resp.GetUploadId(),
		ReceivedBytes: resp.GetReceivedBytes(),
		Finalized:     resp.GetFinalized(),
		BlobSha256:    resp.GetBlobSha256(),
		SizeBytes:     resp.GetSizeBytes(),
	}, nil
}

// CreatePluginArtifact 校验 gRPC 入站令牌后委托 [HostCallbackHub.CreatePluginArtifactForAuth]。
func (h *HostCallbackHub) CreatePluginArtifact(ctx context.Context, req *pluginv1.CreatePluginArtifactRequest) (*pluginv1.CreatePluginArtifactResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.CreatePluginArtifactForAuth(ctx, auth, req)
}

// CreatePluginArtifactForAuth 在当前授权作用域内创建纯 CAS 产物（禁止携带工作区路径或绑定真实工作区写回）。
func (h *HostCallbackHub) CreatePluginArtifactForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CreatePluginArtifactRequest) (*pluginv1.CreatePluginArtifactResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:write") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:write permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, err := requireArtifactScope(auth)
	if err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetTitle()) == "" || strings.TrimSpace(req.GetTypeName()) == "" || len(req.GetFiles()) == 0 {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "title, type_name, and at least one file are required")
	}
	coreFiles, err := pluginArtifactFileInputsToCore(req.GetFiles())
	if err != nil {
		return nil, err
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	// P0-1 防跨项目 CAS 存在性探测与明文窃取：每个非空 blob_sha256 必须由该插件上传或已被授权作用域内产物引用。
	targetArtID := strings.TrimSpace(auth.Scope.TargetArtifactID)
	for _, cf := range coreFiles {
		if sha := strings.TrimSpace(cf.GetBlobSha256()); sha != "" {
			if err := h.verifyPluginBlobAccess(ctx, facade, auth.PluginID, scopeProj, scopeSess, targetArtID, nil, sha); err != nil {
				return nil, err
			}
		}
	}

	resp, err := facade.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: scopeProj,
		SessionId: scopeSess,
		Title:     strings.TrimSpace(req.GetTitle()),
		TypeName:  strings.TrimSpace(req.GetTypeName()),
		Note:      req.GetNote(),
		Files:     coreFiles,
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	return &pluginv1.CreatePluginArtifactResponse{
		Artifact:    coreArtifactSummaryToPlugin(resp.GetArtifact()),
		VersionMeta: coreArtifactVersionToPlugin(resp.GetVersionMeta()),
	}, nil
}

// UpdatePluginArtifact 校验 gRPC 入站令牌后委托 [HostCallbackHub.UpdatePluginArtifactForAuth]。
func (h *HostCallbackHub) UpdatePluginArtifact(ctx context.Context, req *pluginv1.UpdatePluginArtifactRequest) (*pluginv1.UpdatePluginArtifactResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.UpdatePluginArtifactForAuth(ctx, auth, req)
}

// UpdatePluginArtifactForAuth 在授权作用域内通过 base_version 乐观锁追加纯 CAS 不可变新版本。
//
// 若目标产物关联了真实工作区文件（linked_mount_id / linked_relative_path 非空），
// 拒绝经由本接口绕过审批静默写回，返回 PLUGIN_ERROR_CODE_APPROVAL_REQUIRED 引导走 host.workspace@v1 两阶段审批。
func (h *HostCallbackHub) UpdatePluginArtifactForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UpdatePluginArtifactRequest) (*pluginv1.UpdatePluginArtifactResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:write") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:write permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, err := requireArtifactScope(auth)
	if err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "artifact_id is required")
	}
	if req.GetBaseVersion() == 0 {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "base_version is required for optimistic locking")
	}
	coreFiles, err := pluginArtifactFileInputsToCore(req.GetFiles())
	if err != nil {
		return nil, err
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	artifactID := strings.TrimSpace(req.GetArtifactId())
	artResp, err := h.requireScopedArtifact(ctx, facade, artifactID, scopeProj, scopeSess, "")
	if err != nil {
		return nil, err
	}
	// spec/0005 §4.3 & §6.3：关联工作区文件的写回必须经过宿主独立两阶段审批屏障，禁止由插件直写绕过。
	if strings.TrimSpace(artResp.GetArtifact().GetLinkedMountId()) != "" || strings.TrimSpace(artResp.GetArtifact().GetLinkedRelativePath()) != "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED,
			"updating a workspace-linked artifact requires host two-phase workspace approval via host.workspace@v1")
	}

	// P0-1 防跨项目 CAS 存在性探测与明文窃取：每个非空 blob_sha256 必须由该插件上传或已被授权作用域内产物引用。
	for _, cf := range coreFiles {
		if sha := strings.TrimSpace(cf.GetBlobSha256()); sha != "" {
			if err := h.verifyPluginBlobAccess(ctx, facade, auth.PluginID, scopeProj, scopeSess, artifactID, artResp, sha); err != nil {
				return nil, err
			}
		}
	}

	resp, err := facade.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:      artifactID,
		BaseVersion:     req.GetBaseVersion(),
		SessionId:       scopeSess,
		Title:           req.GetTitle(),
		Note:            req.GetNote(),
		ReplaceAllFiles: req.GetReplaceAllFiles(),
		Files:           coreFiles,
		DeletePaths:     append([]string(nil), req.GetDeletePaths()...),
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	return &pluginv1.UpdatePluginArtifactResponse{
		Artifact:      coreArtifactSummaryToPlugin(resp.GetArtifact()),
		VersionMeta:   coreArtifactVersionToPlugin(resp.GetVersionMeta()),
		Conflict:      resp.GetConflict(),
		LatestVersion: resp.GetLatestVersion(),
		ChangedPaths:  append([]string(nil), resp.GetChangedPaths()...),
	}, nil
}

// ListScopedComments 校验 gRPC 入站令牌后委托 [HostCallbackHub.ListScopedCommentsForAuth]。
func (h *HostCallbackHub) ListScopedComments(ctx context.Context, req *pluginv1.ListScopedCommentsRequest) (*pluginv1.ListScopedCommentsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListScopedCommentsForAuth(ctx, auth, req)
}

// ListScopedCommentsForAuth 读取授权作用域内指定产物的统一评论线程（允许 artifact:read 或 artifact:comment 权限）。
func (h *HostCallbackHub) ListScopedCommentsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedCommentsRequest) (*pluginv1.ListScopedCommentsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:read") &&
		!auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:comment") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:read or artifact:comment permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, targetArtID, err := requireArtifactReadScope(auth)
	if err != nil {
		return nil, err
	}
	artifactID := strings.TrimSpace(req.GetArtifactId())
	if artifactID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "artifact_id is required")
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}
	if _, err := h.requireScopedArtifact(ctx, facade, artifactID, scopeProj, scopeSess, targetArtID); err != nil {
		return nil, err
	}

	resp, err := facade.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:        artifactID,
		IncludeResolved: req.GetIncludeResolved(),
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	out := make([]*pluginv1.PluginCommentThread, 0, len(resp.GetThreads()))
	for _, t := range resp.GetThreads() {
		if t == nil {
			continue
		}
		if t.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT || t.GetTargetId() != artifactID {
			continue
		}
		out = append(out, coreCommentThreadToPlugin(t))
	}
	return &pluginv1.ListScopedCommentsResponse{Threads: out}, nil
}

// ReplyScopedComment 校验 gRPC 入站令牌后委托 [HostCallbackHub.ReplyScopedCommentForAuth]。
func (h *HostCallbackHub) ReplyScopedComment(ctx context.Context, req *pluginv1.ReplyScopedCommentRequest) (*pluginv1.ReplyScopedCommentResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ReplyScopedCommentForAuth(ctx, auth, req)
}

// ReplyScopedCommentForAuth 在核验评论线程隶属于当前授权作用域产物后追加智能体回复。
func (h *HostCallbackHub) ReplyScopedCommentForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReplyScopedCommentRequest) (*pluginv1.ReplyScopedCommentResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:comment") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:comment permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, err := requireArtifactScope(auth)
	if err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetThreadId()) == "" || strings.TrimSpace(req.GetBody()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "thread_id and body are required")
	}
	body := strings.TrimSpace(req.GetBody())
	if len([]rune(body)) > contracts.ArtifactMaxCommentBodyChars {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("comment body exceeds maximum length of %d characters", contracts.ArtifactMaxCommentBodyChars))
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	threadID := strings.TrimSpace(req.GetThreadId())
	if err := h.requireScopedCommentThread(ctx, facade, threadID, scopeProj, scopeSess); err != nil {
		return nil, err
	}
	resp, err := facade.ReplyCommentThread(ctx, &corev1.ReplyCommentThreadRequest{
		ThreadId:        threadID,
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_AGENT,
		AuthorSessionId: scopeSess,
		Body:            body,
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	return &pluginv1.ReplyScopedCommentResponse{
		Thread: coreCommentThreadToPlugin(resp.GetThread()),
	}, nil
}

// ResolveScopedComment 校验 gRPC 入站令牌后委托 [HostCallbackHub.ResolveScopedCommentForAuth]。
func (h *HostCallbackHub) ResolveScopedComment(ctx context.Context, req *pluginv1.ResolveScopedCommentRequest) (*pluginv1.ResolveScopedCommentResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ResolveScopedCommentForAuth(ctx, auth, req)
}

// ResolveScopedCommentForAuth 在核验评论线程隶属于当前授权作用域产物后切换其已解决状态。
func (h *HostCallbackHub) ResolveScopedCommentForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ResolveScopedCommentRequest) (*pluginv1.ResolveScopedCommentResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectArtifactInDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostArtifact, "artifact:comment") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks artifact:comment permission (host.artifact@v1)", auth.PluginID))
	}
	scopeProj, scopeSess, err := requireArtifactScope(auth)
	if err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetThreadId()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "thread_id is required")
	}
	facade := h.domainProviders().Artifacts
	if facade == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "artifact service unavailable")
	}

	threadID := strings.TrimSpace(req.GetThreadId())
	if err := h.requireScopedCommentThread(ctx, facade, threadID, scopeProj, scopeSess); err != nil {
		return nil, err
	}
	resp, err := facade.SetCommentThreadResolved(ctx, &corev1.SetCommentThreadResolvedRequest{
		ThreadId: threadID,
		Resolved: req.GetResolved(),
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	return &pluginv1.ResolveScopedCommentResponse{
		Thread: coreCommentThreadToPlugin(resp.GetThread()),
	}, nil
}

// ==============================
// 私有作用域核验、防跨产物哈希探测与类型转换辅助
// ==============================

func requireArtifactScope(auth *PluginSessionAuth) (projectID, sessionID string, err error) {
	if auth == nil {
		return "", "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "artifact invocation scope is missing")
	}
	projectID = strings.TrimSpace(auth.Scope.ProjectID)
	sessionID = strings.TrimSpace(auth.Scope.BoundSessionID)
	if projectID == "" && sessionID == "" {
		return "", "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "artifact host callback requires a bound project_id or session_id scope")
	}
	return projectID, sessionID, nil
}

// requireArtifactReadScope 允许带 ProjectID、BoundSessionID 或单产物视图/回调绑定的 TargetArtifactID 作用域。
func requireArtifactReadScope(auth *PluginSessionAuth) (projectID, sessionID, targetArtifactID string, err error) {
	if auth == nil {
		return "", "", "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "artifact invocation scope is missing")
	}
	projectID = strings.TrimSpace(auth.Scope.ProjectID)
	sessionID = strings.TrimSpace(auth.Scope.BoundSessionID)
	targetArtifactID = strings.TrimSpace(auth.Scope.TargetArtifactID)
	if projectID == "" && sessionID == "" && targetArtifactID == "" {
		return "", "", "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "artifact host callback requires a bound project_id, session_id, or target_artifact_id scope")
	}
	return projectID, sessionID, targetArtifactID, nil
}

func artifactMatchesScope(art *corev1.ArtifactSummary, scopeProj, scopeSess string) bool {
	if art == nil || (scopeProj == "" && scopeSess == "") {
		return false
	}
	artProj := strings.TrimSpace(art.GetProjectId())
	artCreator := strings.TrimSpace(art.GetCreatorSessionId())
	artLatest := strings.TrimSpace(art.GetLatestSessionId())

	// 严禁跨项目越权：当授权作用域与产物均绑定 project_id 且不相等时立即拒止。
	if scopeProj != "" && artProj != "" && artProj != scopeProj {
		return false
	}
	if scopeProj != "" && artProj == scopeProj {
		return true
	}
	if scopeSess != "" && (artCreator == scopeSess || artLatest == scopeSess) {
		return true
	}
	return false
}

// sessionLinksArtifact 经 ListArtifacts(SessionID) 核查单仓分叉会话是否通过 artifact_session_links 关联目标产物。
func sessionLinksArtifact(ctx context.Context, facade contracts.ArtifactServiceFacade, sessionID, artifactID string) bool {
	sid := strings.TrimSpace(sessionID)
	aid := strings.TrimSpace(artifactID)
	if facade == nil || sid == "" || aid == "" {
		return false
	}
	cursor := ""
	seenCursors := make(map[string]struct{})
	for page := 0; page < 20; page++ {
		resp, err := facade.ListArtifacts(ctx, &corev1.ListArtifactsRequest{
			SessionId:      sid,
			IncludeDeleted: false,
			PageSize:       200,
			Cursor:         cursor,
		})
		if err != nil || resp == nil {
			return false
		}
		for _, item := range resp.GetArtifacts() {
			if item != nil && strings.TrimSpace(item.GetArtifactId()) == aid {
				return true
			}
		}
		next := strings.TrimSpace(resp.GetNextCursor())
		if next == "" {
			break
		}
		if _, dup := seenCursors[next]; dup {
			break
		}
		seenCursors[next] = struct{}{}
		cursor = next
	}
	return false
}

func (h *HostCallbackHub) requireScopedArtifact(
	ctx context.Context,
	facade contracts.ArtifactServiceFacade,
	artifactID, scopeProj, scopeSess, targetArtID string,
) (*corev1.GetArtifactResponse, error) {
	resp, err := facade.GetArtifact(ctx, &corev1.GetArtifactRequest{
		ArtifactId:     artifactID,
		IncludeDeleted: false,
	})
	if err != nil {
		return nil, mapArtifactDomainErr(err)
	}
	if resp == nil || resp.GetArtifact() == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, fmt.Sprintf("artifact %q not found", artifactID))
	}
	if resp.GetArtifact().GetDeletedUnixMs() > 0 {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, fmt.Sprintf("artifact %q is deleted", artifactID))
	}

	art := resp.GetArtifact()
	artProj := strings.TrimSpace(art.GetProjectId())
	// 1. 若调用绑定了明确单产物 TargetArtifactID 且命中，且不与已有 ProjectID 冲突，直接放行只读回调。
	if tid := strings.TrimSpace(targetArtID); tid != "" && tid == strings.TrimSpace(art.GetArtifactId()) {
		if scopeProj == "" || artProj == "" || artProj == scopeProj {
			return resp, nil
		}
	}
	// 2. 常规项目/会话直属匹配。
	if artifactMatchesScope(art, scopeProj, scopeSess) {
		return resp, nil
	}
	// 3. 单仓分叉会话兜底核查 artifact_session_links（仅限无项目绑定产物，杜绝跨项目越权）。
	if scopeProj == "" && scopeSess != "" && artProj == "" && sessionLinksArtifact(ctx, facade, scopeSess, artifactID) {
		return resp, nil
	}
	return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
		fmt.Sprintf("artifact %q is outside plugin invocation scope", artifactID))
}

// artifactOwnsBlobSHA 核验 blobSHA 是否真实隶属于已授权 artifactID 的任一版本文件清单（防跨产物凭哈希撞库）。
func artifactOwnsBlobSHA(
	ctx context.Context,
	facade contracts.ArtifactServiceFacade,
	artifactID string,
	artResp *corev1.GetArtifactResponse,
	blobSHA string,
) (bool, error) {
	for _, f := range artResp.GetHeadFiles() {
		if f != nil && strings.EqualFold(strings.TrimSpace(f.GetBlobSha256()), blobSHA) {
			return true, nil
		}
	}

	headVer := artResp.GetHeadVersionMeta().GetVersion()
	if headVer == 0 {
		headVer = artResp.GetArtifact().GetHeadVersion()
	}
	skipHead := len(artResp.GetHeadFiles()) > 0

	cursor := ""
	seenCursors := make(map[string]struct{})
	for page := 0; page < 50; page++ {
		vList, err := facade.ListArtifactVersions(ctx, &corev1.ListArtifactVersionsRequest{
			ArtifactId: artifactID,
			PageSize:   100,
			Cursor:     cursor,
		})
		if err != nil || vList == nil {
			break
		}
		for _, vm := range vList.GetVersions() {
			if vm == nil || vm.GetVersion() == 0 {
				continue
			}
			if skipHead && vm.GetVersion() == headVer {
				continue
			}
			vResp, vErr := facade.GetArtifactVersion(ctx, &corev1.GetArtifactVersionRequest{
				ArtifactId: artifactID,
				Version:    vm.GetVersion(),
			})
			if vErr != nil || vResp == nil {
				continue
			}
			for _, f := range vResp.GetFiles() {
				if f != nil && strings.EqualFold(strings.TrimSpace(f.GetBlobSha256()), blobSHA) {
					return true, nil
				}
			}
		}
		next := strings.TrimSpace(vList.GetNextCursor())
		if next == "" {
			break
		}
		if _, dup := seenCursors[next]; dup {
			break
		}
		seenCursors[next] = struct{}{}
		cursor = next
	}
	return false, nil
}

// requireScopedCommentThread 在修改评论前核验 threadID 真实隶属于当前授权作用域内的产物。
func (h *HostCallbackHub) requireScopedCommentThread(
	ctx context.Context,
	facade contracts.ArtifactServiceFacade,
	threadID, scopeProj, scopeSess string,
) error {
	// 1. 优先通过统一评论查询定位线程归属，兼顾区分跨作用域 SCOPE_MISMATCH 与不存在 NOT_FOUND。
	if allResp, err := facade.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		IncludeResolved: true,
	}); err == nil && allResp != nil {
		for _, t := range allResp.GetThreads() {
			if t == nil || strings.TrimSpace(t.GetThreadId()) != threadID {
				continue
			}
			if t.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT {
				return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
					fmt.Sprintf("comment thread %q does not belong to an artifact", threadID))
			}
			if _, scopeErr := h.requireScopedArtifact(ctx, facade, strings.TrimSpace(t.GetTargetId()), scopeProj, scopeSess, ""); scopeErr != nil {
				return scopeErr
			}
			return nil
		}
	}

	// 2. 兜底按当前授权作用域产物逐一扫描（兼容仅支持按 target_id 检索的最小实现）。
	cursor := ""
	seenCursors := make(map[string]struct{})
	for page := 0; page < 20; page++ {
		listReq := &corev1.ListArtifactsRequest{
			IncludeDeleted: false,
			PageSize:       100,
			Cursor:         cursor,
		}
		if scopeProj != "" {
			listReq.ProjectId = scopeProj
		} else {
			listReq.SessionId = scopeSess
		}
		aResp, err := facade.ListArtifacts(ctx, listReq)
		if err != nil || aResp == nil {
			break
		}
		for _, art := range aResp.GetArtifacts() {
			if art == nil {
				continue
			}
			if !artifactMatchesScope(art, scopeProj, scopeSess) {
				if !(scopeProj == "" && scopeSess != "" && strings.TrimSpace(art.GetProjectId()) == "") {
					continue
				}
			}
			cResp, cErr := facade.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
				TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
				TargetId:        art.GetArtifactId(),
				IncludeResolved: true,
			})
			if cErr != nil || cResp == nil {
				continue
			}
			for _, t := range cResp.GetThreads() {
				if t != nil && strings.TrimSpace(t.GetThreadId()) == threadID {
					return nil
				}
			}
		}
		next := strings.TrimSpace(aResp.GetNextCursor())
		if next == "" {
			break
		}
		if _, dup := seenCursors[next]; dup {
			break
		}
		seenCursors[next] = struct{}{}
		cursor = next
	}

	return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, fmt.Sprintf("comment thread %q not found", threadID))
}

func (h *HostCallbackHub) nowTime() time.Time {
	if h != nil && h.nowFn != nil {
		return h.nowFn()
	}
	return time.Now()
}

func (h *HostCallbackHub) sweepArtifactUploadStateLocked(now time.Time) {
	for uid, rec := range h.artifactUploadOwners {
		if now.Sub(rec.updatedAt) >= artifactUploadOwnerTTL {
			delete(h.artifactUploadOwners, uid)
		}
	}
	for pid, blobs := range h.pluginUploadedBlobs {
		for sha, exp := range blobs {
			if !now.Before(exp) {
				delete(blobs, sha)
			}
		}
		if len(blobs) == 0 {
			delete(h.pluginUploadedBlobs, pid)
		}
	}
}

func (h *HostCallbackHub) recordArtifactUploadOwner(uploadID, pluginID string) {
	uid := strings.TrimSpace(uploadID)
	pid := strings.TrimSpace(pluginID)
	if uid == "" || pid == "" {
		return
	}
	now := h.nowTime()
	h.artifactUploadMu.Lock()
	h.sweepArtifactUploadStateLocked(now)
	if h.artifactUploadOwners == nil {
		h.artifactUploadOwners = make(map[string]artifactUploadOwnerRecord)
	}
	h.artifactUploadOwners[uid] = artifactUploadOwnerRecord{
		pluginID:  pid,
		updatedAt: now,
	}
	h.artifactUploadMu.Unlock()
}

func (h *HostCallbackHub) checkArtifactUploadOwner(pluginID, uploadID string) error {
	uid := strings.TrimSpace(uploadID)
	if uid == "" {
		return nil
	}
	now := h.nowTime()
	h.artifactUploadMu.Lock()
	h.sweepArtifactUploadStateLocked(now)
	rec, ok := h.artifactUploadOwners[uid]
	if !ok || rec.pluginID != strings.TrimSpace(pluginID) {
		h.artifactUploadMu.Unlock()
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			fmt.Sprintf("upload_id %q is not owned by plugin %q", uid, pluginID))
	}
	rec.updatedAt = now
	h.artifactUploadOwners[uid] = rec
	h.artifactUploadMu.Unlock()
	return nil
}

func (h *HostCallbackHub) clearArtifactUploadOwner(uploadID string) {
	uid := strings.TrimSpace(uploadID)
	if uid == "" {
		return
	}
	now := h.nowTime()
	h.artifactUploadMu.Lock()
	delete(h.artifactUploadOwners, uid)
	h.sweepArtifactUploadStateLocked(now)
	h.artifactUploadMu.Unlock()
}

func (h *HostCallbackHub) recordPluginUploadedBlob(pluginID, blobSHA string) {
	pid := strings.TrimSpace(pluginID)
	sha := strings.ToLower(strings.TrimSpace(blobSHA))
	if pid == "" || sha == "" {
		return
	}
	now := h.nowTime()
	h.artifactUploadMu.Lock()
	h.sweepArtifactUploadStateLocked(now)
	if h.pluginUploadedBlobs == nil {
		h.pluginUploadedBlobs = make(map[string]map[string]time.Time)
	}
	if h.pluginUploadedBlobs[pid] == nil {
		h.pluginUploadedBlobs[pid] = make(map[string]time.Time)
	}
	h.pluginUploadedBlobs[pid][sha] = now.Add(pluginUploadedBlobTTL)
	h.artifactUploadMu.Unlock()
}

func (h *HostCallbackHub) hasPluginUploadedBlob(pluginID, blobSHA string) bool {
	pid := strings.TrimSpace(pluginID)
	sha := strings.ToLower(strings.TrimSpace(blobSHA))
	if pid == "" || sha == "" {
		return false
	}
	now := h.nowTime()
	h.artifactUploadMu.Lock()
	h.sweepArtifactUploadStateLocked(now)
	blobs := h.pluginUploadedBlobs[pid]
	exp, ok := blobs[sha]
	matched := ok && now.Before(exp)
	h.artifactUploadMu.Unlock()
	return matched
}

// verifyPluginBlobAccess 校验非空 blobSHA 必须满足：
//  1. 由该 pluginID 在有效 TTL 内经 UploadPluginArtifactBlobChunk 上传完成；或
//  2. 已被当前 (scopeProj, scopeSess, targetArtifactID) 授权范围内产物实际引用。
//
// 否则一律返回 PLUGIN_ERROR_CODE_SCOPE_MISMATCH，封堵跨项目存在性预言机与 CAS 明文窃取。
func (h *HostCallbackHub) verifyPluginBlobAccess(
	ctx context.Context,
	facade contracts.ArtifactServiceFacade,
	pluginID, scopeProj, scopeSess, targetArtifactID string,
	targetArtResp *corev1.GetArtifactResponse,
	blobSHA string,
) error {
	sha := strings.ToLower(strings.TrimSpace(blobSHA))
	if sha == "" {
		return nil
	}
	if h.hasPluginUploadedBlob(pluginID, sha) {
		return nil
	}
	if facade == nil {
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			fmt.Sprintf("blob %q was not uploaded by plugin %q and is outside authorized artifact scope", sha, pluginID))
	}

	checkedArtID := strings.TrimSpace(targetArtifactID)
	if checkedArtID != "" {
		artResp := targetArtResp
		if artResp == nil {
			var err error
			artResp, err = h.requireScopedArtifact(ctx, facade, checkedArtID, scopeProj, scopeSess, checkedArtID)
			if err != nil {
				artResp = nil
			}
		}
		if artResp != nil {
			if owned, err := artifactOwnsBlobSHA(ctx, facade, checkedArtID, artResp, sha); err == nil && owned {
				return nil
			}
		}
	}

	if scopeProj != "" || scopeSess != "" {
		cursor := ""
		seenCursors := make(map[string]struct{})
		for page := 0; page < 20; page++ {
			listReq := &corev1.ListArtifactsRequest{
				IncludeDeleted: false,
				PageSize:       100,
				Cursor:         cursor,
			}
			if scopeProj != "" {
				listReq.ProjectId = scopeProj
			} else {
				listReq.SessionId = scopeSess
			}
			aResp, err := facade.ListArtifacts(ctx, listReq)
			if err != nil || aResp == nil {
				break
			}
			for _, art := range aResp.GetArtifacts() {
				if art == nil || art.GetDeletedUnixMs() > 0 {
					continue
				}
				aid := strings.TrimSpace(art.GetArtifactId())
				if aid == "" || aid == checkedArtID {
					continue
				}
				if !artifactMatchesScope(art, scopeProj, scopeSess) {
					if !(scopeProj == "" && scopeSess != "" && strings.TrimSpace(art.GetProjectId()) == "") {
						continue
					}
				}
				gResp, gErr := facade.GetArtifact(ctx, &corev1.GetArtifactRequest{
					ArtifactId:     aid,
					IncludeDeleted: false,
				})
				if gErr != nil || gResp == nil {
					continue
				}
				if owned, oErr := artifactOwnsBlobSHA(ctx, facade, aid, gResp, sha); oErr == nil && owned {
					return nil
				}
			}
			next := strings.TrimSpace(aResp.GetNextCursor())
			if next == "" {
				break
			}
			if _, dup := seenCursors[next]; dup {
				break
			}
			seenCursors[next] = struct{}{}
			cursor = next
		}
	}

	return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
		fmt.Sprintf("blob %q was not uploaded by plugin %q and is not referenced by any authorized artifact", sha, pluginID))
}

func mapArtifactDomainErr(err error) error {
	if err == nil {
		return nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce != nil {
		switch ce.Reason {
		case contracts.ReasonArtifactNotFound, contracts.ReasonCommentThreadNotFound, contracts.ReasonNotFound:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, ce.Error())
		case contracts.ReasonArtifactVersionConflict, contracts.ReasonArtifactHeldByTurn:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT, ce.Error())
		case contracts.ReasonArtifactSizeLimitExceeded, contracts.ReasonCommentLimitExceeded:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED, ce.Error())
		case contracts.ReasonArtifactInvalidPath, contracts.ReasonArtifactBlobChecksumMismatch, contracts.ReasonInvalidArgument:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, ce.Error())
		case contracts.ReasonArtifactTypeUnavailable:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, ce.Error())
		case contracts.ReasonPermissionDenied:
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, ce.Error())
		}
	}
	switch {
	case errors.Is(err, contracts.ErrNotFound):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, err.Error())
	case errors.Is(err, contracts.ErrInvalidArgument):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	case errors.Is(err, contracts.ErrPermissionDenied):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists), errors.Is(err, contracts.ErrPreconditionFailed):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT, err.Error())
	}
	return mapDomainErr(err)
}

func coreArtifactSummaryToPlugin(src *corev1.ArtifactSummary) *pluginv1.PluginArtifactSummary {
	if src == nil {
		return nil
	}
	return &pluginv1.PluginArtifactSummary{
		ArtifactId:       src.GetArtifactId(),
		ProjectId:        src.GetProjectId(),
		Title:            src.GetTitle(),
		TypeName:         src.GetTypeName(),
		ProviderPluginId: src.GetProviderPluginId(),
		HeadVersion:      src.GetHeadVersion(),
		SeenVersion:      src.GetSeenVersion(),
		CreatedUnixMs:    src.GetCreatedUnixMs(),
		UpdatedUnixMs:    src.GetUpdatedUnixMs(),
		DeletedUnixMs:    src.GetDeletedUnixMs(),
	}
}

func coreArtifactVersionToPlugin(src *corev1.ArtifactVersionSummary) *pluginv1.PluginArtifactVersionMeta {
	if src == nil {
		return nil
	}
	return &pluginv1.PluginArtifactVersionMeta{
		ArtifactId:    src.GetArtifactId(),
		Version:       src.GetVersion(),
		TypeName:      src.GetTypeName(),
		FormatVersion: src.GetFormatVersion(),
		Note:          src.GetNote(),
		FileCount:     src.GetFileCount(),
		TotalBytes:    src.GetTotalBytes(),
		CreatedUnixMs: src.GetCreatedUnixMs(),
	}
}

func coreArtifactFilesToPlugin(src []*corev1.ArtifactVersionFile) []*pluginv1.PluginArtifactFile {
	if len(src) == 0 {
		return nil
	}
	out := make([]*pluginv1.PluginArtifactFile, 0, len(src))
	for _, f := range src {
		if f == nil {
			continue
		}
		out = append(out, &pluginv1.PluginArtifactFile{
			Path:       f.GetPath(),
			BlobSha256: f.GetBlobSha256(),
			SizeBytes:  f.GetSizeBytes(),
			MimeType:   f.GetMimeType(),
		})
	}
	return out
}

func pluginArtifactFileInputsToCore(inputs []*pluginv1.PluginArtifactFileInput) ([]*corev1.ArtifactFileInput, error) {
	if len(inputs) > contracts.ArtifactVersionMaxFiles {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("file count %d exceeds maximum allowed %d", len(inputs), contracts.ArtifactVersionMaxFiles))
	}
	if len(inputs) == 0 {
		return nil, nil
	}
	out := make([]*corev1.ArtifactFileInput, 0, len(inputs))
	for i, f := range inputs {
		if f == nil || strings.TrimSpace(f.GetPath()) == "" {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				fmt.Sprintf("files[%d].path is required", i))
		}
		if len(f.GetInlineContent()) > contracts.ArtifactInlineMaxBytes {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
				fmt.Sprintf("files[%d] inline_content exceeds %d byte limit; use UploadPluginArtifactBlobChunk", i, contracts.ArtifactInlineMaxBytes))
		}
		out = append(out, &corev1.ArtifactFileInput{
			Path:          strings.TrimSpace(f.GetPath()),
			InlineContent: f.GetInlineContent(),
			BlobSha256:    strings.TrimSpace(f.GetBlobSha256()),
			MimeType:      strings.TrimSpace(f.GetMimeType()),
		})
	}
	return out, nil
}

func coreCommentThreadToPlugin(src *corev1.CommentThread) *pluginv1.PluginCommentThread {
	if src == nil {
		return nil
	}
	targetKind := "artifact"
	if src.GetTargetKind() == corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE {
		targetKind = "workspace_file"
	}
	st := "open"
	if src.GetStatus() == corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED {
		st = "resolved"
	}
	anchorJSON := "{}"
	if src.GetAnchor() != nil {
		if raw, err := protojson.Marshal(src.GetAnchor()); err == nil && len(raw) > 0 {
			anchorJSON = string(raw)
		}
	}
	entries := make([]*pluginv1.PluginCommentEntry, 0, len(src.GetEntries()))
	for _, e := range src.GetEntries() {
		if e == nil {
			continue
		}
		authorKind := "user"
		if e.GetAuthorKind() == corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_AGENT {
			authorKind = "agent"
		}
		entries = append(entries, &pluginv1.PluginCommentEntry{
			CommentId:     e.GetCommentId(),
			Seq:           e.GetSeq(),
			AuthorKind:    authorKind,
			Body:          e.GetBody(),
			CreatedUnixMs: e.GetCreatedUnixMs(),
		})
	}
	return &pluginv1.PluginCommentThread{
		ThreadId:      src.GetThreadId(),
		TargetKind:    targetKind,
		TargetId:      src.GetTargetId(),
		AnchorJson:    anchorJSON,
		Status:        st,
		CreatedUnixMs: src.GetCreatedUnixMs(),
		UpdatedUnixMs: src.GetUpdatedUnixMs(),
		Entries:       entries,
	}
}
