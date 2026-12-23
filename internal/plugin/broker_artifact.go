package plugin

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 编译期守卫：确保 *Broker 完整实现反转接口 contracts.ArtifactTypeRegistry（design/0071）。
var _ contracts.ArtifactTypeRegistry = (*Broker)(nil)

// ==============================
// 导出开放插件产物类型目录与回调代理（artifact.type@v1）
// ==============================

// ListPluginArtifactTypes 扫描当前已信任、已启用且未触发崩溃熔断的 `artifact.type@v1` 插件，
// 返回规范化的开放产物类型描述符列表（排除内置 document/web 及官方保留前缀）。
func (b *Broker) ListPluginArtifactTypes(ctx context.Context, workspaceRoot string) []*corev1.ArtifactTypeDescriptor {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil
	}

	ordered := prioritizeDiscoveredPlugins(all, workspaceRoot)
	seenTypes := make(map[string]struct{})
	out := make([]*corev1.ArtifactTypeDescriptor, 0)

	for _, dp := range ordered {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
			continue
		}
		for _, at := range dp.manifest.ArtifactTypes {
			typeName := strings.TrimSpace(at.TypeName)
			if typeName == "" || IsReservedArtifactTypeName(typeName) {
				continue
			}
			if _, exists := seenTypes[typeName]; exists {
				continue
			}
			seenTypes[typeName] = struct{}{}

			formatVer := at.FormatVersion
			if formatVer == 0 {
				formatVer = 1
			}
			displayName := strings.TrimSpace(at.DisplayName)
			if displayName == "" {
				displayName = typeName
			}
			out = append(out, &corev1.ArtifactTypeDescriptor{
				TypeName:         typeName,
				DisplayName:      displayName,
				FormatVersion:    formatVer,
				EntryFile:        strings.TrimSpace(at.EntryFile),
				Builtin:          false,
				ProviderPluginId: dp.manifest.ID,
				ViewerKind:       resolveArtifactTypeViewerKind(dp.manifest, at),
				Available:        true,
				Description:      strings.TrimSpace(at.Description),
				References:       manifestArtifactReferencesToCore(at.References),
			})
		}
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].GetTypeName() < out[j].GetTypeName()
	})
	return out
}

// GetPluginArtifactTypeGuidance 按需拉取指定插件产物类型的写作规范与可选参考页。
//
// 优先经由插件 `GetArtifactTypeGuidance` 回调动态获取；当插件未实现该可选回调或返回空字段时，
// 自动回退至 manifest.json 中声明的静态 `guidance` 与 `references`（支持内联正文或安全相对路径文档）。
// 若提供插件停用、未信任或处于崩溃熔断态，返回携带 [contracts.ReasonArtifactTypeUnavailable] 的明确错误供上层优雅降级。
func (b *Broker) GetPluginArtifactTypeGuidance(
	ctx context.Context,
	typeName, referenceName, workspaceRoot, locale string,
) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	tName := strings.TrimSpace(typeName)
	refName := strings.TrimSpace(referenceName)
	if tName == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"type_name is required",
			nil,
		)
	}

	dp, at, err := b.resolveArtifactTypePlugin(ctx, workspaceRoot, "", tName)
	if err != nil {
		return nil, artifactTypeUnavailableErr("", tName, err.Error())
	}

	staticResp := buildStaticArtifactGuidance(dp, at, refName)
	pReq := &pluginv1.GetArtifactTypeGuidanceRequest{
		TypeName:      tName,
		ReferenceName: refName,
		Locale:        resolvePluginLocale(ctx, locale),
	}

	pResp, callErr := b.dispatchGetArtifactTypeGuidance(ctx, dp, workspaceRoot, pReq)
	if callErr == nil && pResp != nil && pResp.GetError() == nil {
		formatVer := pResp.GetFormatVersion()
		if formatVer == 0 {
			formatVer = staticResp.GetFormatVersion()
		}
		guidance := pResp.GetGuidanceMarkdown()
		if strings.TrimSpace(guidance) == "" {
			guidance = staticResp.GetGuidanceMarkdown()
		}
		refMd := pResp.GetReferenceMarkdown()
		if refName != "" && strings.TrimSpace(refMd) == "" {
			refMd = staticResp.GetReferenceMarkdown()
		}
		outRefName := strings.TrimSpace(pResp.GetReferenceName())
		if outRefName == "" {
			outRefName = refName
		}
		return &corev1.GetArtifactTypeGuidanceResponse{
			TypeName:          tName,
			FormatVersion:     formatVer,
			GuidanceMarkdown:  guidance,
			ReferenceName:     outRefName,
			ReferenceMarkdown: refMd,
			References:        staticResp.GetReferences(),
		}, nil
	}

	// 若调用导致 gRPC 插件触发崩溃熔断，立即向上层暴露 unavailable，避免掩盖故障。
	if tripped, cause := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, tName,
			fmt.Sprintf("artifact type %q plugin %q disabled by circuit breaker: %s", tName, dp.manifest.ID, cause))
	}

	if callErr != nil && isPluginCallbackUnimplemented(callErr) {
		return staticResp, nil
	}
	if pResp != nil && pResp.GetError() != nil && pResp.GetError().GetCode() == pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE {
		if hasStaticGuidanceMatch(staticResp, refName) {
			return staticResp, nil
		}
		return nil, mapPluginErrorInfoToContract(dp.manifest.ID, tName, pResp.GetError())
	}
	if hasStaticGuidanceMatch(staticResp, refName) {
		return staticResp, nil
	}
	if pResp != nil && pResp.GetError() != nil {
		return nil, mapPluginErrorInfoToContract(dp.manifest.ID, tName, pResp.GetError())
	}
	return nil, artifactTypeUnavailableErr(dp.manifest.ID, tName,
		fmt.Sprintf("artifact type %q guidance unavailable: %v", tName, callErr))
}

// ValidatePluginArtifact 委托对应的 `artifact.type@v1` 插件校验自定义产物文件清单与内容合法性。
//
// 当插件未实现可选 `ValidateArtifact` 回调时，退回校验清单 `entryFile` 是否存在；
// 当插件停用、未信任或熔断时返回 [contracts.ReasonArtifactTypeUnavailable]。
func (b *Broker) ValidatePluginArtifact(
	ctx context.Context,
	pluginID, typeName string,
	formatVersion uint32,
	files []contracts.ArtifactTypeFilePreview,
	locale string,
) (*contracts.ArtifactTypeValidationResult, error) {
	dp, at, err := b.resolveArtifactTypePlugin(ctx, "", pluginID, typeName)
	if err != nil {
		return nil, artifactTypeUnavailableErr(pluginID, typeName, err.Error())
	}

	pReq := &pluginv1.ValidateArtifactRequest{
		TypeName:      strings.TrimSpace(typeName),
		FormatVersion: formatVersion,
		Files:         contractPreviewsToPlugin(files),
		Locale:        resolvePluginLocale(ctx, locale),
	}
	pResp, callErr := b.dispatchValidateArtifact(ctx, dp, pReq)
	if callErr != nil {
		if isPluginCallbackUnimplemented(callErr) {
			return validateArtifactByManifestFallback(at, files), nil
		}
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName,
			fmt.Sprintf("artifact type %q validate unavailable: %v", typeName, callErr))
	}
	if pResp == nil {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName, "empty validate response from plugin")
	}
	if pResp.GetError() != nil {
		return nil, mapPluginErrorInfoToContract(dp.manifest.ID, typeName, pResp.GetError())
	}
	return &contracts.ArtifactTypeValidationResult{
		Valid:  pResp.GetValid(),
		Issues: append([]string(nil), pResp.GetIssues()...),
	}, nil
}

// DiffPluginArtifact 委托对应的 `artifact.type@v1` 插件基于真实文件内容计算语义级版本差异。
// 插件停用、未信任、熔断或未实现该可选回调时返回 [contracts.ReasonArtifactTypeUnavailable] 供上层回退文件级 Diff。
func (b *Broker) DiffPluginArtifact(
	ctx context.Context,
	pluginID, typeName string,
	fromFormat, toFormat uint32,
	fromFiles, toFiles []contracts.ArtifactTypeFilePreview,
	locale string,
) ([]*corev1.ArtifactDiffEntry, error) {
	dp, _, err := b.resolveArtifactTypePlugin(ctx, "", pluginID, typeName)
	if err != nil {
		return nil, artifactTypeUnavailableErr(pluginID, typeName, err.Error())
	}

	pReq := &pluginv1.DiffArtifactRequest{
		TypeName:          strings.TrimSpace(typeName),
		FromFormatVersion: fromFormat,
		ToFormatVersion:   toFormat,
		FromFiles:         contractPreviewsToPlugin(fromFiles),
		ToFiles:           contractPreviewsToPlugin(toFiles),
		Locale:            resolvePluginLocale(ctx, locale),
	}
	pResp, callErr := b.dispatchDiffArtifact(ctx, dp, pReq)
	if callErr != nil {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName,
			fmt.Sprintf("artifact type %q diff unavailable: %v", typeName, callErr))
	}
	if pResp == nil {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName, "empty diff response from plugin")
	}
	if pResp.GetError() != nil {
		return nil, mapPluginErrorInfoToContract(dp.manifest.ID, typeName, pResp.GetError())
	}

	out := make([]*corev1.ArtifactDiffEntry, 0, len(pResp.GetEntries()))
	for _, ent := range pResp.GetEntries() {
		if ent == nil {
			continue
		}
		out = append(out, &corev1.ArtifactDiffEntry{
			Path:          ent.GetPath(),
			ChangeKind:    pluginDiffChangeKindToCore(ent.GetChangeKind()),
			SectionLabel:  ent.GetSectionLabel(),
			BlockIndex:    ent.GetBlockIndex(),
			BeforeExcerpt: ent.GetBeforeExcerpt(),
			AfterExcerpt:  ent.GetAfterExcerpt(),
		})
	}
	return out, nil
}

// MigratePluginArtifact 委托对应的 `artifact.type@v1` 插件执行旧格式向新格式的逐级非破坏性迁移。
// 当插件停用、未信任、熔断或迁移未执行时保留旧格式版本（migrated=false），绝不丢弃历史数据。
func (b *Broker) MigratePluginArtifact(
	ctx context.Context,
	pluginID, typeName string,
	fromFormat, toFormat uint32,
	files []contracts.ArtifactTypeFilePreview,
	locale string,
) (migrated bool, newFormat uint32, outFiles []*corev1.ArtifactFileInput, err error) {
	dp, _, resolveErr := b.resolveArtifactTypePlugin(ctx, "", pluginID, typeName)
	if resolveErr != nil {
		return false, fromFormat, nil, artifactTypeUnavailableErr(pluginID, typeName, resolveErr.Error())
	}

	pReq := &pluginv1.MigrateArtifactRequest{
		TypeName:          strings.TrimSpace(typeName),
		FromFormatVersion: fromFormat,
		ToFormatVersion:   toFormat,
		Files:             contractPreviewsToPlugin(files),
		Locale:            resolvePluginLocale(ctx, locale),
	}
	pResp, callErr := b.dispatchMigrateArtifact(ctx, dp, pReq)
	if callErr != nil {
		return false, fromFormat, nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName,
			fmt.Sprintf("artifact type %q migrate unavailable: %v", typeName, callErr))
	}
	if pResp == nil {
		return false, fromFormat, nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName, "empty migrate response from plugin")
	}
	if pResp.GetError() != nil {
		return false, fromFormat, nil, mapPluginErrorInfoToContract(dp.manifest.ID, typeName, pResp.GetError())
	}
	if !pResp.GetMigrated() {
		if reason := strings.TrimSpace(pResp.GetFailureReason()); reason != "" {
			return false, fromFormat, nil, fmt.Errorf("migrate artifact type %q failed: %s", typeName, reason)
		}
		return false, fromFormat, nil, nil
	}

	converted, convErr := pluginArtifactFileInputsToCore(pResp.GetFiles())
	if convErr != nil {
		return false, fromFormat, nil, convErr
	}
	nf := pResp.GetNewFormatVersion()
	if nf == 0 {
		nf = toFormat
	}
	return true, nf, converted, nil
}

// ExportPluginArtifact 委托对应的 `artifact.type@v1` 插件执行导出转换。
// 插件应经由 `host.artifact@v1` 分片写入 CAS 后仅返回 `blob_sha256`、`mime_type` 与建议文件名。
func (b *Broker) ExportPluginArtifact(
	ctx context.Context,
	pluginID, artifactID string,
	version uint64,
	typeName string,
	formatVersion uint32,
	exportFormat string,
	files []contracts.ArtifactTypeFilePreview,
	locale string,
) (*contracts.ArtifactTypeExportResult, error) {
	dp, _, err := b.resolveArtifactTypePlugin(ctx, "", pluginID, typeName)
	if err != nil {
		return nil, artifactTypeUnavailableErr(pluginID, typeName, err.Error())
	}

	pReq := &pluginv1.ExportArtifactRequest{
		ArtifactId:    strings.TrimSpace(artifactID),
		Version:       version,
		TypeName:      strings.TrimSpace(typeName),
		FormatVersion: formatVersion,
		ExportFormat:  strings.TrimSpace(exportFormat),
		Files:         contractPreviewsToPlugin(files),
		Locale:        resolvePluginLocale(ctx, locale),
	}
	auth := b.resolveArtifactCallbackAuth(ctx, dp, dp.workspaceRoot, artifactID)
	pResp, callErr := b.dispatchExportArtifact(ctx, dp, auth, pReq)
	if callErr != nil {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName,
			fmt.Sprintf("artifact type %q export unavailable: %v", typeName, callErr))
	}
	if pResp == nil {
		return nil, artifactTypeUnavailableErr(dp.manifest.ID, typeName, "empty export response from plugin")
	}
	if pResp.GetError() != nil {
		return nil, mapPluginErrorInfoToContract(dp.manifest.ID, typeName, pResp.GetError())
	}
	blobSHA := strings.TrimSpace(pResp.GetBlobSha256())
	if blobSHA == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("plugin %q export response missing blob_sha256", dp.manifest.ID),
			map[string]string{"plugin_id": dp.manifest.ID, "type_name": typeName},
		)
	}
	// P0-1 防跨项目 CAS 存在性探测与明文窃取：导出返回的 blob_sha256 必须由该插件上传或已被当前授权范围内产物引用。
	if err := b.callback.verifyPluginBlobAccess(
		ctx,
		b.callback.domainProviders().Artifacts,
		dp.manifest.ID,
		auth.Scope.ProjectID,
		auth.Scope.BoundSessionID,
		strings.TrimSpace(artifactID),
		nil,
		blobSHA,
	); err != nil {
		return nil, err
	}
	return &contracts.ArtifactTypeExportResult{
		BlobSHA256:        blobSHA,
		MimeType:          strings.TrimSpace(pResp.GetMimeType()),
		SuggestedFilename: strings.TrimSpace(pResp.GetSuggestedFilename()),
		SizeBytes:         pResp.GetSizeBytes(),
	}, nil
}

// ==============================
// 私有类型解析、静态回退与三运行时分发辅助
// ==============================

func prioritizeDiscoveredPlugins(all []*discoveredPlugin, workspaceRoot string) []*discoveredPlugin {
	if strings.TrimSpace(workspaceRoot) == "" || len(all) <= 1 {
		return all
	}
	out := make([]*discoveredPlugin, 0, len(all))
	for _, dp := range all {
		if dp != nil && dp.source == "workspace" {
			out = append(out, dp)
		}
	}
	for _, dp := range all {
		if dp != nil && dp.source != "workspace" {
			out = append(out, dp)
		}
	}
	return out
}

func (b *Broker) resolveArtifactTypePlugin(
	ctx context.Context,
	workspaceRoot, pluginID, typeName string,
) (*discoveredPlugin, ArtifactTypeManifest, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil, ArtifactTypeManifest{}, errors.New("plugins are globally disabled")
	}

	pid := strings.TrimSpace(pluginID)
	tName := strings.TrimSpace(typeName)
	ordered := prioritizeDiscoveredPlugins(all, workspaceRoot)

	if pid != "" {
		var matched *discoveredPlugin
		for _, dp := range ordered {
			if dp != nil && dp.manifest != nil && dp.manifest.ID == pid {
				matched = dp
				break
			}
		}
		if matched == nil {
			return nil, ArtifactTypeManifest{}, fmt.Errorf("artifact type plugin %q not found", pid)
		}
		if err := b.requireExecutable(matched); err != nil {
			return nil, ArtifactTypeManifest{}, fmt.Errorf("artifact type plugin %q unavailable: %w", pid, err)
		}
		if !matched.manifest.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
			return nil, ArtifactTypeManifest{}, fmt.Errorf("plugin %q does not provide %s", pid, pluginsdk.AbilityArtifactType)
		}
		for _, at := range matched.manifest.ArtifactTypes {
			if tName == "" || strings.EqualFold(strings.TrimSpace(at.TypeName), tName) {
				return matched, at, nil
			}
		}
		return nil, ArtifactTypeManifest{}, fmt.Errorf("plugin %q does not declare artifact type %q", pid, tName)
	}

	if tName == "" {
		return nil, ArtifactTypeManifest{}, errors.New("plugin_id or type_name is required")
	}
	var unavailableReason string
	for _, dp := range ordered {
		if dp == nil || dp.manifest == nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
			continue
		}
		for _, at := range dp.manifest.ArtifactTypes {
			if !strings.EqualFold(strings.TrimSpace(at.TypeName), tName) {
				continue
			}
			if execErr := b.requireExecutable(dp); execErr != nil {
				if unavailableReason == "" {
					unavailableReason = execErr.Error()
				}
				continue
			}
			return dp, at, nil
		}
	}
	if unavailableReason != "" {
		return nil, ArtifactTypeManifest{}, fmt.Errorf("artifact type %q unavailable: %s", tName, unavailableReason)
	}
	return nil, ArtifactTypeManifest{}, fmt.Errorf("no enabled artifact.type@v1 plugin provides %q", tName)
}

func resolveArtifactTypeViewerKind(m *Manifest, at ArtifactTypeManifest) string {
	if at.Viewer != nil {
		if kind := strings.ToLower(strings.TrimSpace(at.Viewer.Kind)); kind != "" {
			return kind
		}
	}
	if m != nil {
		if m.HasProvidedAbility(pluginsdk.AbilityUISDUI) {
			return "sdui"
		}
		if m.HasProvidedAbility(pluginsdk.AbilityUIIframe) {
			return "iframe"
		}
	}
	return "fallback"
}

func manifestArtifactReferencesToCore(refs []ArtifactTypeReference) []*corev1.ArtifactTypeReferenceSummary {
	if len(refs) == 0 {
		return nil
	}
	out := make([]*corev1.ArtifactTypeReferenceSummary, 0, len(refs))
	for _, r := range refs {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			continue
		}
		title := strings.TrimSpace(r.Title)
		if title == "" {
			title = name
		}
		out = append(out, &corev1.ArtifactTypeReferenceSummary{
			Name:  name,
			Title: title,
		})
	}
	return out
}

func buildStaticArtifactGuidance(dp *discoveredPlugin, at ArtifactTypeManifest, refName string) *corev1.GetArtifactTypeGuidanceResponse {
	formatVer := at.FormatVersion
	if formatVer == 0 {
		formatVer = 1
	}
	refMarkdown := ""
	if refName != "" {
		for _, ref := range at.References {
			if !strings.EqualFold(strings.TrimSpace(ref.Name), refName) {
				continue
			}
			if strings.TrimSpace(ref.Content) != "" {
				refMarkdown = ref.Content
			} else if rPath := strings.TrimSpace(ref.Path); rPath != "" && dp != nil {
				if dp.assetsFS != nil {
					if resp, err := ReadSandboxedBundleFileFS(dp.assetsFS, rPath); err == nil && resp != nil {
						refMarkdown = resp.GetContent()
					}
				} else if dp.dir != "" {
					if resp, err := ReadSandboxedBundleFile(dp.dir, rPath); err == nil && resp != nil {
						refMarkdown = resp.GetContent()
					}
				}
			}
			break
		}
	}
	return &corev1.GetArtifactTypeGuidanceResponse{
		TypeName:          strings.TrimSpace(at.TypeName),
		FormatVersion:     formatVer,
		GuidanceMarkdown:  strings.TrimSpace(at.Guidance),
		ReferenceName:     refName,
		ReferenceMarkdown: refMarkdown,
		References:        manifestArtifactReferencesToCore(at.References),
	}
}

func hasStaticGuidanceMatch(resp *corev1.GetArtifactTypeGuidanceResponse, refName string) bool {
	if resp == nil {
		return false
	}
	if strings.TrimSpace(refName) != "" {
		return strings.TrimSpace(resp.GetReferenceMarkdown()) != ""
	}
	return strings.TrimSpace(resp.GetGuidanceMarkdown()) != ""
}

func validateArtifactByManifestFallback(at ArtifactTypeManifest, files []contracts.ArtifactTypeFilePreview) *contracts.ArtifactTypeValidationResult {
	entry := strings.TrimSpace(at.EntryFile)
	if entry == "" {
		return &contracts.ArtifactTypeValidationResult{Valid: true}
	}
	for _, f := range files {
		if strings.TrimSpace(f.Path) == entry {
			return &contracts.ArtifactTypeValidationResult{Valid: true}
		}
	}
	return &contracts.ArtifactTypeValidationResult{
		Valid:  false,
		Issues: []string{fmt.Sprintf("required entry file %q is missing", entry)},
	}
}

func contractPreviewsToPlugin(files []contracts.ArtifactTypeFilePreview) []*pluginv1.PluginArtifactFile {
	if len(files) == 0 {
		return nil
	}
	out := make([]*pluginv1.PluginArtifactFile, 0, len(files))
	for _, f := range files {
		out = append(out, &pluginv1.PluginArtifactFile{
			Path:          f.Path,
			BlobSha256:    f.BlobSHA256,
			SizeBytes:     f.SizeBytes,
			MimeType:      f.MimeType,
			InlinePreview: f.InlinePreview,
		})
	}
	return out
}

func pluginDiffChangeKindToCore(kind string) corev1.ArtifactDiffChangeKind {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "added":
		return corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_ADDED
	case "removed":
		return corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_REMOVED
	case "modified":
		return corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED
	default:
		return corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_UNSPECIFIED
	}
}

func artifactTypeUnavailableErr(pluginID, typeName, detail string) error {
	meta := map[string]string{}
	if p := strings.TrimSpace(pluginID); p != "" {
		meta["plugin_id"] = p
	}
	if t := strings.TrimSpace(typeName); t != "" {
		meta["type_name"] = t
	}
	return contracts.NewCodedError(
		contracts.ErrPreconditionFailed,
		contracts.ReasonArtifactTypeUnavailable,
		detail,
		meta,
	)
}

func mapPluginErrorInfoToContract(pluginID, typeName string, info *pluginv1.PluginErrorInfo) error {
	meta := map[string]string{
		"plugin_id": strings.TrimSpace(pluginID),
		"type_name": strings.TrimSpace(typeName),
	}
	msg := strings.TrimSpace(info.GetMessage())
	if msg == "" {
		msg = info.GetCode().String()
	}
	switch info.GetCode() {
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT:
		return contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, msg, meta)
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND:
		return contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, msg, meta)
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH:
		return contracts.NewCodedError(contracts.ErrPermissionDenied, contracts.ReasonPluginPermissionDenied, msg, meta)
	default:
		return contracts.NewCodedError(contracts.ErrPreconditionFailed, contracts.ReasonArtifactTypeUnavailable, msg, meta)
	}
}

func isPluginCallbackUnimplemented(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrWasmExportNotFound) {
		return true
	}
	return status.Code(err) == codes.Unimplemented
}

func (b *Broker) resolveArtifactCallbackAuth(ctx context.Context, dp *discoveredPlugin, workspaceRoot, artifactID string) *PluginSessionAuth {
	auth := b.resolveAuthForCall(ctx, dp, workspaceRoot, "")
	aid := strings.TrimSpace(artifactID)
	if aid == "" {
		aid = strings.TrimSpace(contracts.ArtifactCallbackTargetIDFromContext(ctx))
	}
	if aid != "" {
		scope := InvocationScope{
			TargetArtifactID: aid,
		}
		if facade := b.callback.domainProviders().Artifacts; facade != nil {
			if artResp, err := facade.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: aid}); err == nil && artResp != nil && artResp.GetArtifact() != nil {
				sessID := strings.TrimSpace(artResp.GetArtifact().GetLatestSessionId())
				if sessID == "" {
					sessID = strings.TrimSpace(artResp.GetArtifact().GetCreatorSessionId())
				}
				scope.ProjectID = artResp.GetArtifact().GetProjectId()
				scope.BoundSessionID = sessID
			}
		}
		auth = auth.WithInvocationScope(scope)
	}
	return auth
}

func (b *Broker) dispatchGetArtifactTypeGuidance(
	ctx context.Context,
	dp *discoveredPlugin,
	workspaceRoot string,
	req *pluginv1.GetArtifactTypeGuidanceRequest,
) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveArtifactCallbackAuth(ctx, dp, workspaceRoot, "")

	if dp.builtinServer != nil {
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactGuidanceTimeout)
		defer cancel()
		return dp.builtinServer.GetArtifactTypeGuidance(b.withBuiltinHost(callCtx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.GetArtifactTypeGuidance(ctx, auth, dp.entrypoint, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactGuidanceTimeout)
		defer cancel()
		return b.wasmRT.GetArtifactTypeGuidance(callCtx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support artifact.type@v1", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchValidateArtifact(
	ctx context.Context,
	dp *discoveredPlugin,
	req *pluginv1.ValidateArtifactRequest,
) (*pluginv1.ValidateArtifactResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveArtifactCallbackAuth(ctx, dp, dp.workspaceRoot, "")

	if dp.builtinServer != nil {
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactValidateTimeout)
		defer cancel()
		return dp.builtinServer.ValidateArtifact(b.withBuiltinHost(callCtx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.ValidateArtifact(ctx, auth, dp.entrypoint, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactValidateTimeout)
		defer cancel()
		return b.wasmRT.ValidateArtifact(callCtx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support artifact.type@v1", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchDiffArtifact(
	ctx context.Context,
	dp *discoveredPlugin,
	req *pluginv1.DiffArtifactRequest,
) (*pluginv1.DiffArtifactResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveArtifactCallbackAuth(ctx, dp, dp.workspaceRoot, "")

	if dp.builtinServer != nil {
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactDiffTimeout)
		defer cancel()
		return dp.builtinServer.DiffArtifact(b.withBuiltinHost(callCtx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.DiffArtifact(ctx, auth, dp.entrypoint, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactDiffTimeout)
		defer cancel()
		return b.wasmRT.DiffArtifact(callCtx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support artifact.type@v1", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchMigrateArtifact(
	ctx context.Context,
	dp *discoveredPlugin,
	req *pluginv1.MigrateArtifactRequest,
) (*pluginv1.MigrateArtifactResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	auth := b.resolveArtifactCallbackAuth(ctx, dp, dp.workspaceRoot, "")

	if dp.builtinServer != nil {
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactMigrateTimeout)
		defer cancel()
		return dp.builtinServer.MigrateArtifact(b.withBuiltinHost(callCtx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.MigrateArtifact(ctx, auth, dp.entrypoint, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactMigrateTimeout)
		defer cancel()
		return b.wasmRT.MigrateArtifact(callCtx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support artifact.type@v1", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchExportArtifact(
	ctx context.Context,
	dp *discoveredPlugin,
	auth *PluginSessionAuth,
	req *pluginv1.ExportArtifactRequest,
) (*pluginv1.ExportArtifactResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if auth == nil {
		auth = b.resolveArtifactCallbackAuth(ctx, dp, dp.workspaceRoot, req.GetArtifactId())
	}

	if dp.builtinServer != nil {
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactExportTimeout)
		defer cancel()
		return dp.builtinServer.ExportArtifact(b.withBuiltinHost(callCtx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		return b.grpcSup.ExportArtifact(ctx, auth, dp.entrypoint, req)
	case "wasm":
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			return nil, err
		}
		callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactExportTimeout)
		defer cancel()
		return b.wasmRT.ExportArtifact(callCtx, auth, dp.entrypoint, req)
	default:
		return nil, status.Errorf(codes.Unimplemented, "runtime %q does not support artifact.type@v1", dp.manifest.Runtime.Kind)
	}
}
