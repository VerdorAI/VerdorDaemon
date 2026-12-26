package market

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出预审、平台选路、静态信任推导与密码学校验入口
// ==============================

// InspectItem 解析目标市场条目的平台匹配资产、不可伪造风险等级、权限、环境变量与 ID 冲突报告。
func (s *Service) InspectItem(ctx context.Context, req *corev1.InspectMarketItemRequest) (*corev1.InspectMarketItemResponse, error) {
	if req == nil || strings.TrimSpace(req.GetListingId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "listing_id is required")
	}
	res, err := s.inspectResolved(ctx, req.GetSourceId(), strings.TrimSpace(req.GetListingId()), strings.TrimSpace(req.GetVersion()))
	if err != nil {
		return nil, err
	}
	return &corev1.InspectMarketItemResponse{
		Inspection: res.proto,
	}, nil
}

// SelectArtifact 根据宿主 `(goos, goarch)` 从资产列表中选择精确匹配平台或 `"any"` 通用资产。
//
// 精确平台目标（如 `darwin-arm64`）始终优先于 `"any"`；若不存在匹配资产，返回 nil 及列出全部支持平台的告警。
func SelectArtifact(artifacts []ArtifactWire, goos, goarch string) (*ArtifactWire, []string) {
	if len(artifacts) == 0 {
		return nil, []string{"no downloadable or declarative artifacts published for this version"}
	}
	want := strings.ToLower(strings.TrimSpace(goos) + "-" + strings.TrimSpace(goarch))
	var anyCandidate *ArtifactWire
	var available []string

	for i := range artifacts {
		t := strings.ToLower(strings.TrimSpace(artifacts[i].Target))
		if t == "" {
			t = "any"
		}
		available = append(available, t)
		if t == want {
			cp := artifacts[i]
			cp.Target = t
			return &cp, nil
		}
		if t == "any" && anyCandidate == nil {
			cp := artifacts[i]
			cp.Target = "any"
			anyCandidate = &cp
		}
	}
	if anyCandidate != nil {
		return anyCandidate, nil
	}
	return nil, []string{fmt.Sprintf("no artifact available for platform %s (supported: %s)", want, strings.Join(available, ", "))}
}

// DeriveTrustTier 根据条目的真实执行面静态推导不可伪造的安全信任等级（`T0`–`T3`），
// 严格阻止作者通过声明较低等级绕过安全门禁（若作者声明更高等级则向上取严）。
func DeriveTrustTier(listing *ListingWire, version *VersionWire, selected *ArtifactWire) string {
	derived := TrustTierT0
	if listing == nil {
		return derived
	}

	kind := strings.ToLower(strings.TrimSpace(listing.Kind))
	format := ""
	if selected != nil {
		format = strings.ToLower(strings.TrimSpace(selected.Format))
	}

	hasStdioMCP := false
	hasRemoteMCP := false
	for _, srv := range listing.McpServers {
		tr := strings.ToLower(strings.TrimSpace(srv.Transport))
		if tr == "stdio" || (tr == "" && strings.TrimSpace(srv.Command) != "") {
			hasStdioMCP = true
		} else if tr == "http" || tr == "sse" || strings.TrimSpace(srv.URL) != "" {
			hasRemoteMCP = true
		}
	}

	hasScripts := listing.HasScripts || (version != nil && version.HasScripts)

	switch {
	case kind == "grpc_plugin":
		derived = TrustTierT3
	case format == "mcpb" || format == "npm_pkg" || format == "pypi_pkg" || format == "oci_pkg":
		derived = TrustTierT3
	case hasStdioMCP || hasScripts:
		derived = TrustTierT3
	case kind == "wasm_plugin":
		derived = TrustTierT2
	case format == "vpkg_zip":
		derived = TrustTierT2
	case kind == "mcp_server" || format == "remote_mcp" || hasRemoteMCP:
		derived = TrustTierT1
	default:
		// 纯声明 Skill 默认 T0；若申请了网络权限则提升至 T1。
		for _, perm := range listing.Permissions {
			if strings.HasPrefix(strings.ToLower(strings.TrimSpace(perm)), "network:") {
				derived = TrustTierT1
				break
			}
		}
	}

	// 允许作者向上声明更严等级，但严禁降级覆盖静态推导结果。
	return maxTrustTier(derived, normalizeTrustTier(listing.TrustTier))
}

// VerifySHA256 流式计算 filePath 的 SHA-256 摘要，并与 expectedHex 做常量时间比对。
// 若 expectedHex 为空、非 64 位十六进制或摘要不一致，立即返回错误。
func VerifySHA256(filePath, expectedHex string) (string, error) {
	exp := strings.ToLower(strings.TrimSpace(expectedHex))
	if !sha256HexRegex.MatchString(exp) {
		return "", fmt.Errorf("invalid or missing expected_sha256 %q", expectedHex)
	}
	f, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open artifact for sha256 verification: %w", err)
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash artifact: %w", err)
	}
	actual := hex.EncodeToString(h.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(actual), []byte(exp)) != 1 {
		return actual, fmt.Errorf("artifact sha256 mismatch: expected %s, got %s", exp, actual)
	}
	return actual, nil
}

// VerifyEd25519Signature 使用 pinnedPubkeys 列表中的任意钉扎 Ed25519 公钥校验 payload 的签名。
//
// 公钥支持 `ed25519:<hex>` 或 `ed25519:<base64>`（及不带前缀的原始 hex/base64，解码后须为 32 字节）；
// 签名支持 hex 或 base64（解码后须为 64 字节）。
func VerifyEd25519Signature(payload []byte, sig string, pinnedPubkeys []string) error {
	if len(pinnedPubkeys) == 0 {
		return errors.New("no pinned Ed25519 public keys configured")
	}
	sigBytes, err := decodeHexOrBase64(strings.TrimSpace(sig), ed25519.SignatureSize)
	if err != nil {
		return fmt.Errorf("invalid Ed25519 signature encoding: %w", err)
	}
	var validKeys int
	for _, rawPK := range pinnedPubkeys {
		trimmed := strings.TrimSpace(rawPK)
		trimmed = strings.TrimPrefix(trimmed, "ed25519:")
		pkBytes, kErr := decodeHexOrBase64(trimmed, ed25519.PublicKeySize)
		if kErr != nil {
			continue
		}
		validKeys++
		if ed25519.Verify(ed25519.PublicKey(pkBytes), payload, sigBytes) {
			return nil
		}
	}
	if validKeys == 0 {
		return errors.New("no valid Ed25519 public keys in pinned_pubkeys")
	}
	return errors.New("Ed25519 signature verification failed against all pinned public keys")
}

// ==============================
// 私有预审装配、冲突消解与版本比对辅助
// ==============================

type resolvedInspection struct {
	source   contracts.MarketSourceConfig
	listing  *ListingWire
	version  *VersionWire
	artifact *ArtifactWire
	proto    *corev1.MarketInspection
}

func (s *Service) inspectResolved(ctx context.Context, sourceID, listingID, requestedVersion string) (*resolvedInspection, error) {
	src, err := s.findSource(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	if IsAgentMarketplaceKind(src.Kind) {
		return s.inspectAgentMarketItem(ctx, *src, listingID)
	}
	listing, advisories, err := s.fetchListingDetail(ctx, *src, listingID)
	if err != nil {
		if errors.Is(err, errListingNotFound) {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonMarketArtifactNotFound,
				fmt.Sprintf("market item %q not found in source %q", listingID, src.ID),
				nil,
			))
		}
		s.recordSourceError(src.ID, err)
		return nil, classifyMarketUpstreamError(ctx, err, fmt.Sprintf("fetch market item %q from %q", listingID, src.ID))
	}
	s.recordSourceSuccess(src.ID, 0)

	ver, verErr := selectVersion(listing, requestedVersion)
	if verErr != nil {
		return nil, status.Errorf(codes.NotFound, "%v", verErr)
	}

	var compatWarnings []string
	if strings.EqualFold(ver.Status, "yanked") {
		compatWarnings = append(compatWarnings, "this version has been yanked due to a security or stability advisory")
	} else if strings.EqualFold(ver.Status, "unlisted") {
		compatWarnings = append(compatWarnings, "this version is unlisted by its publisher")
	}
	if adv := findMatchingAdvisory(listing, ver.Version, advisories); adv != nil && adv.Reason != "" {
		compatWarnings = append(compatWarnings, fmt.Sprintf("advisory (%s): %s", utility.FirstNonBlank(adv.Severity, "notice"), adv.Reason))
	}

	minDaemon := ver.MinDaemonVersion
	minProto := ver.MinPluginProtocol
	if listing.Compat != nil {
		if minDaemon == "" {
			minDaemon = listing.Compat.MinDaemonVersion
		}
		if minProto == 0 {
			minProto = listing.Compat.MinPluginProtocol
		}
	}
	if minProto > pluginsdk.ProtocolVersion {
		compatWarnings = append(compatWarnings, fmt.Sprintf("requires plugin protocol v%d (current daemon supports v%d)", minProto, pluginsdk.ProtocolVersion))
	}
	if minDaemon != "" && strings.TrimSpace(s.cfg.DaemonVersion) != "" {
		if compareVersions(s.cfg.DaemonVersion, minDaemon) < 0 {
			compatWarnings = append(compatWarnings, fmt.Sprintf("requires VerdorDaemon >= %s (current: %s)", minDaemon, s.cfg.DaemonVersion))
		}
	}

	selected, artWarns := SelectArtifact(ver.Artifacts, s.targetOS, s.targetArch)
	compatWarnings = append(compatWarnings, artWarns...)

	trustTier := DeriveTrustTier(listing, ver, selected)
	requiresApproval := trustTier == TrustTierT3

	installed := s.scanInstalledPlugins()
	suggestedID, idConflict, existingID := resolvePluginIDConflict(src.ID, listing.ID, installed)
	if idConflict {
		compatWarnings = append(compatWarnings, fmt.Sprintf("plugin ID %q is already installed from another source; suggested prefixed ID %q", existingID, suggestedID))
	}

	var existingSecrets map[string]string
	if !idConflict && existingID != "" && s.cfg.LoadSecrets != nil {
		existingSecrets, _ = s.cfg.LoadSecrets(existingID)
	}

	insProto := &corev1.MarketInspection{
		SourceId:                  src.ID,
		ListingId:                 listing.ID,
		SuggestedPluginId:         suggestedID,
		DisplayName:               utility.FirstNonBlank(listing.DisplayName, listing.ID),
		Section:                   normalizeSection(listing.Section, listing.Kind),
		Kind:                      listing.Kind,
		Version:                   ver.Version,
		TrustTier:                 trustTier,
		VerificationBadge:         normalizeVerificationBadge(*src, listing.VerificationBadge),
		SelectedArtifact:          artifactToProto(selected),
		Permissions:               append([]string(nil), listing.Permissions...),
		EnvRequirements:           extractEnvRequirementsWithVersion(listing, ver, existingSecrets),
		RequiresExecutionApproval: requiresApproval,
		CompatWarnings:            compatWarnings,
		IdConflict:                idConflict,
		ExistingPluginId:          existingID,
	}
	if listing.Abilities != nil {
		insProto.AbilitiesProvides = append([]string(nil), listing.Abilities.Provides...)
	}
	for _, m := range listing.McpServers {
		insProto.McpServers = append(insProto.McpServers, mcpWireToProto(m))
	}

	return &resolvedInspection{
		source:   *src,
		listing:  listing,
		version:  ver,
		artifact: selected,
		proto:    insProto,
	}, nil
}

func resolveLatestVersion(item *ListingWire) *VersionWire {
	if item == nil || len(item.Versions) == 0 {
		return nil
	}
	if want := strings.TrimSpace(item.LatestVersion); want != "" {
		for i := range item.Versions {
			if item.Versions[i].Version == want {
				cp := item.Versions[i]
				return &cp
			}
		}
	}
	var bestLive *VersionWire
	for i := range item.Versions {
		v := &item.Versions[i]
		if strings.EqualFold(v.Status, "yanked") || strings.EqualFold(v.Status, "unlisted") {
			continue
		}
		if bestLive == nil || compareVersions(v.Version, bestLive.Version) > 0 {
			cp := *v
			bestLive = &cp
		}
	}
	if bestLive != nil {
		return bestLive
	}
	cp := item.Versions[0]
	return &cp
}

func selectVersion(item *ListingWire, requested string) (*VersionWire, error) {
	if item == nil || len(item.Versions) == 0 {
		if strings.TrimSpace(item.LatestVersion) != "" {
			return &VersionWire{Version: item.LatestVersion, Status: "live"}, nil
		}
		return nil, fmt.Errorf("market item %q has no published versions", item.ID)
	}
	if req := strings.TrimSpace(requested); req != "" {
		for i := range item.Versions {
			if item.Versions[i].Version == req {
				cp := item.Versions[i]
				return &cp, nil
			}
		}
		return nil, fmt.Errorf("version %q not found for market item %q", req, item.ID)
	}
	v := resolveLatestVersion(item)
	if v == nil {
		return nil, fmt.Errorf("no installable version found for market item %q", item.ID)
	}
	return v, nil
}

func resolvePluginIDConflict(sourceID, listingID string, installed installedMarketIndex) (suggestedID string, conflict bool, existingID string) {
	// 若已安装相同 (sourceId, listingId)，直接沿用既有 pluginID 支持原地平滑升级。
	if inst, ok := installed.bySourceListing[sourceID+"\x00"+listingID]; ok && inst.PluginID != "" {
		return inst.PluginID, false, inst.PluginID
	}

	baseID := deriveBasePluginID(listingID)
	if !installed.existingDirs[baseID] {
		return baseID, false, ""
	}

	// 同名目录已存在且不属于同一 (sourceId, listingId)：严禁静默覆盖，生成带源前缀候选 ID。
	prefixed := sanitizePluginID(sourceID + "-" + baseID)
	if !installed.existingDirs[prefixed] {
		return prefixed, true, baseID
	}
	for n := 2; n < 100; n++ {
		suffix := fmt.Sprintf("-%d", n)
		cand := prefixed
		if len(cand)+len(suffix) > 48 {
			cand = strings.TrimRight(cand[:48-len(suffix)], "-")
		}
		cand += suffix
		if !installed.existingDirs[cand] {
			return cand, true, baseID
		}
	}
	return prefixed, true, baseID
}

func deriveBasePluginID(listingID string) string {
	trimmed := strings.Trim(strings.TrimSpace(listingID), "/")
	slug := trimmed
	if idx := strings.LastIndex(trimmed, "/"); idx >= 0 && idx+1 < len(trimmed) {
		slug = trimmed[idx+1:]
	}
	return sanitizePluginID(slug)
}

func sanitizePluginID(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	prevDash := false
	for _, r := range lower {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		default:
			if b.Len() > 0 && !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" || out[0] < 'a' || out[0] > 'z' {
		out = "mkt-" + out
		out = strings.TrimRight(out, "-")
	}
	if len(out) < 2 {
		out = "mkt-pkg"
	}
	if isReservedPluginID(out) {
		out = "mkt-" + out
	}
	if len(out) > 48 {
		out = strings.TrimRight(out[:48], "-")
	}
	if !pluginIDRegex.MatchString(out) {
		return "mkt-plugin"
	}
	return out
}

func sanitizeIdentifier(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	for _, r := range lower {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-':
			b.WriteRune(r)
		case r == '_' || r == ' ' || r == '/' || r == '.':
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" || out[0] < 'a' || out[0] > 'z' {
		out = "srv-" + out
		out = strings.TrimRight(out, "-")
	}
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}

var envPlaceholderRegex = regexp.MustCompile(`\$\{(?:SECRET:)?([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

func extractEnvRequirements(listing *ListingWire, existingSecrets map[string]string) []*corev1.ImportEnvRequirement {
	return extractEnvRequirementsWithVersion(listing, nil, existingSecrets)
}

func extractEnvRequirementsWithVersion(listing *ListingWire, ver *VersionWire, existingSecrets map[string]string) []*corev1.ImportEnvRequirement {
	if listing == nil {
		return nil
	}
	byName := make(map[string]*corev1.ImportEnvRequirement)
	addRef := func(name string, required bool, defVal, ref string) {
		name = strings.TrimSpace(name)
		if name == "" || name == "PATH" || name == "HOME" || name == "USERPROFILE" {
			return
		}
		cur, ok := byName[name]
		if !ok {
			_, isSet := existingSecrets[name]
			if isSet && strings.TrimSpace(existingSecrets[name]) == "" {
				isSet = false
			}
			cur = &corev1.ImportEnvRequirement{
				Name:         name,
				Required:     required,
				DefaultValue: defVal,
				IsSet:        isSet,
			}
			byName[name] = cur
		} else {
			if required {
				cur.Required = true
			}
			if cur.DefaultValue == "" && defVal != "" {
				cur.DefaultValue = defVal
			}
		}
		if ref != "" && !slices.Contains(cur.ReferencedBy, ref) {
			cur.ReferencedBy = append(cur.ReferencedBy, ref)
		}
	}

	addEnvList := func(list []EnvRequirementWire) {
		for _, er := range list {
			if len(er.ReferencedBy) == 0 {
				addRef(er.Name, er.Required, er.DefaultValue, "")
			} else {
				for _, ref := range er.ReferencedBy {
					addRef(er.Name, er.Required, er.DefaultValue, ref)
				}
			}
		}
	}
	addEnvList(listing.EnvRequirements)
	if ver != nil {
		addEnvList(ver.EnvRequirements)
	}

	scanStr := func(val, ref string) {
		for _, m := range envPlaceholderRegex.FindAllStringSubmatch(val, -1) {
			if len(m) < 2 {
				continue
			}
			defVal := ""
			if len(m) >= 3 {
				defVal = m[2]
			}
			addRef(m[1], defVal == "", defVal, ref)
		}
	}

	for _, srv := range listing.McpServers {
		ref := "mcp:" + utility.FirstNonBlank(srv.Name, srv.ID)
		scanStr(srv.URL, ref)
		for _, a := range srv.Args {
			scanStr(a, ref)
		}
		for _, v := range srv.Headers {
			scanStr(v, ref)
		}
		for _, v := range srv.Env {
			scanStr(v, ref)
		}
	}

	if len(byName) == 0 {
		return nil
	}
	names := make([]string, 0, len(byName))
	for k := range byName {
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]*corev1.ImportEnvRequirement, 0, len(names))
	for _, n := range names {
		out = append(out, byName[n])
	}
	return out
}

func findMatchingAdvisory(item *ListingWire, version string, globalAdvisories []AdvisoryWire) *AdvisoryWire {
	if item != nil && item.Advisory != nil {
		return item.Advisory
	}
	if item != nil {
		for i := range item.Versions {
			if item.Versions[i].Version == version {
				if item.Versions[i].Advisory != nil {
					return item.Versions[i].Advisory
				}
				if strings.EqualFold(item.Versions[i].Status, "yanked") {
					return &AdvisoryWire{
						ListingID: item.ID,
						Severity:  "high",
						Reason:    "version marked as yanked by market source",
						Yanked:    true,
					}
				}
			}
		}
	}
	for i := range globalAdvisories {
		adv := &globalAdvisories[i]
		if adv.ListingID != "" && item != nil && adv.ListingID != item.ID {
			continue
		}
		if len(adv.AffectedVersions) == 0 || slices.Contains(adv.AffectedVersions, "*") || slices.Contains(adv.AffectedVersions, version) {
			return adv
		}
	}
	return nil
}

func normalizeTrustTier(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case TrustTierT0:
		return TrustTierT0
	case TrustTierT1:
		return TrustTierT1
	case TrustTierT2:
		return TrustTierT2
	case TrustTierT3:
		return TrustTierT3
	default:
		return TrustTierT0
	}
}

func tierRank(t string) int {
	switch normalizeTrustTier(t) {
	case TrustTierT3:
		return 3
	case TrustTierT2:
		return 2
	case TrustTierT1:
		return 1
	default:
		return 0
	}
}

func maxTrustTier(a, b string) string {
	if tierRank(b) > tierRank(a) {
		return normalizeTrustTier(b)
	}
	return normalizeTrustTier(a)
}

func decodeHexOrBase64(raw string, wantLen int) ([]byte, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, errors.New("empty value")
	}
	if len(s) == wantLen*2 {
		if b, err := hex.DecodeString(s); err == nil && len(b) == wantLen {
			return b, nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) == wantLen {
			return b, nil
		}
	}
	return nil, fmt.Errorf("expected %d bytes encoded as hex or base64", wantLen)
}

// compareVersions 比较两个语义化版本号（容忍 v 前缀），返回 -1 / 0 / +1。
func compareVersions(a, b string) int {
	na := strings.TrimPrefix(strings.TrimSpace(a), "v")
	nb := strings.TrimPrefix(strings.TrimSpace(b), "v")
	if na == nb {
		return 0
	}
	pa, preA := splitSemverCore(na)
	pb, preB := splitSemverCore(nb)
	if pa != nil && pb != nil {
		for i := 0; i < 3; i++ {
			if pa[i] < pb[i] {
				return -1
			}
			if pa[i] > pb[i] {
				return 1
			}
		}
		if preA == preB {
			return 0
		}
		if preA == "" {
			return 1
		}
		if preB == "" {
			return -1
		}
		if preA < preB {
			return -1
		}
		return 1
	}
	if na < nb {
		return -1
	}
	return 1
}

func splitSemverCore(v string) ([]int, string) {
	if idx := strings.IndexByte(v, '+'); idx >= 0 {
		v = v[:idx]
	}
	pre := ""
	if idx := strings.IndexByte(v, '-'); idx >= 0 {
		pre = v[idx+1:]
		v = v[:idx]
	}
	parts := strings.Split(v, ".")
	if len(parts) == 0 || len(parts) > 3 {
		return nil, ""
	}
	nums := []int{0, 0, 0}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return nil, ""
		}
		nums[i] = n
	}
	return nums, pre
}
