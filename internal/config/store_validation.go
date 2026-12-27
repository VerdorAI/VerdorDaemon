package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ValidateDirectAdvertiseAddrs 校验并规范化 settings.json direct.advertise_addrs 列表：
// 最多 8 条，单条不超过 128 字节，且必须为合法的 host:port（端口 1..65535，无控制或空白字符）。
func ValidateDirectAdvertiseAddrs(addrs []string) ([]string, error) {
	if len(addrs) > contracts.MaxDirectAdvertiseAddrs {
		meta := map[string]string{
			"limit":  strconv.Itoa(contracts.MaxDirectAdvertiseAddrs),
			"actual": strconv.Itoa(len(addrs)),
		}
		return nil, contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigInvalid,
			fmt.Sprintf("direct.advertise_addrs exceeds maximum %d entries (got %d)", contracts.MaxDirectAdvertiseAddrs, len(addrs)),
			meta,
		).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, meta))
	}
	if len(addrs) == 0 {
		return nil, nil
	}
	cleaned := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	for _, raw := range addrs {
		addr := strings.TrimSpace(raw)
		if addr == "" {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigInvalid,
				"direct.advertise_addrs entry cannot be empty",
				nil,
			).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, nil))
		}
		if len(addr) > contracts.MaxDirectAdvertiseAddrBytes {
			meta := map[string]string{
				"limit":  strconv.Itoa(contracts.MaxDirectAdvertiseAddrBytes),
				"actual": strconv.Itoa(len(addr)),
			}
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigInvalid,
				fmt.Sprintf("direct.advertise_addrs entry %q exceeds %d bytes", addr, contracts.MaxDirectAdvertiseAddrBytes),
				meta,
			).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, meta))
		}
		for _, r := range addr {
			if unicode.IsSpace(r) || unicode.IsControl(r) {
				return nil, contracts.NewCodedError(
					contracts.ErrConfigInvalid,
					contracts.ReasonConfigInvalid,
					fmt.Sprintf("direct.advertise_addrs entry %q contains illegal whitespace or control character", addr),
					nil,
				).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, nil))
			}
		}
		host, portStr, err := net.SplitHostPort(addr)
		if err != nil || strings.TrimSpace(host) == "" {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigInvalid,
				fmt.Sprintf("direct.advertise_addrs entry %q must be a valid host:port", addr),
				nil,
			).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, nil))
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigInvalid,
				fmt.Sprintf("direct.advertise_addrs entry %q has invalid port %q", addr, portStr),
				nil,
			).WithViolations(contracts.NewFieldViolation("direct_advertise_addrs", contracts.ReasonConfigInvalid, nil))
		}
		if _, dup := seen[addr]; dup {
			continue
		}
		seen[addr] = struct{}{}
		cleaned = append(cleaned, addr)
	}
	return cleaned, nil
}

// ValidateCustomDiscoveryDirs 校验并规范化 settings.json plugins.custom_discovery_dirs（design/0087）：
// - 最多 MaxCustomDiscoveryDirs（16）条，自动去重；
// - 拒绝空串、相对路径与含 ".." 上级跳转段的路径；
// - 拒绝目标及非系统标准软链祖先（防软链逃逸）；
// - 拒绝根目录、$HOME 自身及其祖先、系统目录、敏感凭据目录及 Verdor 运行根（~/.verdor / verdorRoot）；
// - 校验目标真实存在且为目录。
func ValidateCustomDiscoveryDirs(raw []string, homeDir, verdorRoot string) ([]string, error) {
	if len(raw) > contracts.MaxCustomDiscoveryDirs {
		meta := map[string]string{
			"limit":  strconv.Itoa(contracts.MaxCustomDiscoveryDirs),
			"actual": strconv.Itoa(len(raw)),
		}
		return nil, contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonDiscoveryDirLimitExceeded,
			fmt.Sprintf("plugins.custom_discovery_dirs exceeds maximum %d entries (got %d)", contracts.MaxCustomDiscoveryDirs, len(raw)),
			meta,
		).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirLimitExceeded, meta))
	}
	if len(raw) == 0 {
		return []string{}, nil
	}

	resolvedHome := strings.TrimSpace(homeDir)
	if resolvedHome == "" {
		if h, err := os.UserHomeDir(); err == nil {
			resolvedHome = h
		}
	}
	if resolvedHome != "" {
		resolvedHome = filepath.Clean(resolvedHome)
		if evalHome, err := filepath.EvalSymlinks(resolvedHome); err == nil {
			resolvedHome = filepath.Clean(evalHome)
		}
	}

	resolvedVerdor := strings.TrimSpace(verdorRoot)
	if resolvedVerdor != "" {
		resolvedVerdor = filepath.Clean(resolvedVerdor)
		if evalVerdor, err := filepath.EvalSymlinks(resolvedVerdor); err == nil {
			resolvedVerdor = filepath.Clean(evalVerdor)
		}
	}

	cleaned := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))

	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirRelativeForbidden,
				"custom discovery directory cannot be empty",
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirRelativeForbidden, nil))
		}
		if hasDotDotSegment(trimmed) {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirRelativeForbidden,
				fmt.Sprintf("custom discovery directory %q cannot contain '..' segments", trimmed),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirRelativeForbidden, nil))
		}

		expanded := trimmed
		if trimmed == "~" {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirForbiddenPath,
				"home directory itself cannot be added as a custom discovery directory",
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirForbiddenPath, nil))
		}
		if strings.HasPrefix(trimmed, "~/") || (runtime.GOOS == "windows" && strings.HasPrefix(trimmed, `~\`)) {
			if resolvedHome == "" {
				return nil, contracts.NewCodedError(
					contracts.ErrConfigInvalid,
					contracts.ReasonDiscoveryDirRelativeForbidden,
					"unable to resolve home directory for '~/' path",
					nil,
				).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirRelativeForbidden, nil))
			}
			expanded = filepath.Join(resolvedHome, trimmed[2:])
		}
		if !filepath.IsAbs(expanded) {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirRelativeForbidden,
				fmt.Sprintf("custom discovery directory %q must be an absolute path", trimmed),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirRelativeForbidden, nil))
		}

		cleanPath := filepath.Clean(expanded)
		if isForbiddenDiscoveryDirPath(cleanPath, resolvedHome, resolvedVerdor) {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirForbiddenPath,
				fmt.Sprintf("custom discovery directory %q is forbidden for security reasons", cleanPath),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirForbiddenPath, nil))
		}

		// 检查目标本身及用户可控路径上的符号链接。
		linfo, err := os.Lstat(cleanPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, contracts.WrapCodedError(
					contracts.ErrNotFound,
					contracts.ReasonDiscoveryDirNotFound,
					err,
					fmt.Sprintf("custom discovery directory %q does not exist", cleanPath),
					nil,
				).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirNotFound, nil))
			}
			return nil, fmt.Errorf("stat custom discovery directory %q: %w", cleanPath, err)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirSymlinkForbidden,
				fmt.Sprintf("custom discovery directory %q cannot be a symbolic link", cleanPath),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirSymlinkForbidden, nil))
		}
		if !linfo.IsDir() {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirNotDirectory,
				fmt.Sprintf("custom discovery path %q is not a directory", cleanPath),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirNotDirectory, nil))
		}

		evalPath, evalErr := filepath.EvalSymlinks(cleanPath)
		if evalErr != nil {
			return nil, fmt.Errorf("resolve custom discovery directory %q: %w", cleanPath, evalErr)
		}
		evalPath = filepath.Clean(evalPath)
		if hasDisallowedAncestorSymlink(cleanPath, evalPath) {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirSymlinkForbidden,
				fmt.Sprintf("custom discovery directory %q has a symbolic link in its parent path", cleanPath),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirSymlinkForbidden, nil))
		}
		if isForbiddenDiscoveryDirPath(evalPath, resolvedHome, resolvedVerdor) {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonDiscoveryDirForbiddenPath,
				fmt.Sprintf("custom discovery directory %q resolves to a forbidden path", cleanPath),
				nil,
			).WithViolations(contracts.NewFieldViolation("custom_discovery_dirs", contracts.ReasonDiscoveryDirForbiddenPath, nil))
		}

		if _, dup := seen[evalPath]; dup {
			continue
		}
		seen[evalPath] = struct{}{}
		cleaned = append(cleaned, evalPath)
	}
	return cleaned, nil
}

func hasDotDotSegment(p string) bool {
	normalized := strings.ReplaceAll(p, "\\", "/")
	for _, seg := range strings.Split(normalized, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func hasDisallowedAncestorSymlink(cleanPath, evalPath string) bool {
	if cleanPath == evalPath {
		return false
	}
	// 允许 macOS 标准 OS 顶层别名 /var -> /private/var 与 /tmp -> /private/tmp。
	if runtime.GOOS == "darwin" {
		if strings.HasPrefix(cleanPath, "/var/") && "/private"+cleanPath == evalPath {
			return false
		}
		if strings.HasPrefix(cleanPath, "/tmp/") && "/private"+cleanPath == evalPath {
			return false
		}
	}
	// Windows 下 8.3 短文件名（如 RUNNER~1 -> runneradmin）或盘符大小写差异会导致 cleanPath != evalPath；
	// 逐级 Lstat 严查整条路径链无符号链接或重解析点（Junction/Mount Point），仅放行指向同一目录的纯名称规范化。
	if runtime.GOOS == "windows" {
		cur := cleanPath
		for {
			info, err := os.Lstat(cur)
			if err != nil {
				return true
			}
			if info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
				return true
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		cleanInfo, err1 := os.Stat(cleanPath)
		evalInfo, err2 := os.Stat(evalPath)
		if err1 == nil && err2 == nil && os.SameFile(cleanInfo, evalInfo) {
			return false
		}
	}
	return true
}

func isPathEqualOrDescendant(path, base string) bool {
	if base == "" {
		return false
	}
	rel, err := filepath.Rel(base, path)
	if err != nil {
		return false
	}
	return rel == "." || (!strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != "..")
}

func isForbiddenDiscoveryDirPath(candidate, homeDir, verdorRoot string) bool {
	p := filepath.Clean(candidate)
	// 1. 拒绝文件系统根目录（/ 或 C:\）。
	if filepath.Dir(p) == p {
		return true
	}
	// 2. 拒绝 $HOME 自身及其任意祖先目录（如 /Users）。
	if homeDir != "" {
		if isPathEqualOrDescendant(homeDir, p) {
			return true
		}
		// 拒绝家目录下的敏感凭据与 Verdor 默认目录。
		sensitiveHomeSubs := []string{
			".ssh",
			".aws",
			".gnupg",
			".kube",
			".docker",
			".verdor",
		}
		for _, sub := range sensitiveHomeSubs {
			if isPathEqualOrDescendant(p, filepath.Join(homeDir, sub)) {
				return true
			}
		}
	}
	// 3. 拒绝当前运行实例的 Verdor 根目录（防自环扫描）。
	if verdorRoot != "" && isPathEqualOrDescendant(p, verdorRoot) {
		return true
	}
	// 4. 拒绝系统目录。
	if runtime.GOOS == "windows" {
		lower := strings.ToLower(p)
		for _, prefix := range []string{`c:\windows`, `c:\program files`, `c:\program files (x86)`, `c:\programdata`} {
			if lower == prefix || strings.HasPrefix(lower, prefix+`\`) {
				return true
			}
		}
		return false
	}
	exactForbidden := map[string]struct{}{
		"/var":         {},
		"/private":     {},
		"/private/var": {},
		"/tmp":         {},
		"/private/tmp": {},
	}
	if _, bad := exactForbidden[p]; bad {
		return true
	}
	forbiddenRoots := []string{
		"/etc",
		"/private/etc",
		"/usr",
		"/bin",
		"/sbin",
		"/proc",
		"/sys",
		"/dev",
		"/System",
		"/Library",
		"/var/log",
		"/var/run",
		"/var/db",
		"/var/lib",
		"/var/spool",
		"/private/var/log",
		"/private/var/run",
		"/private/var/db",
	}
	for _, root := range forbiddenRoots {
		if isPathEqualOrDescendant(p, root) {
			return true
		}
	}
	return false
}

// ==============================
// 私有严格 snake_case 与模型引用校验器
// ==============================

// forbiddenCamelCaseKeys 列出常见但禁止出现在 Verdor 配置文件中的 camelCase 键名。
var forbiddenCamelCaseKeys = map[string]struct{}{
	"baseUrl":                       {},
	"apiKey":                        {},
	"authHeader":                    {},
	"contextWindow":                 {},
	"maxTokens":                     {},
	"thinkingLevelMap":              {},
	"modelOverrides":                {},
	"inputLimits":                   {},
	"promptCache":                   {},
	"samplingParams":                {},
	"samplingParamsByThinkingLevel": {},
	"cacheRead":                     {},
	"cacheWrite":                    {},
	"defaultProvider":               {},
	"defaultModel":                  {},
	"defaultThinkingLevel":          {},
	"credentialRef":                 {},
	"listenAddr":                    {},
	"socketPath":                    {},
	"mcpServers":                    {},
	"binaryPath":                    {},
	"defaultPermissionMode":         {},
	"injectVerdorApi":               {},
	"injectVerdorAPI":               {},
	"modelsProvider":                {},
	"nodeCredential":                {},
	"bearerToken":                   {},
	"maxWidth":                      {},
	"maxHeight":                     {},
	"authType":                      {},
	"accessToken":                   {},
	"refreshToken":                  {},
	"bambooCapabilities":            {},
	"outputLocale":                  {},
	"displayName":                   {},
	"presetId":                      {},
	"authOptional":                  {},
	"providerId":                    {},
	"modelId":                       {},
	"thinkingLevel":                 {},
	"allowRemoteUpdate":             {},
	"updateChannel":                 {},
	"enableAcpElicitation":          {},
	"enableACPElicitation":          {},
	"autoArchiveIdleDays":           {},
	"archivedWorktreeMaxCount":      {},
	"archivedWorktreeTtlDays":       {},
	"archiveSnapshotRetentionDays":  {},
	"maxRollbackCheckpoints":        {},
	"maxCheckpoints":                {},
	"allowInternalCookies":          {},
	"allowBrowserInternalCookies":   {},
	"browserUseEnabled":             {},
	"enableFullCdpAccess":           {},
	"enableFullCDPAccess":           {},
	"browserUseAllowedDomains":      {},
	"browserExecutablePath":         {},
	"executablePath":                {},
	"persistenceMode":               {},
	"browserPersistenceMode":        {},
	"marketSources":                 {},
	"pinnedPubkeys":                 {},
	"authSecretRef":                 {},
	"startupTimeoutSec":             {},
	"toolTimeoutSec":                {},
	"toolApprovalOverrides":         {},
	"computerUse":                   {},
	"computerUseEnabled":            {},
	"computerUseImagesEnabled":      {},
	"imagesEnabled":                 {},
	"defaultAccountId":              {},
	"defaultAccountID":              {},
	"accountId":                     {},
	"accountID":                     {},
	"authMode":                      {},
	"maskedIdentity":                {},
	"planLabel":                     {},
	"createdUnixMs":                 {},
	"lastUsedUnixMs":                {},
	"harnessAccounts":               {},
	"modelCatalogBindings":          {},
	"bindingId":                     {},
	"bindingID":                     {},
	"scopeProviderId":               {},
	"scopeProviderID":               {},
	"catalogRef":                    {},
	"cachedContextWindow":           {},
	"cachedMaxTokens":               {},
	"cachedDisplayName":             {},
	"updatedUnixMs":                 {},
	"autoEnabled":                   {},
	"allowPublicWan":                {},
	"allowPublicWAN":                {},
	"advertiseEndpointsToHub":       {},
	"lanBeaconEnabled":              {},
	"advertiseAddrs":                {},
	"clientTokens":                  {},
	"credentialId":                  {},
	"credentialID":                  {},
	"clientId":                      {},
	"clientID":                      {},
	"deviceName":                    {},
	"clientKind":                    {},
	"tokenPrefix":                   {},
	"tokenHashSha256":               {},
	"tokenHashSHA256":               {},
	"originKind":                    {},
	"expiresUnixMs":                 {},
	"autoListenPort":                {},
	"autoUseGlobal":                 {},
	"discoveryTrustMode":            {},
	"autoDiscoverWorkspace":         {},
	"builtinMarketEnabled":          {},
	"autoLocalMarkets":              {},
	"localMarketProviders":          {},
	"autoCheckUpdates":              {},
	"customDiscoveryDirs":           {},
	"disabledPlugins":               {},
	"networkProxy":                  {},
	"usePerProtocol":                {},
	"bypassPrivateRanges":           {},
	"bypassList":                    {},
	"applyToHarnesses":              {},
	"applyToTerminal":               {},
	"updatedAtUnixMs":               {},
	"endpointKey":                   {},
}

func isForbiddenCamelKey(key string) bool {
	if _, bad := forbiddenCamelCaseKeys[key]; bad {
		return true
	}
	// 拒绝受管配置对象中任意其余 camelCase 或 PascalCase 键名。
	hasLower := false
	hasUpper := false
	for i, r := range key {
		if i == 0 && r >= 'A' && r <= 'Z' {
			return true
		}
		if r >= 'a' && r <= 'z' {
			hasLower = true
		}
		if r >= 'A' && r <= 'Z' {
			hasUpper = true
		}
	}
	return hasLower && hasUpper
}

func validateSettingsRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: settings.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		switch k {
		case "direct", "hub", "bamboo_capabilities", "harness_pool", "update", "rollback", "browser", "computer_use", "automation", "plugins", "network_proxy":
			if obj, ok := v.(map[string]any); ok {
				if err := validateNoForbiddenCamelCase(obj, k, nil); err != nil {
					return err
				}
			}
		case "hubs":
			if arr, ok := v.([]any); ok {
				for idx, elem := range arr {
					if obj, ok := elem.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(obj, fmt.Sprintf("hubs[%d]", idx), nil); err != nil {
							return err
						}
					}
				}
			}
		case "harnesses":
			if hmap, ok := v.(map[string]any); ok {
				for hname, hval := range hmap {
					if hobj, ok := hval.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(hobj, "harnesses."+hname, map[string]bool{"options": true}); err != nil {
							return err
						}
					}
				}
			}
		case "custom_acp_providers":
			if cmap, ok := v.(map[string]any); ok {
				for slug, cval := range cmap {
					if err := ValidateCustomACPSlug(slug); err != nil {
						return fmt.Errorf("%w: settings.json custom_acp_providers key %q: %v", contracts.ErrConfigInvalid, slug, err)
					}
					if cobj, ok := cval.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(cobj, "custom_acp_providers."+slug, map[string]bool{"env": true}); err != nil {
							return err
						}
					}
				}
			}
		case "mcp_servers":
			if arr, ok := v.([]any); ok {
				for idx, elem := range arr {
					if obj, ok := elem.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(obj, fmt.Sprintf("mcp_servers[%d]", idx), map[string]bool{"env": true, "headers": true, "tool_approval_overrides": true}); err != nil {
							return err
						}
					}
				}
			}
		case "market_sources":
			if arr, ok := v.([]any); ok {
				for idx, elem := range arr {
					if obj, ok := elem.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(obj, fmt.Sprintf("market_sources[%d]", idx), nil); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func validateModelsRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: models.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		switch k {
		case "providers":
			pmap, ok := v.(map[string]any)
			if !ok {
				if v == nil {
					continue
				}
				return fmt.Errorf("%w: models.json providers must be a JSON object", contracts.ErrConfigInvalid)
			}
			for pid, pval := range pmap {
				pobj, ok := pval.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: models.json provider %q must be a JSON object", contracts.ErrConfigInvalid, pid)
				}
				// 跳过 HTTP 请求头透传映射及 model_overrides 下的模型 ID 键名。
				for pk, pv := range pobj {
					if isForbiddenCamelKey(pk) {
						return fmt.Errorf("%w: models.json provider %q key %q must be snake_case", contracts.ErrConfigInvalid, pid, pk)
					}
					switch pk {
					case "headers":
						// 外部 HTTP 请求头按原样大小写保留，不作 snake_case 限制。
					case "model_overrides":
						if moMap, ok := pv.(map[string]any); ok {
							for mid, mval := range moMap {
								if mobj, ok := mval.(map[string]any); ok {
									if err := validateNoForbiddenCamelCase(mobj, "providers."+pid+".model_overrides."+mid, map[string]bool{"headers": true}); err != nil {
										return err
									}
								}
							}
						}
					case "models":
						if arr, ok := pv.([]any); ok {
							for idx, elem := range arr {
								if mobj, ok := elem.(map[string]any); ok {
									if err := validateNoForbiddenCamelCase(mobj, fmt.Sprintf("providers.%s.models[%d]", pid, idx), map[string]bool{"headers": true}); err != nil {
										return err
									}
								}
							}
						}
					default:
						if sub, ok := pv.(map[string]any); ok {
							if err := validateNoForbiddenCamelCase(sub, "providers."+pid+"."+pk, map[string]bool{"headers": true}); err != nil {
								return err
							}
						}
					}
				}
			}
		case "model_catalog_bindings":
			if v == nil {
				continue
			}
			arr, ok := v.([]any)
			if !ok {
				return fmt.Errorf("%w: models.json model_catalog_bindings must be a JSON array", contracts.ErrConfigInvalid)
			}
			for idx, elem := range arr {
				obj, ok := elem.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: models.json model_catalog_bindings[%d] must be a JSON object", contracts.ErrConfigInvalid, idx)
				}
				if err := validateNoForbiddenCamelCase(obj, fmt.Sprintf("model_catalog_bindings[%d]", idx), nil); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateAuthRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: auth.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		switch k {
		case "relay":
			if obj, ok := v.(map[string]any); ok {
				// 跳过 relay.nodes 子树中以 URL 为键的映射项，同时继续严格校验 relay 顶层键名。
				if err := validateNoForbiddenCamelCase(obj, k, map[string]bool{"nodes": true}); err != nil {
					return err
				}
			}
		case "direct":
			if obj, ok := v.(map[string]any); ok {
				if err := validateNoForbiddenCamelCase(obj, k, nil); err != nil {
					return err
				}
			}
		case "proxy":
			if obj, ok := v.(map[string]any); ok {
				if err := validateNoForbiddenCamelCase(obj, k, nil); err != nil {
					return err
				}
			}
		case "models_provider":
			if pmap, ok := v.(map[string]any); ok {
				for pid, pval := range pmap {
					if pobj, ok := pval.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(pobj, "models_provider."+pid, map[string]bool{"extra": true}); err != nil {
							return err
						}
					}
				}
			}
		case "harness_accounts":
			if pmap, ok := v.(map[string]any); ok {
				for pid, pval := range pmap {
					if amap, ok := pval.(map[string]any); ok {
						for aid, aval := range amap {
							if aobj, ok := aval.(map[string]any); ok {
								if err := validateNoForbiddenCamelCase(aobj, "harness_accounts."+pid+"."+aid, map[string]bool{"env": true}); err != nil {
									return err
								}
							}
						}
					}
				}
			}
		}
	}
	return nil
}

func validateNoForbiddenCamelCase(obj map[string]any, prefix string, skipSubtree map[string]bool) error {
	for k, v := range obj {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: key %q under %s must be snake_case", contracts.ErrConfigInvalid, k, prefix)
		}
		if skipSubtree != nil && skipSubtree[k] {
			continue
		}
		switch typed := v.(type) {
		case map[string]any:
			if err := validateNoForbiddenCamelCase(typed, prefix+"."+k, skipSubtree); err != nil {
				return err
			}
		case []any:
			for idx, elem := range typed {
				if sub, ok := elem.(map[string]any); ok {
					if err := validateNoForbiddenCamelCase(sub, fmt.Sprintf("%s.%s[%d]", prefix, k, idx), skipSubtree); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func validateDefaultModelReference(settingsCfg *contracts.SettingsConfig, modelsCfg *contracts.ModelsConfig) error {
	if settingsCfg.DefaultModel != "" && settingsCfg.DefaultProvider == "" {
		return contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigDefaultModelMissingProvider,
			fmt.Sprintf("default_model %q set without default_provider", settingsCfg.DefaultModel),
			map[string]string{"model_id": settingsCfg.DefaultModel},
		).WithViolations(contracts.NewFieldViolation("default_provider", contracts.ReasonConfigDefaultModelMissingProvider, nil))
	}
	if settingsCfg.DefaultProvider == "" {
		return nil
	}
	prov, ok := modelsCfg.Providers[settingsCfg.DefaultProvider]
	if !ok {
		return contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigInvalid,
			fmt.Sprintf("default_provider %q not found in models.json", settingsCfg.DefaultProvider),
			map[string]string{"provider_id": settingsCfg.DefaultProvider},
		).WithViolations(contracts.NewFieldViolation("default_provider", contracts.ReasonConfigInvalid, nil))
	}
	if settingsCfg.DefaultModel == "" {
		return nil
	}
	for _, mdl := range prov.Models {
		if mdl.ID == settingsCfg.DefaultModel {
			return nil
		}
	}
	return contracts.NewCodedError(
		contracts.ErrConfigInvalid,
		contracts.ReasonConfigInvalid,
		fmt.Sprintf("default_model %q not found under provider %q", settingsCfg.DefaultModel, settingsCfg.DefaultProvider),
		map[string]string{
			"provider_id": settingsCfg.DefaultProvider,
			"model_id":    settingsCfg.DefaultModel,
		},
	).WithViolations(contracts.NewFieldViolation("default_model", contracts.ReasonConfigInvalid, nil))
}

// ValidateNetworkProxyConfig 校验并规范化 settings.json 中的 network_proxy 分区（design/0089）。
func ValidateNetworkProxyConfig(cfg *contracts.NetworkProxyConfig) error {
	if cfg == nil {
		return nil
	}
	mode, ok := contracts.NormalizeProxyMode(cfg.Mode)
	if !ok {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProxyInvalidMode,
			fmt.Sprintf("unsupported network_proxy.mode %q", cfg.Mode),
			nil,
		).WithViolations(contracts.NewFieldViolation("network_proxy.mode", contracts.ReasonProxyInvalidMode, nil))
	}
	cfg.Mode = mode

	if cfg.Unified != nil {
		if err := ValidateProxyEndpointConfig("network_proxy.unified", cfg.Unified); err != nil {
			return err
		}
	}
	if cfg.HTTP != nil {
		if err := ValidateProxyEndpointConfig("network_proxy.http", cfg.HTTP); err != nil {
			return err
		}
	}
	if cfg.HTTPS != nil {
		if err := ValidateProxyEndpointConfig("network_proxy.https", cfg.HTTPS); err != nil {
			return err
		}
	}
	if cfg.SOCKS5 != nil {
		if err := ValidateProxyEndpointConfig("network_proxy.socks5", cfg.SOCKS5); err != nil {
			return err
		}
	}

	if mode == contracts.ProxyModeManual {
		if contracts.ResolveProxyUsePerProtocol(cfg) {
			if cfg.HTTP == nil && cfg.HTTPS == nil && cfg.SOCKS5 == nil {
				return contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonProxyInvalidHost,
					"manual per-protocol proxy requires at least one proxy endpoint",
					nil,
				).WithViolations(contracts.NewFieldViolation("network_proxy.http.host", contracts.ReasonProxyInvalidHost, nil))
			}
		} else if cfg.Unified == nil {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProxyInvalidHost,
				"manual proxy requires a unified proxy endpoint",
				nil,
			).WithViolations(contracts.NewFieldViolation("network_proxy.unified.host", contracts.ReasonProxyInvalidHost, nil))
		}
	}

	if cfg.BypassList != nil {
		cleaned, err := netproxy.ValidateBypassList(*cfg.BypassList)
		if err != nil {
			return err
		}
		cfg.BypassList = &cleaned
	}
	return nil
}

// ValidateProxyEndpointConfig 校验单个代理服务器端点配置（协议、主机、端口，严禁 userinfo 与控制字符）。
func ValidateProxyEndpointConfig(fieldPrefix string, ep *contracts.ProxyEndpointConfig) error {
	if ep == nil {
		return nil
	}
	proto, ok := contracts.NormalizeProxyProtocol(ep.Protocol)
	if !ok {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProxyInvalidProtocol,
			fmt.Sprintf("unsupported proxy protocol %q", ep.Protocol),
			nil,
		).WithViolations(contracts.NewFieldViolation(fieldPrefix+".protocol", contracts.ReasonProxyInvalidProtocol, nil))
	}
	ep.Protocol = proto

	host := strings.TrimSpace(ep.Host)
	if host == "" || len(host) > 255 || strings.Contains(host, "@") || strings.Contains(host, "://") || strings.ContainsAny(host, "/\\?#") {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProxyInvalidHost,
			fmt.Sprintf("invalid proxy host %q", ep.Host),
			nil,
		).WithViolations(contracts.NewFieldViolation(fieldPrefix+".host", contracts.ReasonProxyInvalidHost, nil))
	}
	for _, r := range host {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProxyInvalidHost,
				fmt.Sprintf("proxy host %q contains illegal whitespace or control character", ep.Host),
				nil,
			).WithViolations(contracts.NewFieldViolation(fieldPrefix+".host", contracts.ReasonProxyInvalidHost, nil))
		}
	}
	ep.Host = host

	if ep.Port == 0 {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProxyInvalidPort,
			"proxy port must be between 1 and 65535",
			nil,
		).WithViolations(contracts.NewFieldViolation(fieldPrefix+".port", contracts.ReasonProxyInvalidPort, nil))
	}
	return nil
}
