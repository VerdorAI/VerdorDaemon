package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
		case "direct", "hub", "bamboo_capabilities", "harness_pool", "update", "rollback", "browser", "computer_use", "automation":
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
