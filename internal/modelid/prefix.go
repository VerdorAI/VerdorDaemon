package modelid

import "strings"

// StripProviderPrefix 仅移除与已知供应商匹配的连续前缀，不推断供应商或清空模型名。
func StripProviderPrefix(provider, id string) string {
	for provider != "" {
		left, right, ok := strings.Cut(id, "/")
		if !ok || !strings.EqualFold(strings.TrimSpace(left), provider) {
			break
		}
		right = strings.TrimSpace(right)
		if right == "" {
			break
		}
		id = right
	}
	return id
}
