package utility

import "maps"

// MergeStringMaps 返回独立副本，同名键以 override 为准；两者皆空时返回 nil。
func MergeStringMaps(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	maps.Copy(out, base)
	maps.Copy(out, override)
	return out
}
