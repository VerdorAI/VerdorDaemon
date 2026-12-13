package harness

import (
	"encoding/json"
	"strings"
)

// ToolPathKey 判断工具入参顶层字段是否表示文件目标。
func ToolPathKey(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "path", "file_path", "filepath", "target_file", "targetfile",
		"absolute_path", "absolutepath", "target_path", "targetpath",
		"file", "filename", "uri":
		return true
	}
	return false
}

// ToolInputPath 只读取明确的顶层目标，优先采用标准 path。
func ToolInputPath(obj map[string]json.RawMessage) string {
	var key, path string
	for k, raw := range obj {
		if !ToolPathKey(k) || (key != "" && k >= key && k != "path") {
			continue
		}
		var value string
		if json.Unmarshal(raw, &value) == nil && strings.TrimSpace(value) != "" {
			if k == "path" {
				return value
			}
			key, path = k, value
		}
	}
	return path
}

// PreserveToolPath 仅补回缺失的目标，不把旧编辑内容混入新参数。
func PreserveToolPath(previous, next string) string {
	if previous == "" || previous == "{}" || previous == next {
		return next
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(next), &obj) != nil || len(obj) == 0 {
		return previous
	}
	if ToolInputPath(obj) != "" {
		return next
	}
	var old map[string]json.RawMessage
	if json.Unmarshal([]byte(previous), &old) != nil {
		return next
	}
	path := ToolInputPath(old)
	if path == "" {
		return next
	}
	obj["path"], _ = json.Marshal(path)
	encoded, _ := json.Marshal(obj)
	return string(encoded)
}
