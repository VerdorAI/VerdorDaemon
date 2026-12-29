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
		"notebook_path", "notebookpath",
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

// IsStubToolInput 判断工具入参 JSON 是否为空、空对象或仅含路径占位字段（如 {"path":"..."}）。
func IsStubToolInput(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(trimmed), &obj) != nil || len(obj) == 0 {
		return true
	}
	for k := range obj {
		if !ToolPathKey(k) {
			return false
		}
	}
	return true
}

// IsRicherToolInput 判断新到达的入参是否比既有入参携带更多有效业务字段（避免精简占位反向覆写完整入参）。
func IsRicherToolInput(previous, next string) bool {
	nextTrim := strings.TrimSpace(next)
	if nextTrim == "" || nextTrim == "{}" || nextTrim == "null" {
		return false
	}
	var nextObj map[string]json.RawMessage
	if json.Unmarshal([]byte(nextTrim), &nextObj) != nil || len(nextObj) == 0 {
		return false
	}
	prevTrim := strings.TrimSpace(previous)
	if prevTrim == "" || prevTrim == "{}" || prevTrim == "null" {
		return true
	}
	if prevTrim == nextTrim {
		return false
	}
	prevStub := IsStubToolInput(prevTrim)
	nextStub := IsStubToolInput(nextTrim)
	if nextStub {
		return false
	}
	if prevStub {
		return true
	}
	// 两者皆为非占位对象时，若新入参字段数更多或体积显著更大则视为更完整
	var prevObj map[string]json.RawMessage
	if json.Unmarshal([]byte(prevTrim), &prevObj) != nil {
		return true
	}
	if len(nextObj) > len(prevObj) {
		return true
	}
	return len(nextTrim) > len(prevTrim)
}

// PreserveToolPath 仅补回缺失的目标，且严禁同路径精简占位反向覆写已有完整编辑参数（BUG 0130）。
func PreserveToolPath(previous, next string) string {
	if previous == "" || previous == "{}" || previous == next {
		return next
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(next), &obj) != nil || len(obj) == 0 {
		return previous
	}
	var old map[string]json.RawMessage
	oldValid := json.Unmarshal([]byte(previous), &old) == nil
	nextPath := ToolInputPath(obj)
	if oldValid && !IsStubToolInput(previous) && IsStubToolInput(next) {
		prevPath := ToolInputPath(old)
		if nextPath == "" || nextPath == prevPath {
			return previous
		}
	}
	if nextPath != "" {
		return next
	}
	if !oldValid {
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
