package external

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
)

// ==============================
// 私有外部子代理绑定状态与三态 Patch 应用
// ==============================

// acpSubagentBinding 记录外部 ACP 代理通过 subagent_update 宣告的受限只读子代理元数据与原始三态目录声明。
//
// 安全约定：本结构严禁缓存静态沙箱根目录，仅保存子代理声明的原始 cwd 与 additionalDirectories；
// 每次 fs/read_text_file 或 fs/write_text_file 回调均须通过 [resolveSubagentSandboxRoots]
// 动态读取父会话当前最新的 sandboxAllowedRoots 实时求交集，确保父会话热摘除虚拟项目挂载后子代理权限即刻吊销。
type acpSubagentBinding struct {
	ChildSessionID   acp.SessionId // 子代理在所有 ACP 报文中的不透明会话 ID
	Parent           *acpSession   // 最终归属的顶层父 ACP 会话实例
	ParentSubagentID string        // 多级嵌套子代理时的直接父子代理 ID；由顶层父会话直接派生时为空
	ParentToolCallID string        // 顶层或上级会话中通过 SessionReference 关联该子代理的工具调用 ID
	Title            string        // 父会话视角赋予子代理的展示标题
	Description      string        // 子代理职责或当前任务说明
	Model            string        // 子代理实际使用或声明的模型标识（已过滤占位词）
	State            string        // 归一化前台状态（"running" | "idle" | "requires_action" | "unknown" | "" | "_*"）
	IdleReason       string        // 子代理处于 idle 状态时的细分结束原因
	CanCancel        bool          // 代理是否通过 capabilities.cancel 显式授权客户端单独取消该子代理
	HasCWD           bool          // 是否存在有效声明的 cwd（true 且 CWD!="" 表示显式指定，false 表示继承父目录）
	CWD              string        // 子代理声明的工作目录绝对路径
	HasAddDirs       bool          // 是否显式设置或清空过 additionalDirectories（true 且 AddDirs 为空表示显式清零，仅保留 baseDir）
	AddDirs          []string      // 子代理声明的附加目录列表
	UpdatedAt        time.Time     // 最近一次收到状态更新的时刻
}

type acpCompactionState struct {
	Status  string          // 最近一次上报的压缩状态
	Summary strings.Builder // 累计拼接的保留摘要文本
}

func cloneSubagentBinding(b *acpSubagentBinding) *acpSubagentBinding {
	if b == nil {
		return nil
	}
	cp := *b
	if b.AddDirs != nil {
		cp.AddDirs = append([]string(nil), b.AddDirs...)
	}
	return &cp
}

// applySubagentUpdatePatch 严格按 ACP SubagentUpdate 三态 Patch 语义更新子代理绑定快照：
// 省略字段保持原值、null 清空字段（state == null 清空为 ""，绝不误判为 idle）、具体值整字段替换。
func applySubagentUpdatePatch(
	existing *acpSubagentBinding,
	parent *acpSession,
	parentSubID string,
	upd *acp.SessionSubagentUpdate,
) *acpSubagentBinding {
	var next acpSubagentBinding
	if existing != nil {
		next = *existing
		if existing.AddDirs != nil {
			next.AddDirs = append([]string(nil), existing.AddDirs...)
		}
	} else {
		next = acpSubagentBinding{
			ChildSessionID:   upd.SessionId,
			Parent:           parent,
			ParentSubagentID: parentSubID,
		}
	}
	if next.Parent == nil {
		next.Parent = parent
	}
	next.UpdatedAt = time.Now()

	if upd.Title.IsNull() {
		next.Title = ""
	} else if v, ok := upd.Title.Value(); ok {
		next.Title = strings.TrimSpace(v)
	}

	if upd.Description.IsNull() {
		next.Description = ""
	} else if v, ok := upd.Description.Value(); ok {
		next.Description = strings.TrimSpace(v)
	}

	if upd.Capabilities.IsNull() {
		next.CanCancel = false
	} else if caps, ok := upd.Capabilities.Value(); ok {
		next.CanCancel = caps.Cancel != nil
	}

	if upd.State.IsNull() {
		// ACP state == null 表示上游不再保证前台活跃态，绝不清空为 ""（否则前端可能退回兜底为 running）；
		// 已进入终态的条目保留原终态，原活跃态收敛为显式 "unknown"。
		if next.State == "" || next.State == "running" || next.State == "requires_action" {
			next.State = "unknown"
			next.IdleReason = ""
		}
	} else if st, ok := upd.State.Value(); ok {
		next.State, next.IdleReason = decodeACPSubagentState(st)
	}

	if upd.Cwd.IsNull() {
		next.HasCWD = false
		next.CWD = ""
	} else if v, ok := upd.Cwd.Value(); ok {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			next.HasCWD = false
			next.CWD = ""
		} else {
			next.HasCWD = true
			next.CWD = trimmed
		}
	}

	if upd.AdditionalDirectories.IsNull() {
		// 显式 null 清零子代理附加目录（最小权限，仅保留 baseDir，绝不重新放宽继承父全部挂载）。
		next.HasAddDirs = true
		next.AddDirs = nil
	} else if dirs, ok := upd.AdditionalDirectories.Value(); ok {
		next.HasAddDirs = true
		next.AddDirs = mergeAllowedDirs(dirs)
	}

	if meta, ok := upd.Meta.Value(); ok && len(meta) > 0 {
		if observed := extractACPSubagentModelFromMeta(meta); observed != "" {
			next.Model = runtimesnapshot.SelectAuthoritativeSubagentModel(next.Model, observed)
		}
	}

	return &next
}

func extractACPSubagentModelFromMeta(meta acp.Meta) string {
	if len(meta) == 0 {
		return ""
	}
	for _, key := range []string{"model", "modelId", "model_id"} {
		var val string
		if err := meta.Get(key, &val); err == nil {
			if normalized := runtimesnapshot.NormalizeSubagentModel(val); normalized != "" {
				return normalized
			}
		}
	}
	var cc struct {
		Model   string `json:"model"`
		ModelID string `json:"modelId"`
	}
	if err := meta.Get("claudeCode", &cc); err == nil {
		if normalized := runtimesnapshot.NormalizeSubagentModel(cc.Model); normalized != "" {
			return normalized
		}
		if normalized := runtimesnapshot.NormalizeSubagentModel(cc.ModelID); normalized != "" {
			return normalized
		}
	}
	return ""
}

// ==============================
// 私有子代理实时动态沙箱交集校验
// ==============================

// resolveSubagentSandboxRoots 基于父会话当前最新的放行根目录集合与子代理原始声明实时计算有效沙箱边界：
//   - 子代理未声明 cwd / additionalDirectories 时继承父会话有效目录；
//   - 子代理显式声明 cwd 时，经符号链接解析后必须严格位于父会话允许根之内，越界直接拒绝整个文件请求；
//   - 子代理显式声明 additionalDirectories 时，仅保留位于父会话允许根之内的合法目录，越界项直接裁除并告警。
func resolveSubagentSandboxRoots(
	parentPrimary string,
	parentAllowed []string,
	sub *acpSubagentBinding,
) (string, []string, error) {
	if sub == nil {
		return parentPrimary, parentAllowed, nil
	}
	baseDir := parentPrimary
	if sub.HasCWD && sub.CWD != "" {
		resolvedCWD, err := validateAllowedWorkspacePath(parentPrimary, parentAllowed, sub.CWD)
		if err != nil {
			slog.Warn("ACP subagent declared cwd outside parent sandbox",
				"subagent_id", string(sub.ChildSessionID),
				"subagent_cwd", sub.CWD,
				"error", err,
			)
			return "", nil, fmt.Errorf("subagent cwd %q escapes parent workspace sandbox: %w", sub.CWD, err)
		}
		baseDir = resolvedCWD
	}

	if !sub.HasAddDirs {
		return baseDir, mergeAllowedDirs([]string{baseDir}, parentAllowed), nil
	}

	allowed := []string{baseDir}
	for _, rawDir := range sub.AddDirs {
		trimmed := strings.TrimSpace(rawDir)
		if trimmed == "" {
			continue
		}
		resolvedDir, err := validateAllowedWorkspacePath(parentPrimary, parentAllowed, trimmed)
		if err != nil {
			slog.Warn("ACP subagent additional directory outside parent sandbox discarded",
				"subagent_id", string(sub.ChildSessionID),
				"dir", trimmed,
				"error", err,
			)
			continue
		}
		allowed = append(allowed, resolvedDir)
	}
	return baseDir, mergeAllowedDirs(allowed), nil
}

// ==============================
// 私有 Elicitation 表单转换、URL 安全校验与斜杠命令映射
// ==============================

// validateElicitationURL 校验 URL Mode Elicitation 跳转目标：
// 仅放行 https://（非空主机名）与本地回环 http://127.0.0.1 / http://localhost / http://[::1]，
// 严禁 javascript:、file:、data: 等危险协议或非回环明文 http。
func validateElicitationURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("elicitation url is empty")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid elicitation url: %w", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Hostname())
	switch scheme {
	case "https":
		if host == "" {
			return errors.New("elicitation https url missing host")
		}
		return nil
	case "http":
		if host == "127.0.0.1" || host == "localhost" || host == "::1" {
			return nil
		}
		return fmt.Errorf("non-loopback http elicitation url %q is disallowed", trimmed)
	default:
		return fmt.Errorf("disallowed elicitation url scheme %q", parsed.Scheme)
	}
}

// parseElicitationFormContent 将用户提交的表单 JSON 字符串严格转换为 ACP 强类型
// map[string]acp.ElicitationContentValue（仅允许 string / int64 / float64 / bool / []string）。
func parseElicitationFormContent(rawJSON string) (map[string]acp.ElicitationContentValue, error) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" {
		return map[string]acp.ElicitationContentValue{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("decode elicitation form json: %w", err)
	}
	if obj == nil {
		return map[string]acp.ElicitationContentValue{}, nil
	}
	out := make(map[string]acp.ElicitationContentValue, len(obj))
	for k, v := range obj {
		if v == nil {
			return nil, fmt.Errorf("elicitation form field %q cannot be null", k)
		}
		switch typed := v.(type) {
		case string:
			sv := acp.ElicitationContentValueString(typed)
			out[k] = acp.ElicitationContentValue{String: &sv}
		case bool:
			bv := acp.ElicitationContentValueBoolean(typed)
			out[k] = acp.ElicitationContentValue{Boolean: &bv}
		case json.Number:
			numStr := typed.String()
			if !strings.ContainsAny(numStr, ".eE") {
				if iv, err := strconv.ParseInt(numStr, 10, 64); err == nil {
					vInt := acp.ElicitationContentValueInteger(iv)
					out[k] = acp.ElicitationContentValue{Integer: &vInt}
					continue
				}
			}
			fv, err := typed.Float64()
			if err != nil {
				return nil, fmt.Errorf("invalid number for elicitation field %q: %w", k, err)
			}
			vNum := acp.ElicitationContentValueNumber(fv)
			out[k] = acp.ElicitationContentValue{Number: &vNum}
		case []any:
			arr := make([]string, 0, len(typed))
			for idx, elem := range typed {
				s, ok := elem.(string)
				if !ok {
					return nil, fmt.Errorf("elicitation array field %q[%d] must be string", k, idx)
				}
				arr = append(arr, s)
			}
			vArr := acp.ElicitationContentValueStringArray(arr)
			out[k] = acp.ElicitationContentValue{StringArray: &vArr}
		default:
			return nil, fmt.Errorf("unsupported elicitation value type %T for field %q", v, k)
		}
	}
	return out, nil
}

// convertACPCommandsToProto 将 ACP AvailableCommand 列表转换为统一的 SlashCommandInfo 切片。
func convertACPCommandsToProto(cmds []acp.AvailableCommand) []*corev1.SlashCommandInfo {
	if len(cmds) == 0 {
		return nil
	}
	out := make([]*corev1.SlashCommandInfo, 0, len(cmds))
	for _, cmd := range cmds {
		cleanName := strings.TrimPrefix(strings.TrimSpace(cmd.Name), "/")
		if cleanName == "" {
			continue
		}
		usage := "/" + cleanName
		if cmd.Input != nil && cmd.Input.Unstructured != nil {
			if hint := strings.TrimSpace(cmd.Input.Unstructured.Hint); hint != "" {
				usage = usage + " " + hint
			}
		}
		out = append(out, &corev1.SlashCommandInfo{
			Name:        "/" + cleanName,
			Description: strings.TrimSpace(cmd.Description),
			Usage:       usage,
			Available:   true,
			Source:      "acp_agent",
		})
	}
	return out
}
