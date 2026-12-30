package external

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 ACP 客户端事件回调与内容转换
// ==============================

var _ acp.Client = (*acpClientHandler)(nil)

// acpClientHandler 为 1:1 独占 acpSession 实现 acp.Client 回调接口，
// 将代理推送的流式消息、工具更新、权限请求与文件操作委派至共享会话处理函数并强制执行工作区隔离。
type acpClientHandler struct {
	sess *acpSession // 关联的父 ACP 会话实例
}

func (h *acpClientHandler) resolveRoute(sid acp.SessionId) (*acpSession, *acpSubagentBinding, bool) {
	if h == nil || h.sess == nil {
		return nil, nil, false
	}
	if strings.TrimSpace(string(sid)) == "" {
		return h.sess, nil, true
	}
	extID := h.sess.ExternalSessionID()
	if extID == "" || string(sid) == extID {
		return h.sess, nil, true
	}
	if sub := h.sess.lookupLocalSubagent(sid); sub != nil {
		return h.sess, sub, true
	}
	return nil, nil, false
}

// SessionUpdate 实现 [acp.Client]，按 SessionId 将流式增量路由至主会话或已注册子代理，并对早到子代理事件做有界暂存。
func (h *acpClientHandler) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	sess, sub, ok := h.resolveRoute(params.SessionId)
	if !ok {
		if h != nil && h.sess != nil && strings.TrimSpace(string(params.SessionId)) != "" {
			// 子代理流式事件先于 subagent_update / SessionReference 到达时原子检查并有界暂存，
			// 待子会话建立路由后按序回放；未宣告的未知会话绝不会污染父消息正文。
			if lateSub := h.sess.lookupSubagentOrBufferEarlyUpdate(params); lateSub != nil {
				return handleACPSessionUpdate(h.sess, lateSub, params)
			}
		}
		return nil
	}
	return handleACPSessionUpdate(sess, sub, params)
}

// resolveParentToolSubagentLocked 在持有 sess.mu 的情况下解析 `_meta.claudeCode.parentToolUseId` 归属：
// 优先匹配已建立的 L1 映射（toolCallToL1Child 或已注册的 cc.AgentID），
// 尚未建立映射时绝不静默丢弃，统一回退归入 "meta:<parentToolUseId>"，
// 仅在非 L1 原生模式时通知调用方补发 meta_transcript 宣告（避免双卡片）。
func resolveParentToolSubagentLocked(
	sess *acpSession,
	cc claudeCodeMetaInfo,
) (effectiveSubID, parentTCID, recTier string, shouldAnnounceMeta bool) {
	if cc.ParentToolUseID == "" {
		return "", "", "", false
	}
	slotKey := contracts.ToolCallSlotKey("", cc.ParentToolUseID)
	if mappedL1 := sess.toolCallToL1Child[slotKey]; mappedL1 != "" {
		return mappedL1, cc.ParentToolUseID, "acp_native", false
	}
	if cc.AgentID != "" && sess.subagents != nil && sess.subagents[acp.SessionId(cc.AgentID)] != nil {
		if sess.toolCallToL1Child == nil {
			sess.toolCallToL1Child = make(map[string]string)
		}
		sess.toolCallToL1Child[slotKey] = cc.AgentID
		return cc.AgentID, cc.ParentToolUseID, "acp_native", false
	}
	return "meta:" + cc.ParentToolUseID, cc.ParentToolUseID, "meta_transcript", !sess.nativeSubagentsActive
}

// emitSubagentBindingAnnouncement 发射标准化 L1 外部子代理状态更新帧。
func emitSubagentBindingAnnouncement(sess *acpSession, binding *acpSubagentBinding, nowMs int64) {
	if sess == nil || binding == nil {
		return
	}
	sess.emit(contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventSubagentUpdated,
		SubagentID:          string(binding.ChildSessionID),
		ParentSubagentID:    binding.ParentSubagentID,
		ParentToolCallID:    binding.ParentToolCallID,
		RecognitionTier:     "acp_native",
		SubagentTitle:       binding.Title,
		SubagentDescription: binding.Description,
		SubagentModel:       binding.Model,
		SubagentState:       binding.State,
		SubagentIdleReason:  binding.IdleReason,
		SubagentCanCancel:   binding.CanCancel,
		SubagentCWD:         binding.CWD,
		TimestampUnixMs:     nowMs,
	})
}

// replayEarlySubagentUpdates 在锁外按到达顺序重放子代理宣告前缓存的事件帧。
func replayEarlySubagentUpdates(sess *acpSession, binding *acpSubagentBinding, updates []acp.SessionNotification) {
	if sess == nil || binding == nil || len(updates) == 0 {
		return
	}
	for _, early := range updates {
		_ = handleACPSessionUpdate(sess, binding, early)
	}
}

func (s *acpSession) ensureMetaSubagentAnnounced(virtualID, parentTCID, title, model string, nowMs int64) {
	if virtualID == "" {
		return
	}
	s.mu.Lock()
	if s.nativeSubagentsActive {
		s.mu.Unlock()
		return
	}
	if s.metaSubagents == nil {
		s.metaSubagents = make(map[string]struct{})
	}
	if _, exists := s.metaSubagents[virtualID]; exists {
		s.mu.Unlock()
		return
	}
	s.metaSubagents[virtualID] = struct{}{}
	if s.activeMetaSubagents == nil {
		s.activeMetaSubagents = make(map[string]string)
	}
	s.activeMetaSubagents[virtualID] = parentTCID
	s.mu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:              contracts.CanonicalEventSubagentUpdated,
		SubagentID:        virtualID,
		ParentToolCallID:  parentTCID,
		RecognitionTier:   "meta_transcript",
		SubagentTitle:     title,
		SubagentModel:     runtimesnapshot.NormalizeSubagentModel(model),
		SubagentState:     "running",
		SubagentCanCancel: false,
		TimestampUnixMs:   nowMs,
	})
}

func extractSubagentModelFromInputJSON(inputJSON string) string {
	obj := decodeJSONObject(inputJSON)
	if len(obj) == 0 {
		return ""
	}
	return runtimesnapshot.NormalizeSubagentModel(
		readJSONStringField(obj, "model", "Model", "model_id", "modelId"),
	)
}

func handleACPSessionUpdate(sess *acpSession, sub *acpSubagentBinding, params acp.SessionNotification) error {
	if sess == nil {
		return nil
	}
	u := params.Update
	nowMs := time.Now().UnixMilli()
	routedSubID := ""
	if sub != nil {
		routedSubID = string(sub.ChildSessionID)
	}

	switch {
	case u.UserMessageChunk != nil:
		if routedSubID == "" {
			if text := extractACPContentText(u.UserMessageChunk.Content); text != "" {
				if sess.agyAdapter != nil {
					sess.agyAdapter.OnScheduleNotificationText(text)
				}
				sess.observeAgySubagentNotificationText(text)
			}
		}

	case u.AgentMessageChunk != nil:
		if text := extractACPDisplayContentText(u.AgentMessageChunk.Content); text != "" {
			var itemID string
			if u.AgentMessageChunk.MessageId != nil {
				itemID = string(*u.AgentMessageChunk.MessageId)
			}
			effectiveSubID := routedSubID
			parentTCID := ""
			if effectiveSubID == "" {
				cc := extractClaudeCodeMeta(params.Meta, u.AgentMessageChunk.Meta)
				if cc.ParentToolUseID != "" {
					sess.mu.Lock()
					var shouldAnnounce bool
					effectiveSubID, parentTCID, _, shouldAnnounce = resolveParentToolSubagentLocked(sess, cc)
					sess.mu.Unlock()
					if shouldAnnounce {
						sess.ensureMetaSubagentAnnounced(effectiveSubID, parentTCID, "", "", nowMs)
					}
				}
			}
			sess.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventTextDelta,
				ItemID:           itemID,
				TextDelta:        text,
				SubagentID:       effectiveSubID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}

	case u.AgentThoughtChunk != nil:
		if text := extractACPContentText(u.AgentThoughtChunk.Content); text != "" {
			var itemID string
			if u.AgentThoughtChunk.MessageId != nil {
				itemID = string(*u.AgentThoughtChunk.MessageId)
			}
			effectiveSubID := routedSubID
			parentTCID := ""
			if effectiveSubID == "" {
				cc := extractClaudeCodeMeta(params.Meta, u.AgentThoughtChunk.Meta)
				if cc.ParentToolUseID != "" {
					sess.mu.Lock()
					var shouldAnnounce bool
					effectiveSubID, parentTCID, _, shouldAnnounce = resolveParentToolSubagentLocked(sess, cc)
					sess.mu.Unlock()
					if shouldAnnounce {
						sess.ensureMetaSubagentAnnounced(effectiveSubID, parentTCID, "", "", nowMs)
					}
				}
			}
			sess.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventThinkingDelta,
				ItemID:           itemID,
				ThinkingDelta:    text,
				SubagentID:       effectiveSubID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}

	case u.ToolCall != nil:
		tc := u.ToolCall
		tcID := string(tc.ToolCallId)
		toolName := tc.Title
		if tc.Name != nil && strings.TrimSpace(*tc.Name) != "" {
			toolName = strings.TrimSpace(*tc.Name)
		}
		if toolName == "" {
			toolName = string(tc.Kind)
		}
		inputJSON := buildACPToolInputJSON(tc.RawInput, tc.Locations)
		targetPaths := mergeUniqueStrings(
			collectACPToolTargetPaths(tc.Locations, tc.Content),
			extractACPTitlePaths(tc.Title, tc.Kind),
		)
		linkedSubID := extractLinkedSubagentID(tc.Content)
		terminalIDs := extractEmbeddedTerminalIDs(tc.Content)
		cc := extractClaudeCodeMeta(params.Meta, tc.Meta)

		effectiveSubID := routedSubID
		parentTCID := ""
		recTier := ""
		isMetaStart := false
		shouldAnnounceParentMeta := false

		sess.mu.Lock()
		nativeActive := sess.nativeSubagentsActive
		if linkedSubID != "" {
			if sess.toolCallToL1Child == nil {
				sess.toolCallToL1Child = make(map[string]string)
			}
			sess.toolCallToL1Child[contracts.ToolCallSlotKey(effectiveSubID, tcID)] = linkedSubID
			recTier = "acp_native"
		}
		if effectiveSubID != "" {
			recTier = "acp_native"
		} else if cc.ParentToolUseID != "" {
			effectiveSubID, parentTCID, recTier, shouldAnnounceParentMeta = resolveParentToolSubagentLocked(sess, cc)
		} else if cc.IsSubagent && linkedSubID == "" && !nativeActive {
			linkedSubID = "meta:" + tcID
			recTier = "meta_transcript"
			isMetaStart = true
		} else if linkedSubID == "" && isHeuristicSubagentTool(toolName, tc.Title, tc.RawInput) {
			recTier = "heuristic"
		}

		slotKey := contracts.ToolCallSlotKey(effectiveSubID, tcID)
		hadFSWrite := false
		if prev := sess.toolCalls[slotKey]; prev != nil {
			targetPaths = mergeUniqueStrings(prev.TargetPaths, targetPaths)
			hadFSWrite = prev.HadFSWrite
		}
		sess.toolCalls[slotKey] = &trackedToolCall{
			Name:              toolName,
			Kind:              tc.Kind,
			InputJSON:         inputJSON,
			TargetPaths:       targetPaths,
			HadFSWrite:        hadFSWrite,
			StartedAt:         time.Now(),
			LinkedSubagentID:  linkedSubID,
			LinkedTerminalIDs: terminalIDs,
			IsMetaSubagent:    isMetaStart,
		}
		if sess.activeTurn != nil {
			sess.activeTurn.toolCallCount++
		}
		sess.mu.Unlock()

		// 先按 SourceACPManaged 压制同 toolCallID 的低优先级工具旁路，防看板双影。
		if len(terminalIDs) > 0 {
			sess.linkACPManagedTerminals(tcID, terminalIDs)
		}
		sess.observeBGTrackToolStart(tcID, toolName, inputJSON, effectiveSubID, tc.Kind)

		var (
			linkedBinding *acpSubagentBinding
			linkedEarly   []acp.SessionNotification
		)
		if linkedSubID != "" && !strings.HasPrefix(linkedSubID, "meta:") {
			var shouldAnnounceLinked bool
			linkedBinding, shouldAnnounceLinked, linkedEarly = sess.ensureLinkedSubagentRegistered(
				effectiveSubID,
				acp.SessionId(linkedSubID),
				tcID,
				utility.FirstNonBlank(tc.Title, toolName),
			)
			if shouldAnnounceLinked && linkedBinding != nil {
				emitSubagentBindingAnnouncement(sess, linkedBinding, nowMs)
			}
		}

		if shouldAnnounceParentMeta {
			sess.ensureMetaSubagentAnnounced(effectiveSubID, parentTCID, "", "", nowMs)
		}
		if isMetaStart {
			sess.ensureMetaSubagentAnnounced(linkedSubID, tcID, tc.Title, extractSubagentModelFromInputJSON(inputJSON), nowMs)
		}

		effectiveKindStr := string(tc.Kind)
		if hadFSWrite && (tc.Kind == "" || tc.Kind == acp.ToolKindOther) {
			effectiveKindStr = string(acp.ToolKindEdit)
		}

		sess.emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventToolCallStarted,
			ToolCallID:       tcID,
			ToolName:         toolName,
			ToolKind:         effectiveKindStr,
			ToolTargetPaths:  cloneNonEmptyStrings(targetPaths),
			InputJSON:        inputJSON,
			SubagentID:       effectiveSubID,
			ParentToolCallID: parentTCID,
			LinkedSubagentID: linkedSubID,
			RecognitionTier:  recTier,
			TimestampUnixMs:  nowMs,
		})
		sess.observeACPPlanToolStart(effectiveSubID, tcID, toolName, inputJSON, nowMs)
		for _, subEv := range sess.observeAgySubagentToolStart(tcID, toolName, tc.Title, inputJSON, effectiveSubID, linkedSubID, isMetaStart, nativeActive, nowMs) {
			sess.emit(subEv)
		}
		replayEarlySubagentUpdates(sess, linkedBinding, linkedEarly)

		if tc.Status == acp.ToolCallStatusCompleted || tc.Status == acp.ToolCallStatusFailed {
			sess.mu.Lock()
			delete(sess.toolCalls, slotKey)
			sess.mu.Unlock()
			out := extractToolCallOutput(tc.Content, tc.RawOutput)
			sess.observeBGTrackToolEnd(tcID, toolName, "", out, tc.Status == acp.ToolCallStatusFailed)
			if len(terminalIDs) > 0 {
				sess.promoteStillRunningManagedTerminals(terminalIDs)
			}
			sess.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventToolCallCompleted,
				ToolCallID:       tcID,
				ToolName:         toolName,
				ToolKind:         effectiveKindStr,
				ToolTargetPaths:  cloneNonEmptyStrings(targetPaths),
				InputJSON:        inputJSON,
				Output:           out,
				IsError:          tc.Status == acp.ToolCallStatusFailed,
				SubagentID:       effectiveSubID,
				LinkedSubagentID: linkedSubID,
				TimestampUnixMs:  nowMs,
			})
			sess.observeACPPlanToolEnd(effectiveSubID, tcID, toolName, tc.RawOutput, out, tc.Status == acp.ToolCallStatusFailed, nowMs)
			for _, subEv := range sess.observeAgySubagentToolEnd(tcID, toolName, tc.Title, inputJSON, out, tc.Status == acp.ToolCallStatusFailed, effectiveSubID, nowMs) {
				sess.emit(subEv)
			}
			if isMetaStart && !cc.IsAsync {
				sess.mu.Lock()
				delete(sess.activeMetaSubagents, linkedSubID)
				sess.mu.Unlock()
				endState := "idle"
				if tc.Status == acp.ToolCallStatusFailed {
					endState = "failed"
				}
				sess.emit(contracts.CanonicalEvent{
					Kind:              contracts.CanonicalEventSubagentUpdated,
					SubagentID:        linkedSubID,
					ParentToolCallID:  tcID,
					RecognitionTier:   "meta_transcript",
					SubagentTitle:     tc.Title,
					SubagentState:     endState,
					SubagentCanCancel: false,
					TimestampUnixMs:   nowMs,
				})
			}
		}

	case u.ToolCallUpdate != nil:
		upd := u.ToolCallUpdate
		tcID := string(upd.ToolCallId)
		rawIn, hasRawIn := upd.RawInput.Value()
		locs, hasLocs := upd.Locations.Value()
		content, _ := upd.Content.Value()
		linkedSubID := extractLinkedSubagentID(content)
		newTerminalIDs := extractEmbeddedTerminalIDs(content)
		cc := extractClaudeCodeMetaFromPatch(params.Meta, upd.Meta)

		effectiveSubID := routedSubID
		parentTCID := ""
		recTier := ""
		shouldAnnounceParentMeta := false

		sess.mu.Lock()
		nativeActive := sess.nativeSubagentsActive
		if linkedSubID != "" {
			if sess.toolCallToL1Child == nil {
				sess.toolCallToL1Child = make(map[string]string)
			}
			sess.toolCallToL1Child[contracts.ToolCallSlotKey(effectiveSubID, tcID)] = linkedSubID
			recTier = "acp_native"
		}
		if effectiveSubID != "" {
			recTier = "acp_native"
		} else if cc.ParentToolUseID != "" {
			effectiveSubID, parentTCID, recTier, shouldAnnounceParentMeta = resolveParentToolSubagentLocked(sess, cc)
		}

		slotKey := contracts.ToolCallSlotKey(effectiveSubID, tcID)
		tracked := sess.toolCalls[slotKey]
		toolName := ""
		toolKind := acp.ToolKind("")
		prevInput := ""
		prevOutput := ""
		var prevTargetPaths []string
		hadFSWrite := false
		isMetaStart := false
		var staleMetaIDToClose string
		var startedAt time.Time
		var allTerminalIDs []string
		if tracked != nil {
			toolName = tracked.Name
			toolKind = tracked.Kind
			prevInput = tracked.InputJSON
			prevOutput = tracked.LastOutput
			prevTargetPaths = append(prevTargetPaths, tracked.TargetPaths...)
			hadFSWrite = tracked.HadFSWrite
			startedAt = tracked.StartedAt
			allTerminalIDs = append(allTerminalIDs, tracked.LinkedTerminalIDs...)
			if linkedSubID == "" {
				linkedSubID = tracked.LinkedSubagentID
			} else if tracked.IsMetaSubagent && !strings.HasPrefix(linkedSubID, "meta:") {
				// L2 先到、L1 后到：收口原虚拟 meta:<tcID> 卡，并避免以真实 L1 ID 误发 meta_transcript 终态。
				staleMetaIDToClose = "meta:" + tcID
				tracked.IsMetaSubagent = false
			}
			isMetaStart = tracked.IsMetaSubagent
		}
		if k, ok := upd.Kind.Value(); ok && k != "" {
			toolKind = k
		}
		if len(newTerminalIDs) > 0 {
			allTerminalIDs = mergeUniqueStrings(allTerminalIDs, newTerminalIDs)
		}
		updTitle, _ := upd.Title.Value()
		updTitle = strings.TrimSpace(updTitle)
		prevToolName := toolName
		prevWasGenericName := toolName == "" || (toolKind != "" && toolName == string(toolKind))
		updName, hasUpdName := upd.Name.Value()
		updName = strings.TrimSpace(updName)
		upgradedAskByTitle := updTitle != "" && !isACPAskQuestionToolName(prevToolName) && isACPAskQuestionToolName(updTitle)
		if hasUpdName && updName != "" {
			toolName = updName
		} else if updTitle != "" && (prevWasGenericName || upgradedAskByTitle) {
			toolName = updTitle
		}
		nameEnriched := toolName != "" && toolName != prevToolName && (prevWasGenericName || upgradedAskByTitle || (hasUpdName && updName != ""))
		if effectiveSubID == "" && cc.IsSubagent && linkedSubID == "" && !nativeActive {
			linkedSubID = "meta:" + tcID
			recTier = "meta_transcript"
			isMetaStart = true
		}
		enrichedInput := ""
		if hasRawIn || hasLocs {
			candidate := mergeACPToolInput(prevInput, rawIn, locs)
			if candidate != "" && candidate != "{}" && candidate != prevInput {
				enrichedInput = candidate
			}
		}
		promotedHeuristic := false
		if effectiveSubID == "" && linkedSubID == "" && recTier == "" && !isMetaStart {
			if isHeuristicSubagentTool(toolName, updTitle, rawIn) {
				recTier = "heuristic"
				if tracked == nil || !isHeuristicSubagentTool(tracked.Name, "", json.RawMessage(prevInput)) {
					promotedHeuristic = true
				}
			}
		}
		deltaTargetPaths := mergeUniqueStrings(
			collectACPToolTargetPaths(locs, content),
			extractACPTitlePaths(updTitle, toolKind),
		)
		allTargetPaths := mergeUniqueStrings(prevTargetPaths, deltaTargetPaths)
		if tracked == nil {
			tracked = &trackedToolCall{
				Name:              toolName,
				Kind:              toolKind,
				InputJSON:         utility.FirstNonBlank(enrichedInput, prevInput),
				TargetPaths:       allTargetPaths,
				HadFSWrite:        hadFSWrite,
				StartedAt:         time.Now(),
				LinkedSubagentID:  linkedSubID,
				LinkedTerminalIDs: allTerminalIDs,
				IsMetaSubagent:    isMetaStart,
			}
			sess.toolCalls[slotKey] = tracked
			startedAt = tracked.StartedAt
		} else {
			if toolName != "" {
				tracked.Name = toolName
			}
			if toolKind != "" {
				tracked.Kind = toolKind
			}
			if enrichedInput != "" {
				tracked.InputJSON = enrichedInput
			}
			if len(allTargetPaths) > 0 {
				tracked.TargetPaths = allTargetPaths
			}
			if linkedSubID != "" {
				tracked.LinkedSubagentID = linkedSubID
			}
			if len(allTerminalIDs) > 0 {
				tracked.LinkedTerminalIDs = allTerminalIDs
			}
			if isMetaStart {
				tracked.IsMetaSubagent = true
			}
		}
		sess.mu.Unlock()

		// 若本更新关联了 ACP 受管终端，立即按 SourceACPManaged 压制同 toolCallID 工具旁路并停止挂起的 10s 定时器。
		if len(newTerminalIDs) > 0 {
			sess.linkACPManagedTerminals(tcID, newTerminalIDs)
		}
		if enrichedInput != "" {
			sess.observeBGTrackToolStart(tcID, toolName, utility.FirstNonBlank(enrichedInput, prevInput), effectiveSubID, toolKind)
		}

		var (
			linkedBinding *acpSubagentBinding
			linkedEarly   []acp.SessionNotification
		)
		if linkedSubID != "" && !strings.HasPrefix(linkedSubID, "meta:") {
			for _, dismissEv := range sess.dismissAgySubagentForParentToolCall(tcID, nowMs) {
				sess.emit(dismissEv)
			}
			var shouldAnnounceLinked bool
			linkedBinding, shouldAnnounceLinked, linkedEarly = sess.ensureLinkedSubagentRegistered(
				effectiveSubID,
				acp.SessionId(linkedSubID),
				tcID,
				toolName,
			)
			if shouldAnnounceLinked && linkedBinding != nil {
				emitSubagentBindingAnnouncement(sess, linkedBinding, nowMs)
			}
		}

		if staleMetaIDToClose != "" {
			sess.mu.Lock()
			delete(sess.activeMetaSubagents, staleMetaIDToClose)
			sess.mu.Unlock()
			sess.emit(contracts.CanonicalEvent{
				Kind:               contracts.CanonicalEventSubagentUpdated,
				SubagentID:         staleMetaIDToClose,
				ParentToolCallID:   tcID,
				RecognitionTier:    "meta_transcript",
				SubagentTitle:      toolName,
				SubagentState:      "unknown",
				SubagentIdleReason: "superseded",
				SubagentCanCancel:  false,
				TimestampUnixMs:    nowMs,
			})
		}
		effectiveInput := utility.FirstNonBlank(enrichedInput, prevInput)
		if shouldAnnounceParentMeta {
			sess.ensureMetaSubagentAnnounced(effectiveSubID, parentTCID, "", "", nowMs)
		}
		if isMetaStart {
			sess.ensureMetaSubagentAnnounced(linkedSubID, tcID, toolName, extractSubagentModelFromInputJSON(effectiveInput), nowMs)
		}
		effectiveKindStr := string(toolKind)
		if hadFSWrite && (toolKind == "" || toolKind == acp.ToolKindOther) {
			effectiveKindStr = string(acp.ToolKindEdit)
		}
		if enrichedInput != "" || nameEnriched || (linkedSubID != "" && recTier == "acp_native") || promotedHeuristic {
			sess.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventToolCallStarted,
				ToolCallID:       tcID,
				ToolName:         toolName,
				ToolKind:         effectiveKindStr,
				ToolTargetPaths:  cloneNonEmptyStrings(allTargetPaths),
				InputJSON:        effectiveInput,
				SubagentID:       effectiveSubID,
				ParentToolCallID: parentTCID,
				LinkedSubagentID: linkedSubID,
				RecognitionTier:  recTier,
				TimestampUnixMs:  nowMs,
			})
		}
		if enrichedInput != "" || nameEnriched {
			sess.observeACPPlanToolStart(effectiveSubID, tcID, toolName, effectiveInput, nowMs)
		}
		for _, subEv := range sess.observeAgySubagentToolStart(tcID, toolName, updTitle, effectiveInput, effectiveSubID, linkedSubID, isMetaStart, nativeActive, nowMs) {
			sess.emit(subEv)
		}
		replayEarlySubagentUpdates(sess, linkedBinding, linkedEarly)

		rawOut, _ := upd.RawOutput.Value()
		outText := extractToolCallOutput(content, rawOut)
		status, hasStatus := upd.Status.Value()

		if hasStatus && (status == acp.ToolCallStatusCompleted || status == acp.ToolCallStatusFailed) {
			var durMs int64
			if !startedAt.IsZero() {
				durMs = time.Since(startedAt).Milliseconds()
			}
			sess.mu.Lock()
			delete(sess.toolCalls, slotKey)
			sess.mu.Unlock()

			sess.observeBGTrackToolEnd(tcID, toolName, prevOutput, outText, status == acp.ToolCallStatusFailed)
			if len(allTerminalIDs) > 0 {
				sess.promoteStillRunningManagedTerminals(allTerminalIDs)
			}

			sess.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventToolCallCompleted,
				ToolCallID:       tcID,
				ToolName:         toolName,
				ToolKind:         effectiveKindStr,
				ToolTargetPaths:  cloneNonEmptyStrings(allTargetPaths),
				InputJSON:        effectiveInput,
				Output:           outText,
				IsError:          status == acp.ToolCallStatusFailed,
				DurationMs:       durMs,
				SubagentID:       effectiveSubID,
				LinkedSubagentID: linkedSubID,
				TimestampUnixMs:  nowMs,
			})
			sess.observeACPPlanToolEnd(effectiveSubID, tcID, toolName, rawOut, outText, status == acp.ToolCallStatusFailed, nowMs)
			for _, subEv := range sess.observeAgySubagentToolEnd(tcID, toolName, updTitle, effectiveInput, outText, status == acp.ToolCallStatusFailed, effectiveSubID, nowMs) {
				sess.emit(subEv)
			}
			if isMetaStart && !cc.IsAsync && linkedSubID != "" {
				sess.mu.Lock()
				delete(sess.activeMetaSubagents, linkedSubID)
				sess.mu.Unlock()
				endState := "idle"
				if status == acp.ToolCallStatusFailed {
					endState = "failed"
				}
				sess.emit(contracts.CanonicalEvent{
					Kind:              contracts.CanonicalEventSubagentUpdated,
					SubagentID:        linkedSubID,
					ParentToolCallID:  tcID,
					RecognitionTier:   "meta_transcript",
					SubagentTitle:     toolName,
					SubagentState:     endState,
					SubagentCanCancel: false,
					TimestampUnixMs:   nowMs,
				})
			}
		} else if outText != "" {
			outputDelta := outText
			sess.mu.Lock()
			if cur := sess.toolCalls[slotKey]; cur != nil {
				if cur.LastOutput != "" {
					if outText == cur.LastOutput {
						outputDelta = ""
					} else if strings.HasPrefix(outText, cur.LastOutput) {
						outputDelta = outText[len(cur.LastOutput):]
					}
				}
				cur.LastOutput = outText
			}
			sess.mu.Unlock()
			if outputDelta != "" {
				sess.observeBGTrackToolDelta(tcID, toolName, outputDelta)
				sess.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventToolCallDelta,
					ToolCallID:      tcID,
					ToolName:        toolName,
					OutputDelta:     outputDelta,
					SubagentID:      effectiveSubID,
					TimestampUnixMs: nowMs,
				})
			}
		}

	case u.SubagentUpdate != nil:
		binding, earlyUpdates := sess.registerOrUpdateSubagent(routedSubID, u.SubagentUpdate)
		if binding != nil {
			emitSubagentBindingAnnouncement(sess, binding, nowMs)
			replayEarlySubagentUpdates(sess, binding, earlyUpdates)
		}

	case u.SessionMessage != nil:
		msg := u.SessionMessage
		extID := sess.ExternalSessionID()
		sender := ""
		if sid, ok := msg.SenderSessionId.Value(); ok && string(sid) != "" && string(sid) != extID {
			sender = string(sid)
		}
		recipient := ""
		if rid, ok := msg.RecipientSessionId.Value(); ok && string(rid) != "" && string(rid) != extID {
			recipient = string(rid)
		}
		if sender == "" && recipient == "" && routedSubID != "" {
			sender = routedSubID
		}
		sess.recordSubagentMessageRoute(string(msg.MessageId), sender, recipient)
		var parts []string
		if blocks, ok := msg.Content.Value(); ok {
			for _, blk := range blocks {
				if t := extractACPContentText(blk); t != "" {
					parts = append(parts, t)
				}
			}
		}
		joinedText := strings.Join(parts, "\n")
		if routedSubID == "" && recipient == "" && strings.TrimSpace(joinedText) != "" {
			if sess.agyAdapter != nil {
				sess.agyAdapter.OnScheduleNotificationText(joinedText)
			}
			sess.observeAgySubagentNotificationText(joinedText)
		}
		sess.emit(contracts.CanonicalEvent{
			Kind:                contracts.CanonicalEventSubagentMessage,
			ItemID:              string(msg.MessageId),
			SenderSubagentID:    sender,
			RecipientSubagentID: recipient,
			TextDelta:           joinedText,
			IsMessageChunk:      false,
			TimestampUnixMs:     nowMs,
		})

	case u.SessionMessageChunk != nil:
		chk := u.SessionMessageChunk
		if text := extractACPContentText(chk.Content); text != "" {
			sender, recipient := "", ""
			if route, ok := sess.lookupSubagentMessageRoute(string(chk.MessageId)); ok {
				sender = route.SenderSubagentID
				recipient = route.RecipientSubagentID
			} else if routedSubID != "" {
				sender = routedSubID
			}
			if routedSubID == "" && recipient == "" {
				if sess.agyAdapter != nil {
					sess.agyAdapter.OnScheduleNotificationText(text)
				}
				sess.observeAgySubagentNotificationText(text)
			}
			sess.emit(contracts.CanonicalEvent{
				Kind:                contracts.CanonicalEventSubagentMessage,
				ItemID:              string(chk.MessageId),
				SenderSubagentID:    sender,
				RecipientSubagentID: recipient,
				TextDelta:           text,
				IsMessageChunk:      true,
				TimestampUnixMs:     nowMs,
			})
		}

	case u.CompactionUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		cu := u.CompactionUpdate
		cid := string(cu.CompactionId)
		statusStr := string(cu.Status)
		errStr, _ := cu.Error.Value()
		var summaryParts []string
		if blocks, ok := cu.Summary.Value(); ok {
			for _, blk := range blocks {
				if t := extractACPContentText(blk); t != "" {
					summaryParts = append(summaryParts, t)
				}
			}
		}
		summaryText := strings.Join(summaryParts, "\n")

		var compactedCW *contracts.ContextWindowSnapshot
		sess.mu.Lock()
		if sess.compactions == nil {
			sess.compactions = make(map[string]*acpCompactionState)
		}
		st := sess.compactions[cid]
		if st == nil {
			st = &acpCompactionState{}
			sess.compactions[cid] = st
		}
		st.Status = statusStr
		if summaryText != "" {
			st.Summary.Reset()
			st.Summary.WriteString(summaryText)
		} else {
			summaryText = st.Summary.String()
		}
		if sess.activeTurn != nil {
			sess.activeTurn.sawCompactionUpdate = true
		}
		if cu.Status == acp.CompactionStatusCompleted {
			var maxTokens uint64
			if sess.lastContextWindow != nil {
				maxTokens = sess.lastContextWindow.MaxTokens
			}
			compactedCW = &contracts.ContextWindowSnapshot{
				UsedTokens: 0,
				MaxTokens:  maxTokens,
				Compacted:  true,
			}
			sess.lastContextWindow = compactedCW.Clone()
			if sess.activeTurn != nil {
				sess.activeTurn.sawContextWindowUpdate = true
			}
		}
		sess.mu.Unlock()

		if compactedCW != nil {
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventUsageUpdated,
				ContextWindow:   compactedCW,
				TimestampUnixMs: nowMs,
			})
		}
		sess.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventCompactionUpdated,
			CompactionID:      cid,
			CompactionStatus:  statusStr,
			CompactionSummary: summaryText,
			ErrorMessage:      errStr,
			TimestampUnixMs:   nowMs,
		})

	case u.CompactionSummaryChunk != nil:
		if routedSubID != "" {
			return nil
		}
		cc := u.CompactionSummaryChunk
		cid := string(cc.CompactionId)
		if text := extractACPContentText(cc.Content); text != "" {
			sess.mu.Lock()
			if sess.compactions == nil {
				sess.compactions = make(map[string]*acpCompactionState)
			}
			st := sess.compactions[cid]
			if st == nil {
				st = &acpCompactionState{Status: string(acp.CompactionStatusInProgress)}
				sess.compactions[cid] = st
			}
			st.Summary.WriteString(text)
			curStatus := st.Status
			fullSummary := st.Summary.String()
			sess.mu.Unlock()

			sess.emit(contracts.CanonicalEvent{
				Kind:              contracts.CanonicalEventCompactionUpdated,
				CompactionID:      cid,
				CompactionStatus:  curStatus,
				CompactionSummary: fullSummary,
				TimestampUnixMs:   nowMs,
			})
		}

	case u.AvailableCommandsUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		rawCmds := append([]acp.AvailableCommand(nil), u.AvailableCommandsUpdate.AvailableCommands...)
		sess.mu.Lock()
		sess.availableCommands = rawCmds
		sess.mu.Unlock()
		sess.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventAvailableCommandsUpdated,
			AvailableCommands: convertACPCommandsToProto(rawCmds),
			TimestampUnixMs:   nowMs,
		})

	case u.SessionInfoUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		if title, ok := u.SessionInfoUpdate.Title.Value(); ok && strings.TrimSpace(title) != "" {
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSessionInfoUpdated,
				SessionTitle:    strings.TrimSpace(title),
				TimestampUnixMs: nowMs,
			})
		}

	case u.PromptSuggestionsUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		// ACP `prompt_suggestions_update` 为全量覆盖语义：取首条有效文本建议；空列表表示撤回/清空。
		suggestion := extractFirstACPPromptSuggestion(u.PromptSuggestionsUpdate.Suggestions)
		sess.emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
			PromptSuggestion: suggestion,
			TimestampUnixMs:  nowMs,
		})

	case u.Plan != nil:
		if entries, valid := convertACPPlanEntries(u.Plan.Entries); valid {
			sess.applyACPPlanReplace(plan.Snapshot{
				PlanID:        plan.DefaultPlanID,
				SubagentID:    routedSubID,
				Kind:          plan.KindChecklist,
				Entries:       entries,
				TurnID:        sess.currentTurnID(),
				Source:        plan.SourceProtocolNative,
				UpdatedUnixMs: nowMs,
			})
		}

	case u.PlanUpdate != nil:
		switch {
		case u.PlanUpdate.Plan.Items != nil:
			items := u.PlanUpdate.Plan.Items
			planID := strings.TrimSpace(string(items.PlanId))
			if planID == "" {
				planID = plan.DefaultPlanID
			}
			if entries, valid := convertACPPlanEntries(items.Entries); valid {
				sess.applyACPPlanReplace(plan.Snapshot{
					PlanID:        planID,
					SubagentID:    routedSubID,
					Kind:          plan.KindChecklist,
					Entries:       entries,
					TurnID:        sess.currentTurnID(),
					Source:        plan.SourceProtocolNative,
					UpdatedUnixMs: nowMs,
				})
			}
		case u.PlanUpdate.Plan.Markdown != nil:
			md := u.PlanUpdate.Plan.Markdown
			planID := strings.TrimSpace(string(md.PlanId))
			if planID == "" {
				planID = plan.DefaultPlanID
			}
			filePath := ""
			if md.Path != nil {
				filePath = strings.TrimSpace(*md.Path)
			}
			sess.applyACPPlanReplace(plan.Snapshot{
				PlanID:          planID,
				SubagentID:      routedSubID,
				Kind:            plan.KindMarkdown,
				MarkdownContent: md.Content,
				FilePath:        filePath,
				TurnID:          sess.currentTurnID(),
				Source:          plan.SourceProtocolNative,
				UpdatedUnixMs:   nowMs,
			})
		}

	case u.PlanRemoved != nil:
		planID := strings.TrimSpace(string(u.PlanRemoved.PlanId))
		if planID == "" {
			planID = plan.DefaultPlanID
		}
		sess.applyACPPlanRemove(routedSubID, planID, plan.SourceProtocolNative, nowMs)

	case u.CurrentModeUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		if opts, changed := sess.applyCurrentModeUpdate(string(u.CurrentModeUpdate.CurrentModeId)); changed {
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventConfigOptionsUpdated,
				ConfigOptions:   opts,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ConfigOptionUpdate != nil:
		if routedSubID != "" {
			// 子会话配置更新严禁污染父会话 configOptions；若携带模型配置项则提取并同步至子代理绑定。
			subOpts := convertACPConfigOptions(u.ConfigOptionUpdate.ConfigOptions, false)
			for _, opt := range subOpts {
				if opt == nil || !contracts.IsModelOption(opt, opt.GetId()) {
					continue
				}
				if updated, changed := sess.updateSubagentModel(acp.SessionId(routedSubID), opt.GetCurrentValue()); changed && updated != nil {
					emitSubagentBindingAnnouncement(sess, updated, nowMs)
				}
				break
			}
			return nil
		}
		opts := sess.setConfigOptions(u.ConfigOptionUpdate.ConfigOptions)
		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventConfigOptionsUpdated,
			ConfigOptions:   opts,
			TimestampUnixMs: nowMs,
		})

	case u.UsageUpdate != nil:
		if routedSubID != "" {
			return nil
		}
		// ACP UsageUpdate 上报的是当前实时上下文窗口占用（Used / Size），严格与会话累计计费解耦，
		// 绝不映射到 InputTokens 参与累加，避免污染全会话统计并能在 Compact 后立刻回落水位。
		cw := &contracts.ContextWindowSnapshot{}
		if u.UsageUpdate.Used > 0 {
			cw.UsedTokens = uint64(u.UsageUpdate.Used)
		}
		if u.UsageUpdate.Size > 0 {
			cw.MaxTokens = uint64(u.UsageUpdate.Size)
		}
		sess.mu.Lock()
		prevCW := sess.lastContextWindow
		if prevCW != nil && prevCW.UsedTokens > 0 && cw.UsedTokens < prevCW.UsedTokens {
			cw.Compacted = true
		}
		if cw.MaxTokens == 0 && prevCW != nil {
			cw.MaxTokens = prevCW.MaxTokens
		}
		sess.lastContextWindow = cw.Clone()
		if sess.activeTurn != nil {
			sess.activeTurn.sawContextWindowUpdate = true
		}
		sess.mu.Unlock()

		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			ContextWindow:   cw,
			TimestampUnixMs: nowMs,
		})

	case u.Notice != nil:
		if routedSubID != "" {
			return nil
		}
		msg := u.Notice.Title
		if u.Notice.Description != nil && strings.TrimSpace(*u.Notice.Description) != "" {
			msg = msg + ": " + strings.TrimSpace(*u.Notice.Description)
		}
		lowerMsg := strings.ToLower(msg)
		if strings.Contains(lowerMsg, "compact") &&
			!strings.Contains(lowerMsg, "fail") &&
			!strings.Contains(lowerMsg, "error") &&
			(strings.Contains(lowerMsg, "complet") ||
				strings.Contains(lowerMsg, "done") ||
				strings.Contains(lowerMsg, "finish") ||
				strings.Contains(lowerMsg, "compacted") ||
				strings.Contains(msg, "已压缩") ||
				strings.Contains(msg, "压缩完成")) {
			var cw *contracts.ContextWindowSnapshot
			sess.mu.Lock()
			alreadyStructured := sess.activeTurn != nil && sess.activeTurn.sawCompactionUpdate
			if !alreadyStructured {
				var maxTokens uint64
				if sess.lastContextWindow != nil {
					maxTokens = sess.lastContextWindow.MaxTokens
				}
				cw = &contracts.ContextWindowSnapshot{
					UsedTokens: 0,
					MaxTokens:  maxTokens,
					Compacted:  true,
				}
				sess.lastContextWindow = cw.Clone()
				if sess.activeTurn != nil {
					sess.activeTurn.sawContextWindowUpdate = true
				}
			}
			sess.mu.Unlock()
			if cw != nil {
				sess.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventUsageUpdated,
					ContextWindow:   cw,
					TimestampUnixMs: nowMs,
				})
			}
		}
		if strings.TrimSpace(msg) != "" {
			if sess.agyAdapter != nil {
				sess.agyAdapter.OnScheduleNotificationText(msg)
			}
			sess.observeAgySubagentNotificationText(msg)
		}
		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     string(u.Notice.Severity),
			NoticeCode:      "agent_notice",
			NoticeMessage:   msg,
			TimestampUnixMs: nowMs,
		})
	}

	return nil
}

func buildACPPromptBlocks(input contracts.TurnInput) []acp.ContentBlock {
	blocks, _ := buildACPPromptBlocksWithCapabilities(input, true)
	return blocks
}

func isStandardACPRasterImageMIME(mime string) bool {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
		return true
	default:
		return false
	}
}

func hasACPImageBlocks(blocks []acp.ContentBlock) bool {
	for _, b := range blocks {
		if b.Image != nil {
			return true
		}
	}
	return false
}

func isACPImageUnsupportedError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(err.Error()))
	if lower == "" {
		return false
	}
	for _, needle := range []string{
		"does not declare image input",
		"inline image prompts were not advertised",
		"image prompt blocks are not enabled",
		"image input is not supported",
		"does not support image input",
		"no endpoints found that support image input",
		"image_url is not supported",
		"does not support vision",
		"image prompts are not supported",
		"image mimetype must be",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func buildACPPromptBlocksWithCapabilities(input contracts.TurnInput, supportsImage bool) ([]acp.ContentBlock, error) {
	blocks := make([]acp.ContentBlock, 0, 1+len(input.Mentions)+len(input.Attachments))
	promptText := input.Prompt
	if strings.TrimSpace(promptText) == "" && len(input.Attachments) > 0 {
		promptText = "请结合附带的图片或文件协助处理。"
	}
	if promptText != "" || (len(input.Mentions) == 0 && len(input.Attachments) == 0) {
		blocks = append(blocks, acp.TextBlock(promptText))
	}
	for _, m := range input.Mentions {
		trimmed := strings.TrimSpace(m)
		if trimmed == "" {
			continue
		}
		uri := trimmed
		if !strings.Contains(uri, "://") {
			uri = "file://" + trimmed
		}
		blocks = append(blocks, acp.ResourceLinkBlock(filepath.Base(trimmed), uri))
	}
	for _, att := range input.Attachments {
		switch att.Kind {
		case corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE:
			mime := strings.TrimSpace(att.MimeType)
			if mime == "" {
				mime = "image/png"
			}
			canSendInline := supportsImage && len(att.Data) > 0 && isStandardACPRasterImageMIME(mime)
			if canSendInline {
				blocks = append(blocks, acp.ImageBlock(base64.StdEncoding.EncodeToString(att.Data), mime))
			} else if trimmed := strings.TrimSpace(att.LocalPath); trimmed != "" {
				uri := trimmed
				if !strings.Contains(uri, "://") {
					uri = "file://" + trimmed
				}
				name := strings.TrimSpace(att.Name)
				if name == "" {
					name = filepath.Base(trimmed)
				}
				blocks = append(blocks, acp.ResourceLinkBlock(name, uri))
			} else if len(att.Data) > 0 {
				return nil, fmt.Errorf(
					"%w: current ACP model route does not support inline image input (%s)",
					contracts.ErrUnsupported,
					mime,
				)
			}
		default:
			if trimmed := strings.TrimSpace(att.LocalPath); trimmed != "" {
				uri := trimmed
				if !strings.Contains(uri, "://") {
					uri = "file://" + trimmed
				}
				name := strings.TrimSpace(att.Name)
				if name == "" {
					name = filepath.Base(trimmed)
				}
				blocks = append(blocks, acp.ResourceLinkBlock(name, uri))
			}
		}
	}
	return blocks, nil
}

func extractACPContentText(block acp.ContentBlock) string {
	switch {
	case block.Text != nil:
		return block.Text.Text
	case block.Resource != nil && block.Resource.Resource.TextResourceContents != nil:
		return block.Resource.Resource.TextResourceContents.Text
	case block.ResourceLink != nil:
		return block.ResourceLink.Uri
	default:
		return ""
	}
}

// extractACPDisplayContentText 在纯文本提取基础上为助手或工具回传的 `image` 内容块提供可见回退说明，
// 专供消息与工具输出展示路径使用，避免污染 `extractFirstACPPromptSuggestion` 与调度通知嗅探。
func extractACPDisplayContentText(block acp.ContentBlock) string {
	if text := extractACPContentText(block); text != "" {
		return text
	}
	if block.Image != nil {
		mime := strings.TrimSpace(block.Image.MimeType)
		if mime == "" {
			mime = "image"
		}
		trimmedData := strings.TrimSpace(block.Image.Data)
		unpadded := strings.TrimRight(trimmedData, "=")
		decodedBytes := (len(unpadded) * 3) / 4
		if decodedBytes > 0 {
			return fmt.Sprintf("[图片附件：%s，约 %d 字节]", mime, decodedBytes)
		}
		return fmt.Sprintf("[图片附件：%s]", mime)
	}
	return ""
}

// extractFirstACPPromptSuggestion 从 ACP `prompt_suggestions_update` 有序候选列表中提取首条有效预测文本。
// 遵循 ACP 协议语义：列表为空或均不含有效文本时返回空字符串，表示撤回/清空旧建议。
func extractFirstACPPromptSuggestion(suggestions []acp.PromptSuggestion) string {
	for _, entry := range suggestions {
		var parts []string
		for _, block := range entry.Prompt {
			if txt := strings.TrimSpace(extractACPContentText(block)); txt != "" {
				parts = append(parts, txt)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, " ")
		}
	}
	return ""
}

func extractToolCallOutput(content []acp.ToolCallContent, rawOutput json.RawMessage) string {
	var parts []string
	for _, item := range content {
		switch {
		case item.Content != nil:
			if t := extractACPDisplayContentText(item.Content.Content); t != "" {
				parts = append(parts, t)
			}
		case item.Diff != nil:
			parts = append(parts, fmt.Sprintf("diff %s\n%s", item.Diff.Path, item.Diff.NewText))
		case item.Terminal != nil:
			parts = append(parts, fmt.Sprintf("[terminal:%s]", item.Terminal.TerminalId))
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, "\n")
	}
	return rawJSONToString(rawOutput)
}

func hasMeaningfulJSONPayload(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed != "" && trimmed != "null" && trimmed != "{}"
}

// 同帧 RawInput 的显式目标优先；单独补报 Locations 时则替换旧目标及其行号。
func mergeACPToolInput(previous string, raw json.RawMessage, locs []acp.ToolCallLocation) string {
	if hasMeaningfulJSONPayload(raw) {
		return harness.PreserveToolPath(previous, buildACPToolInputJSON(raw, locs))
	}
	path, _ := firstNonEmptyACPLocation(locs)
	if path == "" {
		return previous
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(previous), &obj) != nil || obj == nil {
		return buildACPToolInputJSON(nil, locs)
	}
	if harness.ToolInputPath(obj) == path {
		return previous
	}
	for key := range obj {
		if harness.ToolPathKey(key) || key == "line" {
			delete(obj, key)
		}
	}
	base, _ := json.Marshal(obj)
	return buildACPToolInputJSON(base, locs)
}

func firstNonEmptyACPLocation(locs []acp.ToolCallLocation) (string, *int64) {
	for _, loc := range locs {
		if p := strings.TrimSpace(loc.Path); p != "" {
			return p, loc.Line
		}
	}
	return "", nil
}

func collectACPToolTargetPaths(locs []acp.ToolCallLocation, content []acp.ToolCallContent) []string {
	if len(locs) == 0 && len(content) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(locs)+len(content))
	add := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		if _, dup := seen[p]; dup {
			return
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	for _, loc := range locs {
		add(loc.Path)
	}
	for _, item := range content {
		if item.Diff != nil {
			add(item.Diff.Path)
		}
	}
	return out
}

func cloneNonEmptyStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

// extractACPTitlePaths 从 ACP 写工具（或含写动词的动态完成标题，如 "Edited src/app.ts"）中提取目标路径，
// 防止仅在 ToolCallUpdate.Title 补报真实文件路径时被 prevToolName 覆盖而错失实时差异刷新。
func extractACPTitlePaths(title string, kind acp.ToolKind) []string {
	trimmed := strings.TrimSpace(title)
	if trimmed == "" {
		return nil
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		return nil
	}
	isWriteKind := kind == acp.ToolKindEdit || kind == acp.ToolKindDelete || kind == acp.ToolKindMove
	if !isWriteKind {
		first := strings.ToLower(strings.TrimRight(fields[0], ":;,"))
		switch first {
		case "edit", "editing", "edited",
			"write", "writing", "wrote", "written",
			"create", "creating", "created",
			"update", "updating", "updated",
			"patch", "patching", "patched",
			"replace", "replacing", "replaced",
			"modify", "modifying", "modified",
			"delete", "deleting", "deleted",
			"remove", "removing", "removed",
			"move", "moving", "moved",
			"rename", "renaming", "renamed":
		default:
			return nil
		}
	}
	var out []string
	seen := make(map[string]struct{}, 2)
	for _, f := range fields[1:] {
		tok := strings.Trim(f, "'\"`(),;[]")
		if tok == "" || strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://") ||
			strings.HasPrefix(tok, "+") || strings.HasPrefix(tok, "-") ||
			strings.HasSuffix(tok, "/") || strings.HasSuffix(tok, "\\") {
			continue
		}
		if colonIdx := strings.LastIndexByte(tok, ':'); colonIdx > 1 {
			suffix := tok[colonIdx+1:]
			allDigits := len(suffix) > 0
			for i := 0; i < len(suffix); i++ {
				if suffix[i] < '0' || suffix[i] > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				tok = tok[:colonIdx]
			}
		}
		looksPath := strings.Contains(tok, "/") || strings.Contains(tok, "\\")
		if !looksPath {
			if dot := strings.LastIndexByte(tok, '.'); dot > 0 && dot < len(tok)-1 && len(tok)-dot-1 <= 12 {
				validExt := true
				for i := dot + 1; i < len(tok); i++ {
					c := tok[i]
					if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
						validExt = false
						break
					}
				}
				looksPath = validExt
			}
		}
		if !looksPath {
			continue
		}
		if _, dup := seen[tok]; !dup {
			seen[tok] = struct{}{}
			out = append(out, tok)
		}
	}
	return out
}

// buildACPToolInputJSON 将 ACP 工具调用的 RawInput 与 Locations 合并为规范化输入 JSON，
// 确保仅通过 Locations 上报文件路径的 ACP 代理在时间线中同样能可靠展示文件路径。
func buildACPToolInputJSON(raw json.RawMessage, locs []acp.ToolCallLocation) string {
	rawStr := rawJSONToString(raw)
	locPath, locLine := firstNonEmptyACPLocation(locs)
	if locPath == "" {
		return rawStr
	}
	if rawStr == "" || strings.TrimSpace(rawStr) == "{}" {
		payload := map[string]any{"path": locPath}
		if locLine != nil && *locLine > 0 {
			payload["line"] = *locLine
		}
		if encoded, err := json.Marshal(payload); err == nil {
			return string(encoded)
		}
		return rawStr
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(rawStr), &obj); err != nil || obj == nil {
		return rawStr
	}
	if harness.ToolInputPath(obj) != "" {
		return rawStr
	}
	obj["path"], _ = json.Marshal(locPath)
	if locLine != nil && *locLine > 0 {
		if _, exists := obj["line"]; !exists {
			obj["line"], _ = json.Marshal(*locLine)
		}
	}
	if encoded, err := json.Marshal(obj); err == nil {
		return string(encoded)
	}
	return rawStr
}

func acpUsageToTotals(u *acp.Usage) *contracts.UsageTotals {
	if u == nil {
		return nil
	}
	totals := &contracts.UsageTotals{}
	if u.InputTokens > 0 {
		totals.InputTokens = uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		totals.OutputTokens = uint64(u.OutputTokens)
	}
	if u.CachedReadTokens != nil && *u.CachedReadTokens > 0 {
		totals.CacheReadTokens = uint64(*u.CachedReadTokens)
	}
	if u.CachedWriteTokens != nil && *u.CachedWriteTokens > 0 {
		totals.CacheWriteTokens = uint64(*u.CachedWriteTokens)
	}
	if u.ThoughtTokens != nil && *u.ThoughtTokens > 0 {
		totals.ThoughtTokens = uint64(*u.ThoughtTokens)
	}
	return totals
}

type managedTerminalToolCallLinker interface {
	LinkManagedTerminalToolCall(sessionID, terminalID, toolCallID string) error
}

type managedTerminalPromoter interface {
	PromoteManagedTerminal(sessionID, terminalID string) error
}

func extractEmbeddedTerminalIDs(content []acp.ToolCallContent) []string {
	var ids []string
	for _, item := range content {
		if item.Terminal == nil {
			continue
		}
		if tid := strings.TrimSpace(string(item.Terminal.TerminalId)); tid != "" {
			ids = append(ids, tid)
		}
	}
	return ids
}

func mergeUniqueStrings(base, extra []string) []string {
	if len(extra) == 0 {
		return base
	}
	seen := make(map[string]struct{}, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, s := range base {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range extra {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func (s *acpSession) linkACPManagedTerminals(toolCallID string, terminalIDs []string) {
	if s == nil || len(terminalIDs) == 0 {
		return
	}
	verdorSessionID := s.effectiveManagedSessionID()
	linker, hasLinker := s.managedTerminal.(managedTerminalToolCallLinker)
	for _, tid := range terminalIDs {
		if s.bgTracker != nil {
			s.bgTracker.MarkACPManaged(toolCallID, tid)
		}
		if hasLinker && verdorSessionID != "" {
			_ = linker.LinkManagedTerminalToolCall(verdorSessionID, tid, toolCallID)
		}
	}
}

func (s *acpSession) promoteStillRunningManagedTerminals(terminalIDs []string) {
	if s == nil || s.managedTerminal == nil || len(terminalIDs) == 0 {
		return
	}
	promoter, ok := s.managedTerminal.(managedTerminalPromoter)
	if !ok {
		return
	}
	verdorSessionID := s.effectiveManagedSessionID()
	if verdorSessionID == "" {
		return
	}
	for _, tid := range terminalIDs {
		if !s.hasManagedTerminal(tid) {
			continue
		}
		// 仅在进程仍存活时显式晋升，避免将 10s 内已正常退出的短同步命令误推入看板。
		_, _, exitCode, sig, err := s.managedTerminal.ReadManagedOutput(context.Background(), verdorSessionID, tid)
		if err == nil && exitCode == nil && strings.TrimSpace(sig) == "" {
			_ = promoter.PromoteManagedTerminal(verdorSessionID, tid)
		}
	}
}

func (s *acpSession) observeBGTrackToolStart(toolCallID, toolName, inputJSON, subagentID string, kind acp.ToolKind) {
	if s == nil || strings.TrimSpace(toolCallID) == "" {
		return
	}
	if s.agyAdapter != nil {
		s.agyAdapter.OnToolStart(toolCallID, toolName, inputJSON, subagentID)
		return
	}
	if s.bgTracker == nil || bgtrack.IsSubagentToolName(toolName) {
		return
	}
	if !isGenericACPCommandTool(toolName, kind) {
		return
	}
	cmd, title := extractGenericACPCommandSpec(inputJSON, toolName)
	s.bgTracker.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: toolCallID,
		SubagentID: subagentID,
		Title:      title,
		Kind:       "command",
		Command:    cmd,
		SourceTier: bgtrack.SourceToolObserved,
	})
}

func (s *acpSession) observeBGTrackToolDelta(toolCallID, toolName, outputDelta string) {
	if s == nil || outputDelta == "" || strings.TrimSpace(toolCallID) == "" {
		return
	}
	if s.agyAdapter != nil {
		s.agyAdapter.OnToolDelta(toolCallID, toolName, outputDelta, false)
		return
	}
	if s.bgTracker != nil {
		s.bgTracker.AppendOutput(toolCallID, []byte(outputDelta))
	}
}

func (s *acpSession) observeBGTrackToolEnd(toolCallID, toolName, prevOutput, fullOutput string, isError bool) {
	if s == nil || strings.TrimSpace(toolCallID) == "" {
		return
	}
	if s.agyAdapter != nil {
		s.agyAdapter.OnToolEnd(toolCallID, toolName, fullOutput, isError)
		return
	}
	if s.bgTracker == nil {
		return
	}
	if fullOutput != "" {
		if _, promoted := s.bgTracker.GetTask(toolCallID); promoted {
			tail := fullOutput
			if prevOutput != "" && strings.HasPrefix(fullOutput, prevOutput) {
				tail = fullOutput[len(prevOutput):]
			} else if fullOutput == prevOutput {
				tail = ""
			}
			if tail != "" {
				s.bgTracker.AppendOutput(toolCallID, []byte(tail))
			}
		}
	}
	status := corev1.TaskStatus_TASK_STATUS_EXITED
	reason := "completed"
	if isError {
		status = corev1.TaskStatus_TASK_STATUS_FAILED
		reason = "tool_error"
	}
	s.bgTracker.FinishCommand(toolCallID, status, nil, reason, true)
}

func isGenericACPCommandTool(toolName string, kind acp.ToolKind) bool {
	if kind == acp.ToolKindExecute {
		return true
	}
	norm := normalizeHeuristicToolName(toolName)
	switch norm {
	case "run_command",
		"bash",
		"bash_persistent",
		"shell",
		"execute_command",
		"exec_command",
		"run_shell_command",
		"run_terminal_command",
		"terminal",
		"powershell",
		"pwsh",
		"pwsh_persistent",
		"cmd",
		"sh",
		"zsh",
		"exec":
		return true
	default:
		return false
	}
}

func extractGenericACPCommandSpec(inputJSON, toolName string) (command string, title string) {
	trimmed := strings.TrimSpace(inputJSON)
	if len(trimmed) >= 2 && trimmed[0] == '{' {
		var obj map[string]any
		if err := json.Unmarshal([]byte(trimmed), &obj); err == nil {
			for k, v := range obj {
				s, ok := v.(string)
				if !ok || strings.TrimSpace(s) == "" {
					continue
				}
				switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(k), "_", "")) {
				case "commandline", "command", "cmd", "script":
					if command == "" {
						command = strings.TrimSpace(s)
					}
				case "toolsummary", "summary", "title", "description":
					if title == "" {
						title = strings.TrimSpace(s)
					}
				}
			}
		}
	}
	if command == "" {
		command = strings.TrimSpace(toolName)
	}
	return command, title
}

func isACPAskQuestionToolName(name string) bool {
	norm := strings.ToLower(strings.TrimSpace(name))
	if norm == "" {
		return false
	}
	if idx := strings.LastIndex(norm, "__"); idx >= 0 {
		norm = norm[idx+2:]
	}
	if idx := strings.LastIndexAny(norm, ":./"); idx >= 0 {
		norm = norm[idx+1:]
	}
	switch norm {
	case "ask_question", "askuserquestion", "ask_user_question", "ask-user-question", "request_user_input", "requestuserinput":
		return true
	default:
		return false
	}
}

// convertACPPlanEntries 将 ACP 原生 PlanEntry 切片归一化为薄封装步骤切片（design/0075）。
// 显式空切片返回 ([]plan.Entry{}, true) 以支持 M06 协议级清空；非空但全部正文为空白时返回 (nil, false)。
func convertACPPlanEntries(raw []acp.PlanEntry) ([]plan.Entry, bool) {
	if len(raw) == 0 {
		return []plan.Entry{}, true
	}
	entries := make([]plan.Entry, 0, len(raw))
	for _, item := range raw {
		content := strings.TrimSpace(item.Content)
		if content == "" {
			continue
		}
		entries = append(entries, plan.Entry{
			ID:       strconv.Itoa(len(entries) + 1),
			Content:  content,
			Status:   plan.NormalizeStatus(string(item.Status)),
			Priority: string(item.Priority),
		})
	}
	if len(entries) == 0 {
		return nil, false
	}
	return entries, true
}

// observeACPPlanToolStart 为仅透出结构化计划工具调用的非标 ACP 代理提供 SourceToolStructured 旁路兜底（design/0075）。
// 同回合已收到原生 ACP plan / plan_update 通知时由 plan.Tracker 高水位自动压制防双发。
func (s *acpSession) observeACPPlanToolStart(subagentID, toolCallID, toolName, inputJSON string, nowMs int64) {
	if s == nil {
		return
	}
	rawInput := []byte(strings.TrimSpace(inputJSON))
	if len(rawInput) == 0 {
		return
	}
	_, ct := s.ensurePlanTrackers()
	entries, changed, recognized := ct.HandleToolStart(subagentID, toolCallID, toolName, rawInput)
	if recognized {
		// 对同时属于通用计划工具的 TodoWrite 额外通过 ParseToolPlan 保留可选 title/explanation 与跨源 M06 清空语义；
		// 对 TaskCreate / TaskUpdate / TaskList 严格采用增量归约结果。
		if plan.IsPlanToolName(toolName) {
			if snap, ok := plan.ParseToolPlan(subagentID, s.currentTurnID(), toolName, rawInput, nil, nowMs); ok {
				s.applyACPPlanReplace(snap)
				return
			}
		}
		if changed {
			s.applyACPPlanReplace(plan.Snapshot{
				PlanID:        plan.DefaultPlanID,
				SubagentID:    subagentID,
				Kind:          plan.KindChecklist,
				Entries:       entries,
				TurnID:        s.currentTurnID(),
				Source:        plan.SourceToolStructured,
				UpdatedUnixMs: nowMs,
			})
		}
		return
	}
	if !plan.IsPlanToolName(toolName) {
		return
	}
	if snap, ok := plan.ParseToolPlan(subagentID, s.currentTurnID(), toolName, rawInput, nil, nowMs); ok {
		s.applyACPPlanReplace(snap)
	}
}

// observeACPPlanToolEnd 在 ACP 工具调用完成时驱动 TaskCreate 异步 taskId 回填、错误回滚、
// TaskList 全量对账以及工具返回体中的权威步骤快照提取（design/0075）。
func (s *acpSession) observeACPPlanToolEnd(subagentID, toolCallID, toolName string, rawOut json.RawMessage, outText string, isError bool, nowMs int64) {
	if s == nil {
		return
	}
	_, ct := s.ensurePlanTrackers()
	if entries, changed, recognized := ct.HandleToolResult(subagentID, toolCallID, toolName, rawOut, outText, isError); recognized {
		if changed {
			s.applyACPPlanReplace(plan.Snapshot{
				PlanID:        plan.DefaultPlanID,
				SubagentID:    subagentID,
				Kind:          plan.KindChecklist,
				Entries:       entries,
				TurnID:        s.currentTurnID(),
				Source:        plan.SourceToolStructured,
				UpdatedUnixMs: nowMs,
			})
		}
		return
	}
	if isError || !plan.IsPlanToolName(toolName) {
		return
	}
	outPayload := bytes.TrimSpace(rawOut)
	if len(outPayload) == 0 && strings.TrimSpace(outText) != "" {
		outPayload = []byte(strings.TrimSpace(outText))
	}
	if len(outPayload) == 0 {
		return
	}
	if snap, ok := plan.ParseToolPlan(subagentID, s.currentTurnID(), toolName, nil, outPayload, nowMs); ok {
		s.applyACPPlanReplace(snap)
	}
}
