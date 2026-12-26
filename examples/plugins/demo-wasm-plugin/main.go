//go:build wasm

package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"unsafe"
)

// ==============================
// 宿主导入函数与线性内存分配桥
// ==============================

//go:wasmimport verdor host_http_fetch
func hostHTTPFetch(reqPtr, reqLen uint32) uint64

// allocStore 保持当前由 verdorAlloc 分配且尚未被 verdorFree 释放的切片引用，
// 防止 Go 垃圾回收器在宿主或插件跨越 ABI 读写线性内存期间回收底层缓冲区。
var allocStore = map[uint32][]byte{}

// verdorAlloc 在 WASM 线性内存中分配 size 字节并返回基地址指针。
// 当 size 为 0 时返回 0。
//
//go:wasmexport verdor_alloc
func verdorAlloc(size uint32) uint32 {
	if size == 0 {
		return 0
	}
	buf := make([]byte, size)
	ptr := uint32(uintptr(unsafe.Pointer(&buf[0])))
	allocStore[ptr] = buf
	return ptr
}

// verdorFree 释放先前由 verdorAlloc 分配的内存块引用以便垃圾回收。
//
//go:wasmexport verdor_free
func verdorFree(ptr, _ uint32) {
	delete(allocStore, ptr)
}

func readGuestBytes(ptr, length uint32) []byte {
	if ptr == 0 || length == 0 {
		return nil
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(uintptr(ptr))), length)
}

func packBytes(raw []byte) uint64 {
	if len(raw) == 0 {
		return 0
	}
	ptr := verdorAlloc(uint32(len(raw)))
	copy(allocStore[ptr], raw)
	return (uint64(ptr) << 32) | uint64(len(raw))
}

// ==============================
// 零反射 Protobuf 线协议辅助函数
// ==============================

func appendTag(dst []byte, fieldNum uint32, wireType byte) []byte {
	return binary.AppendUvarint(dst, uint64(fieldNum)<<3|uint64(wireType))
}

func appendBool(dst []byte, fieldNum uint32, v bool) []byte {
	if !v {
		return dst
	}
	dst = appendTag(dst, fieldNum, 0)
	return append(dst, 1)
}

func appendVarint(dst []byte, fieldNum uint32, v uint64) []byte {
	if v == 0 {
		return dst
	}
	dst = appendTag(dst, fieldNum, 0)
	return binary.AppendUvarint(dst, v)
}

func appendString(dst []byte, fieldNum uint32, s string) []byte {
	if s == "" {
		return dst
	}
	dst = appendTag(dst, fieldNum, 2)
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendBytesField(dst []byte, fieldNum uint32, b []byte) []byte {
	if len(b) == 0 {
		return dst
	}
	dst = appendTag(dst, fieldNum, 2)
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func walkFields(data []byte, fn func(fieldNum uint32, wireType byte, val []byte, varint uint64)) {
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return
		}
		data = data[n:]
		fieldNum := uint32(tag >> 3)
		wireType := byte(tag & 0x7)
		switch wireType {
		case 0:
			v, m := binary.Uvarint(data)
			if m <= 0 {
				return
			}
			data = data[m:]
			fn(fieldNum, wireType, nil, v)
		case 2:
			l, m := binary.Uvarint(data)
			if m <= 0 || l > uint64(len(data[m:])) {
				return
			}
			data = data[m:]
			fn(fieldNum, wireType, data[:l], 0)
			data = data[l:]
		case 1:
			if len(data) < 8 {
				return
			}
			data = data[8:]
		case 5:
			if len(data) < 4 {
				return
			}
			data = data[4:]
		default:
			return
		}
	}
}

// ==============================
// 宿主代理调用与 SDUI 节点编码
// ==============================

func callHostHTTP(url string) (statusCode int32, body string, errMsg string) {
	var req []byte
	req = appendString(req, 1, "GET")
	req = appendString(req, 2, url)

	ptr := verdorAlloc(uint32(len(req)))
	copy(allocStore[ptr], req)
	packed := hostHTTPFetch(ptr, uint32(len(req)))
	verdorFree(ptr, uint32(len(req)))

	respPtr := uint32(packed >> 32)
	respLen := uint32(packed & 0xffffffff)
	if respLen == 0 {
		return 0, "", "empty host http response"
	}
	respBytes := readGuestBytes(respPtr, respLen)
	walkFields(respBytes, func(fieldNum uint32, wireType byte, val []byte, varint uint64) {
		switch fieldNum {
		case 1:
			statusCode = int32(varint)
		case 3:
			body = string(val)
		case 4:
			errMsg = string(val)
		}
	})
	verdorFree(respPtr, respLen)
	return statusCode, body, errMsg
}

func encodeViewNode(id, kind, label, text, tone, actionID string, children [][]byte) []byte {
	var out []byte
	out = appendString(out, 1, id)
	out = appendString(out, 2, kind)
	out = appendString(out, 3, label)
	out = appendString(out, 4, text)
	out = appendString(out, 5, tone)
	out = appendString(out, 10, actionID)
	for _, ch := range children {
		out = appendBytesField(out, 14, ch)
	}
	return out
}

// ==============================
// WASM 导出插件能力入口
// ==============================

// verdorCallTool 处理来自 VerdorDaemon 的 ai.tools@v1 调用请求。
// 解析输入 JSON 后返回文本统计结果，并在配置 fetchUrl 时经宿主代理执行 HTTP GET 请求。
//
//go:wasmexport verdor_call_tool
func verdorCallTool(reqPtr, reqLen uint32) uint64 {
	var inputJSON string
	walkFields(readGuestBytes(reqPtr, reqLen), func(fieldNum uint32, _ byte, val []byte, _ uint64) {
		if fieldNum == 2 {
			inputJSON = string(val)
		}
	})

	var in struct {
		Text     string `json:"text"`     // 待统计单词与字符数的文本内容
		FetchURL string `json:"fetchUrl"` // 可选的受控外部请求 URL
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)

	result := map[string]any{
		"runtime": "wazero-wasm",
		"words":   len(strings.Fields(in.Text)),
		"chars":   len([]rune(in.Text)),
	}
	if strings.TrimSpace(in.FetchURL) != "" {
		code, body, errMsg := callHostHTTP(strings.TrimSpace(in.FetchURL))
		result["http_status"] = code
		result["http_error"] = errMsg
		result["http_body"] = body
	}

	outJSON, _ := json.Marshal(result)
	var resp []byte
	resp = appendBool(resp, 1, true)
	resp = appendString(resp, 2, string(outJSON))
	return packBytes(resp)
}

// verdorGetView 构建并返回 WASM 零信任沙箱演示界面对应的 ui.sdui@v1 视图文档。
//
//go:wasmexport verdor_get_view
func verdorGetView(reqPtr, reqLen uint32) uint64 {
	viewID := "main"
	walkFields(readGuestBytes(reqPtr, reqLen), func(fieldNum uint32, _ byte, val []byte, _ uint64) {
		if fieldNum == 1 && len(val) > 0 {
			viewID = string(val)
		}
	})

	badge := encodeViewNode("wasm-badge", "badge", "", "wazero 零信任沙箱", "primary", "", nil)
	info := encodeViewNode("wasm-info", "text", "", "无本地文件系统权限，外网访问受 network:example.com 白名单约束。", "muted", "", nil)
	btn := encodeViewNode("wasm-btn", "button", "测试同进程动作", "", "primary", "ping_wasm", nil)
	root := encodeViewNode("wasm-root", "stack", "", "", "default", "", [][]byte{badge, info, btn})

	var doc []byte
	doc = appendString(doc, 1, viewID)
	doc = appendVarint(doc, 3, 1)
	doc = appendString(doc, 4, "WASM 零信任沙箱演示")
	doc = appendString(doc, 5, "单文件 plugin.wasm · 同进程线性内存零 gRPC")
	doc = appendString(doc, 6, `{"mode":"sandbox"}`)
	doc = appendBytesField(doc, 7, root)

	var resp []byte
	resp = appendBytesField(resp, 3, doc)
	return packBytes(resp)
}

// verdorInvokeAction 处理来自 SDUI 界面的交互动作并返回确认 JSON 负载。
//
//go:wasmexport verdor_invoke_action
func verdorInvokeAction(reqPtr, reqLen uint32) uint64 {
	var actionID string
	walkFields(readGuestBytes(reqPtr, reqLen), func(fieldNum uint32, _ byte, val []byte, _ uint64) {
		if fieldNum == 2 {
			actionID = string(val)
		}
	})
	var resp []byte
	resp = appendBool(resp, 1, true)
	resp = appendString(resp, 2, fmt.Sprintf(`{"wasm_action":%q,"status":"ok"}`, actionID))
	return packBytes(resp)
}

// verdorResolveLinkCard 匹配 https://wasm.verdor.dev/notes/ 前缀并构造 link.card@v1 摘要卡片。
// 未匹配前缀时返回 0。
//
//go:wasmexport verdor_resolve_link_card
func verdorResolveLinkCard(reqPtr, reqLen uint32) uint64 {
	var rawURL string
	walkFields(readGuestBytes(reqPtr, reqLen), func(fieldNum uint32, _ byte, val []byte, _ uint64) {
		if fieldNum == 1 {
			rawURL = string(val)
		}
	})
	if !strings.HasPrefix(rawURL, "https://wasm.verdor.dev/notes/") {
		return 0
	}
	noteID := strings.TrimPrefix(rawURL, "https://wasm.verdor.dev/notes/")

	var card []byte
	card = appendString(card, 1, "summary")
	card = appendString(card, 2, "WASM Note")
	card = appendString(card, 3, noteID)
	card = appendString(card, 4, "WASM 笔记 #"+noteID)
	card = appendString(card, 6, "由单文件 demo-wasm-plugin 在 wazero 沙箱内微秒级解析。")
	card = appendString(card, 12, "demo-wasm-plugin")
	card = appendString(card, 14, rawURL)

	var resp []byte
	resp = appendBool(resp, 1, true)
	resp = appendBool(resp, 2, true)
	resp = appendBytesField(resp, 3, card)
	return packBytes(resp)
}

func main() {}
