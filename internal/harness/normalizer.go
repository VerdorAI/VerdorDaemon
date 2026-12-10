package harness

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量、错误与归一化接口
// ==============================

// DefaultMaxFrameBytes 定义单帧按行或 SSE 载荷聚合允许的最大字节数（16 MiB），
// 在突破标准库 bufio.Scanner 64 KiB 截断限制的同时防止异常无换行流导致内存失控。
const DefaultMaxFrameBytes = 16 * 1024 * 1024

// ErrFrameTooLarge 表示输入流中单行或单个 SSE 事件的有效载荷超出允许的字节上限。
var ErrFrameTooLarge = errors.New("harness output frame exceeds max size")

// OutputNormalizer 将特定传输形态（NDJSON / JSONL RPC / SSE / 纯文本等）的原始字节帧
// 增量解码并归一化写入统一的 [EventEmitter]，与底层进程监管、互斥锁及传输通道彻底解耦。
type OutputNormalizer interface {
	// Feed 处理单帧或单块原始输出数据，并向 emit 发射零至多条规范事件。
	Feed(raw []byte, emit *EventEmitter) error

	// Flush 在单轮流结束或底层流遇到 io.EOF 时冲刷内部残留缓冲与未收敛状态。
	Flush(emit *EventEmitter) error
}

// JSONLineNormalizerFunc 将无状态的单行解码函数适配为 [OutputNormalizer]（Flush 默认为空操作）。
type JSONLineNormalizerFunc func(line []byte, emit *EventEmitter) error

// Feed 调用底层函数解析单行原始帧并向 emit 发射事件；函数为 nil 时安全返回 nil。
func (fn JSONLineNormalizerFunc) Feed(raw []byte, emit *EventEmitter) error {
	if fn == nil {
		return nil
	}
	return fn(raw, emit)
}

// Flush 对无状态函数适配器执行空操作并返回 nil。
func (fn JSONLineNormalizerFunc) Flush(_ *EventEmitter) error {
	return nil
}

// PlainTextNormalizer 将任意 UTF-8 原始文本字节块直接归一化为 [contracts.CanonicalEventTextDelta]。
type PlainTextNormalizer struct {
	ItemID string // 可选绑定的固定消息条目 ID
}

// Feed 将非空字节切片以 UTF-8 字符串形式通过 [EventEmitter.EmitText] 发射。
func (n PlainTextNormalizer) Feed(raw []byte, emit *EventEmitter) error {
	if len(raw) == 0 || emit == nil {
		return nil
	}
	emit.EmitText(n.ItemID, string(raw))
	return nil
}

// Flush 对纯文本直出归一化器执行空操作并返回 nil。
func (n PlainTextNormalizer) Flush(_ *EventEmitter) error {
	return nil
}

// SSEEvent 表示遵循 WHATWG Server-Sent Events 规范聚合完成的单条事件帧。
type SSEEvent struct {
	Event string // 事件类型（帧内未显式声明 event: 字段时默认为 "message"）
	ID    string // 可选事件 ID（对应 id: 字段）
	Data  []byte // 多行 data: 字段以 '\n' 拼接后的原始载荷
}

// ==============================
// 导出流式切帧驱动函数
// ==============================

// StreamUTF8Chunks 按 UTF-8 完整码点边界从 r 持续读取文本块喂入 norm，
// 自动暂留块尾未闭合的 1–3 字节多字节前缀至下一块拼接，避免中文或 Emoji 被跨块截断产生乱码。
// 遇到 io.EOF 时会冲刷尾部残留字节并调用 norm.Flush(emit)。
func StreamUTF8Chunks(ctx context.Context, r io.Reader, emit *EventEmitter, norm OutputNormalizer) error {
	if r == nil || norm == nil {
		return fmt.Errorf("%w: reader and normalizer are required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	const chunkBufSize = 4096
	buf := make([]byte, chunkBufSize)
	var carry [utf8.UTFMax]byte
	carryLen := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		n, readErr := r.Read(buf[carryLen:])
		total := carryLen + n
		if carryLen > 0 {
			copy(buf[:carryLen], carry[:carryLen])
			carryLen = 0
		}

		if total > 0 {
			data := buf[:total]
			var complete []byte
			if errors.Is(readErr, io.EOF) {
				complete = data
			} else {
				var rem []byte
				complete, rem = splitCompleteUTF8(data)
				if len(rem) > 0 {
					copy(carry[:], rem)
					carryLen = len(rem)
				}
			}
			if len(complete) > 0 {
				if err := norm.Feed(complete, emit); err != nil {
					return err
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if carryLen > 0 {
					if err := norm.Feed(carry[:carryLen], emit); err != nil {
						return err
					}
					carryLen = 0
				}
				return norm.Flush(emit)
			}
			return readErr
		}
	}
}

// ReadLineFrames 使用无 64 KiB 截断限制的缓冲读取器按 '\n' 切分帧，
// 自动剥离行尾 '\r\n' / '\n' 并跳过纯空白行，将干净单帧依次交由 norm.Feed 处理。
//
// 当单行有效字节数超过 maxFrameBytes（<= 0 时采用 [DefaultMaxFrameBytes]）时，
// 读取器会安全排空该异常超长行直至行尾或 EOF，并返回包裹 [ErrFrameTooLarge] 的错误以保护守护进程内存。
func ReadLineFrames(ctx context.Context, r io.Reader, maxFrameBytes int, emit *EventEmitter, norm OutputNormalizer) error {
	if r == nil || norm == nil {
		return fmt.Errorf("%w: reader and normalizer are required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	limit := resolveMaxFrameBytes(maxFrameBytes)
	br := bufio.NewReaderSize(r, defaultLineReaderBufSize)
	var accum bytes.Buffer

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		line, eof, err := readBoundedLine(br, &accum, limit)
		if err != nil {
			return err
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if err := norm.Feed(trimmed, emit); err != nil {
				return err
			}
		}

		if eof {
			return norm.Flush(emit)
		}
	}
}

// ReadSSEFrames 从 r 持续解析标准 Server-Sent Events 事件流并回调 onEvent。
//
// 解析器忽略以 ':' 开头的注释行，按空行边界聚合多行 data: 载荷（以 '\n' 连接）与可选 event:/id: 字段；
// 单行或单个事件的累积数据超过 maxFrameBytes（<= 0 时采用 [DefaultMaxFrameBytes]）时返回包裹 [ErrFrameTooLarge] 的错误；
// 收到载荷精确为 "[DONE]" 的事件或自然到达 io.EOF 时平稳返回 nil。
func ReadSSEFrames(ctx context.Context, r io.Reader, maxFrameBytes int, onEvent func(ev SSEEvent) error) error {
	if r == nil || onEvent == nil {
		return fmt.Errorf("%w: reader and event handler are required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	limit := resolveMaxFrameBytes(maxFrameBytes)
	br := bufio.NewReaderSize(r, defaultLineReaderBufSize)
	var (
		lineAccum bytes.Buffer
		dataBuf   bytes.Buffer
		eventName string
		eventID   string
		hasData   bool
	)

	dispatch := func() (bool, error) {
		if !hasData {
			eventName = ""
			eventID = ""
			return false, nil
		}
		payload := append([]byte(nil), dataBuf.Bytes()...)
		evType := eventName
		if evType == "" {
			evType = "message"
		}
		ev := SSEEvent{
			Event: evType,
			ID:    eventID,
			Data:  payload,
		}
		dataBuf.Reset()
		eventName = ""
		eventID = ""
		hasData = false

		if bytes.Equal(bytes.TrimSpace(ev.Data), []byte("[DONE]")) {
			return true, nil
		}
		if err := onEvent(ev); err != nil {
			return false, err
		}
		return false, nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		line, eof, err := readBoundedLine(br, &lineAccum, limit)
		if err != nil {
			return err
		}

		if len(line) == 0 {
			done, err := dispatch()
			if err != nil {
				return err
			}
			if done || eof {
				return nil
			}
			continue
		}

		if line[0] != ':' {
			field, value := parseSSEField(string(line))
			switch field {
			case "event":
				eventName = value
			case "id":
				if !strings.ContainsRune(value, 0) {
					eventID = value
				}
			case "data":
				extra := len(value)
				if hasData {
					extra++ // 追加换行分隔符
				}
				if dataBuf.Len()+extra > limit {
					return fmt.Errorf("%w: sse event payload exceeded %d bytes", ErrFrameTooLarge, limit)
				}
				if hasData {
					dataBuf.WriteByte('\n')
				}
				dataBuf.WriteString(value)
				hasData = true
			}
		}

		if eof {
			_, err := dispatch()
			return err
		}
	}
}

// ==============================
// 私有切帧与 UTF-8 边界辅助函数
// ==============================

const defaultLineReaderBufSize = 32 * 1024

var (
	_ OutputNormalizer = (JSONLineNormalizerFunc)(nil)
	_ OutputNormalizer = PlainTextNormalizer{}
)

func resolveMaxFrameBytes(maxFrameBytes int) int {
	if maxFrameBytes <= 0 {
		return DefaultMaxFrameBytes
	}
	return maxFrameBytes
}

func splitCompleteUTF8(buf []byte) (complete []byte, remainder []byte) {
	maxLookback := utf8.UTFMax - 1
	if len(buf) < maxLookback {
		maxLookback = len(buf)
	}
	for tailLen := 1; tailLen <= maxLookback; tailLen++ {
		if utf8.RuneStart(buf[len(buf)-tailLen]) {
			tail := buf[len(buf)-tailLen:]
			if utf8.FullRune(tail) {
				return buf, nil
			}
			return buf[:len(buf)-tailLen], tail
		}
	}
	return buf, nil
}

// readBoundedLine 读取一行并剥离末尾 '\r\n' 或 '\n'，单行允许最大有效字节数为 limit。
// 若单行超过 limit，会排空该异常行直至下一个 '\n' 或 EOF 后返回包裹 ErrFrameTooLarge 的错误。
func readBoundedLine(br *bufio.Reader, accum *bytes.Buffer, limit int) (line []byte, eof bool, err error) {
	accum.Reset()
	firstSlice := true

	for {
		frag, readErr := br.ReadSlice('\n')
		if readErr == nil {
			frag = stripLineEnding(frag)
			if firstSlice {
				if len(frag) > limit {
					return nil, false, fmt.Errorf("%w: line exceeded %d bytes", ErrFrameTooLarge, limit)
				}
				return frag, false, nil
			}
			if accum.Len()+len(frag) > limit {
				return nil, false, fmt.Errorf("%w: line exceeded %d bytes", ErrFrameTooLarge, limit)
			}
			accum.Write(frag)
			return stripLineEnding(accum.Bytes()), false, nil
		}

		if errors.Is(readErr, bufio.ErrBufferFull) {
			if firstSlice {
				firstSlice = false
			}
			if accum.Len()+len(frag) > limit {
				discardUntilNewline(br)
				return nil, false, fmt.Errorf("%w: line exceeded %d bytes", ErrFrameTooLarge, limit)
			}
			accum.Write(frag)
			continue
		}

		if errors.Is(readErr, io.EOF) {
			frag = stripLineEnding(frag)
			if firstSlice {
				if len(frag) > limit {
					return nil, true, fmt.Errorf("%w: line exceeded %d bytes", ErrFrameTooLarge, limit)
				}
				return frag, true, nil
			}
			if accum.Len()+len(frag) > limit {
				return nil, true, fmt.Errorf("%w: line exceeded %d bytes", ErrFrameTooLarge, limit)
			}
			accum.Write(frag)
			return stripLineEnding(accum.Bytes()), true, nil
		}

		return nil, false, readErr
	}
}

func discardUntilNewline(br *bufio.Reader) {
	for {
		_, err := br.ReadSlice('\n')
		if !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

func stripLineEnding(b []byte) []byte {
	b = bytes.TrimSuffix(b, []byte{'\n'})
	b = bytes.TrimSuffix(b, []byte{'\r'})
	return b
}

func parseSSEField(line string) (field, value string) {
	idx := strings.IndexByte(line, ':')
	if idx < 0 {
		return line, ""
	}
	field = line[:idx]
	value = line[idx+1:]
	if strings.HasPrefix(value, " ") {
		value = value[1:]
	}
	return field, value
}
