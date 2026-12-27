package importer

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出 Codex 图集包结构、头解析常量与校验入口（design/0091）
// ==============================

// Codex v1/v2 精灵图集尺寸与单元网格常量（design/0091 §6.1）。
const (
	CodexSpriteColumns           = 8
	CodexSpriteCellWidth         = 192
	CodexSpriteCellHeight        = 208
	CodexSpriteV1Rows            = 9
	CodexSpriteV2Rows            = 11
	CodexSpriteV1Width    uint32 = CodexSpriteColumns * CodexSpriteCellWidth // 1536
	CodexSpriteV1Height   uint32 = CodexSpriteV1Rows * CodexSpriteCellHeight // 1872
	CodexSpriteV2Width    uint32 = CodexSpriteColumns * CodexSpriteCellWidth // 1536
	CodexSpriteV2Height   uint32 = CodexSpriteV2Rows * CodexSpriteCellHeight // 2288
	maxCodexPetJSONBytes  int64  = 256 * 1024                                // pet.json 最大字节数（256 KiB）
	maxCodexSpriteBytes   int64  = 64 * 1024 * 1024                          // 精灵图集文件体积硬上限（64 MiB）
)

// CodexPetInfo 描述经纯 Go 二进制头尺寸校验通过的 Codex 宠物图集包元数据。
type CodexPetInfo struct {
	ID              string // 原始或归一化标识符
	DisplayName     string // 面向用户的展示名称
	Version         string // 版本号（缺省 "0.1.0"）
	Description     string // 描述信息
	Author          string // 可选作者信息
	SpriteVersion   int    // 精灵图集规范版本：1（8x9, 1536x1872）或 2（8x11, 1536x2288）
	SpritesheetFile string // 相对包根目录的已校验图集文件名（如 "spritesheet.webp" 或 "spritesheet.png"）
	ImageFormat     string // 实际二进制头探测出的图像格式："webp" 或 "png"
	ImageWidth      uint32 // 二进制头解析出的真实像素宽度
	ImageHeight     uint32 // 二进制头解析出的真实像素高度
	Rows            int    // 图集网格行数（v1=9, v2=11）
}

// ParseImageDimensionsHeader 仅依赖 Go 标准库解析 PNG（IHDR）与 WebP（VP8 / VP8L / VP8X）二进制文件头，
// 返回真实像素宽高与格式标签（"png" 或 "webp"），零外部图像库依赖。
func ParseImageDimensionsHeader(header []byte) (width, height uint32, format string, err error) {
	// 1. PNG: 8 字节魔数 + 4 字节块长度 + 4 字节 "IHDR" + 4 字节大端宽度 + 4 字节大端高度。
	if len(header) >= 24 &&
		header[0] == 0x89 && header[1] == 'P' && header[2] == 'N' && header[3] == 'G' &&
		header[4] == 0x0d && header[5] == 0x0a && header[6] == 0x1a && header[7] == 0x0a {
		chunkLen := binary.BigEndian.Uint32(header[8:12])
		if chunkLen < 13 || string(header[12:16]) != "IHDR" {
			return 0, 0, "", errors.New("invalid PNG IHDR chunk")
		}
		w := binary.BigEndian.Uint32(header[16:20])
		h := binary.BigEndian.Uint32(header[20:24])
		if w == 0 || h == 0 {
			return 0, 0, "", errors.New("PNG dimensions must be positive")
		}
		return w, h, "png", nil
	}

	// 2. WebP: "RIFF" <4B size> "WEBP" <4B chunkTag: VP8X | VP8L | "VP8 "> ...
	if len(header) >= 16 && string(header[0:4]) == "RIFF" && string(header[8:12]) == "WEBP" {
		tag := string(header[12:16])
		switch tag {
		case "VP8X":
			if len(header) < 30 {
				return 0, 0, "", errors.New("truncated WebP VP8X header")
			}
			chunkSize := binary.LittleEndian.Uint32(header[16:20])
			if chunkSize < 10 {
				return 0, 0, "", errors.New("invalid WebP VP8X chunk size")
			}
			w := (uint32(header[24]) | uint32(header[25])<<8 | uint32(header[26])<<16) + 1
			h := (uint32(header[27]) | uint32(header[28])<<8 | uint32(header[29])<<16) + 1
			return w, h, "webp", nil
		case "VP8L":
			if len(header) < 25 {
				return 0, 0, "", errors.New("truncated WebP VP8L header")
			}
			chunkSize := binary.LittleEndian.Uint32(header[16:20])
			if chunkSize < 5 || header[20] != 0x2f {
				return 0, 0, "", errors.New("invalid WebP VP8L signature")
			}
			bits := binary.LittleEndian.Uint32(header[21:25])
			w := (bits & 0x3FFF) + 1
			h := ((bits >> 14) & 0x3FFF) + 1
			return w, h, "webp", nil
		case "VP8 ":
			if len(header) < 30 {
				return 0, 0, "", errors.New("truncated WebP VP8 header")
			}
			chunkSize := binary.LittleEndian.Uint32(header[16:20])
			if chunkSize < 10 {
				return 0, 0, "", errors.New("invalid WebP VP8 chunk size")
			}
			// 位 0 必须为 0（关键帧），且字节 23..25 为 VP8 帧起始码 0x9d 0x01 0x2a。
			if header[20]&0x01 != 0 || header[23] != 0x9d || header[24] != 0x01 || header[25] != 0x2a {
				return 0, 0, "", errors.New("invalid WebP VP8 keyframe header")
			}
			w := uint32(binary.LittleEndian.Uint16(header[26:28]) & 0x3FFF)
			h := uint32(binary.LittleEndian.Uint16(header[28:30]) & 0x3FFF)
			if w == 0 || h == 0 {
				return 0, 0, "", errors.New("WebP VP8 dimensions must be positive")
			}
			return w, h, "webp", nil
		default:
			return 0, 0, "", fmt.Errorf("unsupported WebP chunk tag %q", tag)
		}
	}

	return 0, 0, "", errors.New("unsupported image header (expected PNG or WebP)")
}

// InspectCodexPetRoot 在已锁定的只读 os.Root 内检测并校验 Codex 宠物图集目录（`pet.json` + `spritesheet.{webp,png}`），
// 绝不修改原目录且严格拒绝任何符号链接或像素尺寸失配的包。
func InspectCodexPetRoot(root *os.Root, absDir string) (*CodexPetInfo, error) {
	if root == nil {
		return nil, errors.New("root is nil")
	}
	petRaw, err := readRegularInRootLimited(root, "pet.json", maxCodexPetJSONBytes)
	if err != nil {
		return nil, err
	}
	var raw rawCodexPetJSON
	if err := json.Unmarshal(petRaw, &raw); err != nil {
		return nil, fmt.Errorf("parse pet.json: %w", err)
	}

	spriteCandidates := codexSpriteCandidates(utility.FirstNonBlank(raw.SpritesheetPath, raw.Spritesheet))
	var (
		chosenFile string
		imgW, imgH uint32
		imgFmt     string
	)
	for _, cand := range spriteCandidates {
		info, stErr := root.Lstat(cand)
		if stErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		if info.Size() <= 0 || info.Size() > maxCodexSpriteBytes {
			return nil, fmt.Errorf("codex spritesheet %q size %d out of bounds", cand, info.Size())
		}
		f, oErr := root.Open(cand)
		if oErr != nil {
			continue
		}
		var hdr [64]byte
		n, rErr := io.ReadFull(f, hdr[:])
		_ = f.Close()
		if rErr != nil && !errors.Is(rErr, io.ErrUnexpectedEOF) && !errors.Is(rErr, io.EOF) {
			return nil, fmt.Errorf("read spritesheet %q header: %w", cand, rErr)
		}
		w, h, format, pErr := ParseImageDimensionsHeader(hdr[:n])
		if pErr != nil {
			return nil, fmt.Errorf("invalid spritesheet %q header: %w", cand, pErr)
		}
		chosenFile = cand
		imgW, imgH, imgFmt = w, h, format
		break
	}
	if chosenFile == "" {
		return nil, errors.New("missing valid spritesheet.webp or spritesheet.png")
	}

	declaredVer := raw.SpriteVersionNumber
	if declaredVer == 0 {
		declaredVer = raw.SpriteVersion
	}
	resolvedVer, rows, err := validateCodexSpriteDimensions(declaredVer, imgW, imgH)
	if err != nil {
		return nil, err
	}

	baseName := filepath.Base(strings.TrimSpace(absDir))
	rawID := utility.FirstNonBlank(raw.ID, raw.Slug, raw.Name, baseName)
	displayName := utility.FirstNonBlank(raw.DisplayName, raw.Name, rawID)
	version := utility.FirstNonBlank(raw.Version, "0.1.0")
	desc := strings.TrimSpace(raw.Description)
	if desc == "" {
		desc = fmt.Sprintf("Codex sprite sheet pack (%s, v%d %dx%d)", displayName, resolvedVer, imgW, imgH)
	}

	return &CodexPetInfo{
		ID:              rawID,
		DisplayName:     displayName,
		Version:         version,
		Description:     desc,
		Author:          strings.TrimSpace(raw.Author),
		SpriteVersion:   resolvedVer,
		SpritesheetFile: chosenFile,
		ImageFormat:     imgFmt,
		ImageWidth:      imgW,
		ImageHeight:     imgH,
		Rows:            rows,
	}, nil
}

// DetectCodexPetDir 打开 absDir（拒绝目录自身为软链）并委托 [InspectCodexPetRoot] 校验 Codex 图集包。
func DetectCodexPetDir(absDir string) (*CodexPetInfo, error) {
	clean := strings.TrimSpace(absDir)
	if clean == "" {
		return nil, os.ErrNotExist
	}
	st, err := os.Lstat(clean)
	if err != nil {
		return nil, err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return nil, errors.New("codex pet dir must be a regular non-symlink directory")
	}
	root, err := os.OpenRoot(clean)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return InspectCodexPetRoot(root, clean)
}

// ComputeCodexPetSourceSHA256 对只读 Codex 图集包的 `pet.json` 与图集完整字节流计算确定性 SHA-256 指纹。
func ComputeCodexPetSourceSHA256(root *os.Root, pet *CodexPetInfo) string {
	if root == nil || pet == nil {
		return ""
	}
	h := sha256.New()
	for _, rel := range []string{"pet.json", pet.SpritesheetFile} {
		if rel == "" {
			continue
		}
		info, err := root.Lstat(rel)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		f, err := root.Open(rel)
		if err != nil {
			continue
		}
		h.Write([]byte(rel))
		h.Write([]byte{0})
		_, _ = io.Copy(h, io.LimitReader(f, maxCodexSpriteBytes))
		_ = f.Close()
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// SynthesizeCodexPetViewDocument 为纯静态 Codex 图集包在内存中合成领域中立的声明式 `sprite_sheet`
// [pluginv1.ViewDocument]（design/0091 §3.1 & §6.1）：
//
//   - 绑定只读脱敏 `$host.activityState` 驱动五态切轨（waiting/failed/review/running/idle）；
//   - 完整覆盖 Codex 11 行（v1 为 9 行）192×208 帧表、连续 3 轮沉降为 ×6 慢速 idle（idle-slow）、
//     水平拖拽切轨（running-left / running-right，|dx| >= 4px）及 v2 16 方向 22.5° 极角查表；
//   - 附带初始 `window_summary` 与确定性 `LayoutHash`，支持零代码全端原生运行与 304 协商。
func SynthesizeCodexPetViewDocument(pet *CodexPetInfo) *pluginv1.ViewDocument {
	if pet == nil {
		return nil
	}
	props := buildCodexSpriteSheetProps(pet)
	propsRaw, _ := json.Marshal(props)

	doc := &pluginv1.ViewDocument{
		ViewId:  "mascot",
		DataRev: 1,
		Title:   pet.DisplayName,
		Root: &pluginv1.ViewNode{
			Id:        "sprite-stage",
			Kind:      "sprite_sheet",
			Label:     pet.DisplayName,
			PropsJson: string(propsRaw),
		},
		WindowSummary: &pluginv1.PluginWindowSummary{
			Tone:     "default",
			Title:    pet.DisplayName,
			Subtitle: pet.Description,
		},
	}
	doc.LayoutHash = pluginsdk.ComputeLayoutHash(doc)
	return doc
}

// ==============================
// 私有 Codex 图集清单解析与轨道规范构造
// ==============================

type rawCodexPetJSON struct {
	ID                  string `json:"id,omitempty"`
	Slug                string `json:"slug,omitempty"`
	Name                string `json:"name,omitempty"`
	DisplayName         string `json:"displayName,omitempty"`
	Version             string `json:"version,omitempty"`
	Description         string `json:"description,omitempty"`
	Author              string `json:"author,omitempty"`
	SpriteVersionNumber int    `json:"spriteVersionNumber,omitempty"`
	SpriteVersion       int    `json:"spriteVersion,omitempty"`
	SpritesheetPath     string `json:"spritesheetPath,omitempty"`
	Spritesheet         string `json:"spritesheet,omitempty"`
}

func codexSpriteCandidates(explicit string) []string {
	var out []string
	if s := strings.TrimSpace(explicit); s != "" && !strings.ContainsAny(s, `/\`) && !strings.Contains(s, "..") && !strings.ContainsRune(s, '\x00') {
		lower := strings.ToLower(s)
		if strings.HasSuffix(lower, ".webp") || strings.HasSuffix(lower, ".png") {
			out = append(out, s)
		}
	}
	for _, def := range []string{"spritesheet.webp", "spritesheet.png"} {
		dup := false
		for _, existing := range out {
			if existing == def {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, def)
		}
	}
	return out
}

func validateCodexSpriteDimensions(declaredVer int, width, height uint32) (version int, rows int, err error) {
	switch declaredVer {
	case 0:
		if width == CodexSpriteV1Width && height == CodexSpriteV1Height {
			return 1, CodexSpriteV1Rows, nil
		}
		if width == CodexSpriteV2Width && height == CodexSpriteV2Height {
			return 2, CodexSpriteV2Rows, nil
		}
		return 0, 0, fmt.Errorf("unexpected codex spritesheet dimensions %dx%d (expected 1536x1872 for v1 or 1536x2288 for v2)", width, height)
	case 1:
		if width != CodexSpriteV1Width || height != CodexSpriteV1Height {
			return 0, 0, fmt.Errorf("codex spriteVersionNumber=1 requires 1536x1872, got %dx%d", width, height)
		}
		return 1, CodexSpriteV1Rows, nil
	case 2:
		if width != CodexSpriteV2Width || height != CodexSpriteV2Height {
			return 0, 0, fmt.Errorf("codex spriteVersionNumber=2 requires 1536x2288, got %dx%d", width, height)
		}
		return 2, CodexSpriteV2Rows, nil
	default:
		return 0, 0, fmt.Errorf("unsupported codex spriteVersionNumber %d (expected 1 or 2)", declaredVer)
	}
}

func readRegularInRootLimited(root *os.Root, rel string, limit int64) ([]byte, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q must be a regular non-symlink file", rel)
	}
	if info.Size() > limit {
		return nil, fmt.Errorf("%q exceeds %d byte limit", rel, limit)
	}
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return nil, fmt.Errorf("%q changed concurrently during open", rel)
	}
	raw, exceeded, err := utility.ReadLimited(f, limit)
	if err != nil {
		return nil, err
	}
	if exceeded {
		return nil, fmt.Errorf("%q exceeds %d byte limit", rel, limit)
	}
	return raw, nil
}

type spriteTrackSpec struct {
	Row           int     `json:"row"`
	Frames        int     `json:"frames"`
	DurationsMs   []int   `json:"durationsMs"`
	Loop          bool    `json:"loop"`
	DurationScale float64 `json:"durationScale,omitempty"`
	MaxCycles     int     `json:"maxCycles,omitempty"`
	FallbackTrack string  `json:"fallbackTrack,omitempty"`
}

type pointerAngleSectorSpec struct {
	Index    int     `json:"index"`
	AngleDeg float64 `json:"angleDeg"`
	Row      int     `json:"row"`
	Col      int     `json:"col"`
}

func repeatDurations(ms, count int) []int {
	out := make([]int, count)
	for i := range out {
		out[i] = ms
	}
	return out
}

func buildCodexSpriteSheetProps(pet *CodexPetInfo) map[string]any {
	// 严格对齐真实 Codex v1/v2 图集 0~8 行协议（192×208, 8 列；未用空列必须全透明）：
	// Row 0: idle (6f), Row 1: running-right (8f), Row 2: running-left (8f),
	// Row 3: waving (4f), Row 4: jumping (5f), Row 5: failed (8f),
	// Row 6: waiting (6f), Row 7: running (6f), Row 8: review (6f).
	tracks := map[string]spriteTrackSpec{
		"idle": {
			Row:           0,
			Frames:        6,
			DurationsMs:   []int{280, 110, 110, 140, 140, 320},
			Loop:          true,
			DurationScale: 1,
		},
		"idle-slow": {
			Row:           0,
			Frames:        6,
			DurationsMs:   []int{280, 110, 110, 140, 140, 320},
			Loop:          true,
			DurationScale: 6,
		},
		"running-right": {
			Row:         1,
			Frames:      8,
			DurationsMs: []int{120, 120, 120, 120, 120, 120, 120, 220},
			Loop:        true,
		},
		"running-left": {
			Row:         2,
			Frames:      8,
			DurationsMs: []int{120, 120, 120, 120, 120, 120, 120, 220},
			Loop:        true,
		},
		"waving": {
			Row:           3,
			Frames:        4,
			DurationsMs:   []int{140, 140, 140, 280},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
		"jumping": {
			Row:           4,
			Frames:        5,
			DurationsMs:   []int{140, 140, 140, 140, 280},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
		"failed": {
			Row:           5,
			Frames:        8,
			DurationsMs:   []int{140, 140, 140, 140, 140, 140, 140, 240},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
		"waiting": {
			Row:           6,
			Frames:        6,
			DurationsMs:   []int{150, 150, 150, 150, 150, 260},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
		"running": {
			Row:           7,
			Frames:        6,
			DurationsMs:   []int{120, 120, 120, 120, 120, 220},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
		"review": {
			Row:           8,
			Frames:        6,
			DurationsMs:   []int{150, 150, 150, 150, 150, 280},
			Loop:          true,
			MaxCycles:     3,
			FallbackTrack: "idle-slow",
		},
	}

	props := map[string]any{
		"assetPath":     pet.SpritesheetFile,
		"spriteVersion": pet.SpriteVersion,
		"columns":       CodexSpriteColumns,
		"rows":          pet.Rows,
		"cellWidth":     CodexSpriteCellWidth,
		"cellHeight":    CodexSpriteCellHeight,
		"pixelated":     true,
		"defaultTrack":  "idle-slow",
		"tracks":        tracks,
		"trackBinding": map[string]any{
			"stateKey":     "$host.activityState",
			"defaultTrack": "idle-slow",
			"trackMap": map[string]string{
				"waiting": "waiting",
				"failed":  "failed",
				"review":  "review",
				"running": "running",
				"idle":    "idle-slow",
			},
		},
		"dragOverrideTracks": map[string]any{
			"left":        "running-left",
			"right":       "running-right",
			"thresholdPx": 4,
		},
	}

	if pet.SpriteVersion >= 2 && pet.Rows >= CodexSpriteV2Rows {
		sectors := make([]pointerAngleSectorSpec, 16)
		for i := range 16 {
			row := 9
			col := i
			if i >= 8 {
				row = 10
				col = i - 8
			}
			sectors[i] = pointerAngleSectorSpec{
				Index:    i,
				AngleDeg: float64(i) * 22.5,
				Row:      row,
				Col:      col,
			}
		}
		props["pointerAngleTrack"] = map[string]any{
			"enabled":       true,
			"sectorCount":   16,
			"sectorStepDeg": 22.5,
			"deadzonePx":    1,
			"deadzoneTrack": "idle-slow",
			"fallbackTrack": "idle-slow",
			"sectors":       sectors,
		}
	}
	return props
}
