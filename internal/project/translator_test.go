package project

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf16"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 双向 PathTranslator 实时与历史时间窗测试
// ==============================

// TestPathTranslator_RealtimeAndHistoricalWindows 验证：
// 1. 实时 VirtualToReal 与 RealToVirtual 双向转义（含绝对投影路径与相对挂载路径）；
// 2. 热切 Worktree 与卸载后，按历史时间戳 atUnixMs 查询 project_mount_revisions 精准还原当时物理路径；
// 3. 含 .. 越界路径返回 Matched=false，不泄漏外部路径。
func TestPathTranslator_RealtimeAndHistoricalWindows(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	originDir := initTestGitRepo(t, filepath.Join(env.reposBase, "ServiceOrigin"), "README.md", "service origin\n")
	wtInfo, err := env.ws.CreateWorktree(ctx, originDir, "feat/timeline", "", filepath.Join(env.reposBase, "ServiceOrigin-wt-feat"))
	if err != nil {
		t.Fatal(err)
	}
	wtDir := wtInfo.GetPath()

	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: originDir,
		DisplayName:    "ServiceOrigin",
	})
	if err != nil {
		t.Fatal(err)
	}

	// t0 = 1700000000000: 挂载主仓 originDir。
	tAttach := env.clock.UnixMilli()
	proj, err := env.mgr.CreateProject(ctx, "TimelineProj", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	mount := proj.Mounts[0]

	// 实时 Virtual -> Real（绝对投影路径与相对路径）。
	absVirt := filepath.Join(proj.Project.ProjectionDir, mount.MountAlias, "internal", "app.go")
	res1, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, 0)
	if err != nil {
		t.Fatal(err)
	}
	wantOriginFile := filepath.Join(originDir, "internal", "app.go")
	if !res1.Matched || res1.TranslatedPath != wantOriginFile || res1.MountID != mount.MountID {
		t.Fatalf("realtime VirtualToReal(abs) = %+v, want %q", res1, wantOriginFile)
	}

	resRel, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, mount.MountAlias+"/internal/app.go", 0)
	if err != nil {
		t.Fatal(err)
	}
	if !resRel.Matched || resRel.TranslatedPath != wantOriginFile {
		t.Fatalf("realtime VirtualToReal(rel) = %+v, want %q", resRel, wantOriginFile)
	}

	// 含 .. 越界的路径绝不命中。
	resEscape, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, mount.MountAlias+"/../../etc/passwd", 0)
	if err != nil || resEscape.Matched {
		t.Fatalf("expected traversal path not matched, got (%+v, %v)", resEscape, err)
	}

	// t1 = t0 + 10_000: 热切至 wtDir。
	env.advanceClock(10_000)
	tSwitch := env.clock.UnixMilli()
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:          proj.Project.ProjectID,
		MountID:            mount.MountID,
		TargetWorktreePath: wtDir,
	}); err != nil {
		t.Fatal(err)
	}

	// 实时 VirtualToReal 现在应指向 wtDir。
	wantWTFile := filepath.Join(wtDir, "internal", "app.go")
	resNow, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, 0)
	if err != nil || !resNow.Matched || resNow.TranslatedPath != wantWTFile {
		t.Fatalf("realtime after switch = (%+v, %v), want %q", resNow, err, wantWTFile)
	}

	// 实时 RealToVirtual：传入 wtDir 内文件应还原为 <alias>/<rel>。
	resR2V, err := env.mgr.TranslateRealToVirtual(ctx, proj.Project.ProjectID, wantWTFile)
	if err != nil || !resR2V.Matched || resR2V.TranslatedPath != mount.MountAlias+"/internal/app.go" {
		t.Fatalf("realtime RealToVirtual = (%+v, %v), want %s/internal/app.go", resR2V, err, mount.MountAlias)
	}

	// t2 = t1 + 10_000: Detach 卸载该挂载。
	env.advanceClock(10_000)
	tDetach := env.clock.UnixMilli()
	if _, err := env.mgr.DetachProjectMount(ctx, proj.Project.ProjectID, mount.MountID, false); err != nil {
		t.Fatal(err)
	}

	// 卸载后：实时翻译不再命中，但按历史时间窗仍可精准回放每个阶段对应的物理路径！
	resDetachedNow, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, 0)
	if err != nil || resDetachedNow.Matched {
		t.Fatalf("expected unmatched after detach for realtime lookup, got (%+v, %v)", resDetachedNow, err)
	}

	// 历史时间点 1（attach ~ switch 之间）-> originDir。
	resHist1, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, tAttach+5000)
	if err != nil || !resHist1.Matched || resHist1.TranslatedPath != wantOriginFile {
		t.Fatalf("historical window 1 = (%+v, %v), want %q", resHist1, err, wantOriginFile)
	}

	// 历史时间点 2（switch ~ detach 之间）-> wtDir。
	resHist2, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, tSwitch+5000)
	if err != nil || !resHist2.Matched || resHist2.TranslatedPath != wantWTFile {
		t.Fatalf("historical window 2 = (%+v, %v), want %q", resHist2, err, wantWTFile)
	}

	// 历史时间点 3（detach 之后）-> 未命中。
	resHist3, err := env.mgr.TranslateVirtualToReal(ctx, proj.Project.ProjectID, absVirt, tDetach+5000)
	if err != nil || resHist3.Matched {
		t.Fatalf("historical window after detach should not match, got (%+v, %v)", resHist3, err)
	}

	// 批量接口验证方向非法参数。
	if _, err := env.mgr.TranslateProjectPaths(
		ctx,
		proj.Project.ProjectID,
		corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_UNSPECIFIED,
		[]string{absVirt},
		0,
	); err == nil {
		t.Fatalf("expected error for UNSPECIFIED translate direction")
	}
}

// ==============================
// Windows 路径语义、超长路径与 Reparse Buffer 跨平台单测
// ==============================

// TestWindowsPathHelpersAndLongPathRoundTrip 在任意宿主 OS（含 macOS）验证 Windows 风格路径的：
// 1. \\?\ 与 \\?\UNC\ 扩展前缀补全与剥离；
// 2. 大小写不敏感与 \ / 混用归一化键；
// 3. 超过 260 字符（MAX_PATH）的超长 Windows 路径经 PathTranslator 往返无损且出口剥离 \\?\。
func TestWindowsPathHelpersAndLongPathRoundTrip(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 1. 前缀剥离与补全。
	if got := StripWindowsExtendedPrefix(`\\?\C:\Users\Alice\Repo`); got != `C:\Users\Alice\Repo` {
		t.Fatalf("StripWindowsExtendedPrefix(drive) = %q", got)
	}
	if got := StripWindowsExtendedPrefix(`\\?\UNC\fileserver\share\proj`); got != `\\fileserver\share\proj` {
		t.Fatalf("StripWindowsExtendedPrefix(UNC) = %q", got)
	}
	if got := EnsureWindowsLongPath(`c:/Users/Alice/Repo/sub`); got != `\\?\C:\Users\Alice\Repo\sub` {
		t.Fatalf("EnsureWindowsLongPath(drive) = %q", got)
	}
	if got := EnsureWindowsLongPath(`\\fileserver\share\proj`); got != `\\?\UNC\fileserver\share\proj` {
		t.Fatalf("EnsureWindowsLongPath(UNC) = %q", got)
	}

	// 2. 大小写与斜杠混用的跨平台规范键一致性。
	k1 := NormalizePathKeyForPlatform(`\\?\C:\Users\Alice\Work\VerdorDaemon\`, true)
	k2 := NormalizePathKeyForPlatform(`c:/users/alice/work/verdordaemon`, true)
	if k1 != k2 || k1 != "c:/users/alice/work/verdordaemon" {
		t.Fatalf("Windows normalized keys mismatch: k1=%q k2=%q", k1, k2)
	}

	// 3. 构造超 260 字符的 Windows 物理路径并写入虚拟项目元数据，验证双向转义往返无损。
	deepSegment := strings.Repeat("VeryLongDirectorySegmentName", 10) // 280 chars
	winOrigin := `C:\Users\Alice\Projects\` + deepSegment + `\VerdorDaemon`
	winProjDir := `C:\Users\Alice\.verdor\daemon\p\0123456789abcdef`
	if len(winOrigin) <= 260 {
		t.Fatalf("test fixture path must exceed 260 chars, got %d", len(winOrigin))
	}

	winProj := &contracts.ProjectRecord{
		ProjectID:     "win-proj-1",
		ProjectHash:   "0123456789abcdef",
		DisplayName:   "WinLongPath",
		LayoutMode:    contracts.ProjectLayoutSingle,
		ProjectionDir: winProjDir,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := env.store.CreateProject(ctx, winProj); err != nil {
		t.Fatal(err)
	}
	winMount := &contracts.ProjectMountRecord{
		MountID:          "win-mount-1",
		ProjectID:        winProj.ProjectID,
		RepoID:           "win-repo-1",
		MountAlias:       "VerdorDaemon",
		OriginRootPath:   winOrigin,
		ActiveTargetPath: `\\?\` + winOrigin, // 刻意带 \\?\ 验证出口剥离
		Status:           contracts.MountStatusActive,
		AttachedUnixMs:   1000,
	}
	winRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "win-rev-1",
		ProjectID:           winProj.ProjectID,
		MountID:             winMount.MountID,
		MountAlias:          winMount.MountAlias,
		TargetPath:          `\\?\` + winOrigin,
		Action:              contracts.MountRevisionActionAttach,
		EffectiveFromUnixMs: 1000,
	}
	if err := env.store.CreateProjectMount(ctx, winMount, winRev); err != nil {
		t.Fatal(err)
	}

	// Real -> Virtual：输入混合大小写 + \\?\ + / 与 \ 混用的超长路径。
	messyRealInput := `\\?\` + strings.ToLower(winOrigin) + `/Internal\Project\Manager.go`
	r2v, err := env.mgr.TranslateRealToVirtual(ctx, winProj.ProjectID, messyRealInput)
	if err != nil {
		t.Fatalf("TranslateRealToVirtual(win long) failed: %v", err)
	}
	if !r2v.Matched || r2v.TranslatedPath != "VerdorDaemon/Internal/Project/Manager.go" {
		t.Fatalf("TranslateRealToVirtual(win long) = %+v, want VerdorDaemon/Internal/Project/Manager.go", r2v)
	}

	// Virtual -> Real（绝对 Windows 投影路径 + 大小写变化）：出口必须还原原始大小写且剥离 \\?\。
	messyVirtualInput := `\\?\c:\users\alice\.verdor\daemon\p\0123456789abcdef\verdordaemon\Internal\Project\Manager.go`
	v2r, err := env.mgr.TranslateVirtualToReal(ctx, winProj.ProjectID, messyVirtualInput, 0)
	if err != nil {
		t.Fatalf("TranslateVirtualToReal(win long) failed: %v", err)
	}
	wantReal := winOrigin + `\Internal\Project\Manager.go`
	if !v2r.Matched || v2r.TranslatedPath != wantReal {
		t.Fatalf("TranslateVirtualToReal(win long) = %+v, want %q", v2r, wantReal)
	}
	if strings.HasPrefix(v2r.TranslatedPath, `\\?\`) {
		t.Fatalf("TranslateVirtualToReal output must strip \\\\?\\ prefix, got %q", v2r.TranslatedPath)
	}
}

// TestBuildMountPointReparseBuffer 跨平台核验 NTFS Directory Junction REPARSE_DATA_BUFFER 字节结构。
func TestBuildMountPointReparseBuffer(t *testing.T) {
	for _, target := range []string{" \t", `C:\` + strings.Repeat("x", 4087)} {
		if _, err := buildMountPointReparseBuffer(target); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("invalid junction target: %v", err)
		}
	}
	buf, err := buildMountPointReparseBuffer(`\\?\C:\Users\Alice\Repo`)
	if err != nil {
		t.Fatalf("buildMountPointReparseBuffer failed: %v", err)
	}

	tag := binary.LittleEndian.Uint32(buf[0:4])
	if tag != 0xA0000003 {
		t.Fatalf("ReparseTag = 0x%x, want 0xA0000003", tag)
	}
	dataLen := int(binary.LittleEndian.Uint16(buf[4:6]))
	if 8+dataLen != len(buf) {
		t.Fatalf("ReparseDataLength=%d mismatches total len=%d", dataLen, len(buf))
	}

	subOff := int(binary.LittleEndian.Uint16(buf[8:10]))
	subLen := int(binary.LittleEndian.Uint16(buf[10:12]))
	printOff := int(binary.LittleEndian.Uint16(buf[12:14]))
	printLen := int(binary.LittleEndian.Uint16(buf[14:16]))

	if subOff != 0 || printOff != subLen+2 {
		t.Fatalf("unexpected offsets: subOff=%d subLen=%d printOff=%d", subOff, subLen, printOff)
	}

	decodeUTF16 := func(raw []byte) string {
		u16 := make([]uint16, len(raw)/2)
		for i := range u16 {
			u16[i] = binary.LittleEndian.Uint16(raw[i*2 : i*2+2])
		}
		return string(utf16.Decode(u16))
	}

	pathBuf := buf[16:]
	gotSub := decodeUTF16(pathBuf[subOff : subOff+subLen])
	gotPrint := decodeUTF16(pathBuf[printOff : printOff+printLen])

	if gotSub != `\??\C:\Users\Alice\Repo` {
		t.Fatalf("SubstituteName = %q, want \\??\\C:\\Users\\Alice\\Repo", gotSub)
	}
	if gotPrint != `C:\Users\Alice\Repo` {
		t.Fatalf("PrintName = %q, want C:\\Users\\Alice\\Repo", gotPrint)
	}
}
