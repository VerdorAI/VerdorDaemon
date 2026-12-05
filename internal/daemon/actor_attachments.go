package daemon

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 私有回合附件校验、分流与暂存落盘
// ==============================

const (
	maxTurnAttachments            = 16
	maxInlineImageBytes           = 10 * 1024 * 1024 // 单张内联图片上限 10 MiB
	maxInlineFileBytes            = 8 * 1024 * 1024  // 单个轻量内联文件上限 8 MiB
	maxTotalInlineAttachmentBytes = 20 * 1024 * 1024 // 单轮全部内联附件总上限 20 MiB
	maxStoredThumbnailBytes       = 256 * 1024       // 持久化至 SQLite 的图片缩略图硬上限 256 KiB
)

// disallowedInlineArchiveExts 禁止走内联字节上传的压缩包/磁盘镜像扩展名，必须通过本地路径链接引用。
var disallowedInlineArchiveExts = map[string]struct{}{
	".zip": {}, ".tar": {}, ".gz": {}, ".tgz": {}, ".bz2": {}, ".xz": {},
	".7z": {}, ".rar": {}, ".zst": {}, ".dmg": {}, ".iso": {}, ".pkg": {},
}

func prepareTurnAttachments(
	ctx context.Context,
	sessionID string,
	projectID string,
	projects contracts.ProjectManager,
	raw []*corev1.TurnAttachment,
) ([]contracts.TurnAttachment, []*corev1.AttachmentContentBlock, error) {
	if len(raw) == 0 {
		return nil, nil, nil
	}
	if len(raw) > maxTurnAttachments {
		return nil, nil, status.Errorf(codes.InvalidArgument, "too many attachments: %d exceeds limit %d", len(raw), maxTurnAttachments)
	}

	harnessAtts := make([]contracts.TurnAttachment, 0, len(raw))
	storedBlocks := make([]*corev1.AttachmentContentBlock, 0, len(raw))
	var totalInlineBytes int64

	for idx, item := range raw {
		if item == nil {
			continue
		}
		name := sanitizeAttachmentName(item.GetName(), idx)
		mimeType := strings.TrimSpace(item.GetMimeType())
		kind := item.GetKind()
		if kind == corev1.AttachmentKind_ATTACHMENT_KIND_UNSPECIFIED {
			if strings.HasPrefix(strings.ToLower(mimeType), "image/") {
				kind = corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE
			} else if strings.TrimSpace(item.GetLocalPath()) != "" && len(item.GetData()) == 0 {
				kind = corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK
			} else {
				kind = corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE
			}
		}

		switch kind {
		case corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE:
			data := item.GetData()
			if len(data) == 0 {
				return nil, nil, status.Errorf(codes.InvalidArgument, "image attachment %q requires binary data", name)
			}
			if len(data) > maxInlineImageBytes {
				return nil, nil, status.Errorf(codes.InvalidArgument, "image attachment %q exceeds %d MiB limit", name, maxInlineImageBytes/(1024*1024))
			}
			totalInlineBytes += int64(len(data))
			if totalInlineBytes > maxTotalInlineAttachmentBytes {
				return nil, nil, status.Errorf(codes.InvalidArgument, "total inline attachment payload exceeds %d MiB limit", maxTotalInlineAttachmentBytes/(1024*1024))
			}
			if mimeType == "" {
				mimeType = inferImageMime(name)
			}
			if !strings.HasPrefix(strings.ToLower(mimeType), "image/") {
				return nil, nil, status.Errorf(codes.InvalidArgument, "attachment %q has non-image mime type %q", name, mimeType)
			}

			localPath := normalizeAttachmentLocalPath(item.GetLocalPath())
			if localPath == "" {
				stagedPath, err := stageSessionAttachment(sessionID, name, data)
				if err == nil {
					localPath = stagedPath
				}
			}
			localPath = translateAttachmentVirtualPath(ctx, projectID, projects, localPath)

			thumb := item.GetThumbnailData()
			if len(thumb) > maxStoredThumbnailBytes {
				thumb = nil
			}
			if len(thumb) == 0 && len(data) <= maxStoredThumbnailBytes {
				thumb = append([]byte(nil), data...)
			}
			sizeBytes := item.GetSizeBytes()
			if sizeBytes == 0 {
				sizeBytes = uint64(len(data))
			}

			harnessAtts = append(harnessAtts, contracts.TurnAttachment{
				Name:      name,
				MimeType:  mimeType,
				Kind:      kind,
				Data:      append([]byte(nil), data...),
				LocalPath: localPath,
				SizeBytes: sizeBytes,
			})
			storedBlocks = append(storedBlocks, &corev1.AttachmentContentBlock{
				Name:          name,
				MimeType:      mimeType,
				Kind:          kind,
				LocalPath:     localPath,
				SizeBytes:     sizeBytes,
				ThumbnailData: thumb,
			})

		case corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK:
			if len(item.GetData()) > 0 {
				return nil, nil, status.Errorf(codes.InvalidArgument, "file link attachment %q must not embed inline bytes", name)
			}
			localPath := normalizeAttachmentLocalPath(item.GetLocalPath())
			if localPath == "" {
				return nil, nil, status.Errorf(codes.InvalidArgument, "file link attachment %q requires local_path", name)
			}
			localPath = translateAttachmentVirtualPath(ctx, projectID, projects, localPath)
			if mimeType == "" {
				mimeType = "application/octet-stream"
			}
			harnessAtts = append(harnessAtts, contracts.TurnAttachment{
				Name:      name,
				MimeType:  mimeType,
				Kind:      kind,
				LocalPath: localPath,
				SizeBytes: item.GetSizeBytes(),
			})
			storedBlocks = append(storedBlocks, &corev1.AttachmentContentBlock{
				Name:      name,
				MimeType:  mimeType,
				Kind:      kind,
				LocalPath: localPath,
				SizeBytes: item.GetSizeBytes(),
			})

		case corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE:
			data := item.GetData()
			if len(data) == 0 {
				return nil, nil, status.Errorf(codes.InvalidArgument, "inline file attachment %q requires data", name)
			}
			if isDisallowedInlineArchive(name, mimeType) {
				return nil, nil, status.Errorf(codes.InvalidArgument, "archive attachment %q cannot be uploaded inline; pass local file link instead", name)
			}
			if len(data) > maxInlineFileBytes {
				return nil, nil, status.Errorf(codes.InvalidArgument, "inline file attachment %q exceeds %d MiB limit", name, maxInlineFileBytes/(1024*1024))
			}
			totalInlineBytes += int64(len(data))
			if totalInlineBytes > maxTotalInlineAttachmentBytes {
				return nil, nil, status.Errorf(codes.InvalidArgument, "total inline attachment payload exceeds %d MiB limit", maxTotalInlineAttachmentBytes/(1024*1024))
			}
			stagedPath, err := stageSessionAttachment(sessionID, name, data)
			if err != nil {
				return nil, nil, status.Errorf(codes.Internal, "stage inline attachment %q failed: %v", name, err)
			}
			if mimeType == "" {
				mimeType = "application/octet-stream"
			}
			sizeBytes := item.GetSizeBytes()
			if sizeBytes == 0 {
				sizeBytes = uint64(len(data))
			}
			harnessAtts = append(harnessAtts, contracts.TurnAttachment{
				Name:      name,
				MimeType:  mimeType,
				Kind:      kind,
				Data:      append([]byte(nil), data...),
				LocalPath: stagedPath,
				SizeBytes: sizeBytes,
			})
			storedBlocks = append(storedBlocks, &corev1.AttachmentContentBlock{
				Name:      name,
				MimeType:  mimeType,
				Kind:      kind,
				LocalPath: stagedPath,
				SizeBytes: sizeBytes,
			})

		default:
			return nil, nil, status.Errorf(codes.InvalidArgument, "unsupported attachment kind %v for %q", kind, name)
		}
	}

	return harnessAtts, storedBlocks, nil
}

func sanitizeAttachmentName(raw string, idx int) string {
	cleaned := strings.TrimSpace(filepath.Base(strings.ReplaceAll(raw, "\\", "/")))
	cleaned = strings.ReplaceAll(cleaned, "\x00", "")
	if cleaned == "" || cleaned == "." || cleaned == "/" || cleaned == ".." {
		return fmt.Sprintf("attachment-%d", idx+1)
	}
	return cleaned
}

func normalizeAttachmentLocalPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return ""
	}
	if strings.HasPrefix(trimmed, "file://") {
		if parsed, err := url.Parse(trimmed); err == nil && parsed.Path != "" {
			trimmed = parsed.Path
		}
	}
	return filepath.Clean(trimmed)
}

func translateAttachmentVirtualPath(
	ctx context.Context,
	projectID string,
	projects contracts.ProjectManager,
	localPath string,
) string {
	if projects == nil || projectID == "" || localPath == "" {
		return localPath
	}
	if tr, err := projects.TranslateRealToVirtual(ctx, projectID, localPath); err == nil && tr.Matched && tr.TranslatedPath != "" {
		return tr.TranslatedPath
	}
	return localPath
}

func inferImageMime(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".webp":
		return "image/webp"
	case ".gif":
		return "image/gif"
	case ".bmp":
		return "image/bmp"
	default:
		return ""
	}
}

func isDisallowedInlineArchive(name, mimeType string) bool {
	ext := strings.ToLower(filepath.Ext(name))
	if _, blocked := disallowedInlineArchiveExts[ext]; blocked {
		return true
	}
	lowerMime := strings.ToLower(strings.TrimSpace(mimeType))
	return strings.Contains(lowerMime, "zip") ||
		strings.Contains(lowerMime, "x-tar") ||
		strings.Contains(lowerMime, "gzip") ||
		strings.Contains(lowerMime, "7z-compressed") ||
		strings.Contains(lowerMime, "vnd.rar")
}

// stageSessionAttachment 将受控内联附件落盘至权限 0700 的私有会话临时目录，拒绝符号链接。
func stageSessionAttachment(sessionID, name string, data []byte) (string, error) {
	safeSession := sanitizePathSegment(sessionID)
	if safeSession == "" {
		safeSession = "default"
	}
	baseDir := filepath.Join(os.TempDir(), "verdor-attachments")
	if err := ensurePrivateDirNoSymlink(baseDir); err != nil {
		return "", err
	}
	sessDir := filepath.Join(baseDir, safeSession)
	if err := ensurePrivateDirNoSymlink(sessDir); err != nil {
		return "", err
	}

	safeFile := sanitizePathSegment(name)
	if safeFile == "" {
		safeFile = "attachment"
	}
	target := filepath.Join(sessDir, uuid.NewString()[:8]+"-"+safeFile)
	f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(target)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(target)
		return "", err
	}
	return target, nil
}

func ensurePrivateDirNoSymlink(dir string) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refuse symlink attachment dir %q", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("attachment dir %q is not a directory", dir)
		}
		return os.Chmod(dir, 0o700)
	}
	if !os.IsNotExist(err) {
		return err
	}
	return os.MkdirAll(dir, 0o700)
}

func sanitizePathSegment(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '.', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if len(out) > 96 {
		out = out[:96]
	}
	return out
}
