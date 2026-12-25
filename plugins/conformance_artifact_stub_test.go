package plugins_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// stubConformanceArtifactFacade 为 26 项开放 Ability 合规测试提供带内存状态与跨项目夹具的 contracts.ArtifactServiceFacade。
type stubConformanceArtifactFacade struct {
	mu        sync.Mutex
	seq       int
	artifacts map[string]*corev1.ArtifactSummary
	versions  map[string]map[uint64][]*corev1.ArtifactVersionFile
	blobs     map[string][]byte
	threads   map[string]*corev1.CommentThread
}

var _ contracts.ArtifactServiceFacade = (*stubConformanceArtifactFacade)(nil)

func newStubConformanceArtifactFacade() *stubConformanceArtifactFacade {
	f := &stubConformanceArtifactFacade{
		artifacts: make(map[string]*corev1.ArtifactSummary),
		versions:  make(map[string]map[uint64][]*corev1.ArtifactVersionFile),
		blobs:     make(map[string][]byte),
		threads:   make(map[string]*corev1.CommentThread),
	}
	f.blobs["sha-seeded-1"] = []byte("graph TD\nSeed-->End\n")
	f.blobs["sha-other-proj-secret"] = []byte("TOP SECRET OTHER PROJECT")

	f.artifacts["art-seeded-1"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-seeded-1",
		ProjectId:        "proj-1",
		CreatorSessionId: "sess-1",
		LatestSessionId:  "sess-1",
		Title:            "Seeded Diagram",
		TypeName:         "probe-diagram",
		ProviderPluginId: "verdor-conformance-probe",
		HeadVersion:      1,
	}
	f.versions["art-seeded-1"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "diagram.mmd", BlobSha256: "sha-seeded-1", SizeBytes: uint64(len(f.blobs["sha-seeded-1"])), MimeType: "text/plain"}},
	}
	f.artifacts["art-other-proj"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-other-proj",
		ProjectId:        "proj-other",
		CreatorSessionId: "sess-other",
		LatestSessionId:  "sess-other",
		Title:            "Other Project Secret",
		TypeName:         "document",
		HeadVersion:      1,
	}
	f.versions["art-other-proj"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "document.md", BlobSha256: "sha-other-proj-secret", SizeBytes: uint64(len(f.blobs["sha-other-proj-secret"])), MimeType: "text/markdown"}},
	}
	f.threads["thr-seeded-1"] = &corev1.CommentThread{
		ThreadId:   "thr-seeded-1",
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:   "art-seeded-1",
		Status:     corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
		Entries: []*corev1.CommentEntry{{
			CommentId:  "cmt-1",
			ThreadId:   "thr-seeded-1",
			Seq:        1,
			AuthorKind: corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
			Body:       "Please clarify node B",
		}},
	}
	return f
}

func (f *stubConformanceArtifactFacade) ReleaseTurnLocks(string, string, string) {}
func (f *stubConformanceArtifactFacade) ListArtifacts(_ context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.ArtifactSummary
	for _, a := range f.artifacts {
		if req.GetProjectId() != "" && a.GetProjectId() != req.GetProjectId() {
			continue
		}
		if req.GetSessionId() != "" && a.GetCreatorSessionId() != req.GetSessionId() && a.GetLatestSessionId() != req.GetSessionId() {
			continue
		}
		out = append(out, a)
	}
	return &corev1.ListArtifactsResponse{Artifacts: out}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifact(_ context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "not found", nil)
	}
	files := f.versions[a.ArtifactId][a.HeadVersion]
	return &corev1.GetArtifactResponse{
		Artifact: a,
		HeadVersionMeta: &corev1.ArtifactVersionSummary{
			ArtifactId: a.ArtifactId, Version: a.HeadVersion, TypeName: a.TypeName, FormatVersion: 1, FileCount: uint32(len(files)),
		},
		HeadFiles: files,
	}, nil
}
func (f *stubConformanceArtifactFacade) ListArtifactVersions(_ context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.ArtifactVersionSummary
	for v, files := range f.versions[req.GetArtifactId()] {
		out = append(out, &corev1.ArtifactVersionSummary{ArtifactId: req.GetArtifactId(), Version: v, FileCount: uint32(len(files))})
	}
	return &corev1.ListArtifactVersionsResponse{Versions: out}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactVersion(_ context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	files, ok := f.versions[req.GetArtifactId()][req.GetVersion()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "version not found", nil)
	}
	return &corev1.GetArtifactVersionResponse{
		VersionMeta: &corev1.ArtifactVersionSummary{ArtifactId: req.GetArtifactId(), Version: req.GetVersion(), FormatVersion: 1, FileCount: uint32(len(files))},
		Files:       files,
	}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactDiff(context.Context, *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error) {
	return &corev1.GetArtifactDiffResponse{}, nil
}
func (f *stubConformanceArtifactFacade) UploadArtifactBlobChunk(_ context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256(req.GetChunk())
	sha := hex.EncodeToString(sum[:])
	f.blobs[sha] = append([]byte(nil), req.GetChunk()...)
	uid := req.GetUploadId()
	if uid == "" {
		f.seq++
		uid = fmt.Sprintf("upl-%d", f.seq)
	}
	return &corev1.UploadArtifactBlobChunkResponse{
		UploadId: uid, ReceivedBytes: uint64(len(req.GetChunk())), Finalized: req.GetIsFinal(),
		BlobSha256: sha, SizeBytes: uint64(len(req.GetChunk())),
	}, nil
}
func (f *stubConformanceArtifactFacade) AbortArtifactBlobUpload(context.Context, *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error) {
	return &corev1.AbortArtifactBlobUploadResponse{Aborted: true}, nil
}
func (f *stubConformanceArtifactFacade) ReadArtifactBlobSlice(_ context.Context, sha string, offset uint64, maxBytes int) ([]byte, uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.blobs[sha]
	if !ok {
		return nil, 0, false, contracts.ErrNotFound
	}
	total := uint64(len(data))
	if offset >= total {
		return nil, total, true, nil
	}
	end := min(int(offset)+maxBytes, len(data))
	return append([]byte(nil), data[offset:end]...), total, uint64(end) >= total, nil
}
func (f *stubConformanceArtifactFacade) materializeFiles(inputs []*corev1.ArtifactFileInput) []*corev1.ArtifactVersionFile {
	var files []*corev1.ArtifactVersionFile
	for _, in := range inputs {
		sha := in.GetBlobSha256()
		var sz uint64
		if len(in.GetInlineContent()) > 0 {
			sum := sha256.Sum256(in.GetInlineContent())
			sha = hex.EncodeToString(sum[:])
			f.blobs[sha] = append([]byte(nil), in.GetInlineContent()...)
			sz = uint64(len(in.GetInlineContent()))
		} else if b, ok := f.blobs[sha]; ok {
			sz = uint64(len(b))
		}
		files = append(files, &corev1.ArtifactVersionFile{Path: in.GetPath(), BlobSha256: sha, SizeBytes: sz, MimeType: in.GetMimeType()})
	}
	return files
}
func (f *stubConformanceArtifactFacade) CreateArtifact(_ context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("art-probe-%d", f.seq)
	files := f.materializeFiles(req.GetFiles())
	a := &corev1.ArtifactSummary{
		ArtifactId: id, ProjectId: req.GetProjectId(), CreatorSessionId: req.GetSessionId(),
		LatestSessionId: req.GetSessionId(), Title: req.GetTitle(), TypeName: req.GetTypeName(), HeadVersion: 1,
	}
	f.artifacts[id] = a
	f.versions[id] = map[uint64][]*corev1.ArtifactVersionFile{1: files}
	vm := &corev1.ArtifactVersionSummary{ArtifactId: id, Version: 1, TypeName: req.GetTypeName(), FormatVersion: 1, FileCount: uint32(len(files))}
	return &corev1.CreateArtifactResponse{Artifact: a, VersionMeta: vm, Files: files}, nil
}
func (f *stubConformanceArtifactFacade) UpdateArtifact(_ context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if req.GetBaseVersion() != a.HeadVersion {
		return &corev1.UpdateArtifactResponse{Conflict: true, LatestVersion: a.HeadVersion, ChangedPaths: []string{"diagram.mmd"}}, nil
	}
	files := f.materializeFiles(req.GetFiles())
	a.HeadVersion++
	f.versions[a.ArtifactId][a.HeadVersion] = files
	vm := &corev1.ArtifactVersionSummary{ArtifactId: a.ArtifactId, Version: a.HeadVersion, TypeName: a.TypeName, FormatVersion: 1, FileCount: uint32(len(files))}
	return &corev1.UpdateArtifactResponse{Artifact: a, VersionMeta: vm, Files: files}, nil
}
func (f *stubConformanceArtifactFacade) RestoreArtifactVersion(context.Context, *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error) {
	return &corev1.RestoreArtifactVersionResponse{}, nil
}
func (f *stubConformanceArtifactFacade) RenameArtifact(context.Context, *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error) {
	return &corev1.RenameArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) DeleteArtifact(context.Context, *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error) {
	return &corev1.DeleteArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) RestoreDeletedArtifact(context.Context, *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error) {
	return &corev1.RestoreDeletedArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) EraseArtifact(context.Context, *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error) {
	return &corev1.EraseArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) PurgeExpiredArtifacts(context.Context, *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error) {
	return &corev1.PurgeExpiredArtifactsResponse{}, nil
}
func (f *stubConformanceArtifactFacade) MarkArtifactSeen(context.Context, *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error) {
	return &corev1.MarkArtifactSeenResponse{}, nil
}
func (f *stubConformanceArtifactFacade) SubscribeArtifactEvents(*corev1.WatchArtifactEventsRequest) (<-chan *corev1.WatchArtifactEventsResponse, func()) {
	ch := make(chan *corev1.WatchArtifactEventsResponse)
	return ch, func() { close(ch) }
}
func (f *stubConformanceArtifactFacade) EmitWritingProgress(*corev1.ArtifactWritingEvent) {}
func (f *stubConformanceArtifactFacade) AcquireTurnLock(string, string, string, []string) {}
func (f *stubConformanceArtifactFacade) ListCommentThreads(_ context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.CommentThread
	for _, t := range f.threads {
		if req.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED && t.GetTargetKind() != req.GetTargetKind() {
			continue
		}
		if req.GetTargetId() != "" && t.GetTargetId() != req.GetTargetId() {
			continue
		}
		if !req.GetIncludeResolved() && t.GetStatus() == corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED {
			continue
		}
		out = append(out, t)
	}
	return &corev1.ListCommentThreadsResponse{Threads: out}, nil
}
func (f *stubConformanceArtifactFacade) CreateCommentThread(context.Context, *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error) {
	return &corev1.CreateCommentThreadResponse{}, nil
}
func (f *stubConformanceArtifactFacade) ReplyCommentThread(_ context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	ent := &corev1.CommentEntry{
		CommentId: fmt.Sprintf("cmt-%d", len(t.Entries)+1), ThreadId: t.ThreadId,
		Seq: uint32(len(t.Entries) + 1), AuthorKind: req.GetAuthorKind(), AuthorSessionId: req.GetAuthorSessionId(), Body: req.GetBody(),
	}
	t.Entries = append(t.Entries, ent)
	return &corev1.ReplyCommentThreadResponse{Thread: t, Entry: ent}, nil
}
func (f *stubConformanceArtifactFacade) SetCommentThreadResolved(_ context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	if req.GetResolved() {
		t.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED
	} else {
		t.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN
	}
	return &corev1.SetCommentThreadResolvedResponse{Thread: t}, nil
}
func (f *stubConformanceArtifactFacade) DeleteCommentThread(context.Context, *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error) {
	return &corev1.DeleteCommentThreadResponse{}, nil
}
func (f *stubConformanceArtifactFacade) DeleteUnsentComment(context.Context, *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error) {
	return &corev1.DeleteUnsentCommentResponse{}, nil
}
func (f *stubConformanceArtifactFacade) MarkCommentsSent(context.Context, *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error) {
	return &corev1.MarkCommentsSentResponse{}, nil
}
func (f *stubConformanceArtifactFacade) ListArtifactTypes(context.Context, *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error) {
	return &corev1.ListArtifactTypesResponse{}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactTypeGuidance(context.Context, *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	return &corev1.GetArtifactTypeGuidanceResponse{}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactFileText(context.Context, string, uint64, string) ([]byte, error) {
	return nil, nil
}
func (f *stubConformanceArtifactFacade) ImportWorkspaceSource(context.Context, string, string, string) (string, uint64, string, error) {
	return "", 0, "", nil
}
