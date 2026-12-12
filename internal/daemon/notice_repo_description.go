package daemon

import corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"

// PublishRepoDescription 通知项目库重新拉取，绝不广播生成内容或错误正文。
func (b *NoticeBus) PublishRepoDescription(repoID string, updated bool) {
	if b != nil && repoID != "" {
		b.Publish(&corev1.RepoDescriptionNotice{RepoId: repoID, Updated: updated})
	}
}
