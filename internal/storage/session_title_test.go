package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSessionTitleSourceMigration(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.sqlite3")
	db := buildV20Database(t, path)
	if _, err := db.Exec(`INSERT INTO sessions(session_id,title,workspace_root,effective_cwd,user_renamed,created_unix_ms,updated_unix_ms)
		VALUES ('old','原来标题','/tmp','/tmp',1,1,1), ('new','新对话','/tmp','/tmp',0,1,1)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	old, err := s.GetSession(ctx, "old")
	if err != nil || old.TitleSource != 0 || old.Title != "原来标题" || !old.UserRenamed {
		t.Fatalf("legacy rename changed: %+v, %v", old, err)
	}
	stale, err := s.GetSession(ctx, "new")
	if err != nil || stale.TitleSource != 0 {
		t.Fatalf("legacy default: %+v, %v", stale, err)
	}
	if _, err := s.sqlDB.Exec(`UPDATE sessions SET title_source = 4`); err == nil {
		t.Fatal("invalid title source accepted")
	}
	title := "来自引擎"
	patch := contracts.SessionBasicMetadataUpdate{Title: &title, TitleSource: contracts.SessionTitleSourceHarness, ExpectedTitle: stale.Title}
	if err := s.UpdateSessionBasicMetadata(ctx, "new", patch); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateSessionMeta(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if _, err := s.sqlDB.Exec(`DELETE FROM schema_migrations WHERE version = 25`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.GetSession(ctx, "new")
	if err != nil || got.TitleSource != 1 || got.Title != title || got.UserRenamed {
		t.Fatalf("lost harness title after reopen: %+v, %v", got, err)
	}
	// 用户改回完全相同的占位文本时，仅检查 title 相等仍会误覆盖。
	locked := true
	if err := s.UpdateSessionBasicMetadata(ctx, "new", contracts.SessionBasicMetadataUpdate{Title: &stale.Title, UserRenamed: &locked}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateSessionBasicMetadata(ctx, "new", patch); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("late title: %v", err)
	}
	got, err = s.GetSession(ctx, "new")
	if err != nil || got.TitleSource != 3 || got.Title != stale.Title || !got.UserRenamed {
		t.Fatalf("manual overwrite: %+v, %v", got, err)
	}
}
