package storage

import (
	"path/filepath"
	"testing"
)

func openTestStore(t *testing.T) (*SQLiteStore, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "daemon", "database.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", dbPath, err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, dbPath
}
