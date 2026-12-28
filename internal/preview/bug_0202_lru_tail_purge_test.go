package preview

import (
	"fmt"
	"testing"
	"time"
)

func TestBug0202TTLLRUPurgesExpiredTailOnSetAndRespectsConvergedCaps(t *testing.T) {
	if defaultImageCacheCap != 64 {
		t.Fatalf("expected defaultImageCacheCap=64, got %d", defaultImageCacheCap)
	}
	if defaultWebCacheCap != 96 {
		t.Fatalf("expected defaultWebCacheCap=96, got %d", defaultWebCacheCap)
	}

	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	lru := newTTLLRU[string, string](16, func() time.Time { return now })

	// 插入 5 个已过期的老条目（位于队尾）。
	for i := 0; i < 5; i++ {
		lru.Set(fmt.Sprintf("old-%d", i), "payload", time.Minute)
	}
	now = now.Add(2 * time.Minute)

	// 写入新条目时应顺带扫描并清理队尾的过期条目，无需等到容量满或被 Get 命中。
	lru.Set("fresh", "ok", 10*time.Minute)
	if got := lru.Len(); got != 1 {
		t.Fatalf("expected expired tail entries purged on Set leaving Len=1, got %d", got)
	}
	if v, ok := lru.Get("fresh"); !ok || v != "ok" {
		t.Fatalf("expected fresh entry readable, got (%q, %v)", v, ok)
	}
}
