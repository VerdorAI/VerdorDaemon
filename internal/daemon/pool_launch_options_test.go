package daemon

import "testing"

func TestLaunchOptionsSnapshotIsolation(t *testing.T) {
	p := &DaemonCorePool{sessionLaunchOpts: map[string]map[string]string{"empty": {}}}
	if p.loadSessionLaunchOpts("empty") != nil || p.loadSessionLaunchOpts("missing") != nil {
		t.Fatal("empty launch options must normalize to nil")
	}
	opts := map[string]string{"agent": "original"}
	p.saveSessionLaunchOpts("id", opts)
	opts["agent"] = "changed"
	loaded := p.loadSessionLaunchOpts("id")
	if loaded["agent"] != "original" {
		t.Fatal("stored options alias the input")
	}
	loaded["agent"] = "changed"
	if p.loadSessionLaunchOpts("id")["agent"] != "original" {
		t.Fatal("loaded options alias the snapshot")
	}
}
