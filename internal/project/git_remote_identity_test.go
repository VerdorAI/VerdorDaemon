package project

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDetectGitRemoteIdentitySanitization(t *testing.T) {
	cases := []struct {
		name     string
		url      string
		wantHost string
		wantSlug string
	}{
		{
			name:     "https_with_dot_git",
			url:      "https://github.com/VerdorAI/VerdorDaemon.git",
			wantHost: "github.com",
			wantSlug: "VerdorAI/VerdorDaemon",
		},
		{
			name:     "https_with_embedded_credentials_stripped",
			url:      "https://x-access-token:ghs_secret_12345@github.com/momentstream/billing-service.git",
			wantHost: "github.com",
			wantSlug: "momentstream/billing-service",
		},
		{
			name:     "scp_style_ssh",
			url:      "git@github.com:VerdorAI/VerdorDesktop.git",
			wantHost: "github.com",
			wantSlug: "VerdorAI/VerdorDesktop",
		},
		{
			name:     "ssh_scheme_with_port",
			url:      "ssh://git@github.com:22/VerdorAI/VerdorPlugins.git",
			wantHost: "github.com",
			wantSlug: "VerdorAI/VerdorPlugins",
		},
		{
			name:     "file_scheme_rejected",
			url:      "file:///Users/alice/private/repo.git",
			wantHost: "",
			wantSlug: "",
		},
		{
			name:     "local_abs_path_rejected",
			url:      "/Users/alice/private/repo.git",
			wantHost: "",
			wantSlug: "",
		},
		{
			name:     "local_path_containing_at_and_colon_rejected",
			url:      "/Users/dev@corp.local:work/org/repo",
			wantHost: "",
			wantSlug: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoDir := t.TempDir()
			gitDir := filepath.Join(repoDir, ".git")
			if err := os.MkdirAll(gitDir, 0o700); err != nil {
				t.Fatal(err)
			}
			cfg := "[remote \"origin\"]\n\turl = " + tc.url + "\n"
			if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			gotHost, gotSlug := DetectGitRemoteIdentity(repoDir)
			if gotHost != tc.wantHost || gotSlug != tc.wantSlug {
				t.Fatalf("DetectGitRemoteIdentity(%q) = (%q, %q), want (%q, %q)", tc.url, gotHost, gotSlug, tc.wantHost, tc.wantSlug)
			}
		})
	}
}
