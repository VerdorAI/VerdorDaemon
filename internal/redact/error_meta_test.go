package redact

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeErrorMetadata_WhitelistSecretsPathsAndLimits(t *testing.T) {
	t.Parallel()

	raw := map[string]string{
		"target_name":      "/Users/alice/projects/VerdorDesktop",
		"runtime_dir_name": `C:\Users\alice\.verdor\daemon\`,
		"repo_name":        "demo\r\n\x00repo",
		"relative_path":    "/Users/alice/work/src/main.go",
		"mount_alias":      "token=sk-ant-oat01-SECRET999",
		"token":            "must_be_dropped",
		"secret":           "must_be_dropped",
		"password":         "must_be_dropped",
		"authorization":    "Bearer should_be_dropped",
		"raw_sql":          "SELECT * FROM secrets",
		"endpoint_url":     "https://user:pass@internal.host/api",
	}

	got := SanitizeErrorMetadata(raw)
	if got == nil {
		t.Fatal("expected non-nil sanitized metadata")
	}

	// 非白名单键必须全部剥离。
	for _, forbiddenKey := range []string{"token", "secret", "password", "authorization", "raw_sql", "endpoint_url"} {
		if _, exists := got[forbiddenKey]; exists {
			t.Fatalf("non-whitelisted key %q must be dropped, got %q", forbiddenKey, got[forbiddenKey])
		}
	}

	// 路径基名键强制只留基名。
	if got["target_name"] != "VerdorDesktop" {
		t.Fatalf("target_name=%q, want VerdorDesktop", got["target_name"])
	}
	if got["runtime_dir_name"] != "daemon" {
		t.Fatalf("runtime_dir_name=%q, want daemon", got["runtime_dir_name"])
	}

	// 控制字符被剥离/归一化。
	if strings.ContainsAny(got["repo_name"], "\r\n\x00") {
		t.Fatalf("repo_name still contains control chars: %q", got["repo_name"])
	}

	// 相对路径中的宿主机用户目录段被脱敏。
	if strings.Contains(got["relative_path"], "/Users/alice") {
		t.Fatalf("relative_path leaked home dir: %q", got["relative_path"])
	}
	if !strings.Contains(got["relative_path"], "~/work/src/main.go") {
		t.Fatalf("relative_path=%q, expected masked home path", got["relative_path"])
	}

	// 白名单键值中的凭据被掩码。
	if strings.Contains(got["mount_alias"], "SECRET999") {
		t.Fatalf("mount_alias leaked secret: %q", got["mount_alias"])
	}
	if !strings.Contains(got["mount_alias"], Placeholder) {
		t.Fatalf("mount_alias=%q, expected %s", got["mount_alias"], Placeholder)
	}
}

func TestSanitizeErrorMetadata_MaxKeysAndUTF8Truncation(t *testing.T) {
	t.Parallel()

	raw := map[string]string{
		"target_name":      "a",
		"runtime_dir_name": "b",
		"repo_name":        strings.Repeat("幽篁", 100), // 600 bytes UTF-8
		"mount_alias":      "d",
		"workspace_name":   "e",
		"branch":           "f",
		"plugin_name":      "g",
		"plugin_id":        "h",
		"permission":       "i",
		"field":            "j",
		"relative_path":    "k",
		"limit":            "l",
		"actual":           "m",
		"project_count":    "n",
		"skipped_count":    "o",
	}

	got := SanitizeErrorMetadata(raw)
	if len(got) != maxErrorMetadataKeys {
		t.Fatalf("len(got)=%d, want %d", len(got), maxErrorMetadataKeys)
	}

	// 再次验证单值截断不破坏 UTF-8 边界。
	single := SanitizeErrorMetadata(map[string]string{
		"repo_name": strings.Repeat("幽篁", 100),
	})
	val := single["repo_name"]
	if len(val) > maxErrorMetadataValueBytes {
		t.Fatalf("len(val)=%d exceeds %d", len(val), maxErrorMetadataValueBytes)
	}
	if !utf8.ValidString(val) {
		t.Fatalf("truncated string is not valid UTF-8: %q", val)
	}
}

func TestSanitizeFallbackDetail_RedactsAndTruncates(t *testing.T) {
	t.Parallel()

	raw := "failed calling https://alice:topsecret@api.example.com/v1 with Bearer sk-ant-oat01-MYSECRET at /Users/bob/repo\nstack"
	got := SanitizeFallbackDetail(raw)
	for _, secret := range []string{"topsecret", "MYSECRET", "/Users/bob", "\n"} {
		if strings.Contains(got, secret) {
			t.Fatalf("SanitizeFallbackDetail leaked %q in %q", secret, got)
		}
	}

	longRaw := strings.Repeat("测", 300)
	trunc := SanitizeFallbackDetail(longRaw)
	if len(trunc) > maxFallbackDetailBytes {
		t.Fatalf("len(trunc)=%d exceeds %d", len(trunc), maxFallbackDetailBytes)
	}
	if !utf8.ValidString(trunc) || !strings.HasSuffix(trunc, "...") {
		t.Fatalf("unexpected truncated fallback detail: %q", trunc)
	}
}

func TestSanitizeFallbackDetail_DatabaseDSNsAndURLQuerySecrets(t *testing.T) {
	t.Parallel()

	dsnCases := []struct {
		name   string
		input  string
		secret string
		scheme string
	}{
		{"postgres", "connect postgres://pgadmin:pg_pass_99@db.local:5432/app", "pg_pass_99", "postgres://"},
		{"postgresql", "connect postgresql://pgadmin:pg_pass_88@db.local:5432/app", "pg_pass_88", "postgresql://"},
		{"mysql", "connect mysql://root:mysql_pwd_77@127.0.0.1:3306/verdor", "mysql_pwd_77", "mysql://"},
		{"redis", "connect redis://default:redis_sec_66@cache.internal:6379/0", "redis_sec_66", "redis://"},
		{"rediss_empty_user", "connect rediss://:rediss_sec_55@cache.internal:6380/0", "rediss_sec_55", "rediss://"},
		{"mongodb", "connect mongodb://mongo:mongo_sec_44@mongo.internal:27017/db", "mongo_sec_44", "mongodb://"},
		{"mongodb_srv", "connect mongodb+srv://atlas:srv_sec_33@cluster0.example.net/db", "srv_sec_33", "mongodb+srv://"},
		{"amqp", "connect amqp://guest:amqp_sec_22@mq.internal:5672/vhost", "amqp_sec_22", "amqp://"},
		{"amqps", "connect amqps://svc:amqps_sec_11@mq.internal:5671/vhost", "amqps_sec_11", "amqps://"},
	}

	for _, tc := range dsnCases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeFallbackDetail(tc.input)
			if strings.Contains(got, tc.secret) {
				t.Fatalf("DSN secret %q leaked in %q", tc.secret, got)
			}
			if !strings.Contains(got, tc.scheme+Placeholder+"@") {
				t.Fatalf("expected masked DSN %q in %q", tc.scheme+Placeholder+"@", got)
			}
			// 幂等校验。
			again, hits := SanitizeTextWithOptions(got, Options{})
			if again != got || hits != 0 {
				t.Fatalf("DSN sanitization not idempotent: again=%q hits=%d", again, hits)
			}
		})
	}

	queryInput := "GET https://api.example.com/v1/events?token=tokVal1&access_token=accVal2&api_key=akVal3&apikey=akVal4&key=kVal5&auth=authVal6&secret=secVal7&page=2#top"
	cleaned, hits := SanitizeTextWithOptions(queryInput, Options{})
	if hits == 0 {
		t.Fatal("expected positive hits for URL query secrets")
	}
	for _, secret := range []string{"tokVal1", "accVal2", "akVal3", "akVal4", "kVal5", "authVal6", "secVal7"} {
		if strings.Contains(cleaned, secret) {
			t.Fatalf("query secret %q leaked in %q", secret, cleaned)
		}
	}
	for _, wantKey := range []string{
		"?token=" + Placeholder,
		"&access_token=" + Placeholder,
		"&api_key=" + Placeholder,
		"&apikey=" + Placeholder,
		"&key=" + Placeholder,
		"&auth=" + Placeholder,
		"&secret=" + Placeholder,
		"&page=2#top",
	} {
		if !strings.Contains(cleaned, wantKey) {
			t.Fatalf("expected preserved key/value %q in %q", wantKey, cleaned)
		}
	}
	// 幂等校验：二次清洗不改变输出且命中数为 0。
	again, secondHits := SanitizeTextWithOptions(cleaned, Options{})
	if again != cleaned || secondHits != 0 {
		t.Fatalf("URL query sanitization not idempotent: again=%q hits=%d", again, secondHits)
	}
}
