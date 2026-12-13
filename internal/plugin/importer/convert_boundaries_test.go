package importer

import (
	"slices"
	"testing"
)

func TestImportMapSnapshot(t *testing.T) {
	if cloneNonEmptyMap(nil) != nil || cloneNonEmptyMap(map[string]string{}) != nil {
		t.Fatal("empty imported maps must normalize to nil")
	}
	src := map[string]string{"key": "old"}
	cloneNonEmptyMap(src)["key"] = "new"
	if src["key"] != "old" {
		t.Fatal("snapshot aliases imported map")
	}
}

func TestImportJSONWhitespace(t *testing.T) {
	for _, raw := range []string{"", "\u3000", "\tnull\u00a0", " {} ", "\n[]"} {
		if isNonEmptyJSON([]byte(raw)) {
			t.Errorf("unexpected content in %q", raw)
		}
	}
	raw := []byte("\u3000[\"技能\"]\u00a0")
	before := string(raw)
	if got := parseStringOrSlice(raw); !slices.Equal(got, []string{"技能"}) || string(raw) != before {
		t.Fatalf("parsed %q from %q", got, raw)
	}
}

func TestMcpReferencesExactOrder(t *testing.T) {
	acc := make(map[string]*EnvRequirement)
	for _, name := range []string{"Srv", "Srv", "srv", " Srv"} {
		collectEnvRequirementsFromMcp(parsedMcpServer{OrigName: name, Args: []string{"${TOKEN}"}}, nil, acc)
	}
	if req := acc["TOKEN"]; req == nil || !slices.Equal(req.ReferencedBy, []string{"Srv", "srv", " Srv"}) {
		t.Fatalf("references = %+v", req)
	}
}
