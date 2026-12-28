package modelcatalog

import "testing"

func TestBug0202CatalogIndexSharesSingleEntryPointerAcrossAllMapsAndSearch(t *testing.T) {
	idx := buildCatalogIndex(map[string][]CompactModelSpec{
		"anthropic": {
			{
				ID:            "claude-sonnet-4-20250514",
				CanonicalID:   "anthropic/claude-sonnet-4-20250514",
				Name:          "Claude Sonnet 4",
				ContextWindow: 200000,
				MaxTokens:     64000,
			},
		},
	})

	exact := idx.byProviderExact["anthropic"]["claude-sonnet-4-20250514"]
	if exact == nil {
		t.Fatal("expected exact *catalogEntry present")
	}
	if got := idx.byGlobalExact["claude-sonnet-4-20250514"]; len(got) != 1 || got[0] != exact {
		t.Fatalf("expected byGlobalExact to share exact pointer")
	}
	if got := idx.byCanonicalExact["anthropic/claude-sonnet-4-20250514"]; len(got) != 1 || got[0] != exact {
		t.Fatalf("expected byCanonicalExact to share exact pointer")
	}
	if got := idx.byProviderNorm["anthropic"]["claude-sonnet-4-20250514"]; len(got) == 0 || got[0] != exact {
		t.Fatalf("expected byProviderNorm to share exact pointer")
	}
	if got := idx.byGlobalBaseNorm["claude-sonnet-4"]; len(got) == 0 || got[0] != exact {
		t.Fatalf("expected byGlobalBaseNorm to share exact pointer")
	}
	if len(idx.searchEntries) != 1 || idx.searchEntries[0].entry != exact {
		t.Fatalf("expected searchEntries[0].entry to share exact pointer")
	}
}
