package catalog_test

import (
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
)

func TestCatalogLookupAndMicroUSDCost(t *testing.T) {
	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("Default() error: %v", err)
	}

	// Prefix-stripped lookup for EU inference profile
	entry, ok := cat.Lookup("eu.anthropic.claude-sonnet-4-20250514-v1:0")
	if !ok {
		t.Fatalf("expected eu.anthropic.claude-sonnet-4-20250514-v1:0 to match catalog")
	}
	if !entry.SupportsPromptCaching {
		t.Fatalf("expected Sonnet 4 to support prompt caching")
	}

	// 1,000 input ($0.003 = 3000 micros) + 200 output ($0.003 = 3000 micros) + 10,000 cacheRead ($0.003 = 3000 micros) = 9,000 micros
	cost := cat.CostMicros("eu.anthropic.claude-sonnet-4-20250514-v1:0", catalog.Usage{
		InputTokens:          1000,
		OutputTokens:         200,
		CacheReadInputTokens: 10000,
	})
	if cost != 9000 {
		t.Fatalf("expected 9000 micro-USD, got %d", cost)
	}

	// Cache savings on 10,000 read tokens: ($3.00 - $0.30)/1M * 10,000 = $0.027 = 27,000 micros
	saved := cat.CacheSavingsMicros("eu.anthropic.claude-sonnet-4-20250514-v1:0", catalog.Usage{
		CacheReadInputTokens: 10000,
	})
	if saved != 27000 {
		t.Fatalf("expected 27000 micro-USD saved, got %d", saved)
	}

	// Sub-cent precision test on Nova Micro ($0.00875 / 1M cacheRead -> 8,750 micros per 1M)
	novaCost := cat.CostMicros("amazon.nova-micro-v1:0", catalog.Usage{
		CacheReadInputTokens: 1_000_000,
	})
	if novaCost != 8750 {
		t.Fatalf("expected 8750 micro-USD for 1M Nova Micro cacheRead tokens, got %d", novaCost)
	}

	// Model rewrite rules
	if got := catalog.RewriteModelID("anthropic.claude-sonnet-4-6-20260601-v1:0", "prefix:eu"); got != "eu.anthropic.claude-sonnet-4-6-20260601-v1:0" {
		t.Fatalf("unexpected prefix:eu rewrite: %s", got)
	}
	if got := catalog.RewriteModelID("us.anthropic.claude-sonnet-4-6-20260601-v1:0", "prefix:eu"); got != "eu.anthropic.claude-sonnet-4-6-20260601-v1:0" {
		t.Fatalf("unexpected us->eu rewrite: %s", got)
	}
}
