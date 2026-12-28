package catalog_test

import (
	"math"
	"sync"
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

func TestConcurrentPricingOverridesInvalidAndRemoved(t *testing.T) {
	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("Default() error: %v", err)
	}

	baseEntry, ok := cat.Lookup("amazon.nova-pro-v1:0")
	if !ok {
		t.Fatalf("expected amazon.nova-pro-v1:0 in base catalog")
	}
	baseIn := baseEntry.Rate.InputMicrosPerM // $0.80 = 800,000

	// 1. Apply valid override + custom synthetic model
	err = cat.WithOverrides(map[string]catalog.PricingRaw{
		"amazon.nova-pro-v1:0": {
			USDPerMillionInput:  "9.50",
			USDPerMillionOutput: "19.00",
		},
		"custom.internal-v1:0": {
			USDPerMillionInput:  "2.00",
			USDPerMillionOutput: "4.00",
		},
	})
	if err != nil {
		t.Fatalf("valid override failed: %v", err)
	}
	ovEntry, _ := cat.Lookup("amazon.nova-pro-v1:0")
	if ovEntry.Rate.InputMicrosPerM != 9_500_000 {
		t.Fatalf("expected overridden 9.5M micros, got %d", ovEntry.Rate.InputMicrosPerM)
	}
	if _, customOK := cat.Lookup("custom.internal-v1:0"); !customOK {
		t.Fatalf("expected custom.internal-v1:0 present after override")
	}

	// 2. Multi-entry update with one invalid entry must fail atomically WITHOUT mutating existing active overrides
	err = cat.WithOverrides(map[string]catalog.PricingRaw{
		"amazon.nova-pro-v1:0": {
			USDPerMillionInput:  "1.25",
			USDPerMillionOutput: "2.50",
		},
		"broken.model-v1:0": {
			USDPerMillionInput:  "-5.00",
			USDPerMillionOutput: "2.00",
		},
	})
	if err == nil {
		t.Fatalf("expected error on negative override price")
	}
	stillEntry, _ := cat.Lookup("amazon.nova-pro-v1:0")
	if stillEntry.Rate.InputMicrosPerM != 9_500_000 {
		t.Fatalf("expected atomic rollback keeping 9.5M micros on invalid reload, got %d", stillEntry.Rate.InputMicrosPerM)
	}

	// 3. Removing overrides (empty/nil map) must revert amazon.nova-pro-v1:0 to base rate and drop custom.internal-v1:0
	if err := cat.WithOverrides(nil); err != nil {
		t.Fatalf("clearing overrides failed: %v", err)
	}
	reverted, _ := cat.Lookup("amazon.nova-pro-v1:0")
	if reverted.Rate.InputMicrosPerM != baseIn {
		t.Fatalf("expected base rate %d restored when override removed, got %d", baseIn, reverted.Rate.InputMicrosPerM)
	}
	if _, customStill := cat.Lookup("custom.internal-v1:0"); customStill {
		t.Fatalf("expected removed custom model to be absent after override removal")
	}

	// 4. Concurrent race hammer: 16 reader goroutines + 4 writer goroutines reloading/clearing/failing overrides
	var wg sync.WaitGroup
	for r := 0; r < 16; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				_ = cat.CostMicros("eu.amazon.nova-pro-v1:0", catalog.Usage{InputTokens: 1000, OutputTokens: 500})
				_ = cat.CacheSavingsMicros("anthropic.claude-sonnet-4-5-20250929-v1:0", catalog.Usage{CacheReadInputTokens: 2000})
				models := cat.ListModels()
				if len(models) == 0 {
					t.Errorf("unexpected empty ListModels")
				}
			}
		}()
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				switch (id + i) % 3 {
				case 0:
					_ = cat.WithOverrides(map[string]catalog.PricingRaw{
						"amazon.nova-pro-v1:0": {USDPerMillionInput: "4.00", USDPerMillionOutput: "12.00"},
					})
				case 1:
					_ = cat.WithOverrides(map[string]catalog.PricingRaw{
						"amazon.nova-pro-v1:0": {USDPerMillionInput: "invalid", USDPerMillionOutput: "12.00"},
					})
				case 2:
					_ = cat.WithOverrides(nil)
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestOversizedPriceBoundsAndOverflowSafeCostMicros(t *testing.T) {
	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("Default() error: %v", err)
	}

	// 1. Exact maximum supported value: math.MaxInt64 micros = 9223372036854775807 -> "9223372036854.775807"
	err = cat.WithOverrides(map[string]catalog.PricingRaw{
		"max.exact-v1:0": {
			USDPerMillionInput:  "9223372036854.775807",
			USDPerMillionOutput: "9223372036854.7758061", // Fractional amount rounding UP to exact math.MaxInt64
		},
	})
	if err != nil {
		t.Fatalf("expected exact MaxInt64 micro-USD and fractional round-to-limit to succeed, got: %v", err)
	}
	entry, ok := cat.Lookup("max.exact-v1:0")
	if !ok || entry.Rate.InputMicrosPerM != math.MaxInt64 || entry.Rate.OutputMicrosPerM != math.MaxInt64 {
		t.Fatalf("expected MaxInt64 rate, got in=%d out=%d", entry.Rate.InputMicrosPerM, entry.Rate.OutputMicrosPerM)
	}

	// 128-bit overflow-safe CostMicros: 2,000,000 tokens at MaxInt64/1M must saturate at MaxInt64 (never overflow negative or zero!)
	saturated := cat.CostMicros("max.exact-v1:0", catalog.Usage{InputTokens: 2_000_000})
	if saturated != math.MaxInt64 {
		t.Fatalf("expected saturated MaxInt64 cost, got %d", saturated)
	}

	// 2. Reject next micro (MaxInt64 + 1), fractional amount rounding past MaxInt64, and 2^64 micros
	for _, badPrice := range []string{
		"9223372036854.775808",   // Next micro (2^63)
		"9223372036854.7758071",  // Fractional amount rounding past MaxInt64
		"9223372036854.77580701", // Smaller fractional amount rounding past MaxInt64
		"18446744073709.551616",  // 2^64 micros
		"1e20",                   // Scientific notation beyond int64 micros
	} {
		err := cat.WithOverrides(map[string]catalog.PricingRaw{
			"bad.price-v1:0": {
				USDPerMillionInput:  badPrice,
				USDPerMillionOutput: "1.00",
			},
		})
		if err == nil {
			t.Fatalf("expected oversized price %q to be rejected, but it succeeded", badPrice)
		}
	}
}

