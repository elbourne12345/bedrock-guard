package catalog

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
)

//go:embed catalog.json
var embeddedCatalogJSON []byte

const MicrosPerUSD int64 = 1_000_000

// Usage represents observed or estimated Bedrock token consumption.
type Usage struct {
	InputTokens           int64 `json:"inputTokens"`
	OutputTokens          int64 `json:"outputTokens"`
	CacheReadInputTokens  int64 `json:"cacheReadInputTokens,omitempty"`
	CacheWriteInputTokens int64 `json:"cacheWriteInputTokens,omitempty"`
}

type Lifecycle struct {
	Status                  string   `json:"status"`
	DeprecationDate         *string  `json:"deprecationDate"`
	EOLDate                 *string  `json:"eolDate"`
	RecommendedReplacements []string `json:"recommendedReplacements"`
}

type PricingRaw struct {
	Tier                        string `json:"tier" yaml:"tier"`
	USDPerMillionInput          string `json:"usdPerMillionInput" yaml:"usd_per_million_input"`
	USDPerMillionOutput         string `json:"usdPerMillionOutput" yaml:"usd_per_million_output"`
	USDPerMillionCacheReadInput string `json:"usdPerMillionCacheReadInput,omitempty" yaml:"usd_per_million_cache_read_input,omitempty"`
	USDPerMillionCacheWrite     string `json:"usdPerMillionCacheWriteInput,omitempty" yaml:"usd_per_million_cache_write_input,omitempty"`
}

// RateMicros stores integer micro-USD (1e-6 USD) per 1,000,000 tokens.
type RateMicros struct {
	InputMicrosPerM      int64
	OutputMicrosPerM     int64
	CacheReadMicrosPerM  int64
	CacheWriteMicrosPerM int64
}

type ModelEntry struct {
	ModelID               string     `json:"modelId"`
	Provider              string     `json:"provider"`
	DisplayName           string     `json:"displayName"`
	ProfilePrefixes       []string   `json:"profilePrefixes"`
	SupportsTools         bool       `json:"supportsTools"`
	SupportsReasoning     bool       `json:"supportsReasoning"`
	SupportsPromptCaching bool       `json:"supportsPromptCaching"`
	Lifecycle             Lifecycle  `json:"lifecycle"`
	Pricing               PricingRaw `json:"pricing"`
	Rate                  RateMicros `json:"-"`
}

type Catalog struct {
	CatalogVersion string                `json:"catalogVersion"`
	SnapshotDate   string                `json:"snapshotDate"`
	StaleAfterDays int                   `json:"staleAfterDays"`
	Currency       string                `json:"currency"`
	Models         []ModelEntry          `json:"models"`
	byID           map[string]ModelEntry `json:"-"`
	fallbackRate   RateMicros            `json:"-"`
}

var knownGeoPrefixes = []string{"us.", "eu.", "apac.", "global.", "us-gov."}

// Default loads the embedded Bedrock model catalog with a conservative fallback rate ($3/$15 per MTok).
func Default() (*Catalog, error) {
	return LoadBytes(embeddedCatalogJSON)
}

func LoadBytes(raw []byte) (*Catalog, error) {
	var c Catalog
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("parse catalog: %w", err)
	}
	c.byID = make(map[string]ModelEntry, len(c.Models))
	c.fallbackRate = RateMicros{
		InputMicrosPerM:      3_000_000,
		OutputMicrosPerM:     15_000_000,
		CacheReadMicrosPerM:  300_000,
		CacheWriteMicrosPerM: 3_750_000,
	}
	for i := range c.Models {
		m := &c.Models[i]
		rate, err := parsePricing(m.Pricing)
		if err != nil {
			return nil, fmt.Errorf("model %s pricing: %w", m.ModelID, err)
		}
		m.Rate = rate
		c.byID[m.ModelID] = *m
	}
	return &c, nil
}

// WithOverrides merges user-configured per-model USD/MTok overrides on top of the catalog.
func (c *Catalog) WithOverrides(overrides map[string]PricingRaw) error {
	for modelID, p := range overrides {
		rate, err := parsePricing(p)
		if err != nil {
			return fmt.Errorf("override %s: %w", modelID, err)
		}
		norm := NormalizeModelID(modelID)
		entry, ok := c.byID[norm]
		if !ok {
			entry = ModelEntry{
				ModelID:               norm,
				DisplayName:           norm,
				SupportsPromptCaching: p.USDPerMillionCacheReadInput != "",
			}
		}
		entry.Pricing = p
		entry.Rate = rate
		c.byID[norm] = entry
	}
	return nil
}

func parseUSDToMicros(val string) (int64, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0, nil
	}
	r, ok := new(big.Rat).SetString(val)
	if !ok {
		return 0, fmt.Errorf("invalid decimal %q", val)
	}
	if r.Sign() < 0 {
		return 0, fmt.Errorf("negative price %q", val)
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(MicrosPerUSD, 1))
	// Round up half/fractional micro-USD conservatively.
	num := scaled.Num()
	den := scaled.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	if rem.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	return q.Int64(), nil
}

func parsePricing(p PricingRaw) (RateMicros, error) {
	if strings.TrimSpace(p.USDPerMillionInput) == "" || strings.TrimSpace(p.USDPerMillionOutput) == "" {
		return RateMicros{}, fmt.Errorf("usd_per_million_input and usd_per_million_output are required")
	}
	in, err := parseUSDToMicros(p.USDPerMillionInput)
	if err != nil {
		return RateMicros{}, err
	}
	out, err := parseUSDToMicros(p.USDPerMillionOutput)
	if err != nil {
		return RateMicros{}, err
	}
	cr, err := parseUSDToMicros(p.USDPerMillionCacheReadInput)
	if err != nil {
		return RateMicros{}, err
	}
	cw, err := parseUSDToMicros(p.USDPerMillionCacheWrite)
	if err != nil {
		return RateMicros{}, err
	}
	if cr == 0 {
		cr = in
	}
	if cw == 0 {
		cw = in
	}
	return RateMicros{
		InputMicrosPerM:      in,
		OutputMicrosPerM:     out,
		CacheReadMicrosPerM:  cr,
		CacheWriteMicrosPerM: cw,
	}, nil
}

// NormalizeModelID strips inference profile prefixes (us., eu., global.) and ARN prefixes to match base catalog IDs.
func NormalizeModelID(modelID string) string {
	id := strings.TrimSpace(modelID)
	if idx := strings.LastIndex(id, "/"); idx >= 0 {
		id = id[idx+1:]
	}
	for _, p := range knownGeoPrefixes {
		if strings.HasPrefix(id, p) {
			return strings.TrimPrefix(id, p)
		}
	}
	return id
}

// Lookup returns the ModelEntry and true if known, or a conservative fallback entry and false if unknown.
func (c *Catalog) Lookup(modelID string) (ModelEntry, bool) {
	if c == nil {
		return ModelEntry{}, false
	}
	if entry, ok := c.byID[modelID]; ok {
		return entry, true
	}
	norm := NormalizeModelID(modelID)
	if entry, ok := c.byID[norm]; ok {
		return entry, true
	}
	// Prefix match without trailing version suffix if needed.
	if colonIdx := strings.Index(norm, ":"); colonIdx > 0 {
		base := norm[:colonIdx]
		for k, entry := range c.byID {
			if strings.HasPrefix(k, base) {
				return entry, true
			}
		}
	}
	return ModelEntry{
		ModelID:     norm,
		DisplayName: modelID,
		Lifecycle:   Lifecycle{Status: "unknown"},
		Rate:        c.fallbackRate,
	}, false
}

// RewriteModelID applies target failover rewriting ("keep", "strip_prefix", or "prefix:eu" / "prefix:us" / "prefix:global").
func RewriteModelID(modelID, rule string) string {
	rule = strings.TrimSpace(rule)
	if rule == "" || rule == "keep" {
		return modelID
	}
	// Do not rewrite explicit custom application inference-profile ARNs unless replacing exact model IDs.
	if strings.HasPrefix(modelID, "arn:aws:bedrock:") && strings.Contains(modelID, ":application-inference-profile/") {
		return modelID
	}
	base := NormalizeModelID(modelID)
	if rule == "strip_prefix" {
		return base
	}
	if strings.HasPrefix(rule, "prefix:") {
		pfx := strings.TrimPrefix(rule, "prefix:")
		pfx = strings.TrimSuffix(pfx, ".")
		if pfx != "" {
			return pfx + "." + base
		}
	}
	if strings.HasPrefix(rule, "model:") {
		return strings.TrimPrefix(rule, "model:")
	}
	return modelID
}

func ceilDivMillion(product int64) int64 {
	if product <= 0 {
		return 0
	}
	return (product + 999_999) / 1_000_000
}

// CostMicros computes exact integer micro-USD for a given model and token usage, rounding fractional micro-USD up.
func (c *Catalog) CostMicros(modelID string, u Usage) int64 {
	entry, _ := c.Lookup(modelID)
	r := entry.Rate
	var total int64
	if u.InputTokens > 0 {
		total += ceilDivMillion(u.InputTokens * r.InputMicrosPerM)
	}
	if u.OutputTokens > 0 {
		total += ceilDivMillion(u.OutputTokens * r.OutputMicrosPerM)
	}
	if u.CacheReadInputTokens > 0 {
		total += ceilDivMillion(u.CacheReadInputTokens * r.CacheReadMicrosPerM)
	}
	if u.CacheWriteInputTokens > 0 {
		total += ceilDivMillion(u.CacheWriteInputTokens * r.CacheWriteMicrosPerM)
	}
	return total
}

// CacheSavingsMicros returns how many micro-USD were saved on cache reads compared to uncached input tokens.
func (c *Catalog) CacheSavingsMicros(modelID string, u Usage) int64 {
	if u.CacheReadInputTokens <= 0 {
		return 0
	}
	entry, _ := c.Lookup(modelID)
	r := entry.Rate
	diff := r.InputMicrosPerM - r.CacheReadMicrosPerM
	if diff <= 0 {
		return 0
	}
	return (u.CacheReadInputTokens * diff) / 1_000_000
}

// USDToMicros converts a float USD limit (from config/env) into integer micro-USD.
func USDToMicros(usd float64) int64 {
	if usd <= 0 {
		return 0
	}
	return int64(usd*float64(MicrosPerUSD) + 0.5)
}

// FormatMicrosUSD formats micro-USD as "$12.3456".
func FormatMicrosUSD(micros int64) string {
	neg := ""
	if micros < 0 {
		neg = "-"
		micros = -micros
	}
	whole := micros / MicrosPerUSD
	frac := micros % MicrosPerUSD
	// Use 2 decimals when clean cents, otherwise 4 decimals.
	if frac%10_000 == 0 {
		return fmt.Sprintf("%s$%d.%02d", neg, whole, frac/10_000)
	}
	return fmt.Sprintf("%s$%d.%04d", neg, whole, (frac+50)/100)
}
