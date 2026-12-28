package catalog

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"sort"
	"strings"
	"sync/atomic"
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

type catalogSnapshot struct {
	models []ModelEntry
	byID   map[string]ModelEntry
}

type Catalog struct {
	CatalogVersion string                       `json:"catalogVersion"`
	SnapshotDate   string                       `json:"snapshotDate"`
	StaleAfterDays int                          `json:"staleAfterDays"`
	Currency       string                       `json:"currency"`
	Models         []ModelEntry                 `json:"models"`
	baseModels     []ModelEntry                 `json:"-"`
	baseByID       map[string]ModelEntry        `json:"-"`
	snap           atomic.Pointer[catalogSnapshot] `json:"-"`
	fallbackRate   RateMicros                   `json:"-"`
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
	c.baseByID = make(map[string]ModelEntry, len(c.Models))
	c.fallbackRate = RateMicros{
		InputMicrosPerM:      3_000_000,
		OutputMicrosPerM:     15_000_000,
		CacheReadMicrosPerM:  300_000,
		CacheWriteMicrosPerM: 3_750_000,
	}
	c.baseModels = make([]ModelEntry, len(c.Models))
	for i := range c.Models {
		m := &c.Models[i]
		rate, err := parsePricing(m.Pricing)
		if err != nil {
			return nil, fmt.Errorf("model %s pricing: %w", m.ModelID, err)
		}
		m.Rate = rate
		c.baseModels[i] = *m
		c.baseByID[m.ModelID] = *m
	}
	initModels := make([]ModelEntry, len(c.baseModels))
	copy(initModels, c.baseModels)
	initMap := make(map[string]ModelEntry, len(c.baseByID))
	for k, v := range c.baseByID {
		initMap[k] = v
	}
	c.snap.Store(&catalogSnapshot{
		models: initModels,
		byID:   initMap,
	})
	return &c, nil
}

// ValidateOverrides checks a map of user-configured per-model USD/MTok overrides without mutating state.
func ValidateOverrides(overrides map[string]PricingRaw) error {
	for modelID, p := range overrides {
		norm := NormalizeModelID(modelID)
		if norm == "" {
			return fmt.Errorf("override model ID %q cannot be empty", modelID)
		}
		if _, err := parsePricing(p); err != nil {
			return fmt.Errorf("override %s: %w", modelID, err)
		}
	}
	return nil
}

// WithOverrides atomically rebuilds the active catalog snapshot from the immutable embedded base
// catalog plus the supplied overrides. Concurrent Lookups/ListModels are lock-free and race-free:
// - Invalid overrides fail atomically without partially mutating active rates.
// - Removed overrides (or an empty/nil map) cleanly revert back to base embedded catalog rates.
func (c *Catalog) WithOverrides(overrides map[string]PricingRaw) error {
	if c == nil {
		return fmt.Errorf("nil catalog")
	}
	type parsedOverride struct {
		norm string
		raw  PricingRaw
		rate RateMicros
	}
	parsed := make(map[string]parsedOverride, len(overrides))
	for modelID, p := range overrides {
		norm := NormalizeModelID(modelID)
		if norm == "" {
			return fmt.Errorf("override model ID %q cannot be empty", modelID)
		}
		rate, err := parsePricing(p)
		if err != nil {
			return fmt.Errorf("override %s: %w", modelID, err)
		}
		parsed[norm] = parsedOverride{norm: norm, raw: p, rate: rate}
	}

	nextByID := make(map[string]ModelEntry, len(c.baseByID)+len(parsed))
	for k, v := range c.baseByID {
		nextByID[k] = v
	}
	nextModels := make([]ModelEntry, len(c.baseModels))
	copy(nextModels, c.baseModels)
	modelIdx := make(map[string]int, len(nextModels))
	for i, m := range nextModels {
		modelIdx[m.ModelID] = i
	}

	customKeys := make([]string, 0)
	for norm, ov := range parsed {
		entry, ok := nextByID[norm]
		if !ok {
			entry = ModelEntry{
				ModelID:               norm,
				Provider:              "custom",
				DisplayName:           norm,
				SupportsPromptCaching: strings.TrimSpace(ov.raw.USDPerMillionCacheReadInput) != "",
				Lifecycle:             Lifecycle{Status: "active"},
			}
			customKeys = append(customKeys, norm)
		} else if strings.TrimSpace(ov.raw.USDPerMillionCacheReadInput) != "" {
			entry.SupportsPromptCaching = true
		}
		entry.Pricing = ov.raw
		entry.Rate = ov.rate
		nextByID[norm] = entry
		if idx, exists := modelIdx[norm]; exists {
			nextModels[idx] = entry
		}
	}

	if len(customKeys) > 0 {
		sort.Strings(customKeys)
		for _, k := range customKeys {
			nextModels = append(nextModels, nextByID[k])
		}
	}

	c.snap.Store(&catalogSnapshot{
		models: nextModels,
		byID:   nextByID,
	})
	return nil
}

// ListModels returns a race-free copy of the currently active catalog models (including active overrides).
func (c *Catalog) ListModels() []ModelEntry {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil {
		return nil
	}
	out := make([]ModelEntry, len(snap.models))
	copy(out, snap.models)
	return out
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
	// Round up half/fractional micro-USD conservatively, then verify the rounded integer fits signed int64.
	num := scaled.Num()
	den := scaled.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	if rem.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	if !q.IsInt64() {
		return 0, fmt.Errorf("price %q exceeds maximum representable micro-USD (%d)", val, int64(math.MaxInt64))
	}
	return q.Int64(), nil
}

// ValidateUSDFloat verifies a float64 USD budget is finite, non-negative, and fits within signed int64 micro-USD after rounding.
func ValidateUSDFloat(usd float64) error {
	if math.IsNaN(usd) || math.IsInf(usd, 0) || usd < 0 {
		return fmt.Errorf("must be a finite non-negative USD amount")
	}
	if usd == 0 {
		return nil
	}
	// Exact check in arbitrary precision: floor(usd * 1_000_000 + 0.5) <= math.MaxInt64.
	r := new(big.Rat).SetFloat64(usd)
	if r == nil {
		return fmt.Errorf("must be a finite non-negative USD amount")
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(MicrosPerUSD, 1))
	scaled.Add(scaled, big.NewRat(1, 2))
	q := new(big.Int).Quo(scaled.Num(), scaled.Denom())
	if !q.IsInt64() {
		return fmt.Errorf("USD amount %g exceeds maximum representable micro-USD", usd)
	}
	return nil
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
	if cr == 0 && strings.TrimSpace(p.USDPerMillionCacheReadInput) == "" {
		cr = in
	}
	if cw == 0 && strings.TrimSpace(p.USDPerMillionCacheWrite) == "" {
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

// Snapshot is an immutable, lock-free view of catalog pricing pinned for the lifetime of a single request
// so mid-stream SIGHUP pricing reloads never cause reservation/settlement rate skew.
type Snapshot struct {
	data         *catalogSnapshot
	fallbackRate RateMicros
}

// Snapshot captures the currently active immutable pricing snapshot.
func (c *Catalog) Snapshot() *Snapshot {
	if c == nil {
		return &Snapshot{}
	}
	return &Snapshot{
		data:         c.snap.Load(),
		fallbackRate: c.fallbackRate,
	}
}

// Lookup returns the ModelEntry and true if known in this snapshot, or a conservative fallback entry and false if unknown.
func (s *Snapshot) Lookup(modelID string) (ModelEntry, bool) {
	if s == nil || s.data == nil {
		return ModelEntry{}, false
	}
	snap := s.data
	if entry, ok := snap.byID[modelID]; ok {
		return entry, true
	}
	norm := NormalizeModelID(modelID)
	if entry, ok := snap.byID[norm]; ok {
		return entry, true
	}
	if colonIdx := strings.Index(norm, ":"); colonIdx > 0 {
		base := norm[:colonIdx]
		for _, entry := range snap.models {
			if strings.HasPrefix(entry.ModelID, base) {
				return entry, true
			}
		}
	}
	return ModelEntry{
		ModelID:     norm,
		DisplayName: modelID,
		Lifecycle:   Lifecycle{Status: "unknown"},
		Rate:        s.fallbackRate,
	}, false
}

// CostMicrosWithRate computes exact integer micro-USD for a given RateMicros and token usage, rounding fractional micro-USD up.
func CostMicrosWithRate(r RateMicros, u Usage) int64 {
	var total int64
	if u.InputTokens > 0 {
		total = satAddInt64(total, mulCeilDivMillion128(u.InputTokens, r.InputMicrosPerM))
	}
	if u.OutputTokens > 0 {
		total = satAddInt64(total, mulCeilDivMillion128(u.OutputTokens, r.OutputMicrosPerM))
	}
	if u.CacheReadInputTokens > 0 {
		total = satAddInt64(total, mulCeilDivMillion128(u.CacheReadInputTokens, r.CacheReadMicrosPerM))
	}
	if u.CacheWriteInputTokens > 0 {
		total = satAddInt64(total, mulCeilDivMillion128(u.CacheWriteInputTokens, r.CacheWriteMicrosPerM))
	}
	return total
}

// CostMicros computes exact integer micro-USD for a given model and token usage under this pinned snapshot.
func (s *Snapshot) CostMicros(modelID string, u Usage) int64 {
	entry, _ := s.Lookup(modelID)
	return CostMicrosWithRate(entry.Rate, u)
}

// CacheSavingsMicros returns how many micro-USD were saved on cache reads compared to uncached input tokens under this snapshot.
func (s *Snapshot) CacheSavingsMicros(modelID string, u Usage) int64 {
	if u.CacheReadInputTokens <= 0 {
		return 0
	}
	entry, _ := s.Lookup(modelID)
	r := entry.Rate
	if r.InputMicrosPerM <= r.CacheReadMicrosPerM {
		return 0
	}
	diff := r.InputMicrosPerM - r.CacheReadMicrosPerM
	return mulFloorDivMillion128(u.CacheReadInputTokens, diff)
}

// Lookup returns the ModelEntry and true if known, or a conservative fallback entry and false if unknown.
func (c *Catalog) Lookup(modelID string) (ModelEntry, bool) {
	if c == nil {
		return ModelEntry{}, false
	}
	return c.Snapshot().Lookup(modelID)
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

// mulCeilDivMillion128 computes ceil((tokens * rateMicrosPerM) / 1,000,000) using exact 128-bit arithmetic,
// saturating at math.MaxInt64 so extreme prices or token counts can never overflow int64.
func mulCeilDivMillion128(tokens, rateMicrosPerM int64) int64 {
	if tokens <= 0 || rateMicrosPerM <= 0 {
		return 0
	}
	const million = uint64(1_000_000)
	hi, lo := bits.Mul64(uint64(tokens), uint64(rateMicrosPerM))
	lo, carry := bits.Add64(lo, million-1, 0)
	hi += carry
	if hi >= million {
		return math.MaxInt64
	}
	quo, _ := bits.Div64(hi, lo, million)
	if quo > uint64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(quo)
}

func mulFloorDivMillion128(tokens, rateMicrosPerM int64) int64 {
	if tokens <= 0 || rateMicrosPerM <= 0 {
		return 0
	}
	const million = uint64(1_000_000)
	hi, lo := bits.Mul64(uint64(tokens), uint64(rateMicrosPerM))
	if hi >= million {
		return math.MaxInt64
	}
	quo, _ := bits.Div64(hi, lo, million)
	if quo > uint64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(quo)
}

func satAddInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// CostMicros computes exact integer micro-USD for a given model and token usage, rounding fractional micro-USD up.
func (c *Catalog) CostMicros(modelID string, u Usage) int64 {
	if c == nil {
		return 0
	}
	return c.Snapshot().CostMicros(modelID, u)
}

// CacheSavingsMicros returns how many micro-USD were saved on cache reads compared to uncached input tokens.
func (c *Catalog) CacheSavingsMicros(modelID string, u Usage) int64 {
	if c == nil {
		return 0
	}
	return c.Snapshot().CacheSavingsMicros(modelID, u)
}

// USDToMicros converts a float USD limit (from config/env) into integer micro-USD, saturating at math.MaxInt64.
func USDToMicros(usd float64) int64 {
	if math.IsNaN(usd) || usd <= 0 {
		return 0
	}
	if math.IsInf(usd, 1) {
		return math.MaxInt64
	}
	r := new(big.Rat).SetFloat64(usd)
	if r == nil {
		return 0
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(MicrosPerUSD, 1))
	scaled.Add(scaled, big.NewRat(1, 2))
	q := new(big.Int).Quo(scaled.Num(), scaled.Denom())
	if !q.IsInt64() {
		return math.MaxInt64
	}
	return q.Int64()
}

// FormatMicrosUSD formats micro-USD as "$12.3456".
func FormatMicrosUSD(micros int64) string {
	neg := ""
	if micros < 0 {
		if micros == math.MinInt64 {
			micros = math.MaxInt64
		} else {
			micros = -micros
		}
		neg = "-"
	}
	whole := micros / MicrosPerUSD
	frac := micros % MicrosPerUSD
	// Use 2 decimals when clean cents, otherwise 4 decimals.
	if frac%10_000 == 0 {
		return fmt.Sprintf("%s$%d.%02d", neg, whole, frac/10_000)
	}
	return fmt.Sprintf("%s$%d.%04d", neg, whole, (frac+50)/100)
}
