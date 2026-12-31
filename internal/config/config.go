package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"gopkg.in/yaml.v3"
)

type StateConfig struct {
	Backend         string `yaml:"backend"`           // "memory" (default) or "dynamodb"
	Table           string `yaml:"table"`             // DynamoDB table name when backend == "dynamodb"
	Region          string `yaml:"region"`            // Optional DynamoDB region override
	FlushIntervalMS int    `yaml:"flush_interval_ms"` // Default 250ms for async batched DynamoDB sync; 0 = strict per-call
	JournalPath     string `yaml:"journal_path"`      // Optional local WAL path for strict DynamoDB crash recovery
}

type TargetConfig struct {
	Region       string `yaml:"region"`
	ModelRewrite string `yaml:"model_rewrite"` // "keep", "strip_prefix", "prefix:eu", "prefix:us", "model:<id>"
	EndpointURL  string `yaml:"endpoint_url"`  // Optional override (for local testing / VPC endpoints)
}

type RingConfig struct {
	Targets       []TargetConfig `yaml:"targets"`
	CooldownOn429 time.Duration  `yaml:"cooldown_on_429"`
	TTFTTimeout   time.Duration  `yaml:"ttft_timeout"`
}

type LoopBreakerConfig struct {
	MaxIdenticalToolCycles int `yaml:"max_identical_tool_cycles"` // Default 4
	MaxTurnsPer60s         int `yaml:"max_turns_per_60s"`         // Default 25
}

type ScopeConfig struct {
	Ring            string            `yaml:"ring"`
	MatchTokenEnv   string            `yaml:"match_token_env"`
	MatchToken      string            `yaml:"match_token"`
	ReservationMode string            `yaml:"reservation_mode"` // "estimate" (default) or "hard_ceiling" (enforced upper bound for stateless hosts)
	HourlyUSD       float64           `yaml:"hourly_usd"`
	DailyUSD        float64           `yaml:"daily_usd"`
	SessionUSD      float64           `yaml:"session_usd"`
	AllowedModels   []string          `yaml:"allowed_models"`
	LoopBreaker     LoopBreakerConfig `yaml:"loop_breaker"`
}

type Config struct {
	Listen                 string                        `yaml:"listen"`
	PrimaryRegion          string                        `yaml:"primary_region"`
	UpstreamMode           string                        `yaml:"upstream_mode"` // "bedrock" (default) or "stub" (offline CI/self-test)
	AutoCacheMinChars      int                           `yaml:"auto_cache_min_chars"`
	ReserveMaxOutputTokens int64                         `yaml:"reserve_max_output_tokens"`
	CaptureJSONLPath       string                        `yaml:"capture_jsonl_path"`
	CaptureScrubPII        bool                          `yaml:"capture_scrub_pii"`
	AllowUnsignedIngress   bool                          `yaml:"allow_unsigned_ingress"`
	State                  StateConfig                   `yaml:"state"`
	ResidencyRings         map[string]RingConfig         `yaml:"residency_rings"`
	Scopes                 map[string]ScopeConfig        `yaml:"scopes"`
	PricingOverrides       map[string]catalog.PricingRaw `yaml:"pricing_overrides"`
}

func DefaultConfig() Config {
	primary := envOr("BG_PRIMARY_REGION", envOr("AWS_REGION", envOr("AWS_DEFAULT_REGION", "eu-west-2")))
	return Config{
		Listen:                 "127.0.0.1:8080",
		PrimaryRegion:          primary,
		UpstreamMode:           "bedrock",
		AutoCacheMinChars:      4096,
		ReserveMaxOutputTokens: 4096,
		CaptureScrubPII:        true,
		AllowUnsignedIngress:   true,
		State: StateConfig{
			Backend:         "memory",
			FlushIntervalMS: 250,
		},
		ResidencyRings: map[string]RingConfig{
			"default": {
				Targets: []TargetConfig{
					{Region: primary, ModelRewrite: "keep"},
				},
				CooldownOn429: 30 * time.Second,
				TTFTTimeout:   15 * time.Second,
			},
		},
		Scopes: map[string]ScopeConfig{
			"default": {
				Ring:       "default",
				HourlyUSD:  0,
				DailyUSD:   0,
				SessionUSD: 0,
				LoopBreaker: LoopBreakerConfig{
					MaxIdenticalToolCycles: 4,
					MaxTurnsPer60s:         25,
				},
			},
		},
	}
}

// Load merges Defaults -> optional YAML file (BG_CONFIG_PATH or explicit path) -> BG_* environment variables,
// enforcing strict field, numeric, token, rewrite, URL, and pricing_overrides validation.
func Load(path string) (Config, error) {
	defaults := DefaultConfig()
	cfg := defaults
	if path == "" {
		path = os.Getenv("BG_CONFIG_PATH")
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config %s: %w", path, err)
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			// Clear default maps prior to decoding so custom YAML rings/scopes don't inherit phantom default entries.
			cfg.ResidencyRings = nil
			cfg.Scopes = nil

			dec := yaml.NewDecoder(bytes.NewReader(raw))
			dec.KnownFields(true)
			if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
				return Config{}, fmt.Errorf("parse config %s: %w", path, err)
			}
			if err := validateYAMLBudgetLiterals(raw); err != nil {
				return Config{}, fmt.Errorf("parse config %s: %w", path, err)
			}
			if len(cfg.ResidencyRings) == 0 {
				cfg.ResidencyRings = defaults.ResidencyRings
			}
			if len(cfg.Scopes) == 0 {
				cfg.Scopes = defaults.Scopes
			}
		}
	}
	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.normalizeAndValidate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) error {
	if v := os.Getenv("BG_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("BG_PRIMARY_REGION"); v != "" {
		cfg.PrimaryRegion = v
	}
	if v := os.Getenv("BG_FAILOVER_TARGETS"); v != "" {
		targets, err := ParseFailoverTargets(v)
		if err != nil {
			return err
		}
		ring := cfg.ResidencyRings["default"]
		ring.Targets = targets
		if ring.CooldownOn429 == 0 {
			ring.CooldownOn429 = 30 * time.Second
		}
		if ring.TTFTTimeout == 0 {
			ring.TTFTTimeout = 15 * time.Second
		}
		cfg.ResidencyRings["default"] = ring
	}
	if v := os.Getenv("BG_COOLDOWN_ON_429"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return fmt.Errorf("invalid BG_COOLDOWN_ON_429 %q", v)
		}
		ring := cfg.ResidencyRings["default"]
		ring.CooldownOn429 = d
		cfg.ResidencyRings["default"] = ring
	}
	if v := os.Getenv("BG_TTFT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return fmt.Errorf("invalid BG_TTFT_TIMEOUT %q", v)
		}
		ring := cfg.ResidencyRings["default"]
		ring.TTFTTimeout = d
		cfg.ResidencyRings["default"] = ring
	}

	defScope, hasDefScope := cfg.Scopes["default"]
	mutatedDefScope := false

	if v := os.Getenv("BG_INGRESS_TOKEN"); v != "" {
		defScope.MatchToken = v
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_BUDGET_HOURLY_USD"); v != "" {
		f, err := parseNonNegFiniteFloat(v)
		if err != nil {
			return fmt.Errorf("invalid BG_BUDGET_HOURLY_USD %q", v)
		}
		defScope.HourlyUSD = f
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_BUDGET_DAILY_USD"); v != "" {
		f, err := parseNonNegFiniteFloat(v)
		if err != nil {
			return fmt.Errorf("invalid BG_BUDGET_DAILY_USD %q", v)
		}
		defScope.DailyUSD = f
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_BUDGET_SESSION_USD"); v != "" {
		f, err := parseNonNegFiniteFloat(v)
		if err != nil {
			return fmt.Errorf("invalid BG_BUDGET_SESSION_USD %q", v)
		}
		defScope.SessionUSD = f
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_LOOP_MAX_CYCLES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_LOOP_MAX_CYCLES %q", v)
		}
		defScope.LoopBreaker.MaxIdenticalToolCycles = n
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_LOOP_MAX_TURNS_PER_MIN"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_LOOP_MAX_TURNS_PER_MIN %q", v)
		}
		defScope.LoopBreaker.MaxTurnsPer60s = n
		mutatedDefScope = true
	}
	if v := os.Getenv("BG_RESERVATION_MODE"); v != "" {
		defScope.ReservationMode = strings.TrimSpace(v)
		mutatedDefScope = true
	}
	if hasDefScope || mutatedDefScope {
		cfg.Scopes["default"] = defScope
	}

	if v := os.Getenv("BG_AUTO_CACHE_MIN_CHARS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_AUTO_CACHE_MIN_CHARS %q", v)
		}
		cfg.AutoCacheMinChars = n
	}
	if v := os.Getenv("BG_RESERVE_MAX_OUTPUT_CAP"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			return fmt.Errorf("invalid BG_RESERVE_MAX_OUTPUT_CAP %q", v)
		}
		cfg.ReserveMaxOutputTokens = n
	}
	if v := os.Getenv("BG_CAPTURE_JSONL_PATH"); v != "" {
		cfg.CaptureJSONLPath = v
	}
	if v := os.Getenv("BG_CAPTURE_SCRUB_PII"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid BG_CAPTURE_SCRUB_PII %q", v)
		}
		cfg.CaptureScrubPII = b
	}
	if v := os.Getenv("BG_STATE_BACKEND"); v != "" {
		cfg.State.Backend = v
	}
	if v := os.Getenv("BG_DYNAMODB_TABLE"); v != "" {
		cfg.State.Table = v
	}
	if v := os.Getenv("BG_DYNAMODB_REGION"); v != "" {
		cfg.State.Region = v
	}
	if v := os.Getenv("BG_FLUSH_INTERVAL_MS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_FLUSH_INTERVAL_MS %q", v)
		}
		cfg.State.FlushIntervalMS = n
	}
	if v := os.Getenv("BG_LEDGER_JOURNAL_PATH"); v != "" {
		cfg.State.JournalPath = v
	}
	if v := os.Getenv("BG_UPSTREAM_MODE"); v != "" {
		cfg.UpstreamMode = v
	}
	if v := os.Getenv("BG_ALLOW_UNSIGNED_INGRESS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid BG_ALLOW_UNSIGNED_INGRESS %q", v)
		}
		cfg.AllowUnsignedIngress = b
	}
	return nil
}

// ParseFailoverTargets parses compact env strings like "eu-west-2,eu:eu-central-1,eu:eu-west-1"
// (with optional "=https://vpce-..." endpoint override per target) where "eu:eu-central-1" means
// region="eu-central-1" with model_rewrite="prefix:eu".
func ParseFailoverTargets(spec string) ([]TargetConfig, error) {
	parts := strings.Split(spec, ",")
	var out []TargetConfig
	for _, raw := range parts {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		endpointURL := ""
		if eqIdx := strings.Index(item, "="); eqIdx > 0 {
			endpointURL = strings.TrimSpace(item[eqIdx+1:])
			item = strings.TrimSpace(item[:eqIdx])
			if endpointURL == "" || item == "" {
				return nil, fmt.Errorf("invalid failover target %q", raw)
			}
		}
		if strings.Contains(item, ":") && !strings.HasPrefix(item, "http") {
			kv := strings.SplitN(item, ":", 2)
			pfx := strings.TrimSpace(kv[0])
			reg := strings.TrimSpace(kv[1])
			if pfx == "" || reg == "" {
				return nil, fmt.Errorf("invalid failover target %q", item)
			}
			rewrite := "prefix:" + pfx
			if pfx == "keep" || pfx == "strip_prefix" {
				rewrite = pfx
			}
			out = append(out, TargetConfig{Region: reg, ModelRewrite: rewrite, EndpointURL: endpointURL})
		} else {
			out = append(out, TargetConfig{Region: item, ModelRewrite: "keep", EndpointURL: endpointURL})
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("BG_FAILOVER_TARGETS cannot be empty")
	}
	return out, nil
}

func (cfg *Config) normalizeAndValidate() error {
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:8080"
	}
	if _, portStr, err := net.SplitHostPort(cfg.Listen); err != nil {
		return fmt.Errorf("invalid listen address %q: %w", cfg.Listen, err)
	} else if portNum, pErr := strconv.Atoi(portStr); pErr != nil || portNum < 1 || portNum > 65535 {
		return fmt.Errorf("invalid listen port in %q", cfg.Listen)
	}

	cfg.PrimaryRegion = strings.TrimSpace(cfg.PrimaryRegion)
	if cfg.PrimaryRegion == "" {
		return fmt.Errorf("primary_region cannot be empty")
	}

	if cfg.UpstreamMode == "" {
		cfg.UpstreamMode = "bedrock"
	}
	if cfg.UpstreamMode != "bedrock" && cfg.UpstreamMode != "stub" {
		return fmt.Errorf("unsupported upstream_mode %q (must be 'bedrock' or 'stub')", cfg.UpstreamMode)
	}
	if cfg.AutoCacheMinChars < 0 {
		return fmt.Errorf("auto_cache_min_chars cannot be negative (%d)", cfg.AutoCacheMinChars)
	}
	if cfg.ReserveMaxOutputTokens < 0 {
		return fmt.Errorf("reserve_max_output_tokens cannot be negative (%d)", cfg.ReserveMaxOutputTokens)
	}
	if cfg.ReserveMaxOutputTokens == 0 {
		cfg.ReserveMaxOutputTokens = 4096
	}

	if len(cfg.ResidencyRings) == 0 {
		return fmt.Errorf("at least one residency_ring is required")
	}
	for name, ring := range cfg.ResidencyRings {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("residency_ring name cannot be empty")
		}
		if len(ring.Targets) == 0 {
			return fmt.Errorf("residency_ring %q has no targets", name)
		}
		if ring.CooldownOn429 < 0 {
			return fmt.Errorf("residency_ring %q cooldown_on_429 cannot be negative", name)
		}
		if ring.CooldownOn429 == 0 {
			ring.CooldownOn429 = 30 * time.Second
		}
		if ring.TTFTTimeout < 0 {
			return fmt.Errorf("residency_ring %q ttft_timeout cannot be negative", name)
		}
		if ring.TTFTTimeout == 0 {
			ring.TTFTTimeout = 15 * time.Second
		}
		for i, tc := range ring.Targets {
			tc.Region = strings.TrimSpace(tc.Region)
			if tc.Region == "" {
				return fmt.Errorf("residency_ring %q target[%d] region cannot be empty", name, i)
			}
			tc.ModelRewrite = strings.TrimSpace(tc.ModelRewrite)
			if err := validateModelRewrite(tc.ModelRewrite); err != nil {
				return fmt.Errorf("residency_ring %q target[%d]: %w", name, i, err)
			}
			tc.EndpointURL = strings.TrimSpace(tc.EndpointURL)
			if tc.EndpointURL != "" {
				u, uErr := url.Parse(tc.EndpointURL)
				if uErr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
					return fmt.Errorf("residency_ring %q target[%d] invalid endpoint_url %q", name, i, tc.EndpointURL)
				}
			}
			ring.Targets[i] = tc
		}
		cfg.ResidencyRings[name] = ring
	}

	if len(cfg.Scopes) == 0 {
		return fmt.Errorf("at least one scope is required")
	}
	seenTokens := make(map[string]string)
	hasConfiguredToken := false
	for name, sc := range cfg.Scopes {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("scope name cannot be empty")
		}
		if strings.Contains(name, "|") {
			return fmt.Errorf("scope name %q cannot contain '|'", name)
		}
		if sc.Ring == "" {
			if _, ok := cfg.ResidencyRings["default"]; ok {
				sc.Ring = "default"
			} else if len(cfg.ResidencyRings) == 1 {
				for rName := range cfg.ResidencyRings {
					sc.Ring = rName
				}
			} else {
				return fmt.Errorf("scope %q must specify a ring when multiple residency_rings are defined", name)
			}
		}
		if _, ok := cfg.ResidencyRings[sc.Ring]; !ok {
			return fmt.Errorf("scope %q references unknown ring %q", name, sc.Ring)
		}
		sc.ReservationMode = strings.TrimSpace(sc.ReservationMode)
		if sc.ReservationMode == "" {
			sc.ReservationMode = "estimate"
		}
		if sc.ReservationMode != "estimate" && sc.ReservationMode != "hard_ceiling" {
			return fmt.Errorf("scope %q unsupported reservation_mode %q (must be 'estimate' or 'hard_ceiling')", name, sc.ReservationMode)
		}
		if err := validateNonNegFiniteUSD("hourly_usd", sc.HourlyUSD); err != nil {
			return fmt.Errorf("scope %q: %w", name, err)
		}
		if err := validateNonNegFiniteUSD("daily_usd", sc.DailyUSD); err != nil {
			return fmt.Errorf("scope %q: %w", name, err)
		}
		if err := validateNonNegFiniteUSD("session_usd", sc.SessionUSD); err != nil {
			return fmt.Errorf("scope %q: %w", name, err)
		}
		if sc.LoopBreaker.MaxIdenticalToolCycles < 0 {
			return fmt.Errorf("scope %q max_identical_tool_cycles cannot be negative", name)
		}
		if sc.LoopBreaker.MaxTurnsPer60s < 0 {
			return fmt.Errorf("scope %q max_turns_per_60s cannot be negative", name)
		}
		if sc.MatchTokenEnv != "" && sc.MatchToken == "" {
			envVal := strings.TrimSpace(os.Getenv(sc.MatchTokenEnv))
			if envVal == "" {
				return fmt.Errorf("scope %q match_token_env %q is not set or empty", name, sc.MatchTokenEnv)
			}
			sc.MatchToken = envVal
		}
		if sc.MatchToken != "" {
			hasConfiguredToken = true
			if prevScope, dup := seenTokens[sc.MatchToken]; dup {
				return fmt.Errorf("duplicate match_token shared by scopes %q and %q", prevScope, name)
			}
			seenTokens[sc.MatchToken] = name
		}
		cfg.Scopes[name] = sc
	}

	if !cfg.AllowUnsignedIngress && !hasConfiguredToken {
		return fmt.Errorf("allow_unsigned_ingress is false, but no scope has a match_token or BG_INGRESS_TOKEN configured")
	}

	if cfg.State.Backend == "" {
		cfg.State.Backend = "memory"
	}
	if cfg.State.Backend != "memory" && cfg.State.Backend != "dynamodb" {
		return fmt.Errorf("unsupported state.backend %q (must be 'memory' or 'dynamodb')", cfg.State.Backend)
	}
	if cfg.State.FlushIntervalMS < 0 {
		return fmt.Errorf("state.flush_interval_ms cannot be negative (%d)", cfg.State.FlushIntervalMS)
	}
	if cfg.State.Backend == "dynamodb" && strings.TrimSpace(cfg.State.Table) == "" {
		return fmt.Errorf("state.table is required when state.backend is 'dynamodb'")
	}

	if len(cfg.PricingOverrides) > 0 {
		if err := catalog.ValidateOverrides(cfg.PricingOverrides); err != nil {
			return fmt.Errorf("invalid pricing_overrides: %w", err)
		}
	}
	return nil
}

func validateModelRewrite(rule string) error {
	if rule == "" || rule == "keep" || rule == "strip_prefix" {
		return nil
	}
	if strings.HasPrefix(rule, "prefix:") {
		pfx := strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(rule, "prefix:")), ".")
		if pfx == "" {
			return fmt.Errorf("invalid model_rewrite %q (prefix cannot be empty)", rule)
		}
		return nil
	}
	if strings.HasPrefix(rule, "model:") {
		if strings.TrimSpace(strings.TrimPrefix(rule, "model:")) == "" {
			return fmt.Errorf("invalid model_rewrite %q (target model cannot be empty)", rule)
		}
		return nil
	}
	return fmt.Errorf("unsupported model_rewrite %q", rule)
}

// validateYAMLBudgetLiterals inspects raw YAML numeric literals under scopes.*.{hourly_usd,daily_usd,session_usd}
// before IEEE-754 float64 rounding can mask a 1-micro overflow near math.MaxInt64 (e.g., 9223372036854.775808).
func validateYAMLBudgetLiterals(raw []byte) error {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil || len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value != "scopes" || root.Content[i+1].Kind != yaml.MappingNode {
			continue
		}
		scopesNode := root.Content[i+1]
		for j := 0; j+1 < len(scopesNode.Content); j += 2 {
			scopeName := scopesNode.Content[j].Value
			scNode := scopesNode.Content[j+1]
			if scNode.Kind != yaml.MappingNode {
				continue
			}
			for k := 0; k+1 < len(scNode.Content); k += 2 {
				field := scNode.Content[k].Value
				valNode := scNode.Content[k+1]
				if (field == "hourly_usd" || field == "daily_usd" || field == "session_usd") && valNode.Kind == yaml.ScalarNode {
					cleaned := strings.ReplaceAll(strings.TrimSpace(valNode.Value), "_", "")
					if _, err := parseNonNegFiniteFloat(cleaned); err != nil {
						return fmt.Errorf("scope %q: %s %w", scopeName, field, err)
					}
				}
			}
		}
	}
	return nil
}

func validateNonNegFiniteUSD(field string, v float64) error {
	if err := catalog.ValidateUSDFloat(v); err != nil {
		return fmt.Errorf("%s %w", field, err)
	}
	return nil
}

func parseNonNegFiniteFloat(s string) (float64, error) {
	s = strings.TrimSpace(s)
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid non-negative USD amount %q", s)
	}
	if err := catalog.ValidateUSDFloat(f); err != nil {
		return 0, fmt.Errorf("invalid USD amount %q: %w", s, err)
	}
	// Also validate exact string decimal via big.Rat so precision beyond 53-bit float64 near MaxInt64 cannot slip past.
	r, ok := new(big.Rat).SetString(s)
	if !ok || r.Sign() < 0 {
		return 0, fmt.Errorf("invalid non-negative USD amount %q", s)
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(catalog.MicrosPerUSD, 1))
	scaled.Add(scaled, big.NewRat(1, 2))
	q := new(big.Int).Quo(scaled.Num(), scaled.Denom())
	if !q.IsInt64() {
		return 0, fmt.Errorf("USD amount %q exceeds maximum representable micro-USD", s)
	}
	return f, nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func normalizeStateForComparison(sc StateConfig) StateConfig {
	b := strings.ToLower(strings.TrimSpace(sc.Backend))
	if b == "" {
		b = "memory"
	}
	return StateConfig{
		Backend:         b,
		Table:           strings.TrimSpace(sc.Table),
		Region:          strings.TrimSpace(sc.Region),
		FlushIntervalMS: sc.FlushIntervalMS,
		JournalPath:     strings.TrimSpace(sc.JournalPath),
	}
}

// ValidateHotReload rejects SIGHUP changes to startup-bound settings (listen socket, primary_region
// credential/SDK bootstrap, and state.* ledger backend/table/journal/flush wiring) that require a process restart.
func ValidateHotReload(current, next Config) error {
	if strings.TrimSpace(current.Listen) != strings.TrimSpace(next.Listen) {
		return fmt.Errorf("listen address cannot be changed via SIGHUP (%q -> %q); process restart required", current.Listen, next.Listen)
	}
	if strings.TrimSpace(current.PrimaryRegion) != strings.TrimSpace(next.PrimaryRegion) {
		return fmt.Errorf("primary_region cannot be changed via SIGHUP (%q -> %q); process restart required", current.PrimaryRegion, next.PrimaryRegion)
	}
	curState := normalizeStateForComparison(current.State)
	nextState := normalizeStateForComparison(next.State)
	if curState != nextState {
		return fmt.Errorf(
			"state ledger configuration cannot be changed via SIGHUP (backend %q->%q, table %q->%q, region %q->%q, flush_interval_ms %d->%d, journal_path %q->%q); process restart required",
			curState.Backend, nextState.Backend,
			curState.Table, nextState.Table,
			curState.Region, nextState.Region,
			curState.FlushIntervalMS, nextState.FlushIntervalMS,
			curState.JournalPath, nextState.JournalPath,
		)
	}
	return nil
}

