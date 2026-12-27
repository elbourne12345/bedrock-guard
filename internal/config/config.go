package config

import (
	"fmt"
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
	Ring          string            `yaml:"ring"`
	MatchTokenEnv string            `yaml:"match_token_env"`
	MatchToken    string            `yaml:"match_token"`
	HourlyUSD     float64           `yaml:"hourly_usd"`
	DailyUSD      float64           `yaml:"daily_usd"`
	SessionUSD    float64           `yaml:"session_usd"`
	AllowedModels []string          `yaml:"allowed_models"`
	LoopBreaker   LoopBreakerConfig `yaml:"loop_breaker"`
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

// Load merges Defaults -> optional YAML file (BG_CONFIG_PATH or explicit path) -> BG_* environment variables.
func Load(path string) (Config, error) {
	cfg := DefaultConfig()
	if path == "" {
		path = os.Getenv("BG_CONFIG_PATH")
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config %s: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("parse config %s: %w", path, err)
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
		if ring.CooldownOn429 <= 0 {
			ring.CooldownOn429 = 30 * time.Second
		}
		if ring.TTFTTimeout <= 0 {
			ring.TTFTTimeout = 15 * time.Second
		}
		cfg.ResidencyRings["default"] = ring
	}
	if v := os.Getenv("BG_COOLDOWN_ON_429"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid BG_COOLDOWN_ON_429: %w", err)
		}
		ring := cfg.ResidencyRings["default"]
		ring.CooldownOn429 = d
		cfg.ResidencyRings["default"] = ring
	}
	if v := os.Getenv("BG_TTFT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid BG_TTFT_TIMEOUT: %w", err)
		}
		ring := cfg.ResidencyRings["default"]
		ring.TTFTTimeout = d
		cfg.ResidencyRings["default"] = ring
	}
	defScope := cfg.Scopes["default"]
	if defScope.Ring == "" {
		defScope.Ring = "default"
	}
	if v := os.Getenv("BG_BUDGET_HOURLY_USD"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 {
			return fmt.Errorf("invalid BG_BUDGET_HOURLY_USD %q", v)
		}
		defScope.HourlyUSD = f
	}
	if v := os.Getenv("BG_BUDGET_DAILY_USD"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 {
			return fmt.Errorf("invalid BG_BUDGET_DAILY_USD %q", v)
		}
		defScope.DailyUSD = f
	}
	if v := os.Getenv("BG_BUDGET_SESSION_USD"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 {
			return fmt.Errorf("invalid BG_BUDGET_SESSION_USD %q", v)
		}
		defScope.SessionUSD = f
	}
	if v := os.Getenv("BG_LOOP_MAX_CYCLES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_LOOP_MAX_CYCLES %q", v)
		}
		defScope.LoopBreaker.MaxIdenticalToolCycles = n
	}
	if v := os.Getenv("BG_LOOP_MAX_TURNS_PER_MIN"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid BG_LOOP_MAX_TURNS_PER_MIN %q", v)
		}
		defScope.LoopBreaker.MaxTurnsPer60s = n
	}
	cfg.Scopes["default"] = defScope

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
// where "eu:eu-central-1" means region="eu-central-1" with model_rewrite="prefix:eu".
func ParseFailoverTargets(spec string) ([]TargetConfig, error) {
	parts := strings.Split(spec, ",")
	var out []TargetConfig
	for _, raw := range parts {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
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
			out = append(out, TargetConfig{Region: reg, ModelRewrite: rewrite})
		} else {
			out = append(out, TargetConfig{Region: item, ModelRewrite: "keep"})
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
	if cfg.UpstreamMode == "" {
		cfg.UpstreamMode = "bedrock"
	}
	if cfg.UpstreamMode != "bedrock" && cfg.UpstreamMode != "stub" {
		return fmt.Errorf("unsupported upstream_mode %q (must be 'bedrock' or 'stub')", cfg.UpstreamMode)
	}
	if cfg.ReserveMaxOutputTokens <= 0 {
		cfg.ReserveMaxOutputTokens = 4096
	}
	if len(cfg.ResidencyRings) == 0 {
		return fmt.Errorf("at least one residency_ring is required")
	}
	for name, ring := range cfg.ResidencyRings {
		if len(ring.Targets) == 0 {
			return fmt.Errorf("residency_ring %q has no targets", name)
		}
		if ring.CooldownOn429 <= 0 {
			ring.CooldownOn429 = 30 * time.Second
		}
		if ring.TTFTTimeout <= 0 {
			ring.TTFTTimeout = 15 * time.Second
		}
		cfg.ResidencyRings[name] = ring
	}
	if len(cfg.Scopes) == 0 {
		return fmt.Errorf("at least one scope ('default') is required")
	}
	for name, sc := range cfg.Scopes {
		if sc.Ring == "" {
			if _, ok := cfg.ResidencyRings["default"]; ok {
				sc.Ring = "default"
			} else {
				for rName := range cfg.ResidencyRings {
					sc.Ring = rName
					break
				}
			}
		}
		if _, ok := cfg.ResidencyRings[sc.Ring]; !ok {
			return fmt.Errorf("scope %q references unknown ring %q", name, sc.Ring)
		}
		if sc.MatchTokenEnv != "" && sc.MatchToken == "" {
			sc.MatchToken = os.Getenv(sc.MatchTokenEnv)
		}
		cfg.Scopes[name] = sc
	}
	if cfg.State.Backend == "" {
		cfg.State.Backend = "memory"
	}
	if cfg.State.Backend != "memory" && cfg.State.Backend != "dynamodb" {
		return fmt.Errorf("unsupported state.backend %q (must be 'memory' or 'dynamodb')", cfg.State.Backend)
	}
	if cfg.State.Backend == "dynamodb" && cfg.State.Table == "" {
		return fmt.Errorf("state.table is required when state.backend is 'dynamodb'")
	}
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
