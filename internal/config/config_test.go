package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
)

func TestLoadExampleYAMLAndEnvOverrides(t *testing.T) {
	t.Setenv("BG_KEY_SUPPORT", "bgk_secret_support_123")
	examplePath := filepath.Join("..", "..", "examples", "config.yaml")

	cfg, err := config.Load(examplePath)
	if err != nil {
		t.Fatalf("Load(examples/config.yaml) failed: %v", err)
	}
	if len(cfg.ResidencyRings) != 1 {
		t.Fatalf("expected only uk_eu_strict ring from YAML without phantom default ring, got %d rings", len(cfg.ResidencyRings))
	}
	sc, ok := cfg.Scopes["team-support-agent"]
	if !ok {
		t.Fatalf("expected team-support-agent scope")
	}
	if sc.MatchToken != "bgk_secret_support_123" {
		t.Fatalf("expected MatchToken populated from BG_KEY_SUPPORT, got %q", sc.MatchToken)
	}

	// Test env overrides on default config (with BG_INGRESS_TOKEN when BG_ALLOW_UNSIGNED_INGRESS=false)
	t.Setenv("BG_FAILOVER_TARGETS", "eu-west-2,eu:eu-central-1,strip_prefix:us-east-1")
	t.Setenv("BG_BUDGET_HOURLY_USD", "12.50")
	t.Setenv("BG_UPSTREAM_MODE", "stub")
	t.Setenv("BG_ALLOW_UNSIGNED_INGRESS", "false")
	t.Setenv("BG_INGRESS_TOKEN", "bgk_env_root_token_999")

	envCfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load env config failed: %v", err)
	}
	if envCfg.UpstreamMode != "stub" || envCfg.AllowUnsignedIngress {
		t.Fatalf("unexpected upstream/auth flags: mode=%s unsigned=%v", envCfg.UpstreamMode, envCfg.AllowUnsignedIngress)
	}
	if envCfg.Scopes["default"].MatchToken != "bgk_env_root_token_999" {
		t.Fatalf("expected BG_INGRESS_TOKEN applied to default scope")
	}
	targets := envCfg.ResidencyRings["default"].Targets
	if len(targets) != 3 || targets[1].ModelRewrite != "prefix:eu" || targets[2].ModelRewrite != "strip_prefix" {
		t.Fatalf("unexpected parsed targets: %+v", targets)
	}
	if envCfg.Scopes["default"].HourlyUSD != 12.50 {
		t.Fatalf("expected 12.50 hourly USD, got %v", envCfg.Scopes["default"].HourlyUSD)
	}

	// Validation rejection on missing DynamoDB table
	t.Setenv("BG_STATE_BACKEND", "dynamodb")
	t.Setenv("BG_DYNAMODB_TABLE", "")
	if _, err := config.Load(""); err == nil {
		t.Fatalf("expected validation error when dynamodb table is missing")
	}
}

func TestStrictConfigValidationRejectsInvalidInputs(t *testing.T) {
	tmp := t.TempDir()
	writeYAML := func(name, body string) string {
		p := filepath.Join(tmp, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	invalidCases := []struct {
		name string
		yaml string
	}{
		{
			name: "unknown_misspelled_yaml_field",
			yaml: `
allow_unsigned_ingres: false
`,
		},
		{
			name: "strict_ingress_without_any_token",
			yaml: `
allow_unsigned_ingress: false
scopes:
  default:
    hourly_usd: 10.0
`,
		},
		{
			name: "unset_match_token_env",
			yaml: `
allow_unsigned_ingress: true
scopes:
  team-a:
    match_token_env: "BG_UNSET_NONEXISTENT_VAR_XYZ"
`,
		},
		{
			name: "duplicate_match_tokens_across_scopes",
			yaml: `
allow_unsigned_ingress: false
scopes:
  team-a:
    match_token: "dup-secret"
  team-b:
    match_token: "dup-secret"
`,
		},
		{
			name: "negative_budget_usd",
			yaml: `
scopes:
  default:
    hourly_usd: -1.50
`,
		},
		{
			name: "invalid_model_rewrite_rule",
			yaml: `
residency_rings:
  eu:
    targets:
      - region: "eu-west-2"
        model_rewrite: "prefx:eu"
`,
		},
		{
			name: "invalid_endpoint_url",
			yaml: `
residency_rings:
  eu:
    targets:
      - region: "eu-west-2"
        endpoint_url: "ftp://bad-host"
`,
		},
		{
			name: "invalid_listen_address",
			yaml: `
listen: "127.0.0.1:99999"
`,
		},
		{
			name: "negative_ring_timeout",
			yaml: `
residency_rings:
  eu:
    ttft_timeout: "-5s"
    targets:
      - region: "eu-west-2"
`,
		},
		{
			name: "invalid_pricing_override_inside_config_load",
			yaml: `
pricing_overrides:
  amazon.nova-pro-v1:0:
    usd_per_million_input: "-2.00"
    usd_per_million_output: "4.00"
`,
		},
	}

	for _, tc := range invalidCases {
		path := writeYAML(tc.name+".yaml", tc.yaml)
		if _, err := config.Load(path); err == nil {
			t.Fatalf("%s: expected config.Load to fail validation, but succeeded", tc.name)
		}
	}

	// Custom named ring and scope WITHOUT a "default" scope or "default" ring must succeed cleanly
	customValid := writeYAML("custom_only.yaml", `
listen: "127.0.0.1:18081"
primary_region: "eu-west-2"
allow_unsigned_ingress: false
residency_rings:
  prod_ring:
    targets:
      - region: "eu-west-2"
        model_rewrite: "prefix:eu"
scopes:
  prod_team:
    ring: "prod_ring"
    match_token: "bgk_prod_123"
    hourly_usd: 20.0
`)
	loaded, err := config.Load(customValid)
	if err != nil {
		t.Fatalf("expected custom_only.yaml to load cleanly without default scope/ring, got: %v", err)
	}
	if len(loaded.Scopes) != 1 || len(loaded.ResidencyRings) != 1 {
		t.Fatalf("expected exact 1 scope and 1 ring, got scopes=%d rings=%d", len(loaded.Scopes), len(loaded.ResidencyRings))
	}

	// Oversized YAML budgets exceeding int64 micro-USD range must be rejected before conversion
	for name, yamlDoc := range map[string]string{
		"yaml_daily_1e20":              "scopes:\n  default:\n    daily_usd: 1e20\n",
		"yaml_daily_next_micro":        "scopes:\n  default:\n    daily_usd: 9223372036854.775808\n",
		"yaml_daily_half_micro_past":   "scopes:\n  default:\n    daily_usd: 9223372036854.7758075\n",
		"yaml_hourly_past_int64":       "scopes:\n  default:\n    hourly_usd: 9223372036855\n",
		"yaml_session_past_int64":      "scopes:\n  default:\n    session_usd: 18446744073710\n",
		"yaml_daily_pos_inf":           "scopes:\n  default:\n    daily_usd: .inf\n",
	} {
		p := writeYAML(name+".yaml", yamlDoc)
		if _, err := config.Load(p); err == nil {
			t.Fatalf("%s: expected oversized YAML budget to be rejected", name)
		}
	}

	// Maximum representable float64 USD budget (<= MaxInt64 micros) must succeed and convert cleanly to positive int64 micros
	maxValidPath := writeYAML("max_valid.yaml", "scopes:\n  default:\n    daily_usd: 9223372036854.775390625\n")
	maxCfg, err := config.Load(maxValidPath)
	if err != nil {
		t.Fatalf("expected max valid YAML budget to load, got: %v", err)
	}
	if micros := catalog.USDToMicros(maxCfg.Scopes["default"].DailyUSD); micros != 9223372036854775391 {
		t.Fatalf("expected exact 9223372036854775391 micro-USD without overflow, got %d", micros)
	}

	// Oversized environment budgets exceeding int64 micro-USD range must also be rejected across all 3 env vars
	for _, envName := range []string{"BG_BUDGET_HOURLY_USD", "BG_BUDGET_DAILY_USD", "BG_BUDGET_SESSION_USD"} {
		for _, envVal := range []string{"1e20", "9223372036854.775808", "9223372036854.7758075", "18446744073709.551616"} {
			t.Run(envName+"_"+envVal, func(t *testing.T) {
				t.Setenv(envName, envVal)
				if _, err := config.Load(""); err == nil {
					t.Fatalf("expected %s=%q to be rejected", envName, envVal)
				}
			})
		}
	}

	// reservation_mode must reject unknown modes and accept "hard_ceiling"
	t.Run("reservation_mode_validation", func(t *testing.T) {
		t.Setenv("BG_RESERVATION_MODE", "bogus_mode")
		if _, err := config.Load(""); err == nil {
			t.Fatal("expected bogus BG_RESERVATION_MODE to fail")
		}
		t.Setenv("BG_RESERVATION_MODE", "hard_ceiling")
		hcCfg, err := config.Load("")
		if err != nil || hcCfg.Scopes["default"].ReservationMode != "hard_ceiling" {
			t.Fatalf("expected BG_RESERVATION_MODE=hard_ceiling to load, got err=%v mode=%q", err, hcCfg.Scopes["default"].ReservationMode)
		}
	})
}


func TestValidateRejectsPipeInScopeName(t *testing.T) {
	p := filepath.Join(t.TempDir(), "pipe_scope.yaml")
	if err := os.WriteFile(p, []byte("allow_unsigned_ingress: true\nscopes:\n  \"team|alpha\":\n    hourly_usd: 5.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(p); err == nil {
		t.Fatal("expected config.Load to reject '|' in scope name")
	}
}

func TestParseFailoverTargetsEndpointOverride(t *testing.T) {
	targets, err := config.ParseFailoverTargets("eu-west-2=https://vpce-123.bedrock-runtime.eu-west-2.vpce.amazonaws.com,eu:eu-central-1=http://10.55.1.10:19090")
	if err != nil {
		t.Fatalf("ParseFailoverTargets failed: %v", err)
	}
	if len(targets) != 2 {
		t.Fatalf("expected 2 targets, got %d", len(targets))
	}
	if targets[0].Region != "eu-west-2" || targets[0].ModelRewrite != "keep" || targets[0].EndpointURL != "https://vpce-123.bedrock-runtime.eu-west-2.vpce.amazonaws.com" {
		t.Fatalf("unexpected target[0]: %+v", targets[0])
	}
	if targets[1].Region != "eu-central-1" || targets[1].ModelRewrite != "prefix:eu" || targets[1].EndpointURL != "http://10.55.1.10:19090" {
		t.Fatalf("unexpected target[1]: %+v", targets[1])
	}
}

