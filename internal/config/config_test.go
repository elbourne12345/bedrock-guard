package config_test

import (
	"path/filepath"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/config"
)

func TestLoadExampleYAMLAndEnvOverrides(t *testing.T) {
	t.Setenv("BG_KEY_SUPPORT", "bgk_secret_support_123")
	examplePath := filepath.Join("..", "..", "examples", "config.yaml")

	cfg, err := config.Load(examplePath)
	if err != nil {
		t.Fatalf("Load(examples/config.yaml) failed: %v", err)
	}
	sc, ok := cfg.Scopes["team-support-agent"]
	if !ok {
		t.Fatalf("expected team-support-agent scope")
	}
	if sc.MatchToken != "bgk_secret_support_123" {
		t.Fatalf("expected MatchToken populated from BG_KEY_SUPPORT, got %q", sc.MatchToken)
	}

	// Test env overrides on default config
	t.Setenv("BG_FAILOVER_TARGETS", "eu-west-2,eu:eu-central-1,strip_prefix:us-east-1")
	t.Setenv("BG_BUDGET_HOURLY_USD", "12.50")
	t.Setenv("BG_UPSTREAM_MODE", "stub")
	t.Setenv("BG_ALLOW_UNSIGNED_INGRESS", "false")

	envCfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load env config failed: %v", err)
	}
	if envCfg.UpstreamMode != "stub" || envCfg.AllowUnsignedIngress {
		t.Fatalf("unexpected upstream/auth flags: mode=%s unsigned=%v", envCfg.UpstreamMode, envCfg.AllowUnsignedIngress)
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
