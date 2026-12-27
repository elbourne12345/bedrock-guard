package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestCLISubcommandsHealthcheckValidateAndCatalog(t *testing.T) {
	t.Run("runHealthcheck healthy and unhealthy probes", func(t *testing.T) {
		okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer okSrv.Close()

		if code := runHealthcheck([]string{"-url", okSrv.URL + "/healthz"}); code != 0 {
			t.Fatalf("expected exit 0 for healthy server, got %d", code)
		}

		badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer badSrv.Close()

		if code := runHealthcheck([]string{"-url", badSrv.URL + "/healthz"}); code != 1 {
			t.Fatalf("expected exit 1 for 503 server, got %d", code)
		}
	})

	t.Run("runValidate valid and invalid YAML configs", func(t *testing.T) {
		tmp := t.TempDir()
		validCfg := filepath.Join(tmp, "valid.yaml")
		err := os.WriteFile(validCfg, []byte(`
listen: "127.0.0.1:18080"
primary_region: "eu-west-2"
allow_unsigned_ingress: true
pricing_overrides:
  custom.model-v1:0:
    usd_per_million_input: "1.50"
    usd_per_million_output: "5.00"
`), 0o600)
		if err != nil {
			t.Fatalf("write valid config: %v", err)
		}
		if code := runValidate([]string{"-config", validCfg}); code != 0 {
			t.Fatalf("expected exit 0 for valid config, got %d", code)
		}

		invalidPricing := filepath.Join(tmp, "bad_pricing.yaml")
		_ = os.WriteFile(invalidPricing, []byte(`
allow_unsigned_ingress: true
pricing_overrides:
  custom.model-v1:0:
    usd_per_million_input: "not-a-dollar-amount"
    usd_per_million_output: "5.00"
`), 0o600)
		if code := runValidate([]string{"-config", invalidPricing}); code != 1 {
			t.Fatalf("expected exit 1 for invalid pricing override, got %d", code)
		}
	})

	t.Run("runCatalog table and json output", func(t *testing.T) {
		if code := runCatalog([]string{}); code != 0 {
			t.Fatalf("expected exit 0 for catalog table, got %d", code)
		}
		if code := runCatalog([]string{"-json"}); code != 0 {
			t.Fatalf("expected exit 0 for catalog -json, got %d", code)
		}
	})
}
