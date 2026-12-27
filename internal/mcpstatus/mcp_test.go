package mcpstatus

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

type stubProvider struct{}

func (stubProvider) BudgetSnapshot() []ledger.ScopeStatus {
	return []ledger.ScopeStatus{
		{
			Scope:          "team-a",
			HourlySpentUSD: 1.25,
			HourlyLimitUSD: 10.0,
			TotalSpentUSD:  4.50,
		},
	}
}

func (stubProvider) HealthSnapshot() []router.TargetHealth {
	return []router.TargetHealth{
		{
			Ring:              "eu",
			Region:            "eu-west-2",
			ModelRewrite:      "prefix:eu",
			CircuitOpen:       false,
			TotalRequests:     42,
			TotalThrottled429: 2,
		},
	}
}

func (stubProvider) LegacyUsageSnapshot() []LegacyUsageEntry {
	return []LegacyUsageEntry{
		{
			ModelID:                 "anthropic.claude-3-5-sonnet-20241022-v2:0",
			Status:                  "legacy",
			EOLDate:                 "2026-03-01",
			RecommendedReplacements: []string{"anthropic.claude-sonnet-4-5-20250929-v1:0"},
			Requests:                7,
		},
	}
}

func TestMCPHandlerProtocolCoverage(t *testing.T) {
	h := NewHandler(stubProvider{})

	t.Run("GET discovery health", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/mcp", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), `"protocolVersion":"2026-07-28"`) {
			t.Fatalf("unexpected GET body: %s", rec.Body.String())
		}
	})

	t.Run("PUT rejected with 405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/mcp", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405, got %d", rec.Code)
		}
	})

	t.Run("Malformed JSON returns -32700", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{bad json"))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var resp jsonRPCResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode error: %v", err)
		}
		if resp.Error == nil || resp.Error.Code != -32700 {
			t.Fatalf("expected -32700 parse error, got %+v", resp.Error)
		}
	})

	t.Run("Notifications return 202 Accepted with empty body", func(t *testing.T) {
		for _, body := range []string{
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			`{"jsonrpc":"2.0","id":null,"method":"notifications/initialized"}`,
		} {
			req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("expected 202 for %s, got %d", body, rec.Code)
			}
			if rec.Body.Len() != 0 {
				t.Fatalf("expected empty body for notification, got %q", rec.Body.String())
			}
		}
	})

	t.Run("initialize, ping, and server/discover", func(t *testing.T) {
		cases := []struct {
			method string
			want   string
		}{
			{"initialize", `"protocolVersion":"2025-11-25"`},
			{"ping", `"result":{}`},
			{"server/discover", `"2026-07-28"`},
		}
		for _, tc := range cases {
			payload, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  tc.method,
			})
			req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(payload))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("method %s failed: status=%d body=%s", tc.method, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("tools/list and tools/call for all three operational tools", func(t *testing.T) {
		listReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":"list-1","method":"tools/list"}`))
		listRec := httptest.NewRecorder()
		h.ServeHTTP(listRec, listReq)
		for _, toolName := range []string{"get_budget_status", "get_region_health", "list_legacy_model_usage"} {
			if !strings.Contains(listRec.Body.String(), toolName) {
				t.Fatalf("tools/list missing %s: %s", toolName, listRec.Body.String())
			}
		}

		toolExpectations := map[string]string{
			"get_budget_status":       `"team-a"`,
			"get_region_health":       `"eu-west-2"`,
			"list_legacy_model_usage": `"2026-03-01"`,
		}
		for toolName, wantSubstr := range toolExpectations {
			body, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      42,
				"method":  "tools/call",
				"params":  map[string]any{"name": toolName},
			})
			req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			var parsed struct {
				Result struct {
					Content []struct {
						Text string `json:"text"`
					} `json:"content"`
					IsError bool `json:"isError"`
				} `json:"result"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
				t.Fatalf("unmarshal %s: %v", toolName, err)
			}
			if parsed.Result.IsError || len(parsed.Result.Content) != 1 || !strings.Contains(parsed.Result.Content[0].Text, wantSubstr) {
				t.Fatalf("unexpected tools/call %s output: %s", toolName, rec.Body.String())
			}
		}
	})

	t.Run("Error codes for invalid params, unknown tool, and unknown method", func(t *testing.T) {
		badParams := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":"not-an-object"}`))
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, badParams)
		if !strings.Contains(rec1.Body.String(), `"-32602"`) && !strings.Contains(rec1.Body.String(), `-32602`) {
			t.Fatalf("expected -32602, got %s", rec1.Body.String())
		}

		unknownTool := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drop_database"}}`))
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, unknownTool)
		if !strings.Contains(rec2.Body.String(), `-32601`) {
			t.Fatalf("expected -32601 for unknown tool, got %s", rec2.Body.String())
		}

		unknownMethod := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":4,"method":"resources/subscribe"}`))
		rec3 := httptest.NewRecorder()
		h.ServeHTTP(rec3, unknownMethod)
		if !strings.Contains(rec3.Body.String(), `-32601`) {
			t.Fatalf("expected -32601 for unknown method, got %s", rec3.Body.String())
		}
	})
}
