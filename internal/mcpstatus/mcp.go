package mcpstatus

import (
	"encoding/json"
	"net/http"

	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

type LegacyUsageEntry struct {
	ModelID                 string   `json:"modelId"`
	Status                  string   `json:"status"`
	EOLDate                 string   `json:"eolDate,omitempty"`
	RecommendedReplacements []string `json:"recommendedReplacements,omitempty"`
	Requests                int64    `json:"requests"`
}

type Provider interface {
	BudgetSnapshot() []ledger.ScopeStatus
	HealthSnapshot() []router.TargetHealth
	LegacyUsageSnapshot() []LegacyUsageEntry
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Handler serves a Streamable HTTP MCP endpoint supporting both MCP 2025-11-25 (with initialize)
// and MCP 2026-07-28 (stateless direct tools/list & tools/call) for Amazon Bedrock AgentCore.
type Handler struct {
	provider Provider
}

func NewHandler(p Provider) *Handler {
	return &Handler{provider: p}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"name":            "bedrock-guard-mcp",
			"version":         "1.0.0",
			"protocolVersion": "2026-07-28",
			"status":          "ok",
		})
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req jsonRPCRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeRPCError(w, nil, -32700, "invalid JSON-RPC payload")
		return
	}

	// JSON-RPC notifications (no id) return 202 Accepted with empty body per Streamable HTTP spec.
	if len(req.ID) == 0 || string(req.ID) == "null" {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch req.Method {
	case "initialize":
		writeRPCResult(w, req.ID, map[string]any{
			"protocolVersion": "2025-11-25",
			"serverInfo": map[string]any{
				"name":    "bedrock-guard",
				"version": "1.0.0",
			},
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
		})
	case "ping":
		writeRPCResult(w, req.ID, map[string]any{})
	case "server/discover":
		writeRPCResult(w, req.ID, map[string]any{
			"protocolVersions": []string{"2026-07-28", "2025-11-25"},
			"serverInfo": map[string]any{
				"name":    "bedrock-guard",
				"version": "1.0.0",
			},
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
		})
	case "tools/list":
		writeRPCResult(w, req.ID, map[string]any{
			"tools": []map[string]any{
				{
					"name":        "get_budget_status",
					"description": "Returns real-time hourly and daily Amazon Bedrock USD spend, remaining budget limits, prompt-cache savings, and budget rejections per scope.",
					"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
				},
				{
					"name":        "get_region_health",
					"description": "Returns Bedrock regional circuit-breaker status, 429 throttle counts, and failover health across residency rings.",
					"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
				},
				{
					"name":        "list_legacy_model_usage",
					"description": "Lists observed invocations of deprecated, Legacy, or EOL Amazon Bedrock models with EOL dates and recommended replacements.",
					"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
				},
			},
		})
	case "tools/call":
		var call struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(req.Params, &call); err != nil {
			writeRPCError(w, req.ID, -32602, "invalid tools/call params")
			return
		}
		var payload any
		switch call.Name {
		case "get_budget_status":
			payload = h.provider.BudgetSnapshot()
		case "get_region_health":
			payload = h.provider.HealthSnapshot()
		case "list_legacy_model_usage":
			payload = h.provider.LegacyUsageSnapshot()
		default:
			writeRPCError(w, req.ID, -32601, "unknown tool: "+call.Name)
			return
		}
		textJSON, _ := json.MarshalIndent(payload, "", "  ")
		writeRPCResult(w, req.ID, map[string]any{
			"content": []map[string]any{
				{"type": "text", "text": string(textJSON)},
			},
			"isError": false,
		})
	default:
		writeRPCError(w, req.ID, -32601, "method not found: "+req.Method)
	}
}

func writeRPCResult(w http.ResponseWriter, id json.RawMessage, result any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func writeRPCError(w http.ResponseWriter, id json.RawMessage, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	})
}
