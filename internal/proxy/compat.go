package proxy

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Anthropic Messages (/v1/messages) -> Bedrock Converse translator
type anthropicRequest struct {
	Model         string          `json:"model"`
	System        json.RawMessage `json:"system,omitempty"`
	Messages      []anthropicMsg  `json:"messages"`
	Tools         []anthropicTool `json:"tools,omitempty"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	TopP          *float64        `json:"top_p,omitempty"`
	StopSequences []string        `json:"stop_sequences,omitempty"`
	Stream        bool            `json:"stream,omitempty"`
}

type anthropicMsg struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

func translateAnthropicToConverse(raw []byte) (modelID string, converseBody []byte, isStream bool, err error) {
	var req anthropicRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return "", nil, false, fmt.Errorf("invalid anthropic request: %w", err)
	}
	if req.Model == "" {
		return "", nil, false, fmt.Errorf("missing 'model' field")
	}
	out := make(map[string]any)

	// System can be a string or an array of {type:"text", text:"..."} blocks.
	if len(req.System) > 0 && string(req.System) != "null" {
		var sysStr string
		if json.Unmarshal(req.System, &sysStr) == nil {
			if sysStr != "" {
				out["system"] = []map[string]any{{"text": sysStr}}
			}
		} else {
			var blocks []map[string]any
			if json.Unmarshal(req.System, &blocks) == nil {
				var convSys []map[string]any
				for _, b := range blocks {
					if txt, ok := b["text"].(string); ok {
						convSys = append(convSys, map[string]any{"text": txt})
					}
				}
				if len(convSys) > 0 {
					out["system"] = convSys
				}
			}
		}
	}

	var convMsgs []map[string]any
	for _, m := range req.Messages {
		var textStr string
		if json.Unmarshal(m.Content, &textStr) == nil {
			convMsgs = append(convMsgs, map[string]any{
				"role":    m.Role,
				"content": []map[string]any{{"text": textStr}},
			})
			continue
		}
		var parts []map[string]any
		if json.Unmarshal(m.Content, &parts) != nil {
			continue
		}
		var cBlocks []map[string]any
		for _, p := range parts {
			switch p["type"] {
			case "text":
				if t, ok := p["text"].(string); ok {
					cBlocks = append(cBlocks, map[string]any{"text": t})
				}
			case "tool_use":
				inObj := p["input"]
				if inObj == nil {
					inObj = map[string]any{}
				}
				cBlocks = append(cBlocks, map[string]any{
					"toolUse": map[string]any{
						"toolUseId": p["id"],
						"name":      p["name"],
						"input":     inObj,
					},
				})
			case "tool_result":
				var trContent []map[string]any
				switch cv := p["content"].(type) {
				case string:
					trContent = []map[string]any{{"text": cv}}
				default:
					b, _ := json.Marshal(cv)
					trContent = []map[string]any{{"text": string(b)}}
				}
				status := "success"
				if isErr, ok := p["is_error"].(bool); ok && isErr {
					status = "error"
				}
				cBlocks = append(cBlocks, map[string]any{
					"toolResult": map[string]any{
						"toolUseId": p["tool_use_id"],
						"content":   trContent,
						"status":    status,
					},
				})
			}
		}
		if len(cBlocks) > 0 {
			convMsgs = append(convMsgs, map[string]any{
				"role":    m.Role,
				"content": cBlocks,
			})
		}
	}
	out["messages"] = convMsgs

	infCfg := make(map[string]any)
	if req.MaxTokens > 0 {
		infCfg["maxTokens"] = req.MaxTokens
	} else {
		infCfg["maxTokens"] = 4096
	}
	if req.Temperature != nil {
		infCfg["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		infCfg["topP"] = *req.TopP
	}
	if len(req.StopSequences) > 0 {
		infCfg["stopSequences"] = req.StopSequences
	}
	out["inferenceConfig"] = infCfg

	if len(req.Tools) > 0 {
		var tools []map[string]any
		for _, t := range req.Tools {
			var schema any
			_ = json.Unmarshal(t.InputSchema, &schema)
			if schema == nil {
				schema = map[string]any{"type": "object"}
			}
			tools = append(tools, map[string]any{
				"toolSpec": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"inputSchema": map[string]any{"json": schema},
				},
			})
		}
		out["toolConfig"] = map[string]any{"tools": tools}
	}

	b, err := json.Marshal(out)
	return req.Model, b, req.Stream, err
}

func translateConverseToAnthropic(modelID string, converseResp []byte) ([]byte, error) {
	var cr struct {
		Output struct {
			Message struct {
				Content []map[string]any `json:"content"`
			} `json:"message"`
		} `json:"output"`
		StopReason string `json:"stopReason"`
		Usage      struct {
			InputTokens           int64 `json:"inputTokens"`
			OutputTokens          int64 `json:"outputTokens"`
			CacheReadInputTokens  int64 `json:"cacheReadInputTokens"`
			CacheWriteInputTokens int64 `json:"cacheWriteInputTokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converseResp, &cr); err != nil {
		return nil, err
	}

	var content []map[string]any
	for _, blk := range cr.Output.Message.Content {
		if txt, ok := blk["text"].(string); ok {
			content = append(content, map[string]any{"type": "text", "text": txt})
		} else if tu, ok := blk["toolUse"].(map[string]any); ok {
			content = append(content, map[string]any{
				"type":  "tool_use",
				"id":    tu["toolUseId"],
				"name":  tu["name"],
				"input": tu["input"],
			})
		}
	}
	if content == nil {
		content = []map[string]any{}
	}

	stopReason := cr.StopReason
	if stopReason == "max_tokens" || stopReason == "end_turn" || stopReason == "tool_use" || stopReason == "stop_sequence" {
		// Direct match between Bedrock Converse and Anthropic Messages
	} else if stopReason == "" {
		stopReason = "end_turn"
	}

	resp := map[string]any{
		"id":            fmt.Sprintf("msg_bg_%d", time.Now().UnixNano()),
		"type":          "message",
		"role":          "assistant",
		"model":         modelID,
		"content":       content,
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage": map[string]any{
			"input_tokens":                cr.Usage.InputTokens,
			"output_tokens":               cr.Usage.OutputTokens,
			"cache_read_input_tokens":     cr.Usage.CacheReadInputTokens,
			"cache_creation_input_tokens": cr.Usage.CacheWriteInputTokens,
		},
	}
	return json.Marshal(resp)
}

// OpenAI Chat Completions (/v1/chat/completions) -> Bedrock Converse translator
type openAIRequest struct {
	Model       string      `json:"model"`
	Messages    []openAIMsg `json:"messages"`
	MaxTokens   int         `json:"max_tokens,omitempty"`
	MaxCompToks int         `json:"max_completion_tokens,omitempty"`
	Temperature *float64    `json:"temperature,omitempty"`
	Stream      bool        `json:"stream,omitempty"`
}

type openAIMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func translateOpenAIToConverse(raw []byte) (modelID string, converseBody []byte, isStream bool, err error) {
	var req openAIRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return "", nil, false, fmt.Errorf("invalid openai request: %w", err)
	}
	if req.Model == "" {
		return "", nil, false, fmt.Errorf("missing 'model' field")
	}
	var sysBlocks []map[string]any
	var convMsgs []map[string]any
	for _, m := range req.Messages {
		if m.Role == "system" || m.Role == "developer" {
			if strings.TrimSpace(m.Content) != "" {
				sysBlocks = append(sysBlocks, map[string]any{"text": m.Content})
			}
			continue
		}
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		convMsgs = append(convMsgs, map[string]any{
			"role":    role,
			"content": []map[string]any{{"text": m.Content}},
		})
	}
	out := map[string]any{
		"messages": convMsgs,
	}
	if len(sysBlocks) > 0 {
		out["system"] = sysBlocks
	}
	maxTok := req.MaxCompToks
	if maxTok <= 0 {
		maxTok = req.MaxTokens
	}
	if maxTok <= 0 {
		maxTok = 4096
	}
	infCfg := map[string]any{"maxTokens": maxTok}
	if req.Temperature != nil {
		infCfg["temperature"] = *req.Temperature
	}
	out["inferenceConfig"] = infCfg

	b, err := json.Marshal(out)
	return req.Model, b, req.Stream, err
}

func translateConverseToOpenAI(modelID string, converseResp []byte) ([]byte, error) {
	var cr struct {
		Output struct {
			Message struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		} `json:"output"`
		StopReason string `json:"stopReason"`
		Usage      struct {
			InputTokens  int64 `json:"inputTokens"`
			OutputTokens int64 `json:"outputTokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converseResp, &cr); err != nil {
		return nil, err
	}
	var text strings.Builder
	for _, c := range cr.Output.Message.Content {
		text.WriteString(c.Text)
	}
	finish := "stop"
	if cr.StopReason == "max_tokens" {
		finish = "length"
	}
	resp := map[string]any{
		"id":      fmt.Sprintf("chatcmpl-bg-%d", time.Now().UnixNano()),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   modelID,
		"choices": []map[string]any{
			{
				"index": 0,
				"message": map[string]any{
					"role":    "assistant",
					"content": text.String(),
				},
				"finish_reason": finish,
			},
		},
		"usage": map[string]any{
			"prompt_tokens":     cr.Usage.InputTokens,
			"completion_tokens": cr.Usage.OutputTokens,
			"total_tokens":      cr.Usage.InputTokens + cr.Usage.OutputTokens,
		},
	}
	return json.Marshal(resp)
}
