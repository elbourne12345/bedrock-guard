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
	ToolChoice    json.RawMessage `json:"tool_choice,omitempty"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	TopP          *float64        `json:"top_p,omitempty"`
	StopSequences []string        `json:"stop_sequences,omitempty"`
	Thinking      json.RawMessage `json:"thinking,omitempty"`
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

	// System can be a string or an array of {type:"text", text:"..."} blocks (including cache_control).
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
						if b["cache_control"] != nil {
							convSys = append(convSys, map[string]any{"cachePoint": map[string]any{"type": "default"}})
						}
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
				case []any:
					for _, item := range cv {
						if im, ok := item.(map[string]any); ok {
							if txt, ok := im["text"].(string); ok {
								trContent = append(trContent, map[string]any{"text": txt})
								continue
							}
						}
						b, _ := json.Marshal(item)
						trContent = append(trContent, map[string]any{"text": string(b)})
					}
					if len(trContent) == 0 {
						trContent = []map[string]any{{"text": ""}}
					}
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
			if p["cache_control"] != nil {
				cBlocks = append(cBlocks, map[string]any{"cachePoint": map[string]any{"type": "default"}})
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

	if len(req.Thinking) > 0 && string(req.Thinking) != "null" {
		var th any
		if json.Unmarshal(req.Thinking, &th) == nil {
			out["additionalModelRequestFields"] = map[string]any{"thinking": th}
		}
	}

	if len(req.Tools) > 0 {
		tcChoice, disableTools := parseAnthropicToolChoice(req.ToolChoice)
		if !disableTools {
			var tools []map[string]any
			for _, t := range req.Tools {
				if t.Name == "" {
					continue
				}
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
			if len(tools) > 0 {
				tCfg := map[string]any{"tools": tools}
				if tcChoice != nil {
					tCfg["toolChoice"] = tcChoice
				}
				out["toolConfig"] = tCfg
			}
		}
	}

	ensureHistoricalToolConfig(out, convMsgs)
	b, err := json.Marshal(out)
	return req.Model, b, req.Stream, err
}

func parseAnthropicToolChoice(raw json.RawMessage) (choice map[string]any, disableTools bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, false
	}
	var obj struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return nil, false
	}
	switch obj.Type {
	case "none":
		return nil, true
	case "auto":
		return map[string]any{"auto": map[string]any{}}, false
	case "any":
		return map[string]any{"any": map[string]any{}}, false
	case "tool":
		if obj.Name != "" {
			return map[string]any{"tool": map[string]any{"name": obj.Name}}, false
		}
	}
	return nil, false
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
	if stopReason == "" {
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

// OpenAI Chat Completions (/v1/chat/completions) -> Bedrock Converse translator (with tool_calls support)
type openAIRequest struct {
	Model       string          `json:"model"`
	Messages    []openAIMsg     `json:"messages"`
	Tools       []openAITool    `json:"tools,omitempty"`
	ToolChoice  json.RawMessage `json:"tool_choice,omitempty"`
	MaxTokens   int             `json:"max_tokens,omitempty"`
	MaxCompToks int             `json:"max_completion_tokens,omitempty"`
	Temperature *float64        `json:"temperature,omitempty"`
	TopP        *float64        `json:"top_p,omitempty"`
	Stream      bool            `json:"stream,omitempty"`
}

type openAIMsg struct {
	Role       string           `json:"role"`
	Content    json.RawMessage  `json:"content,omitempty"`
	ToolCalls  []openAIToolCall `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
}

type openAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type openAITool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

func extractOpenAIText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) == nil {
		var sb strings.Builder
		for _, p := range parts {
			if p.Type == "text" || p.Text != "" {
				sb.WriteString(p.Text)
			}
		}
		return sb.String()
	}
	return ""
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
		text := extractOpenAIText(m.Content)
		if m.Role == "system" || m.Role == "developer" {
			if strings.TrimSpace(text) != "" {
				sysBlocks = append(sysBlocks, map[string]any{"text": text})
			}
			continue
		}
		if m.Role == "tool" {
			trBlock := map[string]any{
				"toolResult": map[string]any{
					"toolUseId": m.ToolCallID,
					"content":   []map[string]any{{"text": text}},
					"status":    "success",
				},
			}
			// Coalesce consecutive tool results into a single user message per Bedrock Converse rules.
			if len(convMsgs) > 0 && convMsgs[len(convMsgs)-1]["role"] == "user" {
				prevBlocks, _ := convMsgs[len(convMsgs)-1]["content"].([]map[string]any)
				if len(prevBlocks) > 0 && prevBlocks[0]["toolResult"] != nil {
					convMsgs[len(convMsgs)-1]["content"] = append(prevBlocks, trBlock)
					continue
				}
			}
			convMsgs = append(convMsgs, map[string]any{
				"role":    "user",
				"content": []map[string]any{trBlock},
			})
			continue
		}

		role := "user"
		if m.Role == "assistant" {
			role = "assistant"
		}
		var blocks []map[string]any
		if text != "" {
			blocks = append(blocks, map[string]any{"text": text})
		}
		for _, tc := range m.ToolCalls {
			var parsedArgs any = map[string]any{}
			if tc.Function.Arguments != "" {
				_ = json.Unmarshal([]byte(tc.Function.Arguments), &parsedArgs)
			}
			blocks = append(blocks, map[string]any{
				"toolUse": map[string]any{
					"toolUseId": tc.ID,
					"name":      tc.Function.Name,
					"input":     parsedArgs,
				},
			})
		}
		if len(blocks) > 0 {
			convMsgs = append(convMsgs, map[string]any{
				"role":    role,
				"content": blocks,
			})
		}
	}

	out := map[string]any{"messages": convMsgs}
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
	if req.TopP != nil {
		infCfg["topP"] = *req.TopP
	}
	out["inferenceConfig"] = infCfg

	if len(req.Tools) > 0 {
		tcChoice, disableTools := parseOpenAIToolChoice(req.ToolChoice)
		if !disableTools {
			var tools []map[string]any
			for _, t := range req.Tools {
				if t.Function.Name == "" {
					continue
				}
				var schema any
				_ = json.Unmarshal(t.Function.Parameters, &schema)
				if schema == nil {
					schema = map[string]any{"type": "object"}
				}
				tools = append(tools, map[string]any{
					"toolSpec": map[string]any{
						"name":        t.Function.Name,
						"description": t.Function.Description,
						"inputSchema": map[string]any{"json": schema},
					},
				})
			}
			if len(tools) > 0 {
				tCfg := map[string]any{"tools": tools}
				if tcChoice != nil {
					tCfg["toolChoice"] = tcChoice
				}
				out["toolConfig"] = tCfg
			}
		}
	}

	ensureHistoricalToolConfig(out, convMsgs)
	b, err := json.Marshal(out)
	return req.Model, b, req.Stream, err
}

// ensureHistoricalToolConfig synthesizes minimal toolSpec stubs whenever a multi-turn OpenAI or Anthropic
// conversation contains past toolUse blocks but the caller omitted tools[] on the follow-up summarization turn.
// Without this, Bedrock Converse rejects the turn with HTTP 400 ("The toolConfig field must be defined").
func ensureHistoricalToolConfig(out map[string]any, convMsgs []map[string]any) {
	if out["toolConfig"] != nil {
		return
	}
	seen := make(map[string]bool)
	var stubs []map[string]any
	for _, msg := range convMsgs {
		blocks, _ := msg["content"].([]map[string]any)
		for _, blk := range blocks {
			tu, ok := blk["toolUse"].(map[string]any)
			if !ok {
				continue
			}
			name, _ := tu["name"].(string)
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			stubs = append(stubs, map[string]any{
				"toolSpec": map[string]any{
					"name":        name,
					"description": "Historical conversation tool",
					"inputSchema": map[string]any{"json": map[string]any{"type": "object"}},
				},
			})
		}
	}
	if len(stubs) > 0 {
		out["toolConfig"] = map[string]any{"tools": stubs}
	}
}

func parseOpenAIToolChoice(raw json.RawMessage) (choice map[string]any, disableTools bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, false
	}
	var strVal string
	if json.Unmarshal(raw, &strVal) == nil {
		switch strVal {
		case "none":
			return nil, true
		case "auto":
			return map[string]any{"auto": map[string]any{}}, false
		case "required":
			return map[string]any{"any": map[string]any{}}, false
		}
		return nil, false
	}
	var obj struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &obj) == nil && obj.Type == "function" && obj.Function.Name != "" {
		return map[string]any{"tool": map[string]any{"name": obj.Function.Name}}, false
	}
	return nil, false
}

func translateConverseToOpenAI(modelID string, converseResp []byte) ([]byte, error) {
	var cr struct {
		Output struct {
			Message struct {
				Content []map[string]any `json:"content"`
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
	var toolCalls []map[string]any
	for _, c := range cr.Output.Message.Content {
		if txt, ok := c["text"].(string); ok {
			text.WriteString(txt)
		} else if tu, ok := c["toolUse"].(map[string]any); ok {
			argsBytes, _ := json.Marshal(tu["input"])
			toolCalls = append(toolCalls, map[string]any{
				"id":   tu["toolUseId"],
				"type": "function",
				"function": map[string]any{
					"name":      tu["name"],
					"arguments": string(argsBytes),
				},
			})
		}
	}
	finish := "stop"
	switch cr.StopReason {
	case "max_tokens":
		finish = "length"
	case "tool_use":
		finish = "tool_calls"
	}
	msgObj := map[string]any{
		"role": "assistant",
	}
	if len(toolCalls) > 0 {
		if text.Len() > 0 {
			msgObj["content"] = text.String()
		} else {
			msgObj["content"] = nil
		}
		msgObj["tool_calls"] = toolCalls
	} else {
		msgObj["content"] = text.String()
	}

	resp := map[string]any{
		"id":      fmt.Sprintf("chatcmpl-bg-%d", time.Now().UnixNano()),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   modelID,
		"choices": []map[string]any{
			{
				"index":         0,
				"message":       msgObj,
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
