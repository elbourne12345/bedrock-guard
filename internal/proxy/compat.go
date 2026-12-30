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
	var convSys []map[string]any
	if len(req.System) > 0 && string(req.System) != "null" {
		var sysStr string
		if json.Unmarshal(req.System, &sysStr) == nil {
			if sysStr != "" {
				convSys = append(convSys, map[string]any{"text": sysStr})
			}
		} else {
			var blocks []map[string]any
			if json.Unmarshal(req.System, &blocks) == nil {
				for _, b := range blocks {
					if txt, ok := b["text"].(string); ok {
						convSys = append(convSys, map[string]any{"text": txt})
						if b["cache_control"] != nil {
							convSys = append(convSys, map[string]any{"cachePoint": map[string]any{"type": "default"}})
						}
					}
				}
			}
		}
	}

	var convMsgs []map[string]any
	appendCoalescedMsg := func(role string, blocks []map[string]any) {
		if len(blocks) == 0 {
			return
		}
		if len(convMsgs) > 0 && convMsgs[len(convMsgs)-1]["role"] == role {
			prev, _ := convMsgs[len(convMsgs)-1]["content"].([]map[string]any)
			convMsgs[len(convMsgs)-1]["content"] = append(prev, blocks...)
			return
		}
		convMsgs = append(convMsgs, map[string]any{
			"role":    role,
			"content": blocks,
		})
	}

	for _, m := range req.Messages {
		isInlineSystem := m.Role == "system" || m.Role == "developer"
		var textStr string
		if json.Unmarshal(m.Content, &textStr) == nil {
			if isInlineSystem {
				if strings.TrimSpace(textStr) != "" {
					convSys = append(convSys, map[string]any{"text": textStr})
				}
			} else if textStr != "" {
				normRole := "user"
				if m.Role == "assistant" {
					normRole = "assistant"
				}
				appendCoalescedMsg(normRole, []map[string]any{{"text": textStr}})
			}
			continue
		}
		var parts []map[string]any
		if json.Unmarshal(m.Content, &parts) != nil {
			continue
		}
		if isInlineSystem {
			for _, p := range parts {
				if t, ok := p["text"].(string); ok && strings.TrimSpace(t) != "" {
					convSys = append(convSys, map[string]any{"text": t})
					if p["cache_control"] != nil {
						convSys = append(convSys, map[string]any{"cachePoint": map[string]any{"type": "default"}})
					}
				}
			}
			continue
		}
		var cBlocks []map[string]any
		isNovaModel := strings.Contains(strings.ToLower(req.Model), "amazon.nova")
		for _, p := range parts {
			addedKind := ""
			switch p["type"] {
			case "text":
				if t, ok := p["text"].(string); ok && t != "" {
					cBlocks = append(cBlocks, map[string]any{"text": t})
					addedKind = "text"
				}
			case "image":
				imgBlk, imgErr := translateAnthropicImagePart(p)
				if imgErr != nil {
					return "", nil, false, imgErr
				}
				cBlocks = append(cBlocks, imgBlk)
				addedKind = "image"
			case "document":
				docBlk, docErr := translateAnthropicDocumentPart(p)
				if docErr != nil {
					return "", nil, false, docErr
				}
				cBlocks = append(cBlocks, docBlk)
				addedKind = "document"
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
				addedKind = "toolUse"
			case "tool_result":
				var trContent []map[string]any
				switch cv := p["content"].(type) {
				case string:
					if cv != "" {
						trContent = []map[string]any{{"text": cv}}
					} else {
						trContent = []map[string]any{{"text": "(empty)"}}
					}
				case []any:
					for _, item := range cv {
						if im, ok := item.(map[string]any); ok {
							if txt, ok := im["text"].(string); ok {
								if txt != "" {
									trContent = append(trContent, map[string]any{"text": txt})
								}
								continue
							}
							if im["type"] == "image" {
								if imgBlk, imgErr := translateAnthropicImagePart(im); imgErr == nil {
									trContent = append(trContent, imgBlk)
									continue
								}
							}
						}
						b, _ := json.Marshal(item)
						if len(b) > 0 {
							trContent = append(trContent, map[string]any{"text": string(b)})
						}
					}
					if len(trContent) == 0 {
						trContent = []map[string]any{{"text": "(empty)"}}
					}
				default:
					b, _ := json.Marshal(cv)
					txt := string(b)
					if txt == "" || txt == "null" {
						txt = "(empty)"
					}
					trContent = []map[string]any{{"text": txt}}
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
				addedKind = "toolResult"
			}
			if p["cache_control"] != nil && addedKind != "" {
				// Bedrock never allows an orphaned cachePoint at content[0], and Amazon Nova rejects cachePoint after toolUse/toolResult.
				if !isNovaModel || addedKind == "text" {
					cBlocks = append(cBlocks, map[string]any{"cachePoint": map[string]any{"type": "default"}})
				}
			}
		}
		normRole := "user"
		if m.Role == "assistant" {
			normRole = "assistant"
		}
		appendCoalescedMsg(normRole, cBlocks)
	}
	if len(convSys) > 0 {
		out["system"] = convSys
	}
	out["messages"] = convMsgs

	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 4096
	}
	lowerModel := strings.ToLower(req.Model)
	if strings.Contains(lowerModel, "amazon.nova-2-") && maxTok > 10000 {
		maxTok = 10000
	} else if strings.Contains(lowerModel, "amazon.nova-") && maxTok > 5000 {
		maxTok = 5000
	}
	infCfg := map[string]any{"maxTokens": maxTok}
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

	if len(req.Thinking) > 0 && string(req.Thinking) != "null" && strings.Contains(lowerModel, "claude") {
		var thMap map[string]any
		if json.Unmarshal(req.Thinking, &thMap) == nil {
			tType, _ := thMap["type"].(string)
			if tType != "" && tType != "disabled" {
				out["additionalModelRequestFields"] = map[string]any{"thinking": thMap}
			}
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

func normalizeBedrockImageFormat(mediaType string) (string, error) {
	mt := strings.ToLower(strings.TrimSpace(mediaType))
	mt = strings.TrimPrefix(mt, "image/")
	switch mt {
	case "png":
		return "png", nil
	case "jpeg", "jpg":
		return "jpeg", nil
	case "gif":
		return "gif", nil
	case "webp":
		return "webp", nil
	default:
		return "", fmt.Errorf("unsupported image media_type %q (supported: png, jpeg, gif, webp)", mediaType)
	}
}

func translateAnthropicImagePart(part map[string]any) (map[string]any, error) {
	src, ok := part["source"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("anthropic image block missing 'source' object")
	}
	srcType, _ := src["type"].(string)
	if srcType != "base64" {
		return nil, fmt.Errorf("unsupported anthropic image source type %q (only 'base64' is supported)", srcType)
	}
	mt, _ := src["media_type"].(string)
	fmtName, err := normalizeBedrockImageFormat(mt)
	if err != nil {
		return nil, err
	}
	dataStr, _ := src["data"].(string)
	dataStr = strings.TrimSpace(dataStr)
	if dataStr == "" {
		return nil, fmt.Errorf("anthropic image block has empty base64 'data'")
	}
	return map[string]any{
		"image": map[string]any{
			"format": fmtName,
			"source": map[string]any{
				"bytes": dataStr,
			},
		},
	}, nil
}

func translateAnthropicDocumentPart(part map[string]any) (map[string]any, error) {
	src, ok := part["source"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("anthropic document block missing 'source' object")
	}
	srcType, _ := src["type"].(string)
	if srcType != "base64" {
		return nil, fmt.Errorf("unsupported anthropic document source type %q (only 'base64' is supported)", srcType)
	}
	mt := strings.ToLower(strings.TrimSpace(fmt.Sprint(src["media_type"])))
	docFmt := "pdf"
	switch mt {
	case "application/pdf", "pdf":
		docFmt = "pdf"
	case "text/plain", "txt":
		docFmt = "txt"
	case "text/csv", "csv":
		docFmt = "csv"
	case "text/markdown", "md":
		docFmt = "md"
	case "text/html", "html":
		docFmt = "html"
	default:
		return nil, fmt.Errorf("unsupported document media_type %q", mt)
	}
	dataStr := strings.TrimSpace(fmt.Sprint(src["data"]))
	if dataStr == "" || dataStr == "<nil>" {
		return nil, fmt.Errorf("anthropic document block has empty base64 'data'")
	}
	name, _ := part["title"].(string)
	if strings.TrimSpace(name) == "" {
		name = "document"
	}
	return map[string]any{
		"document": map[string]any{
			"format": docFmt,
			"name":   name,
			"source": map[string]any{
				"bytes": dataStr,
			},
		},
	}, nil
}

func extractOpenAIContentBlocks(raw json.RawMessage) (plainText string, blocks []map[string]any, err error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if s != "" {
			return s, []map[string]any{{"text": s}}, nil
		}
		return "", nil, nil
	}
	var parts []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL *struct {
			URL string `json:"url"`
		} `json:"image_url"`
	}
	if json.Unmarshal(raw, &parts) == nil {
		var sb strings.Builder
		for _, p := range parts {
			switch p.Type {
			case "image_url":
				if p.ImageURL == nil || strings.TrimSpace(p.ImageURL.URL) == "" {
					return "", nil, fmt.Errorf("openai image_url block missing url")
				}
				u := strings.TrimSpace(p.ImageURL.URL)
				if !strings.HasPrefix(u, "data:") {
					return "", nil, fmt.Errorf("openai image_url must use a base64 data: URI (external HTTP image fetches are disabled inside VPC)")
				}
				metaAndData := strings.TrimPrefix(u, "data:")
				semiIdx := strings.Index(metaAndData, ";base64,")
				if semiIdx <= 0 {
					return "", nil, fmt.Errorf("openai image_url data URI must include ';base64,'")
				}
				fmtName, fErr := normalizeBedrockImageFormat(metaAndData[:semiIdx])
				if fErr != nil {
					return "", nil, fErr
				}
				b64 := strings.TrimSpace(metaAndData[semiIdx+len(";base64,"):])
				if b64 == "" {
					return "", nil, fmt.Errorf("openai image_url data URI has empty base64 payload")
				}
				blocks = append(blocks, map[string]any{
					"image": map[string]any{
						"format": fmtName,
						"source": map[string]any{
							"bytes": b64,
						},
					},
				})
			default:
				if p.Type == "text" || p.Text != "" {
					sb.WriteString(p.Text)
					if p.Text != "" {
						blocks = append(blocks, map[string]any{"text": p.Text})
					}
				}
			}
		}
		return sb.String(), blocks, nil
	}
	return "", nil, nil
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
		text, contentBlocks, cErr := extractOpenAIContentBlocks(m.Content)
		if cErr != nil {
			return "", nil, false, cErr
		}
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
		if len(contentBlocks) > 0 {
			blocks = append(blocks, contentBlocks...)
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
