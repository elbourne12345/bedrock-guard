package cacheinject

import (
	"bytes"
	"encoding/json"
)

const maxBedrockCachePoints = 4

var defaultCachePointBlock = json.RawMessage(`{"cachePoint":{"type":"default"}}`)

// supportsToolConfigCachePoint returns whether targetModelID supports Bedrock cachePoint blocks inside toolConfig.tools[].
// Anthropic Claude supports cachePoint in system, messages, and toolConfig.tools; Amazon Nova models only support
// cachePoint in system and messages (and reject toolConfig.tools cachePoint with HTTP 400 Malformed input request).
func supportsToolConfigCachePoint(modelID string) bool {
	if modelID == "" {
		return true
	}
	for i := 0; i+len("amazon.nova") <= len(modelID); i++ {
		seg := modelID[i : i+len("amazon.nova")]
		if bytes.EqualFold([]byte(seg), []byte("amazon.nova")) {
			return false
		}
	}
	return true
}

// MaybeInject inspects a Converse / ConverseStream JSON body and safely injects Bedrock cachePoint
// blocks after large static system prompts and toolConfig.tools lists.
func MaybeInject(rawBody []byte, supportsCaching bool, minChars int) ([]byte, int) {
	return MaybeInjectForModel("", rawBody, supportsCaching, minChars)
}

// MaybeInjectForModel inspects a Converse / ConverseStream JSON body for a specific targetModelID and safely
// injects Bedrock cachePoint blocks after large static system prompts (and toolConfig.tools lists for models
// whose schema permits tool-level cachePoints, such as Anthropic Claude) when:
//   - supportsCaching is true and minChars > 0
//   - total cachePoint blocks across system, toolConfig.tools, and messages remain <= 4
//
// It preserves all unknown top-level and nested JSON fields losslessly.
func MaybeInjectForModel(targetModelID string, rawBody []byte, supportsCaching bool, minChars int) ([]byte, int) {
	if !supportsCaching || minChars <= 0 || len(rawBody) < minChars {
		return rawBody, 0
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &top); err != nil {
		return rawBody, 0
	}

	existing := countTotalCachePoints(top)
	if existing >= maxBedrockCachePoints {
		return rawBody, 0
	}

	injected := 0

	// 1. Check system[] blocks
	if sysRaw, ok := top["system"]; ok && len(sysRaw) >= minChars && existing+injected < maxBedrockCachePoints {
		var sysBlocks []json.RawMessage
		if json.Unmarshal(sysRaw, &sysBlocks) == nil && len(sysBlocks) > 0 && !hasCachePointKey(sysBlocks[len(sysBlocks)-1]) {
			if countTextChars(sysBlocks) >= minChars {
				sysBlocks = append(sysBlocks, defaultCachePointBlock)
				if updated, err := json.Marshal(sysBlocks); err == nil {
					top["system"] = updated
					injected++
				}
			}
		}
	}

	// 2. Check toolConfig.tools[] blocks (only for models supporting toolConfig cachePoint)
	if supportsToolConfigCachePoint(targetModelID) {
		if tcRaw, ok := top["toolConfig"]; ok && len(tcRaw) >= minChars && existing+injected < maxBedrockCachePoints {
			var tcMap map[string]json.RawMessage
			if json.Unmarshal(tcRaw, &tcMap) == nil {
				if toolsRaw, hasTools := tcMap["tools"]; hasTools && len(toolsRaw) >= minChars {
					var tools []json.RawMessage
					if json.Unmarshal(toolsRaw, &tools) == nil && len(tools) > 0 && !hasCachePointKey(tools[len(tools)-1]) {
						tools = append(tools, defaultCachePointBlock)
						if updatedTools, err := json.Marshal(tools); err == nil {
							tcMap["tools"] = updatedTools
							if updatedTC, err := json.Marshal(tcMap); err == nil {
								top["toolConfig"] = updatedTC
								injected++
							}
						}
					}
				}
			}
		}
	}

	if injected == 0 {
		return rawBody, 0
	}
	out, err := json.Marshal(top)
	if err != nil {
		return rawBody, 0
	}
	return out, injected
}

func countTotalCachePoints(top map[string]json.RawMessage) int {
	total := 0
	if sysRaw, ok := top["system"]; ok {
		var blocks []json.RawMessage
		if json.Unmarshal(sysRaw, &blocks) == nil {
			for _, b := range blocks {
				if hasCachePointKey(b) {
					total++
				}
			}
		}
	}
	if tcRaw, ok := top["toolConfig"]; ok {
		var tcMap map[string]json.RawMessage
		if json.Unmarshal(tcRaw, &tcMap) == nil {
			var tools []json.RawMessage
			if json.Unmarshal(tcMap["tools"], &tools) == nil {
				for _, t := range tools {
					if hasCachePointKey(t) {
						total++
					}
				}
			}
		}
	}
	if msgsRaw, ok := top["messages"]; ok {
		var msgs []struct {
			Content []json.RawMessage `json:"content"`
		}
		if json.Unmarshal(msgsRaw, &msgs) == nil {
			for _, m := range msgs {
				for _, b := range m.Content {
					if hasCachePointKey(b) {
						total++
					}
				}
			}
		}
	}
	return total
}

func hasCachePointKey(block json.RawMessage) bool {
	if !bytes.Contains(block, []byte(`"cachePoint"`)) {
		return false
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(block, &m) != nil {
		return false
	}
	_, ok := m["cachePoint"]
	return ok
}

func countTextChars(blocks []json.RawMessage) int {
	chars := 0
	for _, b := range blocks {
		var probe struct {
			Text *string `json:"text"`
		}
		if json.Unmarshal(b, &probe) == nil && probe.Text != nil {
			chars += len(*probe.Text)
		}
	}
	return chars
}
