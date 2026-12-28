package eventstream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	awseventstream "github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
)

// StreamToAnthropicSSE decodes binary AWS ConverseStream frames from src and writes real-time
// Anthropic Messages SSE events to dst, returning StreamSummary for exact budget reconciliation.
func StreamToAnthropicSSE(dst io.Writer, flusher http.Flusher, src io.Reader, modelID string, start time.Time, assembleTurn bool) (StreamSummary, error) {
	dec := awseventstream.NewDecoder()
	payloadBuf := make([]byte, 0, 16*1024)
	var sum StreamSummary
	var firstByteAt time.Time

	msgID := fmt.Sprintf("msg_bg_%d", time.Now().UnixNano())
	startedMsg := false
	startedBlocks := make(map[int]bool)
	closedBlocks := make(map[int]bool)
	blocks := make(map[int]*blockAcc)
	getBlock := func(idx int) *blockAcc {
		b, ok := blocks[idx]
		if !ok {
			b = &blockAcc{}
			blocks[idx] = b
		}
		return b
	}

	writeSSE := func(event string, data any) error {
		if firstByteAt.IsZero() {
			firstByteAt = time.Now()
		}
		raw, err := json.Marshal(data)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(dst, "event: %s\ndata: %s\n\n", event, raw); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}

	ensureMsgStart := func() error {
		if startedMsg {
			return nil
		}
		startedMsg = true
		return writeSSE("message_start", map[string]any{
			"type": "message_start",
			"message": map[string]any{
				"id":            msgID,
				"type":          "message",
				"role":          "assistant",
				"model":         modelID,
				"content":       []any{},
				"stop_reason":   nil,
				"stop_sequence": nil,
				"usage": map[string]any{
					"input_tokens":  0,
					"output_tokens": 0,
				},
			},
		})
	}

	var writeErr error
	var decodeErr error
	sawMessageStop := false
	for {
		msg, err := dec.Decode(src, payloadBuf)
		if err != nil {
			decodeErr = err
			break
		}
		sum.PayloadBytes += int64(len(msg.Payload))
		msgType := headerString(msg.Headers, ":message-type")
		if msgType == "exception" {
			sum.ExceptionType = headerString(msg.Headers, ":exception-type")
			_ = writeSSE("error", map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "api_error",
					"message": string(msg.Payload),
				},
			})
			break
		}

		evType := headerString(msg.Headers, ":event-type")
		switch evType {
		case "messageStart":
			sum.StartedGeneration = true
			if err := ensureMsgStart(); err != nil {
				writeErr = err
			}
		case "contentBlockStart":
			sum.StartedGeneration = true
			if err := ensureMsgStart(); err != nil {
				writeErr = err
				break
			}
			var cbs struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
				Start             struct {
					ToolUse *struct {
						ToolUseID string `json:"toolUseId"`
						Name      string `json:"name"`
					} `json:"toolUse"`
				} `json:"start"`
			}
			if json.Unmarshal(msg.Payload, &cbs) == nil {
				startedBlocks[cbs.ContentBlockIndex] = true
				if cbs.Start.ToolUse != nil {
					if assembleTurn {
						b := getBlock(cbs.ContentBlockIndex)
						b.toolUseID = cbs.Start.ToolUse.ToolUseID
						b.toolName = cbs.Start.ToolUse.Name
					}
					writeErr = writeSSE("content_block_start", map[string]any{
						"type":  "content_block_start",
						"index": cbs.ContentBlockIndex,
						"content_block": map[string]any{
							"type":  "tool_use",
							"id":    cbs.Start.ToolUse.ToolUseID,
							"name":  cbs.Start.ToolUse.Name,
							"input": map[string]any{},
						},
					})
				} else {
					writeErr = writeSSE("content_block_start", map[string]any{
						"type":  "content_block_start",
						"index": cbs.ContentBlockIndex,
						"content_block": map[string]any{
							"type": "text",
							"text": "",
						},
					})
				}
			}
		case "contentBlockDelta":
			sum.StartedGeneration = true
			if err := ensureMsgStart(); err != nil {
				writeErr = err
				break
			}
			var cbd struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
				Delta             struct {
					Text    *string `json:"text"`
					ToolUse *struct {
						Input string `json:"input"`
					} `json:"toolUse"`
					ReasoningContent *struct {
						Text *string `json:"text"`
					} `json:"reasoningContent"`
				} `json:"delta"`
			}
			if json.Unmarshal(msg.Payload, &cbd) == nil {
				idx := cbd.ContentBlockIndex
				if cbd.Delta.Text != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(*cbd.Delta.Text))
					if !startedBlocks[idx] {
						startedBlocks[idx] = true
						_ = writeSSE("content_block_start", map[string]any{
							"type":          "content_block_start",
							"index":         idx,
							"content_block": map[string]any{"type": "text", "text": ""},
						})
					}
					if assembleTurn {
						b := getBlock(idx)
						b.hasText = true
						b.text.WriteString(*cbd.Delta.Text)
					}
					writeErr = writeSSE("content_block_delta", map[string]any{
						"type":  "content_block_delta",
						"index": idx,
						"delta": map[string]any{"type": "text_delta", "text": *cbd.Delta.Text},
					})
				} else if cbd.Delta.ToolUse != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(cbd.Delta.ToolUse.Input))
					if assembleTurn {
						b := getBlock(idx)
						b.toolInput.WriteString(cbd.Delta.ToolUse.Input)
					}
					writeErr = writeSSE("content_block_delta", map[string]any{
						"type":  "content_block_delta",
						"index": idx,
						"delta": map[string]any{"type": "input_json_delta", "partial_json": cbd.Delta.ToolUse.Input},
					})
				} else if cbd.Delta.ReasoningContent != nil && cbd.Delta.ReasoningContent.Text != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(*cbd.Delta.ReasoningContent.Text))
					if !startedBlocks[idx] {
						startedBlocks[idx] = true
						_ = writeSSE("content_block_start", map[string]any{
							"type":          "content_block_start",
							"index":         idx,
							"content_block": map[string]any{"type": "thinking", "thinking": ""},
						})
					}
					writeErr = writeSSE("content_block_delta", map[string]any{
						"type":  "content_block_delta",
						"index": idx,
						"delta": map[string]any{"type": "thinking_delta", "thinking": *cbd.Delta.ReasoningContent.Text},
					})
				}
			}
		case "contentBlockStop":
			sum.StartedGeneration = true
			var cbStop struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
			}
			if json.Unmarshal(msg.Payload, &cbStop) == nil && startedBlocks[cbStop.ContentBlockIndex] && !closedBlocks[cbStop.ContentBlockIndex] {
				closedBlocks[cbStop.ContentBlockIndex] = true
				writeErr = writeSSE("content_block_stop", map[string]any{
					"type":  "content_block_stop",
					"index": cbStop.ContentBlockIndex,
				})
			}
		case "messageStop":
			sum.StartedGeneration = true
			sawMessageStop = true
			var ms struct {
				StopReason string `json:"stopReason"`
			}
			if json.Unmarshal(msg.Payload, &ms) == nil && ms.StopReason != "" {
				sum.StopReason = ms.StopReason
			}
		case "metadata":
			sum.StartedGeneration = true
			var meta metadataPayload
			if json.Unmarshal(msg.Payload, &meta) == nil {
				sum.Usage = catalog.Usage{
					InputTokens:           meta.Usage.InputTokens,
					OutputTokens:          meta.Usage.OutputTokens,
					CacheReadInputTokens:  meta.Usage.CacheReadInputTokens,
					CacheWriteInputTokens: meta.Usage.CacheWriteInputTokens,
				}
				sum.HasExactUsage = true
			}
		}
		if writeErr != nil {
			sum.Interrupted = true
			break
		}
	}

	retErr := writeErr
	if writeErr == nil && sum.ExceptionType == "" {
		if !errors.Is(decodeErr, io.EOF) || !sawMessageStop {
			sum.Interrupted = true
			msg := "upstream bedrock stream interrupted before completion"
			if decodeErr != nil && !errors.Is(decodeErr, io.EOF) {
				retErr = decodeErr
			} else {
				retErr = io.ErrUnexpectedEOF
			}
			_ = writeSSE("error", map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "api_error",
					"message": msg,
				},
			})
		} else {
			_ = ensureMsgStart()
			// Close any blocks that didn't emit explicit contentBlockStop
			openIdxs := make([]int, 0, len(startedBlocks))
			for idx := range startedBlocks {
				if !closedBlocks[idx] {
					openIdxs = append(openIdxs, idx)
				}
			}
			sort.Ints(openIdxs)
			for _, idx := range openIdxs {
				_ = writeSSE("content_block_stop", map[string]any{
					"type":  "content_block_stop",
					"index": idx,
				})
			}

			stopReason := sum.StopReason
			if stopReason == "" {
				stopReason = "end_turn"
			}
			_ = writeSSE("message_delta", map[string]any{
				"type": "message_delta",
				"delta": map[string]any{
					"stop_reason":   stopReason,
					"stop_sequence": nil,
				},
				"usage": map[string]any{
					"input_tokens":                sum.Usage.InputTokens,
					"output_tokens":               sum.Usage.OutputTokens,
					"cache_read_input_tokens":     sum.Usage.CacheReadInputTokens,
					"cache_creation_input_tokens": sum.Usage.CacheWriteInputTokens,
				},
			})
			_ = writeSSE("message_stop", map[string]any{"type": "message_stop"})
		}
	}

	if assembleTurn && !sum.Interrupted && sum.ExceptionType == "" && len(blocks) > 0 {
		sum.AssembledOutput = buildAssembledOutput(blocks)
	}
	now := time.Now()
	sum.Elapsed = now.Sub(start)
	if !firstByteAt.IsZero() {
		sum.TTFT = firstByteAt.Sub(start)
	} else {
		sum.TTFT = sum.Elapsed
	}
	return sum, retErr
}

// StreamToOpenAISSE decodes binary AWS ConverseStream frames from src and writes real-time
// OpenAI chat.completion.chunk SSE frames (including tool_calls and usage) to dst.
func StreamToOpenAISSE(dst io.Writer, flusher http.Flusher, src io.Reader, modelID string, start time.Time, assembleTurn bool) (StreamSummary, error) {
	dec := awseventstream.NewDecoder()
	payloadBuf := make([]byte, 0, 16*1024)
	var sum StreamSummary
	var firstByteAt time.Time

	chatID := fmt.Sprintf("chatcmpl-bg-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	sentRole := false
	nextToolSlot := 0
	blockToToolSlot := make(map[int]int)
	blocks := make(map[int]*blockAcc)
	getBlock := func(idx int) *blockAcc {
		b, ok := blocks[idx]
		if !ok {
			b = &blockAcc{}
			blocks[idx] = b
		}
		return b
	}

	writeChunk := func(payload any) error {
		if firstByteAt.IsZero() {
			firstByteAt = time.Now()
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(dst, "data: %s\n\n", raw); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}

	ensureRoleChunk := func() error {
		if sentRole {
			return nil
		}
		sentRole = true
		return writeChunk(map[string]any{
			"id":      chatID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelID,
			"choices": []map[string]any{
				{
					"index":         0,
					"delta":         map[string]any{"role": "assistant", "content": ""},
					"finish_reason": nil,
				},
			},
		})
	}

	var writeErr error
	var decodeErr error
	sawMessageStop := false
	for {
		msg, err := dec.Decode(src, payloadBuf)
		if err != nil {
			decodeErr = err
			break
		}
		sum.PayloadBytes += int64(len(msg.Payload))
		msgType := headerString(msg.Headers, ":message-type")
		if msgType == "exception" {
			sum.ExceptionType = headerString(msg.Headers, ":exception-type")
			_ = writeChunk(map[string]any{
				"error": map[string]any{
					"message": string(msg.Payload),
					"type":    "server_error",
				},
			})
			break
		}
		evType := headerString(msg.Headers, ":event-type")
		switch evType {
		case "messageStart":
			sum.StartedGeneration = true
			writeErr = ensureRoleChunk()
		case "contentBlockStart":
			sum.StartedGeneration = true
			if err := ensureRoleChunk(); err != nil {
				writeErr = err
				break
			}
			var cbs struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
				Start             struct {
					ToolUse *struct {
						ToolUseID string `json:"toolUseId"`
						Name      string `json:"name"`
					} `json:"toolUse"`
				} `json:"start"`
			}
			if json.Unmarshal(msg.Payload, &cbs) == nil && cbs.Start.ToolUse != nil {
				slot := nextToolSlot
				nextToolSlot++
				blockToToolSlot[cbs.ContentBlockIndex] = slot
				if assembleTurn {
					b := getBlock(cbs.ContentBlockIndex)
					b.toolUseID = cbs.Start.ToolUse.ToolUseID
					b.toolName = cbs.Start.ToolUse.Name
				}
				writeErr = writeChunk(map[string]any{
					"id":      chatID,
					"object":  "chat.completion.chunk",
					"created": created,
					"model":   modelID,
					"choices": []map[string]any{
						{
							"index": 0,
							"delta": map[string]any{
								"tool_calls": []map[string]any{
									{
										"index": slot,
										"id":    cbs.Start.ToolUse.ToolUseID,
										"type":  "function",
										"function": map[string]any{
											"name":      cbs.Start.ToolUse.Name,
											"arguments": "",
										},
									},
								},
							},
							"finish_reason": nil,
						},
					},
				})
			}
		case "contentBlockDelta":
			sum.StartedGeneration = true
			if err := ensureRoleChunk(); err != nil {
				writeErr = err
				break
			}
			var cbd struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
				Delta             struct {
					Text    *string `json:"text"`
					ToolUse *struct {
						Input string `json:"input"`
					} `json:"toolUse"`
					ReasoningContent *struct {
						Text *string `json:"text"`
					} `json:"reasoningContent"`
				} `json:"delta"`
			}
			if json.Unmarshal(msg.Payload, &cbd) == nil {
				if cbd.Delta.Text != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(*cbd.Delta.Text))
					if assembleTurn {
						b := getBlock(cbd.ContentBlockIndex)
						b.hasText = true
						b.text.WriteString(*cbd.Delta.Text)
					}
					writeErr = writeChunk(map[string]any{
						"id":      chatID,
						"object":  "chat.completion.chunk",
						"created": created,
						"model":   modelID,
						"choices": []map[string]any{
							{
								"index":         0,
								"delta":         map[string]any{"content": *cbd.Delta.Text},
								"finish_reason": nil,
							},
						},
					})
				} else if cbd.Delta.ToolUse != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(cbd.Delta.ToolUse.Input))
					slot := blockToToolSlot[cbd.ContentBlockIndex]
					if assembleTurn {
						b := getBlock(cbd.ContentBlockIndex)
						b.toolInput.WriteString(cbd.Delta.ToolUse.Input)
					}
					writeErr = writeChunk(map[string]any{
						"id":      chatID,
						"object":  "chat.completion.chunk",
						"created": created,
						"model":   modelID,
						"choices": []map[string]any{
							{
								"index": 0,
								"delta": map[string]any{
									"tool_calls": []map[string]any{
										{
											"index": slot,
											"function": map[string]any{
												"arguments": cbd.Delta.ToolUse.Input,
											},
										},
									},
								},
								"finish_reason": nil,
							},
						},
					})
				} else if cbd.Delta.ReasoningContent != nil && cbd.Delta.ReasoningContent.Text != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(*cbd.Delta.ReasoningContent.Text))
				}
			}
		case "messageStop":
			sum.StartedGeneration = true
			sawMessageStop = true
			var ms struct {
				StopReason string `json:"stopReason"`
			}
			if json.Unmarshal(msg.Payload, &ms) == nil && ms.StopReason != "" {
				sum.StopReason = ms.StopReason
			}
		case "metadata":
			sum.StartedGeneration = true
			var meta metadataPayload
			if json.Unmarshal(msg.Payload, &meta) == nil {
				sum.Usage = catalog.Usage{
					InputTokens:           meta.Usage.InputTokens,
					OutputTokens:          meta.Usage.OutputTokens,
					CacheReadInputTokens:  meta.Usage.CacheReadInputTokens,
					CacheWriteInputTokens: meta.Usage.CacheWriteInputTokens,
				}
				sum.HasExactUsage = true
			}
		}
		if writeErr != nil {
			sum.Interrupted = true
			break
		}
	}

	retErr := writeErr
	if writeErr == nil && sum.ExceptionType == "" {
		if !errors.Is(decodeErr, io.EOF) || !sawMessageStop {
			sum.Interrupted = true
			if decodeErr != nil && !errors.Is(decodeErr, io.EOF) {
				retErr = decodeErr
			} else {
				retErr = io.ErrUnexpectedEOF
			}
			_ = writeChunk(map[string]any{
				"error": map[string]any{
					"message": "upstream bedrock stream interrupted before completion",
					"type":    "server_error",
				},
			})
		} else {
			_ = ensureRoleChunk()
			finish := "stop"
			switch sum.StopReason {
			case "max_tokens":
				finish = "length"
			case "tool_use":
				finish = "tool_calls"
			}
			_ = writeChunk(map[string]any{
				"id":      chatID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   modelID,
				"choices": []map[string]any{
					{
						"index":         0,
						"delta":         map[string]any{},
						"finish_reason": finish,
					},
				},
				"usage": map[string]any{
					"prompt_tokens":     sum.Usage.InputTokens,
					"completion_tokens": sum.Usage.OutputTokens,
					"total_tokens":      sum.Usage.InputTokens + sum.Usage.OutputTokens,
				},
			})
			_, _ = io.WriteString(dst, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}
	}

	if assembleTurn && !sum.Interrupted && sum.ExceptionType == "" && len(blocks) > 0 {
		sum.AssembledOutput = buildAssembledOutput(blocks)
	}
	now := time.Now()
	sum.Elapsed = now.Sub(start)
	if !firstByteAt.IsZero() {
		sum.TTFT = firstByteAt.Sub(start)
	} else {
		sum.TTFT = sum.Elapsed
	}
	return sum, retErr
}

func buildAssembledOutput(blocks map[int]*blockAcc) map[string]any {
	idxs := make([]int, 0, len(blocks))
	for idx := range blocks {
		idxs = append(idxs, idx)
	}
	sort.Ints(idxs)
	content := make([]map[string]any, 0, len(idxs))
	for _, idx := range idxs {
		b := blocks[idx]
		if b.toolName != "" {
			var parsedInput any = map[string]any{}
			if b.toolInput.Len() > 0 {
				_ = json.Unmarshal(bytes.TrimSpace(b.toolInput.Bytes()), &parsedInput)
			}
			content = append(content, map[string]any{
				"toolUse": map[string]any{
					"toolUseId": b.toolUseID,
					"name":      b.toolName,
					"input":     parsedInput,
				},
			})
		} else if b.hasText {
			content = append(content, map[string]any{
				"text": b.text.String(),
			})
		}
	}
	return map[string]any{
		"message": map[string]any{
			"role":    "assistant",
			"content": content,
		},
	}
}
