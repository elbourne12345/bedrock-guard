package eventstream_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/eventstream"
)

func buildSampleToolAndTextEventStream(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	_ = eventstream.EncodeEvent(&buf, "messageStart", map[string]any{"role": "assistant"})
	// Text block without explicit contentBlockStart (Bedrock quirk!)
	_ = eventstream.EncodeEvent(&buf, "contentBlockDelta", map[string]any{
		"contentBlockIndex": 0,
		"delta":             map[string]any{"text": "Checking weather..."},
	})
	_ = eventstream.EncodeEvent(&buf, "contentBlockStop", map[string]any{"contentBlockIndex": 0})
	// ToolUse block
	_ = eventstream.EncodeEvent(&buf, "contentBlockStart", map[string]any{
		"contentBlockIndex": 1,
		"start": map[string]any{
			"toolUse": map[string]any{"toolUseId": "toolu_01", "name": "get_weather"},
		},
	})
	_ = eventstream.EncodeEvent(&buf, "contentBlockDelta", map[string]any{
		"contentBlockIndex": 1,
		"delta":             map[string]any{"toolUse": map[string]any{"input": `{"city":"London"}`}},
	})
	_ = eventstream.EncodeEvent(&buf, "contentBlockStop", map[string]any{"contentBlockIndex": 1})
	_ = eventstream.EncodeEvent(&buf, "messageStop", map[string]any{"stopReason": "tool_use"})
	_ = eventstream.EncodeEvent(&buf, "metadata", map[string]any{
		"usage": map[string]any{"inputTokens": 300, "outputTokens": 45, "cacheReadInputTokens": 200},
	})
	return buf.Bytes()
}

func TestStreamToAnthropicAndOpenAISSE(t *testing.T) {
	rawStream := buildSampleToolAndTextEventStream(t)

	// 1. Anthropic SSE translation
	var anthOut bytes.Buffer
	sumA, err := eventstream.StreamToAnthropicSSE(&anthOut, nil, bytes.NewReader(rawStream), "claude-sonnet-4", time.Now(), true)
	if err != nil {
		t.Fatalf("StreamToAnthropicSSE error: %v", err)
	}
	sA := anthOut.String()
	for _, want := range []string{
		"event: message_start",
		"event: content_block_start",
		`"type":"text_delta"`,
		`"text":"Checking weather..."`,
		`"type":"tool_use"`,
		`"type":"input_json_delta"`,
		`"partial_json":"{\"city\":\"London\"}"`,
		`"stop_reason":"tool_use"`,
		"event: message_stop",
	} {
		if !strings.Contains(sA, want) {
			t.Fatalf("Anthropic SSE missing %q in:\n%s", want, sA)
		}
	}
	if !sumA.HasExactUsage || sumA.Usage.InputTokens != 300 || sumA.Usage.CacheReadInputTokens != 200 {
		t.Fatalf("unexpected Anthropic stream usage: %+v", sumA.Usage)
	}

	// 2. OpenAI SSE translation
	var oaiOut bytes.Buffer
	sumO, err := eventstream.StreamToOpenAISSE(&oaiOut, nil, bytes.NewReader(rawStream), "claude-sonnet-4", time.Now(), true)
	if err != nil {
		t.Fatalf("StreamToOpenAISSE error: %v", err)
	}
	sO := oaiOut.String()
	for _, want := range []string{
		`"object":"chat.completion.chunk"`,
		`"content":"Checking weather..."`,
		`"name":"get_weather"`,
		`"arguments":"{\"city\":\"London\"}"`,
		`"finish_reason":"tool_calls"`,
		"data: [DONE]",
	} {
		if !strings.Contains(sO, want) {
			t.Fatalf("OpenAI SSE missing %q in:\n%s", want, sO)
		}
	}
	if !sumO.HasExactUsage || sumO.Usage.OutputTokens != 45 {
		t.Fatalf("unexpected OpenAI stream usage: %+v", sumO.Usage)
	}
}

func FuzzEventStreamDecodersNeverPanic(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("corrupted-non-binary-bytes-1234567890"))
	var valid bytes.Buffer
	_ = eventstream.EncodeEvent(&valid, "metadata", map[string]any{"usage": map[string]any{"inputTokens": 10, "outputTokens": 5}})
	f.Add(valid.Bytes())

	f.Fuzz(func(t *testing.T, data []byte) {
		var dst bytes.Buffer
		_, _ = eventstream.StreamAndTap(&dst, nil, bytes.NewReader(data), time.Now(), true)
		dst.Reset()
		_, _ = eventstream.StreamToAnthropicSSE(&dst, nil, bytes.NewReader(data), "m", time.Now(), true)
		dst.Reset()
		_, _ = eventstream.StreamToOpenAISSE(&dst, nil, bytes.NewReader(data), "m", time.Now(), true)
	})
}

func TestInterruptedUpstreamStreamEmitsErrorNotDone(t *testing.T) {
	// Stream that emits messageStart + partial text delta, then drops BEFORE messageStop (plus mid-frame truncation).
	var partial bytes.Buffer
	_ = eventstream.EncodeEvent(&partial, "messageStart", map[string]any{"role": "assistant"})
	_ = eventstream.EncodeEvent(&partial, "contentBlockDelta", map[string]any{
		"contentBlockIndex": 0,
		"delta":             map[string]any{"text": "Half of an answer..."},
	})
	cleanPrematureEOF := partial.Bytes()
	midFrameTruncated := append(append([]byte{}, cleanPrematureEOF...), 0x00, 0x00, 0x10)

	for name, payload := range map[string][]byte{
		"premature_eof_before_messageStop": cleanPrematureEOF,
		"mid_frame_truncated_bytes":        midFrameTruncated,
	} {
		var anthOut bytes.Buffer
		sumA, errA := eventstream.StreamToAnthropicSSE(&anthOut, nil, bytes.NewReader(payload), "claude-sonnet-4", time.Now(), true)
		if errA == nil || !sumA.Interrupted || sumA.AssembledOutput != nil {
			t.Fatalf("%s (Anthropic): expected error + Interrupted=true + nil AssembledOutput, got err=%v sum=%+v", name, errA, sumA)
		}
		if strings.Contains(anthOut.String(), "event: message_stop") || !strings.Contains(anthOut.String(), "event: error") {
			t.Fatalf("%s (Anthropic): expected event: error without message_stop, got:\n%s", name, anthOut.String())
		}

		var oaiOut bytes.Buffer
		sumO, errO := eventstream.StreamToOpenAISSE(&oaiOut, nil, bytes.NewReader(payload), "claude-sonnet-4", time.Now(), true)
		if errO == nil || !sumO.Interrupted || sumO.AssembledOutput != nil {
			t.Fatalf("%s (OpenAI): expected error + Interrupted=true + nil AssembledOutput, got err=%v sum=%+v", name, errO, sumO)
		}
		if strings.Contains(oaiOut.String(), "data: [DONE]") || strings.Contains(oaiOut.String(), `"finish_reason":"stop"`) || !strings.Contains(oaiOut.String(), `"error"`) {
			t.Fatalf("%s (OpenAI): expected error chunk without finish_reason:stop or [DONE], got:\n%s", name, oaiOut.String())
		}
	}
}

