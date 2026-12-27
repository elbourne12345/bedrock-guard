package eventstream

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"time"

	awseventstream "github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
)

// StreamSummary captures usage, TTFT, stopReason, and optionally reconstructed assistant output from a streamed response.
type StreamSummary struct {
	Usage           catalog.Usage
	HasExactUsage   bool
	StopReason      string
	TTFT            time.Duration
	Elapsed         time.Duration
	PayloadBytes    int64
	ExceptionType   string
	AssembledOutput map[string]any // Populated only when assembleTurn == true (for staging JSONL capture)
}

type metadataPayload struct {
	Usage struct {
		InputTokens           int64 `json:"inputTokens"`
		OutputTokens          int64 `json:"outputTokens"`
		CacheReadInputTokens  int64 `json:"cacheReadInputTokens"`
		CacheWriteInputTokens int64 `json:"cacheWriteInputTokens"`
	} `json:"usage"`
}

type invokeChunkPayload struct {
	Bytes             string `json:"bytes"`
	InvocationMetrics *struct {
		InputTokenCount      int64 `json:"inputTokenCount"`
		OutputTokenCount     int64 `json:"outputTokenCount"`
		CacheReadInputCount  int64 `json:"cacheReadInputTokenCount"`
		CacheWriteInputCount int64 `json:"cacheWriteInputTokenCount"`
	} `json:"amazon-bedrock-invocationMetrics"`
}

// StreamAndTap copies raw binary EventStream bytes immediately to dst (calling flusher on every read)
// while concurrently decoding frames to extract exact Bedrock token usage, TTFT, and optional turn output.
func StreamAndTap(dst io.Writer, flusher http.Flusher, src io.Reader, start time.Time, assembleTurn bool) (StreamSummary, error) {
	pr, pw := io.Pipe()
	doneCh := make(chan StreamSummary, 1)

	go func() {
		defer pr.Close()
		doneCh <- decodeTap(pr, assembleTurn)
	}()

	buf := make([]byte, 32*1024)
	var firstByteAt time.Time
	var totalWritten int64
	var copyErr error

	for {
		n, rErr := src.Read(buf)
		if n > 0 {
			if firstByteAt.IsZero() {
				firstByteAt = time.Now()
			}
			chunk := buf[:n]
			totalWritten += int64(n)
			if _, wErr := dst.Write(chunk); wErr != nil {
				copyErr = wErr
				break
			}
			if flusher != nil {
				flusher.Flush()
			}
			// Best-effort feed to decoder pipe; never block client stream if decoder errored.
			_, _ = pw.Write(chunk)
		}
		if rErr != nil {
			if !errors.Is(rErr, io.EOF) {
				copyErr = rErr
			}
			break
		}
	}
	_ = pw.Close()

	summary := <-doneCh
	now := time.Now()
	summary.Elapsed = now.Sub(start)
	if !firstByteAt.IsZero() {
		summary.TTFT = firstByteAt.Sub(start)
	} else {
		summary.TTFT = summary.Elapsed
	}
	if summary.PayloadBytes == 0 {
		summary.PayloadBytes = totalWritten
	}
	return summary, copyErr
}

type blockAcc struct {
	text      bytes.Buffer
	hasText   bool
	toolUseID string
	toolName  string
	toolInput bytes.Buffer
}

func decodeTap(r io.Reader, assembleTurn bool) StreamSummary {
	dec := awseventstream.NewDecoder()
	payloadBuf := make([]byte, 0, 16*1024)
	var sum StreamSummary

	blocks := make(map[int]*blockAcc)
	getBlock := func(idx int) *blockAcc {
		b, ok := blocks[idx]
		if !ok {
			b = &blockAcc{}
			blocks[idx] = b
		}
		return b
	}

	for {
		msg, err := dec.Decode(r, payloadBuf)
		if err != nil {
			break
		}
		sum.PayloadBytes += int64(len(msg.Payload))
		msgType := headerString(msg.Headers, ":message-type")
		if msgType == "exception" {
			sum.ExceptionType = headerString(msg.Headers, ":exception-type")
			continue
		}
		evType := headerString(msg.Headers, ":event-type")
		switch evType {
		case "metadata":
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
		case "messageStop":
			var ms struct {
				StopReason string `json:"stopReason"`
			}
			if json.Unmarshal(msg.Payload, &ms) == nil && ms.StopReason != "" {
				sum.StopReason = ms.StopReason
			}
		case "contentBlockStart":
			if !assembleTurn {
				continue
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
				b := getBlock(cbs.ContentBlockIndex)
				b.toolUseID = cbs.Start.ToolUse.ToolUseID
				b.toolName = cbs.Start.ToolUse.Name
			}
		case "contentBlockDelta":
			if !assembleTurn {
				continue
			}
			var cbd struct {
				ContentBlockIndex int `json:"contentBlockIndex"`
				Delta             struct {
					Text    *string `json:"text"`
					ToolUse *struct {
						Input string `json:"input"`
					} `json:"toolUse"`
				} `json:"delta"`
			}
			if json.Unmarshal(msg.Payload, &cbd) == nil {
				b := getBlock(cbd.ContentBlockIndex)
				if cbd.Delta.Text != nil {
					b.hasText = true
					b.text.WriteString(*cbd.Delta.Text)
				}
				if cbd.Delta.ToolUse != nil {
					b.toolInput.WriteString(cbd.Delta.ToolUse.Input)
				}
			}
		case "chunk":
			// InvokeModelWithResponseStream payload
			var ch invokeChunkPayload
			if json.Unmarshal(msg.Payload, &ch) == nil {
				if ch.InvocationMetrics != nil {
					sum.Usage = catalog.Usage{
						InputTokens:           ch.InvocationMetrics.InputTokenCount,
						OutputTokens:          ch.InvocationMetrics.OutputTokenCount,
						CacheReadInputTokens:  ch.InvocationMetrics.CacheReadInputCount,
						CacheWriteInputTokens: ch.InvocationMetrics.CacheWriteInputCount,
					}
					sum.HasExactUsage = true
				} else if ch.Bytes != "" {
					if raw, err := base64.StdEncoding.DecodeString(ch.Bytes); err == nil {
						var inner invokeChunkPayload
						if json.Unmarshal(raw, &inner) == nil && inner.InvocationMetrics != nil {
							sum.Usage = catalog.Usage{
								InputTokens:           inner.InvocationMetrics.InputTokenCount,
								OutputTokens:          inner.InvocationMetrics.OutputTokenCount,
								CacheReadInputTokens:  inner.InvocationMetrics.CacheReadInputCount,
								CacheWriteInputTokens: inner.InvocationMetrics.CacheWriteInputCount,
							}
							sum.HasExactUsage = true
						}
					}
				}
			}
		}
	}

	if assembleTurn && len(blocks) > 0 {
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
					_ = json.Unmarshal(b.toolInput.Bytes(), &parsedInput)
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
		sum.AssembledOutput = map[string]any{
			"message": map[string]any{
				"role":    "assistant",
				"content": content,
			},
		}
	}
	return sum
}

func headerString(hdrs awseventstream.Headers, name string) string {
	for _, h := range hdrs {
		if h.Name == name {
			if sv, ok := h.Value.(awseventstream.StringValue); ok {
				return string(sv)
			}
		}
	}
	return ""
}

// EncodeEvent writes a single valid AWS binary EventStream message frame to w.
func EncodeEvent(w io.Writer, eventType string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var hdrs awseventstream.Headers
	hdrs.Set(":message-type", awseventstream.StringValue("event"))
	hdrs.Set(":event-type", awseventstream.StringValue(eventType))
	hdrs.Set(":content-type", awseventstream.StringValue("application/json"))
	enc := awseventstream.NewEncoder()
	return enc.Encode(w, awseventstream.Message{
		Headers: hdrs,
		Payload: raw,
	})
}
