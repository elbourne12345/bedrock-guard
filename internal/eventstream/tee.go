package eventstream

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	awseventstream "github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
)

// StreamSummary captures usage, TTFT, stopReason, and optionally reconstructed assistant output from a streamed response.
type StreamSummary struct {
	Usage             catalog.Usage
	HasExactUsage     bool
	StartedGeneration bool
	GeneratedChars    int64
	ContentChunks     int64
	StopReason        string
	TTFT              time.Duration
	Elapsed           time.Duration
	PayloadBytes      int64
	ExceptionType     string
	Interrupted       bool
	AssembledOutput   map[string]any // Populated only when assembleTurn == true (for staging JSONL capture)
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
			_, wErr := dst.Write(chunk)
			// Feed already-read upstream bytes into decoder pipe even if client write failed so usage/generation
			// state in this chunk is accounted accurately before breaking.
			_, _ = pw.Write(chunk)
			if wErr != nil {
				copyErr = wErr
				break
			}
			if flusher != nil {
				flusher.Flush()
			}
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
	if copyErr != nil {
		summary.Interrupted = true
	}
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
			if !errors.Is(err, io.EOF) {
				sum.Interrupted = true
			}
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
		case "messageStart":
			sum.StartedGeneration = true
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
		case "messageStop":
			sum.StartedGeneration = true
			var ms struct {
				StopReason string `json:"stopReason"`
			}
			if json.Unmarshal(msg.Payload, &ms) == nil && ms.StopReason != "" {
				sum.StopReason = ms.StopReason
			}
		case "contentBlockStart":
			sum.StartedGeneration = true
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
			sum.StartedGeneration = true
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
				}
				if cbd.Delta.ToolUse != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(cbd.Delta.ToolUse.Input))
					if assembleTurn {
						b := getBlock(cbd.ContentBlockIndex)
						b.toolInput.WriteString(cbd.Delta.ToolUse.Input)
					}
				}
				if cbd.Delta.ReasoningContent != nil && cbd.Delta.ReasoningContent.Text != nil {
					sum.ContentChunks++
					sum.GeneratedChars += int64(len(*cbd.Delta.ReasoningContent.Text))
				}
			}
		case "chunk":
			// InvokeModelWithResponseStream payload
			sum.StartedGeneration = true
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
						sum.ContentChunks++
						sum.GeneratedChars += int64(len(raw))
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
		sum.AssembledOutput = buildAssembledOutput(blocks)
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
