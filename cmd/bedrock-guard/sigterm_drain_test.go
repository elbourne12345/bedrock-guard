package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/eventstream"
)

func freeDrainTestAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestSubprocessSigtermGracefulDrainAndTruncatedStreamSafety(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "bedrock-guard-sigterm-test")
	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	t.Run("sigterm_drains_inflight_stream_to_completion_while_healthz_reports_503_draining", func(t *testing.T) {
		firstChunkSent := make(chan struct{})
		releaseFinish := make(chan struct{})

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)

			_ = eventstream.EncodeEvent(w, "messageStart", map[string]any{"role": "assistant"})
			_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": "part-1 "},
			})
			if fl != nil {
				fl.Flush()
			}
			close(firstChunkSent)

			<-releaseFinish
			_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": "part-2"},
			})
			_ = eventstream.EncodeEvent(w, "messageStop", map[string]any{"stopReason": "end_turn"})
			_ = eventstream.EncodeEvent(w, "metadata", map[string]any{
				"usage": map[string]any{"inputTokens": 100, "outputTokens": 50},
			})
			if fl != nil {
				fl.Flush()
			}
		}))
		defer upstream.Close()

		addr := freeDrainTestAddr(t)
		cfgPath := filepath.Join(t.TempDir(), "config.yaml")
		cfgYAML := fmt.Sprintf(`listen: %q
primary_region: "eu-west-2"
allow_unsigned_ingress: true
residency_rings:
  default:
    cooldown_on_429: 5s
    ttft_timeout: 5s
    targets:
      - region: "eu-west-2"
        endpoint_url: %q
scopes:
  default:
    ring: "default"
    hourly_usd: 10.00
    daily_usd: 50.00
`, addr, upstream.URL)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}

		proc := exec.Command(binPath, "serve", "-config", cfgPath)
		var procOut bytes.Buffer
		proc.Stdout = &procOut
		proc.Stderr = &procOut
		proc.Env = append(os.Environ(),
			"BG_DRAIN_DELAY=300ms",
			"BG_SHUTDOWN_TIMEOUT=5s",
		)
		if err := proc.Start(); err != nil {
			t.Fatalf("start proxy: %v", err)
		}
		defer func() { _ = proc.Process.Kill() }()

		waitProxyReady(t, "http://"+addr+"/healthz")

		type streamOutcome struct {
			raw string
			err error
		}
		doneCh := make(chan streamOutcome, 1)
		go func() {
			reqBody := `{"model":"anthropic.claude-sonnet-4-6","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"stream across sigterm"}]}`
			resp, err := http.Post("http://"+addr+"/v1/messages?beta=true", "application/json", strings.NewReader(reqBody))
			if err != nil {
				doneCh <- streamOutcome{err: err}
				return
			}
			defer resp.Body.Close()
			var sb strings.Builder
			sc := bufio.NewScanner(resp.Body)
			for sc.Scan() {
				sb.WriteString(sc.Text() + "\n")
			}
			doneCh <- streamOutcome{raw: sb.String(), err: sc.Err()}
		}()

		select {
		case <-firstChunkSent:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for first stream chunk\nlogs:\n%s", procOut.String())
		}

		// Send SIGTERM mid-stream!
		if err := proc.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("send SIGTERM: %v", err)
		}

		// During BG_DRAIN_DELAY, /healthz must immediately report 503 draining so load balancers stop routing new traffic.
		sawDraining503 := false
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			hResp, hErr := http.Get("http://" + addr + "/healthz")
			if hErr == nil {
				var body map[string]any
				_ = json.NewDecoder(hResp.Body).Decode(&body)
				hResp.Body.Close()
				if hResp.StatusCode == http.StatusServiceUnavailable && body["status"] == "draining" {
					sawDraining503 = true
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !sawDraining503 {
			t.Fatalf("expected /healthz to return 503 draining immediately after SIGTERM")
		}

		// Let the upstream stream finish ~350ms after SIGTERM (after BG_DRAIN_DELAY closes the listener).
		time.Sleep(350 * time.Millisecond)
		close(releaseFinish)

		res := <-doneCh
		if res.err != nil {
			t.Fatalf("in-flight stream failed during SIGTERM drain: %v\nraw:\n%s", res.err, res.raw)
		}
		if !strings.Contains(res.raw, "part-1 ") || !strings.Contains(res.raw, "part-2") || !strings.Contains(res.raw, "event: message_stop") {
			t.Fatalf("expected complete SSE stream with part-1, part-2, and message_stop; got:\n%s", res.raw)
		}

		waitCh := make(chan error, 1)
		go func() { waitCh <- proc.Wait() }()
		select {
		case wErr := <-waitCh:
			if wErr != nil {
				t.Fatalf("expected clean exit code 0 after graceful SIGTERM drain, got %v\nlogs:\n%s", wErr, procOut.String())
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for proxy process to exit cleanly")
		}
	})

	t.Run("truncated_upstream_stream_never_emits_synthetic_message_stop_or_done", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_ = eventstream.EncodeEvent(w, "messageStart", map[string]any{"role": "assistant"})
			_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": "partial output before crash"},
			})
			if fl != nil {
				fl.Flush()
			}
			// Abruptly close TCP socket without sending messageStop or metadata!
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		}))
		defer upstream.Close()

		addr := freeDrainTestAddr(t)
		cfgPath := filepath.Join(t.TempDir(), "config-trunc.yaml")
		cfgYAML := fmt.Sprintf(`listen: %q
primary_region: "eu-west-2"
allow_unsigned_ingress: true
residency_rings:
  default:
    cooldown_on_429: 5s
    ttft_timeout: 5s
    targets:
      - region: "eu-west-2"
        endpoint_url: %q
scopes:
  default:
    ring: "default"
    hourly_usd: 10.00
    daily_usd: 50.00
`, addr, upstream.URL)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}

		proc := exec.Command(binPath, "serve", "-config", cfgPath)
		if err := proc.Start(); err != nil {
			t.Fatalf("start proxy: %v", err)
		}
		defer func() {
			_ = proc.Process.Signal(syscall.SIGTERM)
			_ = proc.Wait()
		}()

		waitProxyReady(t, "http://"+addr+"/healthz")

		// 1. Anthropic SSE: must emit event: error and NEVER event: message_stop
		anthResp, err := http.Post(
			"http://"+addr+"/v1/messages",
			"application/json",
			strings.NewReader(`{"model":"anthropic.claude-sonnet-4-6","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`),
		)
		if err != nil {
			t.Fatalf("anthropic post: %v", err)
		}
		var anthBuf bytes.Buffer
		_, _ = anthBuf.ReadFrom(anthResp.Body)
		anthResp.Body.Close()
		anthBody := anthBuf.String()
		if strings.Contains(anthBody, "event: message_stop") || strings.Contains(anthBody, `"type":"message_stop"`) {
			t.Fatalf("CRITICAL: truncated Anthropic SSE stream emitted synthetic message_stop:\n%s", anthBody)
		}
		if !strings.Contains(anthBody, "event: error") {
			t.Fatalf("expected truncated Anthropic SSE stream to emit event: error, got:\n%s", anthBody)
		}

		// 2. OpenAI SSE: must emit error chunk and NEVER data: [DONE]
		oaiResp, err := http.Post(
			"http://"+addr+"/v1/chat/completions",
			"application/json",
			strings.NewReader(`{"model":"anthropic.claude-sonnet-4-6","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`),
		)
		if err != nil {
			t.Fatalf("openai post: %v", err)
		}
		var oaiBuf bytes.Buffer
		_, _ = oaiBuf.ReadFrom(oaiResp.Body)
		oaiResp.Body.Close()
		oaiBody := oaiBuf.String()
		if strings.Contains(oaiBody, "[DONE]") {
			t.Fatalf("CRITICAL: truncated OpenAI SSE stream emitted synthetic [DONE]:\n%s", oaiBody)
		}
		if !strings.Contains(oaiBody, `"error"`) {
			t.Fatalf("expected truncated OpenAI SSE stream to emit error payload, got:\n%s", oaiBody)
		}
	})
}

func waitProxyReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("proxy never became ready at %s", url)
}
