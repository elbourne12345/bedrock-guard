package cacheinject_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/cacheinject"
)

func TestCacheInjectRespectsFourCheckpointCapAndPreservesFields(t *testing.T) {
	largeSys := strings.Repeat("System governance rule. ", 25)
	body := []byte(`{
		"system":[{"text":"` + largeSys + `"}],
		"messages":[{"role":"user","content":[{"text":"hi"}]}],
		"additionalModelRequestFields":{"thinking":{"type":"enabled","budget_tokens":1024}}
	}`)

	mutated, count := cacheinject.MaybeInject(body, true, 100)
	if count != 1 {
		t.Fatalf("expected 1 cachePoint injected, got %d", count)
	}
	if !bytes.Contains(mutated, []byte(`"cachePoint":{"type":"default"}`)) {
		t.Fatalf("expected cachePoint in mutated JSON")
	}
	if !bytes.Contains(mutated, []byte(`"budget_tokens":1024`)) {
		t.Fatalf("expected additionalModelRequestFields preserved losslessly")
	}

	// Idempotency: running MaybeInject again on an already-cached payload must inject 0
	_, count2 := cacheinject.MaybeInject(mutated, true, 100)
	if count2 != 0 {
		t.Fatalf("expected 0 additional cachePoints on idempotent re-run, got %d", count2)
	}

	// Hard cap of 4 checkpoints respected
	fourPts := []byte(`{
		"system":[{"text":"` + largeSys + `"},{"cachePoint":{"type":"default"}}],
		"messages":[
			{"role":"user","content":[{"text":"1"},{"cachePoint":{"type":"default"}}]},
			{"role":"assistant","content":[{"text":"2"},{"cachePoint":{"type":"default"}}]},
			{"role":"user","content":[{"text":"3"},{"cachePoint":{"type":"default"}}]}
		],
		"toolConfig":{"tools":[{"toolSpec":{"name":"a","description":"` + largeSys + `","inputSchema":{"json":{"type":"object"}}}}]}
	}`)
	_, capped := cacheinject.MaybeInject(fourPts, true, 50)
	if capped != 0 {
		t.Fatalf("expected 0 injections when 4 cachePoints already exist, got %d", capped)
	}
}

func TestMaybeInjectForModelSkipsToolConfigCachePointOnNova(t *testing.T) {
	largeSys := strings.Repeat("Nova system prompt block. ", 25)
	largeDesc := strings.Repeat("Tool schema description block. ", 25)
	body := []byte(`{
		"system":[{"text":"` + largeSys + `"}],
		"messages":[{"role":"user","content":[{"text":"run tool"}]}],
		"toolConfig":{"tools":[{"toolSpec":{"name":"bash","description":"` + largeDesc + `","inputSchema":{"json":{"type":"object"}}}}]}
	}`)

	// Claude supports cachePoint in both system[] and toolConfig.tools[] (2 checkpoints).
	claudeOut, claudeCount := cacheinject.MaybeInjectForModel("us.anthropic.claude-sonnet-4-6", body, true, 100)
	if claudeCount != 2 || bytes.Count(claudeOut, []byte(`"cachePoint"`)) != 2 {
		t.Fatalf("expected 2 cachePoints for Claude, got count=%d body=%s", claudeCount, claudeOut)
	}

	// Amazon Nova supports cachePoint in system[] (1 checkpoint) and rejects cachePoint inside toolConfig.tools[].
	novaOut, novaCount := cacheinject.MaybeInjectForModel("us.amazon.nova-pro-v1:0", body, true, 100)
	if novaCount != 1 || bytes.Count(novaOut, []byte(`"cachePoint"`)) != 1 {
		t.Fatalf("expected 1 system-only cachePoint for Amazon Nova, got count=%d body=%s", novaCount, novaOut)
	}
}

