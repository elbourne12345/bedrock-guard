package loopguard_test

import (
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
)

func TestPingPongAndVelocityLoopDetection(t *testing.T) {
	g := loopguard.New(nil)

	pingPong := []byte(`{
		"messages":[
			{"role":"user","content":[{"text":"Fix customer account"}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"1","name":"get_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"1","content":[{"text":"locked"}]}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"2","name":"unlock_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"2","content":[{"text":"retry"}]}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"3","name":"get_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"3","content":[{"text":"locked"}]}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"4","name":"unlock_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"4","content":[{"text":"retry"}]}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"5","name":"get_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"5","content":[{"text":"locked"}]}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"6","name":"unlock_acct","input":{"id":1}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"6","content":[{"text":"retry"}]}}]}
		]
	}`)

	convID, viol := g.InspectConverse("default", "", pingPong, 3, 100)
	if convID == "" {
		t.Fatalf("expected deterministic derived conversation ID")
	}
	if viol == nil {
		t.Fatalf("expected 3-cycle A<->B ping-pong loop violation")
	}
}
