package loopguard

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type ConverseEnvelope struct {
	System   json.RawMessage   `json:"system"`
	Messages []ConverseMessage `json:"messages"`
}

type ConverseMessage struct {
	Role    string            `json:"role"`
	Content []json.RawMessage `json:"content"`
}

type contentBlockProbe struct {
	Text    *string `json:"text"`
	ToolUse *struct {
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	} `json:"toolUse"`
}

type Violation struct {
	Reason    string
	SessionID string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("bedrock-guard: loop breaker tripped (%s)", v.Reason)
}

type velocityWindow struct {
	timestamps []time.Time
}

type Guard struct {
	mu           sync.Mutex
	nowFn        func() time.Time
	velocities   map[string]*velocityWindow
	trippedTotal atomic.Int64
}

func New(nowFn func() time.Time) *Guard {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Guard{
		nowFn:      nowFn,
		velocities: make(map[string]*velocityWindow),
	}
}

// InspectConverse validates a Bedrock Converse/ConverseStream request body against:
// 1. Stateless consecutive identical toolUse cycles (A, A, A, A) and 2-step ping-pong loops (A, B, A, B, ...)
// 2. Per-session 60-second turn velocity limits (deriving a deterministic conversation hash when explicitSessionID is empty).
// It also returns the resolved/derived sessionID for downstream session budget tracking.
func (g *Guard) InspectConverse(scope, explicitSessionID string, rawBody []byte, maxIdenticalCycles, maxTurnsPer60s int) (string, *Violation) {
	var env ConverseEnvelope
	if err := json.Unmarshal(rawBody, &env); err != nil {
		return explicitSessionID, nil
	}

	sessionID := explicitSessionID
	if sessionID == "" {
		sessionID = deriveConversationID(env)
	}

	if maxIdenticalCycles > 0 {
		sigs := extractAssistantToolSignatures(env.Messages)
		if toolName, count := trailingIdenticalRun(sigs); count >= maxIdenticalCycles {
			g.trippedTotal.Add(1)
			return sessionID, &Violation{
				SessionID: sessionID,
				Reason:    fmt.Sprintf("identical toolUse %q repeated %d consecutive turns (limit %d)", toolName, count, maxIdenticalCycles),
			}
		}
		if pairDesc, cycles := trailingPingPongCycles(sigs); cycles >= maxIdenticalCycles {
			g.trippedTotal.Add(1)
			return sessionID, &Violation{
				SessionID: sessionID,
				Reason:    fmt.Sprintf("alternating toolUse ping-pong %s repeated %d cycles (limit %d)", pairDesc, cycles, maxIdenticalCycles),
			}
		}
	}

	if maxTurnsPer60s > 0 && sessionID != "" {
		now := g.nowFn()
		cutoff := now.Add(-60 * time.Second)
		key := scope + "|" + sessionID

		g.mu.Lock()
		if len(g.velocities) > 10000 {
			g.evictStaleLocked(cutoff)
		}
		vw, ok := g.velocities[key]
		if !ok {
			vw = &velocityWindow{}
			g.velocities[key] = vw
		}
		kept := vw.timestamps[:0]
		for _, ts := range vw.timestamps {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		vw.timestamps = kept
		if len(vw.timestamps) >= maxTurnsPer60s {
			g.mu.Unlock()
			g.trippedTotal.Add(1)
			return sessionID, &Violation{
				SessionID: sessionID,
				Reason:    fmt.Sprintf("session %q exceeded %d turns within 60s", sessionID, maxTurnsPer60s),
			}
		}
		vw.timestamps = append(vw.timestamps, now)
		g.mu.Unlock()
	}

	return sessionID, nil
}

func (g *Guard) TrippedTotal() int64 {
	return g.trippedTotal.Load()
}

func (g *Guard) evictStaleLocked(cutoff time.Time) {
	for k, vw := range g.velocities {
		if len(vw.timestamps) == 0 || !vw.timestamps[len(vw.timestamps)-1].After(cutoff) {
			delete(g.velocities, k)
		}
	}
}

type toolSig struct {
	name string
	hash string
}

func extractAssistantToolSignatures(msgs []ConverseMessage) []toolSig {
	var out []toolSig
	for _, m := range msgs {
		if m.Role != "assistant" {
			continue
		}
		// Fingerprint all toolUse calls in this assistant turn into a deterministic turn signature.
		var turnNames []string
		h := sha256.New()
		for _, rawBlock := range m.Content {
			var probe contentBlockProbe
			if json.Unmarshal(rawBlock, &probe) != nil || probe.ToolUse == nil {
				continue
			}
			turnNames = append(turnNames, probe.ToolUse.Name)
			h.Write([]byte(probe.ToolUse.Name))
			h.Write([]byte{0})
			h.Write(canonicalJSONBytes(probe.ToolUse.Input))
			h.Write([]byte{0})
		}
		if len(turnNames) > 0 {
			out = append(out, toolSig{
				name: turnNames[0],
				hash: hex.EncodeToString(h.Sum(nil)[:12]),
			})
		}
	}
	return out
}

func canonicalJSONBytes(raw json.RawMessage) []byte {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	// Go's encoding/json sorts map keys lexicographically when marshaling map[string]any.
	b, err := json.Marshal(v)
	if err != nil {
		return raw
	}
	return b
}

func trailingIdenticalRun(sigs []toolSig) (string, int) {
	n := len(sigs)
	if n == 0 {
		return "", 0
	}
	last := sigs[n-1]
	count := 1
	for i := n - 2; i >= 0; i-- {
		if sigs[i].hash == last.hash {
			count++
		} else {
			break
		}
	}
	return last.name, count
}

func trailingPingPongCycles(sigs []toolSig) (string, int) {
	n := len(sigs)
	if n < 4 {
		return "", 0
	}
	b := sigs[n-1]
	a := sigs[n-2]
	if a.hash == b.hash {
		return "", 0
	}
	pairs := 1
	for i := n - 3; i >= 1; i -= 2 {
		if sigs[i].hash == b.hash && sigs[i-1].hash == a.hash {
			pairs++
		} else {
			break
		}
	}
	return fmt.Sprintf("(%s <-> %s)", a.name, b.name), pairs
}

func deriveConversationID(env ConverseEnvelope) string {
	if len(env.Messages) == 0 {
		return ""
	}
	h := sha256.New()
	h.Write(canonicalJSONBytes(env.System))
	h.Write([]byte{0})
	// Anchor on the initial user message so every subsequent turn in the same multi-turn loop hashes identically.
	first := env.Messages[0]
	h.Write([]byte(first.Role))
	for _, blk := range first.Content {
		var probe contentBlockProbe
		if json.Unmarshal(blk, &probe) == nil && probe.Text != nil {
			h.Write([]byte(*probe.Text))
		} else {
			h.Write(blk)
		}
	}
	return "conv-" + hex.EncodeToString(h.Sum(nil)[:8])
}
