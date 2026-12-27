package capture_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/capture"
)

func TestConsistentPIIRedactionAndFilePermissions(t *testing.T) {
	r := capture.NewRedactor()

	// Referential integrity: same email/key across turns maps to the exact same token
	t1 := r.ScrubString("User Jane@Example.com leaked AKIAIOSFODNN7EXAMPLE and NINO AB123456C and phone 07700 900123")
	t2 := r.ScrubString("Reply sent to jane@example.com about key AKIAIOSFODNN7EXAMPLE")

	if !strings.Contains(t1, "email-001@redacted.invalid") || !strings.Contains(t2, "email-001@redacted.invalid") {
		t.Fatalf("expected consistent email pseudonymization:\nt1=%s\nt2=%s", t1, t2)
	}
	if !strings.Contains(t1, "AKIA00000000REDACT01") || !strings.Contains(t2, "AKIA00000000REDACT01") {
		t.Fatalf("expected consistent AWS key pseudonymization:\nt1=%s\nt2=%s", t1, t2)
	}
	if !strings.Contains(t1, "[REDACTED_NINO_001]") || !strings.Contains(t1, "[REDACTED_PHONE_001]") {
		t.Fatalf("expected UK NINO and phone scrubbed: %s", t1)
	}

	tmp := t.TempDir()
	outPath := filepath.Join(tmp, "sub", "trace.jsonl")
	sink, err := capture.NewSink(outPath, true)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	err = sink.Record("Converse", "anthropic.claude-sonnet-4-20250514-v1:0",
		[]byte(`{"messages":[{"role":"user","content":[{"text":"card 4532 0151 1283 0366"}]}],"unknownDropped":true}`),
		map[string]any{"stopReason": "end_turn"},
	)
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on capture JSONL, got %o", info.Mode().Perm())
	}
	raw, _ := os.ReadFile(outPath)
	if strings.Contains(string(raw), "4532") || !strings.Contains(string(raw), "[REDACTED_CARD_001]") {
		t.Fatalf("expected Luhn card redacted, got: %s", string(raw))
	}
	if strings.Contains(string(raw), "unknownDropped") {
		t.Fatalf("expected non-Converse top-level fields filtered for compile-capture compatibility")
	}

	// Pre-existing permissive file (0644 / 0666) must be tightened to 0600 on NewSink and re-tightened on Record
	preExisting := filepath.Join(tmp, "preexisting.jsonl")
	if err := os.WriteFile(preExisting, []byte{}, 0o644); err != nil {
		t.Fatalf("write preexisting: %v", err)
	}
	if err := os.Chmod(preExisting, 0o666); err != nil {
		t.Fatalf("chmod 0666: %v", err)
	}
	sink2, err := capture.NewSink(preExisting, true)
	if err != nil {
		t.Fatalf("NewSink on pre-existing file: %v", err)
	}
	if st, _ := os.Stat(preExisting); st.Mode().Perm() != 0o600 {
		t.Fatalf("expected NewSink to tighten pre-existing 0666 file to 0600, got %o", st.Mode().Perm())
	}
	// Loosen permissions mid-run and ensure Record tightens them back to 0600
	_ = os.Chmod(preExisting, 0o644)
	if err := sink2.Record("Converse", "amazon.nova-micro-v1:0", []byte(`{"messages":[]}`), map[string]any{"stopReason": "end_turn"}); err != nil {
		t.Fatalf("Record after loosen: %v", err)
	}
	if st, _ := os.Stat(preExisting); st.Mode().Perm() != 0o600 {
		t.Fatalf("expected Record to re-tighten 0644 file to 0600, got %o", st.Mode().Perm())
	}

	// Symlink capture target must be refused
	symlinkPath := filepath.Join(tmp, "symlink.jsonl")
	if err := os.Symlink(preExisting, symlinkPath); err == nil {
		if _, symErr := capture.NewSink(symlinkPath, true); symErr == nil {
			t.Fatalf("expected NewSink to refuse symlink capture target")
		}
	}
}
