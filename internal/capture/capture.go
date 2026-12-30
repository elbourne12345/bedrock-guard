package capture

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

var (
	awsKeyRe = regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)
	jwtRe    = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`)
	bearerRe = regexp.MustCompile(`\bBearer\s+[A-Za-z0-9._~+/-]{12,}=*`)
	emailRe  = regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,24}\b`)
	ninoRe   = regexp.MustCompile(`\b(?:[A-CEGHJ-PR-TW-Z]{2}|QQ)\s?[0-9]{2}\s?[0-9]{2}\s?[0-9]{2}\s?[A-D]\b`)
	cardRe   = regexp.MustCompile(`\b(?:\d[ -]?){13,19}\b`)
	phoneRe  = regexp.MustCompile(`(?:\+\d{1,3}[\s-]?\d{2,4}[\s-]?\d{3,4}[\s-]?\d{3,4}|\b07\d{3}[\s-]?\d{6}\b)`)
)

var sharedConverseFields = []string{
	"system",
	"inferenceConfig",
	"toolConfig",
	"guardrailConfig",
	"performanceConfig",
	"additionalModelRequestFields",
}

// Redactor pseudonymizes PII consistently across turns using the same token templates as bedrock-upgrade-tester.
type Redactor struct {
	mu   sync.Mutex
	maps map[string]map[string]string
}

func NewRedactor() *Redactor {
	return &Redactor{maps: make(map[string]map[string]string)}
}

func (r *Redactor) token(category, original, format string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	bucket, ok := r.maps[category]
	if !ok {
		bucket = make(map[string]string)
		r.maps[category] = bucket
	}
	if tok, exists := bucket[original]; exists {
		return tok
	}
	tok := fmt.Sprintf(format, len(bucket)+1)
	bucket[original] = tok
	return tok
}

func (r *Redactor) ScrubString(s string) string {
	out := awsKeyRe.ReplaceAllStringFunc(s, func(m string) string {
		return r.token("aws_key", m, "AKIA00000000REDACT%02d")
	})
	out = jwtRe.ReplaceAllStringFunc(out, func(m string) string {
		return r.token("jwt", m, "[REDACTED_JWT_%03d]")
	})
	out = bearerRe.ReplaceAllStringFunc(out, func(m string) string {
		return r.token("bearer", m, "Bearer [REDACTED_TOKEN_%03d]")
	})
	out = emailRe.ReplaceAllStringFunc(out, func(m string) string {
		return r.token("email", strings.ToLower(m), "email-%03d@redacted.invalid")
	})
	out = ninoRe.ReplaceAllStringFunc(out, func(m string) string {
		return r.token("nino", m, "[REDACTED_NINO_%03d]")
	})
	out = cardRe.ReplaceAllStringFunc(out, func(m string) string {
		cand := strings.TrimSpace(m)
		if passesLuhn(cand) {
			var digits strings.Builder
			for _, ch := range cand {
				if ch >= '0' && ch <= '9' {
					digits.WriteRune(ch)
				}
			}
			return r.token("card", digits.String(), "[REDACTED_CARD_%03d]")
		}
		return m
	})
	out = phoneRe.ReplaceAllStringFunc(out, func(m string) string {
		return r.token("phone", m, "[REDACTED_PHONE_%03d]")
	})
	return out
}

func (r *Redactor) ScrubValue(v any) any {
	switch val := v.(type) {
	case string:
		return r.ScrubString(val)
	case []any:
		res := make([]any, len(val))
		for i, item := range val {
			res[i] = r.ScrubValue(item)
		}
		return res
	case map[string]any:
		res := make(map[string]any, len(val))
		for k, item := range val {
			res[k] = r.ScrubValue(item)
		}
		return res
	default:
		return v
	}
}

func passesLuhn(raw string) bool {
	var digits []int
	for _, ch := range raw {
		if ch >= '0' && ch <= '9' {
			digits = append(digits, int(ch-'0'))
		}
	}
	if len(digits) < 13 || len(digits) > 19 {
		return false
	}
	total := 0
	parity := len(digits) % 2
	for idx, d := range digits {
		val := d
		if idx%2 == parity {
			val *= 2
			if val > 9 {
				val -= 9
			}
		}
		total += val
	}
	return total%10 == 0
}

// Sink writes staging JSONL records in the exact captureVersion="1" format consumed by bedrock-upgrade compile-capture.
type Sink struct {
	path     string
	scrubPII bool
	redactor *Redactor
	writeMu  *sync.Mutex
}

func NewSink(path string, scrubPII bool) (*Sink, error) {
	return ReconfigureSink(nil, path, scrubPII)
}

// ReconfigureSink validates and prepares a capture Sink for initial startup or SIGHUP reload.
// When the target path is unchanged from prev, it shares the underlying file write mutex and
// pseudonym Redactor map while applying the updated scrubPII setting race-freely.
func ReconfigureSink(prev *Sink, path string, scrubPII bool) (*Sink, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create capture dir: %w", err)
	}
	f, err := openSecureCaptureFile(path)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	if prev != nil && prev.path == path {
		return &Sink{
			path:     path,
			scrubPII: scrubPII,
			redactor: prev.redactor,
			writeMu:  prev.writeMu,
		}, nil
	}
	return &Sink{
		path:     path,
		scrubPII: scrubPII,
		redactor: NewRedactor(),
		writeMu:  &sync.Mutex{},
	}, nil
}

func (s *Sink) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

func (s *Sink) ScrubPII() bool {
	if s == nil {
		return false
	}
	return s.scrubPII
}

func openSecureCaptureFile(path string) (*os.File, error) {
	if linfo, err := os.Lstat(path); err == nil {
		if linfo.Mode()&os.ModeSymlink != 0 || !linfo.Mode().IsRegular() {
			return nil, fmt.Errorf("capture path %q must be a regular file (symlinks and special files are refused)", path)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !finfo.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("capture path %q is not a regular file", path)
	}
	if finfo.Mode().Perm() != 0o600 {
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("tighten capture file permissions on %q: %w", path, err)
		}
	}
	return f, nil
}

func (s *Sink) Record(operation, modelID string, rawReq []byte, turn map[string]any) error {
	if s == nil {
		return nil
	}
	var reqFull map[string]any
	if err := json.Unmarshal(rawReq, &reqFull); err != nil {
		return err
	}
	reqFiltered := make(map[string]any)
	for _, f := range sharedConverseFields {
		if v, ok := reqFull[f]; ok {
			reqFiltered[f] = v
		}
	}
	if msgs, ok := reqFull["messages"]; ok {
		reqFiltered["messages"] = msgs
	} else {
		reqFiltered["messages"] = []any{}
	}

	record := map[string]any{
		"captureVersion": "1",
		"capturedAt":     time.Now().UTC().Format(time.RFC3339Nano),
		"operation":      operation,
		"modelId":        modelID,
		"request":        reqFiltered,
		"turn":           turn,
	}

	var toEncode any = record
	if s.scrubPII {
		// Round-trip through generic map[string]any so nested typed structs/maps are uniformly scrubbed.
		rawRec, err := json.Marshal(record)
		if err != nil {
			return err
		}
		var generic any
		if err := json.Unmarshal(rawRec, &generic); err != nil {
			return err
		}
		toEncode = s.redactor.ScrubValue(generic)
	}

	line, err := json.Marshal(toEncode)
	if err != nil {
		return err
	}
	line = append(line, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	f, err := openSecureCaptureFile(s.path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(line)
	return err
}
