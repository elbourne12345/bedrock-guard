package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

func TestLiveEndpointVerifierScriptOfflineSelfTestAndRealStubProxy(t *testing.T) {
	root := repoRootDir(t)
	script := filepath.Join(root, "scripts", "verify-live-endpoint.py")

	// 1. Offline self-test must pass all 7 verification stages with $0.00 and zero external calls.
	cmd := exec.Command("python3", script, "--offline-self-test")
	cmd.Dir = root
	outBytes, err := cmd.CombinedOutput()
	out := string(outBytes)
	if err != nil {
		t.Fatalf("verify-live-endpoint.py --offline-self-test failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"[PASS] 1/7",
		"[PASS] 2/7",
		"[PASS] 3/7",
		"[PASS] 4/7",
		"[PASS] 5/7",
		"[PASS] 6/7",
		"[PASS] 7/7",
		"OK: offline self-test completed all 7 verification stages",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("offline self-test output missing %q:\n%s", want, out)
		}
	}

	// 2. Run verify-live-endpoint.py directly against a REAL Go proxy.Server loaded via env-only config.Load("")
	// (matching CloudFormation & Helm startup) to prove 100% wire, header, and Prometheus metric agreement across all 7 stages!
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(k, "BG_") {
			continue
		}
		prev, had := os.LookupEnv(k)
		_ = os.Unsetenv(k)
		if had {
			kCopy, prevCopy := k, prev
			t.Cleanup(func() { _ = os.Setenv(kCopy, prevCopy) })
		}
	}
	t.Setenv("BG_UPSTREAM_MODE", "stub")
	t.Setenv("BG_PRIMARY_REGION", "eu-west-2")
	t.Setenv("BG_BUDGET_HOURLY_USD", "0.05")
	t.Setenv("BG_BUDGET_DAILY_USD", "0.25")
	t.Setenv("BG_AUTO_CACHE_MIN_CHARS", "4096")

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config.Load(\"\"): %v", err)
	}
	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("load catalog: %v", err)
	}
	rt, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	ldg := ledger.NewMemory(cfg, nil)
	defer ldg.Close()
	srv := proxy.NewServer(cfg, cat, rt, ldg, loopguard.New(nil), nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	stubCmd := exec.Command(
		"python3",
		script,
		"--offline-against-stub-endpoint", ts.URL,
		"--expect-backend", "memory",
		"--verify-prompt-cache",
		"--trip-budget-cap",
	)
	stubCmd.Dir = root
	stubOutBytes, stubErr := stubCmd.CombinedOutput()
	stubOut := string(stubOutBytes)
	if stubErr != nil {
		t.Fatalf("verify-live-endpoint.py against real stub proxy.Server failed: %v\n%s", stubErr, stubOut)
	}
	for _, want := range []string{"[PASS] 1/7", "[PASS] 2/7", "[PASS] 3/7", "[PASS] 4/7", "[PASS] 5/7", "[PASS] 6/7", "[PASS] 7/7"} {
		if !strings.Contains(stubOut, want) {
			t.Fatalf("real stub proxy verification missing %q:\n%s", want, stubOut)
		}
	}

	// 3. Missing opt-in, abbreviated flags, non-loopback stub URLs, unknown flags, bad URLs, and oversized budget ceilings must fail closed.
	badArgs := [][]string{
		{},
		{"--endpoint", "http://127.0.0.1:9"},
		{"--offline"},
		{"--confirm", "--endpoint", "http://127.0.0.1:9"},
		{"--offline-self-test", "--dryrun"},
		{"--offline-self-test", "--endpoint", "http://127.0.0.1:8080"},
		{"--offline-against-stub-endpoint", "http://example.com:8080"},
		{"--offline-against-stub-endpoint", ts.URL, "--endpoint", ts.URL},
		{"--confirm-live-aws"},
		{"--confirm-live-aws", "--endpoint", "ftp://127.0.0.1:8080"},
		{"--confirm-live-aws", "--endpoint", "http://user:secret@127.0.0.1:8080"},
		{"--confirm-live-aws", "--endpoint", "http://127.0.0.1:8080?foo=bar"},
		{"--offline-self-test", "--region", "eu_west_2"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "0"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "10.0"},
	}
	for _, args := range badArgs {
		cmdArgs := append([]string{script}, args...)
		c := exec.Command("python3", cmdArgs...)
		c.Dir = root
		bOut, bErr := c.CombinedOutput()
		if bErr == nil {
			t.Fatalf("expected args %v to fail closed, but exited 0:\n%s", args, string(bOut))
		}
	}
}

func TestLiveE2ERunbookPolicyJSONAndDeploymentTmpMounts(t *testing.T) {
	root := repoRootDir(t)

	// 1. Validate embedded IAM policy JSON in LIVE_AWS_E2E_VERIFICATION.md.
	runbookBytes, err := os.ReadFile(filepath.Join(root, "LIVE_AWS_E2E_VERIFICATION.md"))
	if err != nil {
		t.Fatalf("read LIVE_AWS_E2E_VERIFICATION.md: %v", err)
	}
	runbook := string(runbookBytes)
	const jsonStartTag = "```json\n"
	start := strings.Index(runbook, jsonStartTag)
	if start < 0 {
		t.Fatalf("LIVE_AWS_E2E_VERIFICATION.md missing ```json IAM policy block")
	}
	rest := runbook[start+len(jsonStartTag):]
	end := strings.Index(rest, "\n```")
	if end < 0 {
		t.Fatalf("unterminated ```json block in LIVE_AWS_E2E_VERIFICATION.md")
	}
	var policyDoc struct {
		Version   string           `json:"Version"`
		Statement []map[string]any `json:"Statement"`
	}
	if err := json.Unmarshal([]byte(rest[:end]), &policyDoc); err != nil {
		t.Fatalf("invalid IAM policy JSON in LIVE_AWS_E2E_VERIFICATION.md: %v", err)
	}
	if policyDoc.Version != "2012-10-17" || len(policyDoc.Statement) < 5 {
		t.Fatalf("unexpected IAM policy structure: version=%q statements=%d", policyDoc.Version, len(policyDoc.Statement))
	}

	// 2. Verify CloudFormation template includes CpuArchitecture (X86_64/ARM64), ProxySelfIngress, and /tmp MountPoints.
	cfnBytes, err := os.ReadFile(filepath.Join(root, "deploy", "cloudformation", "fargate.yaml"))
	if err != nil {
		t.Fatalf("read fargate.yaml: %v", err)
	}
	cfn := string(cfnBytes)
	for _, needle := range []string{
		"CpuArchitecture:",
		"\"ARM64\"",
		"ProxySelfIngress:",
		"SourceSecurityGroupId: !Ref ProxySecurityGroup",
		"ContainerPath: /tmp",
	} {
		if !strings.Contains(cfn, needle) {
			t.Fatalf("deploy/cloudformation/fargate.yaml missing expected live-AWS hardening %q", needle)
		}
	}

	// 3. Verify rendered Helm Deployment mounts emptyDir at /tmp alongside readOnlyRootFilesystem: true.
	rawTmplBytes, err := os.ReadFile(filepath.Join(root, "deploy", "helm", "bedrock-guard", "templates", "all.yaml"))
	if err != nil {
		t.Fatalf("read templates/all.yaml: %v", err)
	}
	rendered, err := renderHelmManifests(string(rawTmplBytes), loadHelmValues(t, root), "bedrock-guard")
	if err != nil {
		t.Fatalf("render helm chart: %v", err)
	}
	docs := decodeYAMLDocs(t, rendered)
	var sawTmpMount, sawTmpVolume bool
	for _, doc := range docs {
		if doc["kind"] != "Deployment" {
			continue
		}
		podSpec := doc["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		for _, v := range podSpec["volumes"].([]any) {
			vm := v.(map[string]any)
			if vm["name"] == "tmp" {
				if _, ok := vm["emptyDir"]; ok {
					sawTmpVolume = true
				}
			}
		}
		containers := podSpec["containers"].([]any)
		for _, m := range containers[0].(map[string]any)["volumeMounts"].([]any) {
			mm := m.(map[string]any)
			if mm["name"] == "tmp" && mm["mountPath"] == "/tmp" {
				sawTmpMount = true
			}
		}
	}
	if !sawTmpMount || !sawTmpVolume {
		t.Fatalf("rendered Helm Deployment missing /tmp emptyDir mount (mount=%v volume=%v)", sawTmpMount, sawTmpVolume)
	}
}
