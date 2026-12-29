package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

func TestLiveEndpointVerifierScriptOfflineSelfTestAndMultiReplicaStubCluster(t *testing.T) {
	root := repoRootDir(t)
	script := filepath.Join(root, "scripts", "verify-live-endpoint.py")

	// 1. Offline self-test must pass all 7 verification stages AND internal two-scope / NaN / missing-backend / paginated-DDB regressions.
	cmd := exec.Command("python3", script, "--offline-self-test")
	cmd.Dir = root
	outBytes, err := cmd.CombinedOutput()
	out := string(outBytes)
	if err != nil {
		t.Fatalf("verify-live-endpoint.py --offline-self-test failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"[PASS] 1/7 Control plane & safety fuse verified across 1 replica(s) (backend=unknown",
		"[PASS] 2/7",
		"[PASS] 3/7",
		"[PASS] 4/7",
		"[PASS] 5/7",
		"[PASS] 6/7",
		"[PASS] 7/7 Shared USD budget circuit breaker tripped 429 across all 1 replica(s), DynamoDB table bedrock-guard-e2e-ledger audited",
		"OK: offline self-test completed all 7 verification stages and safety regressions",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("offline self-test output missing %q:\n%s", want, out)
		}
	}

	// 2. Spin up TWO independent Go proxy.Server replicas (each with its own process-local /metrics and loopGuard,
	//    sharing one budget ledger) behind a strict round-robin ALB httptest.Server!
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
	rt1, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("new router 1: %v", err)
	}
	rt2, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("new router 2: %v", err)
	}
	sharedLedger := ledger.NewMemory(cfg, nil)
	defer sharedLedger.Close()

	srv1 := proxy.NewServer(cfg, cat, rt1, sharedLedger, loopguard.New(nil), nil)
	srv2 := proxy.NewServer(cfg, cat, rt2, sharedLedger, loopguard.New(nil), nil)
	ts1 := httptest.NewServer(srv1)
	defer ts1.Close()
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()

	u1, _ := url.Parse(ts1.URL)
	u2, _ := url.Parse(ts2.URL)
	rp1 := httputil.NewSingleHostReverseProxy(u1)
	rp2 := httputil.NewSingleHostReverseProxy(u2)
	var rrSeq atomic.Uint64
	alb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rrSeq.Add(1)%2 == 1 {
			rp1.ServeHTTP(w, r)
			return
		}
		rp2.ServeHTTP(w, r)
	}))
	defer alb.Close()

	stubCmd := exec.Command(
		"python3",
		script,
		"--offline-against-stub-endpoint", alb.URL,
		"--expected-replicas", "2",
		"--replica-endpoints", ts1.URL+","+ts2.URL,
		"--expect-backend", "memory",
		"--verify-prompt-cache",
		"--trip-budget-cap",
	)
	stubCmd.Dir = root
	stubOutBytes, stubErr := stubCmd.CombinedOutput()
	stubOut := string(stubOutBytes)
	if stubErr != nil {
		t.Fatalf("verify-live-endpoint.py against 2-replica ALB stub cluster failed: %v\n%s", stubErr, stubOut)
	}
	for _, want := range []string{
		"[PASS] 1/7 Control plane & safety fuse verified across 2 replica(s) (backend=memory, hourlyLimitUsd=$0.05)",
		"[PASS] 2/7",
		"[PASS] 3/7",
		"[PASS] 4/7",
		"[PASS] 5/7",
		"[PASS] 6/7",
		"[PASS] 7/7 Shared USD budget circuit breaker tripped 429 across all 2 replica(s)",
	} {
		if !strings.Contains(stubOut, want) {
			t.Fatalf("2-replica stub cluster verification missing %q:\n%s", want, stubOut)
		}
	}

	// 3. Negative control WITH --trip-budget-cap enabled: if the ALB routes 100% of traffic to replica 1
	//    (sending zero ALB requests to replica 2), verification MUST still fail on ALB participation
	//    even though both replicas share the capped ledger and would reject direct post-cap probes!
	capLedger := ledger.NewMemory(cfg, nil)
	defer capLedger.Close()
	c1Rt, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("new c1Rt: %v", err)
	}
	c2Rt, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("new c2Rt: %v", err)
	}
	capTS1 := httptest.NewServer(proxy.NewServer(cfg, cat, c1Rt, capLedger, loopguard.New(nil), nil))
	defer capTS1.Close()
	capTS2 := httptest.NewServer(proxy.NewServer(cfg, cat, c2Rt, capLedger, loopguard.New(nil), nil))
	defer capTS2.Close()

	capU1, _ := url.Parse(capTS1.URL)
	capRP1 := httputil.NewSingleHostReverseProxy(capU1)
	oneSidedALB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capRP1.ServeHTTP(w, r)
	}))
	defer oneSidedALB.Close()

	oneSidedCmd := exec.Command(
		"python3",
		script,
		"--offline-against-stub-endpoint", oneSidedALB.URL,
		"--expected-replicas", "2",
		"--replica-endpoints", capTS1.URL+","+capTS2.URL,
		"--expect-backend", "memory",
		"--trip-budget-cap",
	)
	oneSidedCmd.Dir = root
	oneSidedOutBytes, oneSidedErr := oneSidedCmd.CombinedOutput()
	oneSidedOut := string(oneSidedOutBytes)
	if oneSidedErr == nil {
		t.Fatalf("expected one-sided ALB with --trip-budget-cap to fail participation check, but exited 0:\n%s", oneSidedOut)
	}
	if !strings.Contains(oneSidedOut, "ALB participation failure") || !strings.Contains(oneSidedOut, capTS2.URL) {
		t.Fatalf("expected specific ALB participation failure naming %s, got:\n%s", capTS2.URL, oneSidedOut)
	}

	// 4. Conflicting replica caps ($0.05 vs $0.40, both under $0.50 ceiling) must fail preflight in BOTH replica orders
	//    with zero inference requests sent!
	cfg40 := cfg
	cfg40Scopes := make(map[string]config.ScopeConfig, len(cfg.Scopes))
	for k, v := range cfg.Scopes {
		cfg40Scopes[k] = v
	}
	sc40 := cfg40Scopes["default"]
	sc40.HourlyUSD = 0.40
	cfg40Scopes["default"] = sc40
	cfg40.Scopes = cfg40Scopes

	rt40, err := router.New(context.Background(), cfg40, router.Options{})
	if err != nil {
		t.Fatalf("new rt40: %v", err)
	}
	ldg40 := ledger.NewMemory(cfg40, nil)
	defer ldg40.Close()
	var conflictReqs atomic.Int64
	srv40 := proxy.NewServer(cfg40, cat, rt40, ldg40, loopguard.New(nil), nil)
	ts40 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path != "/mcp" {
			conflictReqs.Add(1)
		}
		srv40.ServeHTTP(w, r)
	}))
	defer ts40.Close()

	for _, replicaList := range []string{
		capTS1.URL + "," + ts40.URL,
		ts40.URL + "," + capTS1.URL,
	} {
		conflictCmd := exec.Command(
			"python3",
			script,
			"--offline-against-stub-endpoint", oneSidedALB.URL,
			"--expected-replicas", "2",
			"--replica-endpoints", replicaList,
			"--expect-backend", "memory",
			"--max-allowed-hourly-budget-usd", "0.50",
		)
		conflictCmd.Dir = root
		cOutBytes, cErr := conflictCmd.CombinedOutput()
		cOut := string(cOutBytes)
		if cErr == nil {
			t.Fatalf("expected conflicting replica caps (%s) to fail preflight, but exited 0:\n%s", replicaList, cOut)
		}
		if !strings.Contains(cOut, "conflicting hourlyLimitUsd across endpoints") {
			t.Fatalf("expected conflicting hourlyLimitUsd error for (%s), got:\n%s", replicaList, cOut)
		}
		if got := conflictReqs.Load(); got != 0 {
			t.Fatalf("expected 0 inference requests during conflicting-cap preflight abort, got %d", got)
		}
	}

	// 4. Missing opt-in, non-default --scope, NaN/Inf ceilings, abbreviated flags, mismatched replica counts, and bad URLs must fail closed.
	badArgs := [][]string{
		{},
		{"--endpoint", "http://127.0.0.1:9"},
		{"--offline"},
		{"--confirm", "--endpoint", "http://127.0.0.1:9"},
		{"--offline-self-test", "--dryrun"},
		{"--offline-self-test", "--scope", "test"},
		{"--offline-against-stub-endpoint", ts1.URL, "--scope", "test"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "nan"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "NaN"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "inf"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "-inf"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "0"},
		{"--offline-self-test", "--max-allowed-hourly-budget-usd", "10.0"},
		{"--offline-self-test", "--endpoint", "http://127.0.0.1:8080"},
		{"--offline-against-stub-endpoint", "http://example.com:8080"},
		{"--offline-against-stub-endpoint", alb.URL, "--expected-replicas", "2"},
		{"--offline-against-stub-endpoint", alb.URL, "--expected-replicas", "2", "--replica-endpoints", ts1.URL + "," + ts1.URL},
		{"--confirm-live-aws"},
		{"--confirm-live-aws", "--endpoint", "ftp://127.0.0.1:8080"},
		{"--confirm-live-aws", "--endpoint", "http://user:secret@127.0.0.1:8080"},
		{"--confirm-live-aws", "--endpoint", "http://127.0.0.1:8080?foo=bar"},
		{"--offline-self-test", "--region", "eu_west_2"},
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
