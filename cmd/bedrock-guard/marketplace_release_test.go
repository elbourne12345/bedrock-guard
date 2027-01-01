package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"text/template"

	"github.com/elbourne12345/bedrock-guard/internal/config"
	"gopkg.in/yaml.v3"
)

func repoRootDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	root := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("failed to locate repo root from %s: %v", wd, err)
	}
	return root
}

func renderHelmManifests(rawTemplate string, values map[string]any, releaseName string) (string, error) {
	funcs := template.FuncMap{
		"default": func(defVal, val any) any {
			switch v := val.(type) {
			case nil:
				return defVal
			case string:
				if v == "" {
					return defVal
				}
			case bool:
				if !v {
					return defVal
				}
			case int:
				if v == 0 {
					return defVal
				}
			}
			return val
		},
		"trim":   strings.TrimSpace,
		"printf": fmt.Sprintf,
		"quote": func(v any) string {
			if v == nil {
				return "\"\""
			}
			return strconv.Quote(fmt.Sprint(v))
		},
		"toYaml": func(v any) (string, error) {
			b, err := yaml.Marshal(v)
			if err != nil {
				return "", err
			}
			return strings.TrimRight(string(b), "\n"), nil
		},
		"nindent": func(spaces int, s string) string {
			pad := strings.Repeat(" ", spaces)
			lines := strings.Split(s, "\n")
			for i, l := range lines {
				lines[i] = pad + l
			}
			return "\n" + strings.Join(lines, "\n")
		},
		"int": func(v any) (int, error) {
			switch n := v.(type) {
			case int:
				return n, nil
			case int64:
				return int(n), nil
			case float64:
				return int(n), nil
			case string:
				return strconv.Atoi(n)
			default:
				return 0, fmt.Errorf("unsupported int(%T)", v)
			}
		},
		"gt": func(a, b int) bool { return a > b },
		"and": func(args ...any) bool {
			for _, a := range args {
				if !helmTruthy(a) {
					return false
				}
			}
			return true
		},
		"or": func(args ...any) bool {
			for _, a := range args {
				if helmTruthy(a) {
					return true
				}
			}
			return false
		},
		"not": func(a any) bool { return !helmTruthy(a) },
		"index": func(m any, key string) any {
			if mp, ok := m.(map[string]any); ok {
				return mp[key]
			}
			return nil
		},
		"fail": func(msg string) (string, error) {
			return "", errors.New(msg)
		},
	}

	tmpl, err := template.New("all.yaml").Funcs(funcs).Parse(rawTemplate)
	if err != nil {
		return "", err
	}
	ctx := map[string]any{
		"Values": values,
		"Release": map[string]any{
			"Name": releaseName,
		},
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, ctx); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func helmTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case int:
		return x != 0
	default:
		return true
	}
}

func decodeYAMLDocs(t *testing.T, rendered string) []map[string]any {
	t.Helper()
	dec := yaml.NewDecoder(strings.NewReader(rendered))
	var docs []map[string]any
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered YAML: %v\n--- rendered ---\n%s", err, rendered)
		}
		if len(doc) > 0 {
			docs = append(docs, doc)
		}
	}
	return docs
}

func loadHelmValues(t *testing.T, root string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "deploy", "helm", "bedrock-guard", "values.yaml"))
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	var vals map[string]any
	if err := yaml.Unmarshal(raw, &vals); err != nil {
		t.Fatalf("unmarshal values.yaml: %v", err)
	}
	return vals
}

func loadConfigFromRenderedDeploymentEnv(t *testing.T, docs []map[string]any) config.Config {
	t.Helper()
	// Clear any inherited BG_* environment variables so config.Load("") only sees container env.
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(k, "BG_") {
			continue
		}
		prev, had := os.LookupEnv(k)
		if err := os.Unsetenv(k); err != nil {
			t.Fatalf("unsetenv %s: %v", k, err)
		}
		if had {
			kCopy, prevCopy := k, prev
			t.Cleanup(func() { _ = os.Setenv(kCopy, prevCopy) })
		}
	}

	var envList []any
	for _, doc := range docs {
		if doc["kind"] != "Deployment" {
			continue
		}
		containers := doc["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)
		envList = containers[0].(map[string]any)["env"].([]any)
		break
	}
	if len(envList) == 0 {
		t.Fatalf("no container env found in rendered Deployment")
	}
	for _, item := range envList {
		ev := item.(map[string]any)
		name, _ := ev["name"].(string)
		val := fmt.Sprint(ev["value"])
		t.Setenv(name, val)
	}

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config.Load(\"\") on rendered Deployment env failed: %v", err)
	}
	return cfg
}

func TestHelmRenderedServiceAndReplicaBackendGuard(t *testing.T) {
	root := repoRootDir(t)
	rawTmplBytes, err := os.ReadFile(filepath.Join(root, "deploy", "helm", "bedrock-guard", "templates", "all.yaml"))
	if err != nil {
		t.Fatalf("read templates/all.yaml: %v", err)
	}
	rawTmpl := string(rawTmplBytes)

	// 1. Default values.yaml must use single-replica in-memory mode and render Service bedrock-guard-bedrock-guard.
	vals := loadHelmValues(t, root)
	rendered, err := renderHelmManifests(rawTmpl, vals, "bedrock-guard")
	if err != nil {
		t.Fatalf("render default helm chart: %v", err)
	}
	docs := decodeYAMLDocs(t, rendered)
	if len(docs) != 3 {
		t.Fatalf("expected 3 YAML documents (Deployment, ServiceAccount, Service), got %d", len(docs))
	}

	var foundDeploy, foundSA, foundSvc bool
	for _, doc := range docs {
		kind, _ := doc["kind"].(string)
		meta, _ := doc["metadata"].(map[string]any)
		name, _ := meta["name"].(string)
		switch kind {
		case "Deployment":
			foundDeploy = true
			if name != "bedrock-guard-bedrock-guard" {
				t.Fatalf("Deployment metadata.name = %q, want bedrock-guard-bedrock-guard", name)
			}
			spec := doc["spec"].(map[string]any)
			if replicas, _ := spec["replicas"].(int); replicas != 1 {
				t.Fatalf("default Deployment spec.replicas = %v, want 1 for in-memory backend", spec["replicas"])
			}
			podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
			if saName, _ := podSpec["serviceAccountName"].(string); saName != "bedrock-guard-bedrock-guard" {
				t.Fatalf("Deployment serviceAccountName = %q, want bedrock-guard-bedrock-guard", saName)
			}
			containers := podSpec["containers"].([]any)
			c0 := containers[0].(map[string]any)
			wantVer := readExpectedReleaseVersion(t, root)
			wantImg := "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:" + wantVer
			if img, _ := c0["image"].(string); img != wantImg {
				t.Fatalf("container image = %q, want %q", img, wantImg)
			}
		case "ServiceAccount":
			foundSA = true
			if name != "bedrock-guard-bedrock-guard" {
				t.Fatalf("ServiceAccount metadata.name = %q, want bedrock-guard-bedrock-guard", name)
			}
		case "Service":
			foundSvc = true
			if name != "bedrock-guard-bedrock-guard" {
				t.Fatalf("Service metadata.name = %q, want bedrock-guard-bedrock-guard", name)
			}
			spec := doc["spec"].(map[string]any)
			ports := spec["ports"].([]any)
			p0 := ports[0].(map[string]any)
			if port, _ := p0["port"].(int); port != 8080 {
				t.Fatalf("Service port = %v, want 8080", p0["port"])
			}
		}
	}
	if !foundDeploy || !foundSA || !foundSvc {
		t.Fatalf("missing expected Kubernetes kinds: deploy=%v sa=%v svc=%v", foundDeploy, foundSA, foundSvc)
	}

	singleCfg := loadConfigFromRenderedDeploymentEnv(t, docs)
	if singleCfg.State.Backend != "memory" {
		t.Fatalf("default single-replica loaded config State.Backend = %q, want memory", singleCfg.State.Backend)
	}

	// Verify runbook Service DNS and multi-replica BG_STATE_BACKEND=dynamodb documentation.
	runbookBytes, err := os.ReadFile(filepath.Join(root, "AWS_MARKETPLACE_DEPLOYMENT.md"))
	if err != nil {
		t.Fatalf("read AWS_MARKETPLACE_DEPLOYMENT.md: %v", err)
	}
	runbook := string(runbookBytes)
	const expectedClusterURL = "http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080"
	const staleClusterURL = "http://bedrock-guard.bedrock-guard.svc.cluster.local:8080"
	if !strings.Contains(runbook, expectedClusterURL) {
		t.Fatalf("AWS_MARKETPLACE_DEPLOYMENT.md missing expected Helm Service URL %q", expectedClusterURL)
	}
	if strings.Contains(runbook, staleClusterURL) {
		t.Fatalf("AWS_MARKETPLACE_DEPLOYMENT.md still contains stale Helm Service URL %q", staleClusterURL)
	}
	if !strings.Contains(runbook, "--set env.BG_STATE_BACKEND=dynamodb") {
		t.Fatalf("AWS_MARKETPLACE_DEPLOYMENT.md Section 3.4 missing --set env.BG_STATE_BACKEND=dynamodb")
	}

	// 2. replicaCount > 1 must fail fast unless BOTH exact BG_STATE_BACKEND=dynamodb AND unpadded BG_DYNAMODB_TABLE are set,
	// and padded or unsupported backend/table strings must fail rendering even on single-replica deployments.
	invalidHelmCases := []struct {
		name     string
		replicas int
		edit     func(v map[string]any)
	}{
		{
			name:     "multi_no_backend_no_table",
			replicas: 2,
			edit:     func(v map[string]any) {},
		},
		{
			name:     "multi_table_only_missing_BG_STATE_BACKEND",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "bedrock-guard-ledger"
			},
		},
		{
			name:     "multi_table_with_explicit_memory_backend",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "bedrock-guard-ledger"
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "memory"
			},
		},
		{
			name:     "multi_padded_BG_STATE_BACKEND",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "bedrock-guard-ledger"
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = " dynamodb "
			},
		},
		{
			name:     "multi_padded_BG_DYNAMODB_TABLE",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "dynamodb"
				v["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = " bedrock-guard-ledger "
			},
		},
		{
			name:     "multi_dynamodb_backend_with_missing_table",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "dynamodb"
			},
		},
		{
			name:     "multi_dynamodb_backend_with_whitespace_table",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "dynamodb"
				v["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "   "
			},
		},
		{
			name:     "multi_nil_env_map",
			replicas: 2,
			edit: func(v map[string]any) {
				v["env"] = nil
			},
		},
		{
			name:     "single_padded_memory_backend",
			replicas: 1,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = " memory "
			},
		},
		{
			name:     "single_unsupported_backend",
			replicas: 1,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "redis"
			},
		},
		{
			name:     "single_dynamodb_without_table",
			replicas: 1,
			edit: func(v map[string]any) {
				v["env"].(map[string]any)["BG_STATE_BACKEND"] = "dynamodb"
			},
		},
	}
	for _, tc := range invalidHelmCases {
		badVals := loadHelmValues(t, root)
		badVals["replicaCount"] = tc.replicas
		tc.edit(badVals)
		if _, err := renderHelmManifests(rawTmpl, badVals, "bedrock-guard"); err == nil {
			t.Fatalf("case %s: expected Helm template guard failure", tc.name)
		}
	}

	// 3. Documented multi-replica flags (replicaCount=2 + BG_STATE_BACKEND=dynamodb + BG_DYNAMODB_TABLE)
	// must render cleanly AND load State.Backend == "dynamodb" via config.Load("").
	goodMultiVals := loadHelmValues(t, root)
	goodMultiVals["replicaCount"] = 2
	goodMultiVals["env"].(map[string]any)["BG_STATE_BACKEND"] = "dynamodb"
	goodMultiVals["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "bedrock-guard-ledger"
	multiRendered, err := renderHelmManifests(rawTmpl, goodMultiVals, "bedrock-guard")
	if err != nil {
		t.Fatalf("render multi-replica DynamoDB helm chart: %v", err)
	}
	multiDocs := decodeYAMLDocs(t, multiRendered)
	multiCfg := loadConfigFromRenderedDeploymentEnv(t, multiDocs)
	if multiCfg.State.Backend != "dynamodb" || multiCfg.State.Table != "bedrock-guard-ledger" {
		t.Fatalf("loaded multi-replica config State = %+v, want backend=dynamodb table=bedrock-guard-ledger", multiCfg.State)
	}
}

var reStrictSemVer = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)

func readExpectedReleaseVersion(t *testing.T, root string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "VERSION"))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("VERSION must contain exactly 1 line, got %d", len(lines))
	}
	ver := strings.TrimSpace(lines[0])
	if !reStrictSemVer.MatchString(ver) {
		t.Fatalf("VERSION %q is not a valid 3-part SemVer tag", ver)
	}
	return ver
}

func readMainGoVersionCoordinates(t *testing.T, root string) (goVer, goBannerVer string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "cmd", "bedrock-guard", "main.go"))
	if err != nil {
		t.Fatalf("read cmd/bedrock-guard/main.go: %v", err)
	}
	src := string(raw)
	reGoVer := regexp.MustCompile(`(?m)^\tversion\s+=\s+"([^"]+)"$`)
	reGoBan := regexp.MustCompile(`(?m)^\treleaseBanner\s+=\s+"bedrock-guard v([^"]+)"$`)
	mv := reGoVer.FindAllStringSubmatch(src, -1)
	mb := reGoBan.FindAllStringSubmatch(src, -1)
	if len(mv) != 1 || len(mb) != 1 {
		t.Fatalf("expected unique version and releaseBanner definitions in cmd/bedrock-guard/main.go (got %d, %d)", len(mv), len(mb))
	}
	return mv[0][1], mb[0][1]
}

func TestMarketplaceManifestAgreementAndReadmePrerequisites(t *testing.T) {
	root := repoRootDir(t)
	wantVer := readExpectedReleaseVersion(t, root)
	wantURI := "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:" + wantVer

	if version != wantVer {
		t.Fatalf("compiled binary version = %q, want VERSION %q", version, wantVer)
	}
	if gotBanner := versionString(); gotBanner != "bedrock-guard v"+wantVer {
		t.Fatalf("versionString() = %q, want %q", gotBanner, "bedrock-guard v"+wantVer)
	}
	goVer, goBannerVer := readMainGoVersionCoordinates(t, root)
	if goVer != wantVer || goBannerVer != wantVer {
		t.Fatalf("main.go version/releaseBanner = %q/%q, want %q", goVer, goBannerVer, wantVer)
	}

	cfn, hcVer, hcApp, helmURI, tfURI := readManifestCoordinates(t, root)
	if cfn != wantURI || helmURI != wantURI || tfURI != wantURI {
		t.Fatalf("manifest URI mismatch: cfn=%q helm=%q tf=%q (want %q)", cfn, helmURI, tfURI, wantURI)
	}
	if hcVer != wantVer || hcApp != wantVer {
		t.Fatalf("Chart.yaml version/appVersion = %q/%q, want %q", hcVer, hcApp, wantVer)
	}

	readmeBytes, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeBytes)
	reReadmeDefault := regexp.MustCompile("default to the pinned AWS Marketplace ECR image `([^`]+)` \\(matching \\[`VERSION`\\]\\(VERSION\\)\\)")
	rmMatch := reReadmeDefault.FindStringSubmatch(readme)
	if len(rmMatch) != 2 || rmMatch[1] != wantURI {
		t.Fatalf("README.md documented repository default image = %v, want %q (matching VERSION %q)", rmMatch, wantURI, wantVer)
	}

	const publicV100URI = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0"
	const publicV100Repo = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard"
	for _, snippet := range []string{
		"AWS Marketplace subscription",
		"does not confer buyer entitlement",
		"`linux/amd64` (`X86_64`) only",
		"--parameter-overrides CpuArchitecture=X86_64 ContainerImageUri=" + publicV100URI,
		`--set image.repository=` + publicV100Repo + ` --set image.tag=1.0.0 --set nodeSelector."kubernetes\.io/arch"=amd64`,
		"env.BG_STATE_BACKEND=dynamodb",
		"env.BG_DYNAMODB_TABLE",
		`-var="marketplace_ecr_image_uri=` + publicV100URI + `"`,
		"`oss_image_uri` has no effect while `use_aws_marketplace_ecr=true`",
		`-var="use_aws_marketplace_ecr=false"`,
		`-var="oss_image_uri=<your-image-uri>"`,
	} {
		if !strings.Contains(readme, snippet) {
			t.Fatalf("README.md deployment section missing expected guidance %q", snippet)
		}
	}

	// Programmatically test each documented :1.0.0 explicit override against the real templates:
	// 1) CloudFormation: verify CpuArchitecture (allowing X86_64) and ContainerImageUri parameters wire into TaskDefinition.
	cfnText, err := os.ReadFile(filepath.Join(root, "deploy", "cloudformation", "fargate.yaml"))
	if err != nil {
		t.Fatalf("read fargate.yaml: %v", err)
	}
	for _, cfnReq := range []string{
		"CpuArchitecture:",
		`- "X86_64"`,
		"CpuArchitecture: !Ref CpuArchitecture",
		"Image: !Ref ContainerImageUri",
	} {
		if !strings.Contains(string(cfnText), cfnReq) {
			t.Fatalf("deploy/cloudformation/fargate.yaml missing %q required for documented :1.0.0 X86_64 override", cfnReq)
		}
	}

	// 2) Helm: verify default chart omits nodeSelector (multi-arch), and documented :1.0.0 mixed-arch override renders
	//    both image == publicV100URI and nodeSelector kubernetes.io/arch: amd64.
	if helmPath, hErr := exec.LookPath("helm"); hErr == nil {
		chartDir := filepath.Join(root, "deploy", "helm", "bedrock-guard")
		defOut, err := exec.Command(helmPath, "template", "bedrock-guard", chartDir).CombinedOutput()
		if err != nil {
			t.Fatalf("default helm template failed: %v\n%s", err, string(defOut))
		}
		if strings.Contains(string(defOut), "nodeSelector:") {
			t.Fatalf("default multi-arch helm template should omit nodeSelector when empty:\n%s", string(defOut))
		}

		hCmd := exec.Command(
			helmPath, "template", "bedrock-guard", chartDir,
			"--set", "image.repository="+publicV100Repo,
			"--set", "image.tag=1.0.0",
			"--set", `nodeSelector.kubernetes\.io/arch=amd64`,
		)
		hOut, err := hCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template with documented :1.0.0 mixed-arch override failed: %v\n%s", err, string(hOut))
		}
		rendered100 := string(hOut)
		if !strings.Contains(rendered100, `image: "`+publicV100URI+`"`) && !strings.Contains(rendered100, "image: "+publicV100URI) {
			t.Fatalf("helm template with documented :1.0.0 override did not render %q:\n%s", publicV100URI, rendered100)
		}
		if !strings.Contains(rendered100, "nodeSelector:\n        kubernetes.io/arch: amd64") {
			t.Fatalf("helm template with documented :1.0.0 override did not render amd64 nodeSelector:\n%s", rendered100)
		}
	}

	// 3) Terraform: verify resolved_image selects marketplace_ecr_image_uri while use_aws_marketplace_ecr=true (ignoring oss_image_uri)
	//    and selects oss_image_uri only when use_aws_marketplace_ecr=false.
	tfText, err := os.ReadFile(filepath.Join(root, "deploy", "terraform", "main.tf"))
	if err != nil {
		t.Fatalf("read main.tf: %v", err)
	}
	if !strings.Contains(string(tfText), "resolved_image = var.use_aws_marketplace_ecr ? var.marketplace_ecr_image_uri : var.oss_image_uri") {
		t.Fatalf("deploy/terraform/main.tf missing expected resolved_image conditional matching README Terraform override guidance")
	}

	valsBytes, err := os.ReadFile(filepath.Join(root, "deploy", "helm", "bedrock-guard", "values.yaml"))
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	if !strings.Contains(string(valsBytes), "env.BG_STATE_BACKEND=dynamodb") {
		t.Fatalf("values.yaml comment missing env.BG_STATE_BACKEND=dynamodb guidance")
	}
}

var (
	reCFNURI   = regexp.MustCompile(`ContainerImageUri:\n\s+Type:\s+String\n\s+Default:\s+"([^"]+)"`)
	reChartVer = regexp.MustCompile(`(?m)^version:\s+(\S+)\s*$`)
	reChartApp = regexp.MustCompile(`(?m)^appVersion:\s+"([^"]+)"\s*$`)
	reTFURI    = regexp.MustCompile(`variable\s+"marketplace_ecr_image_uri"\s+\{[^}]*?\bdefault\s+=\s+"([^"]+)"`)
)

func readManifestCoordinates(t *testing.T, root string) (cfnURI, chartVer, chartApp, helmURI, tfURI string) {
	t.Helper()
	mustRead := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		return string(b)
	}
	cfn := reCFNURI.FindStringSubmatch(mustRead("deploy/cloudformation/fargate.yaml"))
	cVer := reChartVer.FindStringSubmatch(mustRead("deploy/helm/bedrock-guard/Chart.yaml"))
	cApp := reChartApp.FindStringSubmatch(mustRead("deploy/helm/bedrock-guard/Chart.yaml"))
	tf := reTFURI.FindStringSubmatch(mustRead("deploy/terraform/main.tf"))
	if len(cfn) < 2 || len(cVer) < 2 || len(cApp) < 2 || len(tf) < 2 {
		t.Fatalf("failed to parse one or more manifest coordinates under %s", root)
	}

	vals := loadHelmValues(t, root)
	imgMap, ok := vals["image"].(map[string]any)
	if !ok {
		t.Fatalf("top-level image mapping missing in values.yaml")
	}
	repo, _ := imgMap["repository"].(string)
	tag, _ := imgMap["tag"].(string)
	if repo == "" || tag == "" {
		t.Fatalf("top-level image.repository or image.tag empty in values.yaml: %+v", imgMap)
	}
	return cfn[1], cVer[1], cApp[1], repo + ":" + tag, tf[1]
}

var releaseManagedFiles = []string{
	"README.md",
	"VERSION",
	"cmd/bedrock-guard/main.go",
	"scripts/prepare-marketplace-release.sh",
	"deploy/cloudformation/fargate.yaml",
	"deploy/helm/bedrock-guard/Chart.yaml",
	"deploy/helm/bedrock-guard/values.yaml",
	"deploy/terraform/main.tf",
}

func stageReleaseWorkspace(t *testing.T, srcRoot string) string {
	t.Helper()
	dstRoot := t.TempDir()
	for _, rel := range releaseManagedFiles {
		srcPath := filepath.Join(srcRoot, rel)
		data, err := os.ReadFile(srcPath)
		if err != nil {
			t.Fatalf("read %s: %v", srcPath, err)
		}
		dstPath := filepath.Join(dstRoot, rel)
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dstPath, err)
		}
		mode := os.FileMode(0o644)
		if strings.HasSuffix(rel, ".sh") {
			mode = 0o755
		}
		if err := os.WriteFile(dstPath, data, mode); err != nil {
			t.Fatalf("write %s: %v", dstPath, err)
		}
	}
	return dstRoot
}

func copyTreeForPreparedSuiteCheck(t *testing.T, srcRoot string) string {
	t.Helper()
	dstRoot := t.TempDir()
	err := filepath.WalkDir(srcRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcRoot, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dstRoot, rel), 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dstRoot, rel), data, info.Mode()&0o777)
	})
	if err != nil {
		t.Fatalf("copyTreeForPreparedSuiteCheck: %v", err)
	}
	return dstRoot
}

func snapshotFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	snap := make(map[string]string, len(releaseManagedFiles))
	for _, rel := range releaseManagedFiles {
		p := filepath.Join(root, rel)
		data, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("snapshot %s: %v", p, err)
		}
		snap[rel] = string(data)
	}
	return snap
}

func assertSnapshotUnchanged(t *testing.T, root string, want map[string]string) {
	t.Helper()
	got := snapshotFiles(t, root)
	if len(got) != len(want) {
		t.Fatalf("file count changed after failed/dry-run invocation: got %d, want %d", len(got), len(want))
	}
	for rel, wantContent := range want {
		if got[rel] != wantContent {
			t.Fatalf("file %s was modified despite dry-run or validation error", rel)
		}
	}
}

func runPrepareScript(t *testing.T, root string, args ...string) (string, error) {
	t.Helper()
	script := filepath.Join(root, "scripts", "prepare-marketplace-release.sh")
	cmdArgs := append([]string{script}, args...)
	cmd := exec.Command("bash", cmdArgs...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestPrepareMarketplaceReleaseScriptValidationAndAtomicity(t *testing.T) {
	srcRoot := repoRootDir(t)
	curVer := readExpectedReleaseVersion(t, srcRoot)

	t.Run("idempotent_on_current_version_and_explicit_v1_0_0_fixture", func(t *testing.T) {
		targets := []string{
			"beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard",
		}
		for _, target := range targets {
			ws := stageReleaseWorkspace(t, srcRoot)
			before := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, target, curVer); err != nil {
				t.Fatalf("current version %q target %q failed: %v\n%s", curVer, target, err, out)
			}
			assertSnapshotUnchanged(t, ws, before)
		}
		// Explicit 1.0.0 historical fixture regardless of what VERSION currently holds on disk.
		for _, target := range targets {
			ws := stageReleaseWorkspace(t, srcRoot)
			if out, err := runPrepareScript(t, ws, "beaconmind", "1.0.0"); err != nil {
				t.Fatalf("seed explicit 1.0.0 fixture failed: %v\n%s", err, out)
			}
			before100 := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, target, "1.0.0"); err != nil {
				t.Fatalf("explicit 1.0.0 target %q failed: %v\n%s", target, err, out)
			}
			assertSnapshotUnchanged(t, ws, before100)
		}
	})

	t.Run("prepared_1_0_1_tree_synchronizes_binary_version_and_passes_release_tests", func(t *testing.T) {
		ws := copyTreeForPreparedSuiteCheck(t, srcRoot)
		if out, err := runPrepareScript(t, ws, "beaconmind", "1.0.1"); err != nil {
			t.Fatalf("prepare 1.0.1 failed: %v\n%s", err, out)
		}
		if gotVer := readExpectedReleaseVersion(t, ws); gotVer != "1.0.1" {
			t.Fatalf("prepared VERSION = %q, want 1.0.1", gotVer)
		}
		goVer, goBannerVer := readMainGoVersionCoordinates(t, ws)
		if goVer != "1.0.1" || goBannerVer != "1.0.1" {
			t.Fatalf("prepared main.go version/releaseBanner = %q/%q, want 1.0.1", goVer, goBannerVer)
		}

		verCmd := exec.Command("go", "run", "./cmd/bedrock-guard", "-version")
		verCmd.Dir = ws
		verOutBytes, err := verCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go run ./cmd/bedrock-guard -version in prepared 1.0.1 tree failed: %v\n%s", err, string(verOutBytes))
		}
		if got := strings.TrimSpace(string(verOutBytes)); got != "bedrock-guard v1.0.1" {
			t.Fatalf("prepared binary -version = %q, want %q", got, "bedrock-guard v1.0.1")
		}

		suiteCmd := exec.Command(
			"go", "test", "-count=1",
			"-run", "^(TestHelmRenderedServiceAndReplicaBackendGuard|TestMarketplaceManifestAgreementAndReadmePrerequisites|TestLiveE2ERunbookPolicyJSONAndDeploymentTmpMounts|TestDockerfileMultiArchTargetArchGuard)$",
			"./cmd/bedrock-guard",
		)
		suiteCmd.Dir = ws
		if suiteOut, err := suiteCmd.CombinedOutput(); err != nil {
			t.Fatalf("release test suite failed against prepared 1.0.1 tree: %v\n%s", err, string(suiteOut))
		}
	})

	t.Run("preserves_seller_segment_when_seller_alias_is_bedrock_guard", func(t *testing.T) {
		const wantURI = "709825985650.dkr.ecr.us-east-1.amazonaws.com/bedrock-guard/bedrock-guard:2.3.4"
		for _, target := range []string{
			"bedrock-guard",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/bedrock-guard",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/bedrock-guard/bedrock-guard",
		} {
			ws := stageReleaseWorkspace(t, srcRoot)
			if out, err := runPrepareScript(t, ws, target, "2.3.4"); err != nil {
				t.Fatalf("target %q failed: %v\n%s", target, err, out)
			}
			cfn, cVer, cApp, helm, tf := readManifestCoordinates(t, ws)
			if cfn != wantURI || helm != wantURI || tf != wantURI || cVer != "2.3.4" || cApp != "2.3.4" {
				t.Fatalf("target %q produced cfn=%q helm=%q tf=%q chart=%s/%s, want %q", target, cfn, helm, tf, cVer, cApp, wantURI)
			}
			if gotVer := readExpectedReleaseVersion(t, ws); gotVer != "2.3.4" {
				t.Fatalf("target %q produced VERSION=%q, want 2.3.4", target, gotVer)
			}
			if gv, gb := readMainGoVersionCoordinates(t, ws); gv != "2.3.4" || gb != "2.3.4" {
				t.Fatalf("target %q produced main.go %q/%q, want 2.3.4", target, gv, gb)
			}
		}
	})

	t.Run("scopes_values_yaml_updates_strictly_to_top_level_image_mapping", func(t *testing.T) {
		ws := stageReleaseWorkspace(t, srcRoot)
		valsPath := filepath.Join(ws, "deploy", "helm", "bedrock-guard", "values.yaml")
		origBytes, err := os.ReadFile(valsPath)
		if err != nil {
			t.Fatalf("read values.yaml: %v", err)
		}
		// Prepend a separate sidecar mapping and append an exporter mapping with their own repository/tag keys.
		augmented := "sidecar:\n  repository: example/sidecar\n  tag: \"0.1.0\"\n\n" +
			string(origBytes) +
			"\nexporter:\n  repository: example/exporter\n  tag: \"9.9.9\"\n"
		if err := os.WriteFile(valsPath, []byte(augmented), 0o644); err != nil {
			t.Fatalf("write augmented values.yaml: %v", err)
		}

		if out, err := runPrepareScript(t, ws, "sample", "2.3.4"); err != nil {
			t.Fatalf("prepare script failed on values.yaml with sidecar block: %v\n%s", err, out)
		}

		const wantURI = "709825985650.dkr.ecr.us-east-1.amazonaws.com/sample/bedrock-guard:2.3.4"
		cfn, cVer, cApp, helm, tf := readManifestCoordinates(t, ws)
		if cfn != wantURI || helm != wantURI || tf != wantURI || cVer != "2.3.4" || cApp != "2.3.4" {
			t.Fatalf("got cfn=%q helm=%q tf=%q chart=%s/%s, want %q", cfn, helm, tf, cVer, cApp, wantURI)
		}

		parsedVals := loadHelmValues(t, ws)
		sidecar := parsedVals["sidecar"].(map[string]any)
		if sidecar["repository"] != "example/sidecar" || sidecar["tag"] != "0.1.0" {
			t.Fatalf("sidecar mapping was unexpectedly modified: %+v", sidecar)
		}
		exporter := parsedVals["exporter"].(map[string]any)
		if exporter["repository"] != "example/exporter" || exporter["tag"] != "9.9.9" {
			t.Fatalf("exporter mapping was unexpectedly modified: %+v", exporter)
		}
	})

	t.Run("rejects_unquoted_quoted_escaped_and_child_duplicate_yaml_keys_with_zero_writes", func(t *testing.T) {
		reChildTagLine := regexp.MustCompile(`(?m)^([ \t]+tag:[ \t]+"[^"]+"\r?\n)`)
		valMutations := []struct {
			name   string
			mutate func(orig string) string
		}{
			{
				name: "unquoted_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\nimage:\n  repository: example/dup\n  tag: \"0.1.0\"\n"
				},
			},
			{
				name: "double_quoted_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\n\"image\":\n  tag: \"old\"\n"
				},
			},
			{
				name: "single_quoted_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\n'image':\n  tag: \"old\"\n"
				},
			},
			{
				name: "unicode_escaped_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\n\"\\u0069mage\":\n  tag: \"old\"\n"
				},
			},
			{
				name: "hex_escaped_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\n\"\\x69mage\":\n  tag: \"old\"\n"
				},
			},
			{
				name: "tagged_duplicate_image",
				mutate: func(orig string) string {
					return orig + "\n!!str image:\n  tag: \"old\"\n"
				},
			},
			{
				name: "quoted_only_top_level_image",
				mutate: func(orig string) string {
					return strings.Replace(orig, "\nimage:\n", "\n\"image\":\n", 1)
				},
			},
			{
				name: "double_quoted_duplicate_child_tag",
				mutate: func(orig string) string {
					loc := reChildTagLine.FindStringIndex(orig)
					if loc == nil {
						return orig
					}
					return orig[:loc[1]] + "  \"tag\": \"old\"\n" + orig[loc[1]:]
				},
			},
			{
				name: "single_quoted_duplicate_child_repository",
				mutate: func(orig string) string {
					return strings.Replace(orig, "  pullPolicy: IfNotPresent\n", "  pullPolicy: IfNotPresent\n  'repository': example/bad\n", 1)
				},
			},
			{
				name: "unicode_escaped_duplicate_child_tag",
				mutate: func(orig string) string {
					loc := reChildTagLine.FindStringIndex(orig)
					if loc == nil {
						return orig
					}
					return orig[:loc[1]] + "  \"\\u0074ag\": \"old\"\n" + orig[loc[1]:]
				},
			},
		}
		for _, tc := range valMutations {
			ws := stageReleaseWorkspace(t, srcRoot)
			valsPath := filepath.Join(ws, "deploy", "helm", "bedrock-guard", "values.yaml")
			origBytes, err := os.ReadFile(valsPath)
			if err != nil {
				t.Fatalf("read values.yaml: %v", err)
			}
			mutated := tc.mutate(string(origBytes))
			if mutated == string(origBytes) {
				t.Fatalf("case %s: mutation produced no change", tc.name)
			}
			if err := os.WriteFile(valsPath, []byte(mutated), 0o644); err != nil {
				t.Fatalf("write mutated values.yaml: %v", err)
			}
			before := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, "sample", "2.3.4"); err == nil {
				t.Fatalf("case %s: expected failure, but exited 0:\n%s", tc.name, out)
			}
			assertSnapshotUnchanged(t, ws, before)
		}

		// Quoted duplicate version in Chart.yaml must also fail with zero writes.
		{
			ws := stageReleaseWorkspace(t, srcRoot)
			chartPath := filepath.Join(ws, "deploy", "helm", "bedrock-guard", "Chart.yaml")
			origBytes, err := os.ReadFile(chartPath)
			if err != nil {
				t.Fatalf("read Chart.yaml: %v", err)
			}
			if err := os.WriteFile(chartPath, append(origBytes, []byte("\n\"version\": 0.0.1\n")...), 0o644); err != nil {
				t.Fatalf("write Chart.yaml: %v", err)
			}
			before := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, "sample", "2.3.4"); err == nil {
				t.Fatalf("expected quoted duplicate version in Chart.yaml to fail, but exited 0:\n%s", out)
			}
			assertSnapshotUnchanged(t, ws, before)
		}
	})

	t.Run("dry_run_modifies_zero_files", func(t *testing.T) {
		ws := stageReleaseWorkspace(t, srcRoot)
		before := snapshotFiles(t, ws)
		if out, err := runPrepareScript(t, ws, "sample", "2.3.4", "--dry-run"); err != nil {
			t.Fatalf("--dry-run failed: %v\n%s", err, out)
		}
		assertSnapshotUnchanged(t, ws, before)
	})

	t.Run("rejects_bad_flags_and_coordinates_with_zero_writes", func(t *testing.T) {
		badInvocations := [][]string{
			{"sample", "2.3.4", "--dryrun"},
			{"sample", "2.3.4", "--dry-run", "--dry-run"},
			{"sample", "2.3.4", "unexpected"},
			{"https://709825985650.dkr.ecr.us-east-1.amazonaws.com/sample", "2.3.4"},
			{"oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/sample", "2.3.4"},
			{"sample:2.3.4", "2.3.4"},
			{"sample", "1.2.3.4"},
			{"sample", "latest"},
			{"709825985650.dkr.ecr.us-east-1.amazonaws.com/sample/other-repo", "2.3.4"},
		}
		for _, args := range badInvocations {
			ws := stageReleaseWorkspace(t, srcRoot)
			before := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, args...); err == nil {
				t.Fatalf("expected args %v to fail, but exited 0:\n%s", args, out)
			}
			assertSnapshotUnchanged(t, ws, before)
		}
	})

	t.Run("missing_manifest_aborts_before_modifying_other_three_files", func(t *testing.T) {
		ws := stageReleaseWorkspace(t, srcRoot)
		if err := os.Remove(filepath.Join(ws, "deploy", "terraform", "main.tf")); err != nil {
			t.Fatalf("remove main.tf: %v", err)
		}
		before := snapshotFiles(t, ws)
		if out, err := runPrepareScript(t, ws, "sample", "2.3.4"); err == nil {
			t.Fatalf("expected missing main.tf to fail, but exited 0:\n%s", out)
		}
		assertSnapshotUnchanged(t, ws, before)
	})

	t.Run("unmatched_field_in_values_yaml_aborts_with_zero_partial_writes", func(t *testing.T) {
		ws := stageReleaseWorkspace(t, srcRoot)
		valsPath := filepath.Join(ws, "deploy", "helm", "bedrock-guard", "values.yaml")
		raw, err := os.ReadFile(valsPath)
		if err != nil {
			t.Fatalf("read values.yaml: %v", err)
		}
		mutated := strings.Replace(string(raw), "  tag: ", "  tag : ", 1)
		if mutated == string(raw) {
			t.Fatalf("failed to mutate tag: in values.yaml")
		}
		if err := os.WriteFile(valsPath, []byte(mutated), 0o644); err != nil {
			t.Fatalf("write mutated values.yaml: %v", err)
		}
		before := snapshotFiles(t, ws)
		if out, err := runPrepareScript(t, ws, "sample", "2.3.4"); err == nil {
			t.Fatalf("expected mutated tag : in values.yaml to fail, but exited 0:\n%s", out)
		}
		assertSnapshotUnchanged(t, ws, before)
	})
}

func TestDockerfileMultiArchTargetArchGuard(t *testing.T) {
	root := repoRootDir(t)
	raw, err := os.ReadFile(filepath.Join(root, "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	df := string(raw)
	if !strings.Contains(df, "FROM --platform=$BUILDPLATFORM golang:") {
		t.Fatalf("Dockerfile builder stage must use FROM --platform=$BUILDPLATFORM so multi-arch builds cross-compile natively")
	}
	for _, forbidden := range []string{"ARG TARGETARCH=", "ARG TARGETOS="} {
		if strings.Contains(df, forbidden) {
			t.Fatalf("Dockerfile must not assign a default value in %q (shadows implicit BuildKit platform ARG or legacy host arch)", forbidden)
		}
	}
	if !strings.Contains(df, "\nARG TARGETARCH\n") || !strings.Contains(df, "\nARG TARGETOS\n") {
		t.Fatalf("Dockerfile must declare bare ARG TARGETOS and ARG TARGETARCH for BuildKit multi-platform builds")
	}
}

func TestVerifyMarketplaceListingGeneratedPayloadAndDraftCleanup(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	root := repoRootDir(t)
	scriptPath := filepath.Join(root, "scripts", "verify-marketplace-listing.py")

	t.Run("default_payload_targets_1_0_4_and_separates_docker_from_in_vpc_fargate", func(t *testing.T) {
		outJSON := filepath.Join(t.TempDir(), "changeset-1.0.4.json")
		cmd := exec.Command(
			"python3",
			"-B",
			scriptPath,
			"--skip-url-check",
			"--placeholder-delivery-option-id", "42f302ad-bc88-475e-b497-2688fce9eeba",
			"--emit-changeset-json", outJSON,
		)
		cmd.Dir = root
		outBytes, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("verify-marketplace-listing.py failed: %v\n%s", err, string(outBytes))
		}

		var report struct {
			RunbookPass                   bool     `json:"runbookPass"`
			RunbookErrors                 []string `json:"runbookErrors"`
			GeneratedPayloadPass          bool     `json:"generatedPayloadPass"`
			GeneratedPayloadErrors        []string `json:"generatedPayloadErrors"`
			GeneratedPayloadTargetVersion string   `json:"generatedPayloadTargetVersion"`
		}
		if err := json.Unmarshal(outBytes, &report); err != nil {
			t.Fatalf("unmarshal verifier report: %v\n%s", err, string(outBytes))
		}
		if !report.RunbookPass || !report.GeneratedPayloadPass {
			t.Fatalf("verifier reported failure: runbookErrors=%v payloadErrors=%v", report.RunbookErrors, report.GeneratedPayloadErrors)
		}
		if report.GeneratedPayloadTargetVersion != "1.0.4" {
			t.Fatalf("default generatedPayloadTargetVersion = %q, want 1.0.4 (must not re-add public 1.0.3)", report.GeneratedPayloadTargetVersion)
		}

		csBytes, err := os.ReadFile(outJSON)
		if err != nil {
			t.Fatalf("read emitted changeset json: %v", err)
		}
		var cs struct {
			Mode                                   string           `json:"mode"`
			TargetVersion                          string           `json:"targetVersion"`
			RestrictDraftPlaceholderOnlyChangeSet  []map[string]any `json:"restrictDraftPlaceholderOnlyChangeSet"`
			PublishVersionAndRestrictDraft         []map[string]any `json:"publishVersionAndRestrictDraftChangeSet"`
			PostPublishRetirePriorVersionChangeSet []map[string]any `json:"postPublishRetirePriorVersionChangeSet"`
		}
		if err := json.Unmarshal(csBytes, &cs); err != nil {
			t.Fatalf("unmarshal emitted changeset: %v", err)
		}
		if len(cs.RestrictDraftPlaceholderOnlyChangeSet) != 1 || cs.RestrictDraftPlaceholderOnlyChangeSet[0]["ChangeType"] != "RestrictDeliveryOptions" {
			t.Fatalf("unexpected restrictDraftPlaceholderOnlyChangeSet: %+v", cs.RestrictDraftPlaceholderOnlyChangeSet)
		}

		var addChange map[string]any
		for _, ch := range cs.PublishVersionAndRestrictDraft {
			if ch["ChangeType"] == "AddDeliveryOptions" {
				addChange = ch
			}
		}
		if addChange == nil {
			t.Fatalf("missing AddDeliveryOptions in publishVersionAndRestrictDraftChangeSet")
		}
		detailsDoc := addChange["DetailsDocument"].(map[string]any)
		verMap := detailsDoc["Version"].(map[string]any)
		if verMap["VersionTitle"] != "1.0.4" {
			t.Fatalf("VersionTitle = %v, want 1.0.4", verMap["VersionTitle"])
		}

		dos := detailsDoc["DeliveryOptions"].([]any)
		if len(dos) != 2 {
			t.Fatalf("DeliveryOptions len = %d, want 2", len(dos))
		}
		containerUsage := dos[0].(map[string]any)["Details"].(map[string]any)["ContainerImageDeliveryOptionDetails"].(map[string]any)["UsageInstructions"].(string)
		helmUsage := dos[1].(map[string]any)["Details"].(map[string]any)["HelmDeliveryOptionDetails"].(map[string]any)["UsageInstructions"].(string)

		if len(containerUsage) > 4000 {
			t.Fatalf("Container UsageInstructions length %d exceeds 4000-char AWS Marketplace limit", len(containerUsage))
		}
		if len(helmUsage) > 4000 {
			t.Fatalf("Helm UsageInstructions length %d exceeds 4000-char AWS Marketplace limit", len(helmUsage))
		}

		idx2A := strings.Index(containerUsage, "2A.")
		idx2B := strings.Index(containerUsage, "2B.")
		idx3 := strings.Index(containerUsage, "\n3.")
		if idx2A < 0 || idx2B <= idx2A || idx3 <= idx2B {
			t.Fatalf("Container UsageInstructions missing ordered 2A / 2B / 3 sections:\n%s", containerUsage)
		}
		dockerSec := containerUsage[idx2A:idx2B]
		fargateSec := containerUsage[idx2B:idx3]

		if !strings.Contains(dockerSec, "http://127.0.0.1:8080/healthz") ||
			!strings.Contains(dockerSec, "AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080") {
			t.Fatalf("Docker section (2A) missing explicit localhost verification:\n%s", dockerSec)
		}
		for _, want := range []string{
			"aws cloudformation deploy",
			"aws cloudformation describe-stacks",
			"cloudformation:DescribeStacks",
			"BedrockRuntimeEndpointUrl",
			"internal ALB",
			"VPC",
			`test -n "${FARGATE_ENDPOINT}"`,
			`: "${FARGATE_ENDPOINT:?`,
			`"${FARGATE_ENDPOINT}/healthz"`,
			`AWS_ENDPOINT_URL_BEDROCK_RUNTIME="${FARGATE_ENDPOINT}"`,
		} {
			if !strings.Contains(fargateSec, want) {
				t.Fatalf("Fargate section (2B) missing %q:\n%s", want, fargateSec)
			}
		}
		for _, forbidden := range []string{"http://127.0.0.1", "http://localhost", ":-http://"} {
			if strings.Contains(fargateSec, forbidden) {
				t.Fatalf("Fargate section (2B) must not reference or fall back to localhost (%q):\n%s", forbidden, fargateSec)
			}
		}
		if !strings.Contains(helmUsage, "http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080") ||
			!strings.Contains(helmUsage, "--version 1.0.4") {
			t.Fatalf("Helm UsageInstructions missing expected Service DNS or version 1.0.4:\n%s", helmUsage)
		}
	})

	t.Run("draft_cleanup_only_emits_zero_add_delivery_options", func(t *testing.T) {
		outJSON := filepath.Join(t.TempDir(), "draft-cleanup.json")
		cmd := exec.Command(
			"python3",
			"-B",
			scriptPath,
			"--skip-url-check",
			"--draft-cleanup-only",
			"--emit-changeset-json", outJSON,
		)
		cmd.Dir = root
		outBytes, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("--draft-cleanup-only failed: %v\n%s", err, string(outBytes))
		}
		rawBytes, err := os.ReadFile(outJSON)
		if err != nil {
			t.Fatalf("read draft cleanup json: %v", err)
		}
		if strings.Contains(string(rawBytes), "AddDeliveryOptions") {
			t.Fatalf("--draft-cleanup-only must not emit AddDeliveryOptions:\n%s", string(rawBytes))
		}
		if !strings.Contains(string(rawBytes), "42f302ad-bc88-475e-b497-2688fce9eeba") {
			t.Fatalf("--draft-cleanup-only missing draft placeholder DeliveryOptionId:\n%s", string(rawBytes))
		}
	})

	t.Run("rejects_resubmitting_already_published_or_burned_versions", func(t *testing.T) {
		for _, usedVer := range []string{"1.0.0", "1.0.1", "1.0.2", "1.0.3"} {
			cmd := exec.Command(
				"python3",
				"-B",
				scriptPath,
				"--skip-url-check",
				"--target-version", usedVer,
			)
			cmd.Dir = root
			if outBytes, err := cmd.CombinedOutput(); err == nil {
				t.Fatalf("expected --target-version %s to fail against used/published guard, but exited 0:\n%s", usedVer, string(outBytes))
			}
		}
	})

	t.Run("payload_auditor_rejects_fargate_localhost_or_missing_nonempty_guard", func(t *testing.T) {
		pyCheck := `
import importlib.util, sys
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("vml", sys.argv[1])
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

good = mod.render_container_usage_instructions("709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.4")
assert mod.audit_container_usage_separation("good", good) == [], mod.audit_container_usage_separation("good", good)

bad_cases = {
    "hardcoded_localhost_after_cfn": good.replace('AWS_ENDPOINT_URL_BEDROCK_RUNTIME="${FARGATE_ENDPOINT}"', "AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080"),
    "shared_localhost_fallback": good.replace('"${FARGATE_ENDPOINT}/healthz"', '"${FARGATE_ENDPOINT:-http://127.0.0.1:8080}/healthz"'),
    "missing_describe_stacks": good.replace("aws cloudformation describe-stacks", "echo"),
    "missing_nonempty_guard": good.replace(': "${FARGATE_ENDPOINT:?', '# removed ').replace('test -n "${FARGATE_ENDPOINT}"', 'true'),
    "missing_internal_alb_note": good.replace("internal ALB", "endpoint"),
}
for name, text in bad_cases.items():
    errs = mod.audit_container_usage_separation(name, text)
    if not errs:
        raise SystemExit(f"expected {name} to fail audit_container_usage_separation")
print("OK")
`
		cmd := exec.Command("python3", "-B", "-c", pyCheck, scriptPath)
		cmd.Dir = root
		if outBytes, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("negative payload auditor check failed: %v\n%s", err, string(outBytes))
		}
	})
}


