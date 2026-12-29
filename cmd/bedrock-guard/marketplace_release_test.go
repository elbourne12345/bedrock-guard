package main

import (
	"bytes"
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
		"printf": fmt.Sprintf,
		"quote": func(v any) string {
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
			if img, _ := c0["image"].(string); img != "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0" {
				t.Fatalf("container image = %q, want pinned Marketplace URI", img)
			}
			for _, item := range c0["env"].([]any) {
				ev := item.(map[string]any)
				if ev["name"] == "BG_DYNAMODB_TABLE" {
					t.Fatalf("unexpected BG_DYNAMODB_TABLE in default single-replica memory chart")
				}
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

	// Verify runbook Service DNS matches rendered Service name + namespace.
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

	// 2. replicaCount > 1 without env.BG_DYNAMODB_TABLE must fail fast at template render time.
	badVals := loadHelmValues(t, root)
	badVals["replicaCount"] = 2
	if _, err := renderHelmManifests(rawTmpl, badVals, "bedrock-guard"); err == nil {
		t.Fatalf("expected replicaCount=2 without BG_DYNAMODB_TABLE to fail Helm template guard")
	}

	// 3. replicaCount > 1 WITH env.BG_DYNAMODB_TABLE must render cleanly with shared DynamoDB configured.
	goodMultiVals := loadHelmValues(t, root)
	goodMultiVals["replicaCount"] = 2
	goodMultiVals["env"].(map[string]any)["BG_DYNAMODB_TABLE"] = "bedrock-guard-ledger"
	multiRendered, err := renderHelmManifests(rawTmpl, goodMultiVals, "bedrock-guard")
	if err != nil {
		t.Fatalf("render multi-replica DynamoDB helm chart: %v", err)
	}
	multiDocs := decodeYAMLDocs(t, multiRendered)
	var sawDDBEnv bool
	for _, doc := range multiDocs {
		if doc["kind"] != "Deployment" {
			continue
		}
		spec := doc["spec"].(map[string]any)
		if replicas, _ := spec["replicas"].(int); replicas != 2 {
			t.Fatalf("multi-replica spec.replicas = %v, want 2", spec["replicas"])
		}
		containers := spec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)
		for _, item := range containers[0].(map[string]any)["env"].([]any) {
			ev := item.(map[string]any)
			if ev["name"] == "BG_DYNAMODB_TABLE" && ev["value"] == "bedrock-guard-ledger" {
				sawDDBEnv = true
			}
		}
	}
	if !sawDDBEnv {
		t.Fatalf("expected rendered multi-replica Deployment to include BG_DYNAMODB_TABLE=bedrock-guard-ledger")
	}
}

func TestMarketplaceManifestAgreementAndReadmePrerequisites(t *testing.T) {
	root := repoRootDir(t)
	const wantURI = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0"
	const wantVer = "1.0.0"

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
	for _, snippet := range []string{
		"AWS Marketplace subscription",
		"ContainerImageUri",
		"image.repository",
		"image.tag",
		"use_aws_marketplace_ecr=false",
	} {
		if !strings.Contains(readme, snippet) {
			t.Fatalf("README.md deployment section missing expected guidance %q", snippet)
		}
	}
}

var (
	reCFNURI   = regexp.MustCompile(`ContainerImageUri:\n\s+Type:\s+String\n\s+Default:\s+"([^"]+)"`)
	reChartVer = regexp.MustCompile(`(?m)^version:\s+(\S+)\s*$`)
	reChartApp = regexp.MustCompile(`(?m)^appVersion:\s+"([^"]+)"\s*$`)
	reValsRepo = regexp.MustCompile(`(?m)^\s*repository:\s+(\S+)\s*$`)
	reValsTag  = regexp.MustCompile(`(?m)^\s*tag:\s+"([^"]+)"\s*$`)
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
	vRepo := reValsRepo.FindStringSubmatch(mustRead("deploy/helm/bedrock-guard/values.yaml"))
	vTag := reValsTag.FindStringSubmatch(mustRead("deploy/helm/bedrock-guard/values.yaml"))
	tf := reTFURI.FindStringSubmatch(mustRead("deploy/terraform/main.tf"))
	if len(cfn) < 2 || len(cVer) < 2 || len(cApp) < 2 || len(vRepo) < 2 || len(vTag) < 2 || len(tf) < 2 {
		t.Fatalf("failed to parse one or more manifest coordinates under %s", root)
	}
	return cfn[1], cVer[1], cApp[1], vRepo[1] + ":" + vTag[1], tf[1]
}

var releaseManagedFiles = []string{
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

	t.Run("idempotent_on_pinned_v1_0_0_across_alias_prefix_and_full_repo", func(t *testing.T) {
		for _, target := range []string{
			"beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard",
		} {
			ws := stageReleaseWorkspace(t, srcRoot)
			before := snapshotFiles(t, ws)
			if out, err := runPrepareScript(t, ws, target, "1.0.0"); err != nil {
				t.Fatalf("target %q failed: %v\n%s", target, err, out)
			}
			assertSnapshotUnchanged(t, ws, before)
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
