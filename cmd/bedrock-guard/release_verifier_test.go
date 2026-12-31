package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func buildPreparedCrossArchBinaries(t *testing.T, preparedRoot, ver string) (amd64Bin, arm64Bin string) {
	t.Helper()
	binDir := t.TempDir()
	ldflags := fmt.Sprintf("-s -w -X main.version=%s -X 'main.releaseBanner=bedrock-guard v%s'", ver, ver)
	for _, arch := range []string{"amd64", "arm64"} {
		outPath := filepath.Join(binDir, "bedrock-guard-"+arch)
		cmd := exec.Command("go", "build", "-trimpath", "-ldflags="+ldflags, "-o", outPath, "./cmd/bedrock-guard")
		cmd.Dir = preparedRoot
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("cross-build linux/%s failed: %v\n%s", arch, err, string(out))
		}
	}
	return filepath.Join(binDir, "bedrock-guard-amd64"), filepath.Join(binDir, "bedrock-guard-arm64")
}

func makeDeterministicChartTgz(t *testing.T, chartDir, dstTgz string, mtime time.Time) string {
	t.Helper()
	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		t.Fatalf("gzip writer: %v", err)
	}
	gz.ModTime = mtime.UTC()
	tw := tar.NewWriter(gz)

	err = filepath.WalkDir(chartDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		rel, err := filepath.Rel(chartDir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hdr := &tar.Header{
			Name:    "bedrock-guard/" + filepath.ToSlash(rel),
			Mode:    0o644,
			Size:    int64(len(data)),
			ModTime: mtime.UTC(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	})
	if err != nil {
		t.Fatalf("package chart tar: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dstTgz), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dstTgz, err)
	}
	if err := os.WriteFile(dstTgz, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", dstTgz, err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return "sha256:" + hex.EncodeToString(sum[:])
}

func symlinkDirectPython3(t *testing.T, shimDir string) {
	t.Helper()
	out, err := exec.Command("python3", "-c", "import sys; print(sys.executable)").Output()
	if err != nil {
		return
	}
	pyBin := strings.TrimSpace(string(out))
	if pyBin != "" {
		_ = os.Symlink(pyBin, filepath.Join(shimDir, "python3"))
	}
}

func writeVerifierToolShims(t *testing.T, shimDir, amd64Bin, arm64Bin, manifestJSON string) {
	t.Helper()
	symlinkDirectPython3(t, shimDir)
	if err := os.WriteFile(filepath.Join(shimDir, "manifest.json"), []byte(manifestJSON), 0o644); err != nil {
		t.Fatalf("write manifest.json: %v", err)
	}

	dockerShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
SHIM_DIR=%q
AMD64_BIN=%q
ARM64_BIN=%q

if [[ "${1:-}" == "buildx" && "${2:-}" == "imagetools" && "${3:-}" == "inspect" ]]; then
  MODE="${MOCK_INSPECT_MODE:-manifest}"
  case "$MODE" in
    manifest)
      TARGET="${@: -1}"
      if [[ -n "${MOCK_REGISTRY_MAP_FILE:-}" && -f "${MOCK_REGISTRY_MAP_FILE}" ]]; then
        python3 - "${MOCK_REGISTRY_MAP_FILE}" "$TARGET" <<'PY'
import json, sys
mapping = json.load(open(sys.argv[1], "r", encoding="utf-8"))
target = sys.argv[2]
if target not in mapping:
    raise SystemExit(f"ERROR: {target}: not found")
sys.stdout.write(mapping[target])
PY
        exit 0
      fi
      cat "${SHIM_DIR}/manifest.json"
      exit 0
      ;;
    not_found_buildkit)
      TARGET="${@: -1}"
      echo "ERROR: ${TARGET}: not found" >&2
      exit 1
      ;;
    not_found_manifest_unknown)
      TARGET="${@: -1}"
      echo "manifest for ${TARGET} not found: manifest unknown: Requested image not found" >&2
      exit 1
      ;;
    unauthorized_401)
      echo "ERROR: unexpected status from HEAD request to https://709825985650.dkr.ecr.us-east-1.amazonaws.com/v2/beaconmind/bedrock-guard/manifests/1.0.1: 401 Unauthorized" >&2
      exit 1
      ;;
    unauthorized_plain)
      echo "unauthorized: authentication required" >&2
      exit 1
      ;;
    forbidden_denied)
      echo "denied: requested access to the resource is denied (403 Forbidden)" >&2
      exit 1
      ;;
    no_basic_auth)
      echo "ERROR: no basic auth credentials" >&2
      exit 1
      ;;
    timeout)
      echo "ERROR: failed to do request: Head \"https://709825985650.dkr.ecr.us-east-1.amazonaws.com/v2/...\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)" >&2
      exit 1
      ;;
    conn_refused)
      echo "ERROR: failed to do request: Head \"http://127.0.0.1:59999/v2/...\": dial tcp 127.0.0.1:59999: connect: connection refused" >&2
      exit 1
      ;;
    rate_limit_503)
      echo "ERROR: unexpected status: 503 Service Unavailable" >&2
      exit 1
      ;;
    repo_name_unknown)
      echo "NAME_UNKNOWN: The repository with name 'beaconmind/bedrock-guard' does not exist in the registry" >&2
      exit 1
      ;;
    empty_err)
      exit 1
      ;;
    ambiguous_err)
      echo "ERROR: internal buildkit resolver state failure" >&2
      exit 1
      ;;
    command_missing_127)
      echo "docker: buildx: command not found" >&2
      exit 127
      ;;
    *)
      echo "unexpected MOCK_INSPECT_MODE=$MODE" >&2
      exit 2
      ;;
  esac
fi

if [[ "${1:-}" == "pull" ]]; then
  echo "pull $*" >> "${SHIM_DIR}/docker.log"
  exit 0
fi

if [[ "${1:-}" == "create" ]]; then
  # docker create --platform <plat> <ref>
  PLAT="${3:-}"
  REF="${4:-}"
  CID="cid-$(date +%%s%%N)-$RANDOM"
  echo "${PLAT}|${REF}" > "${SHIM_DIR}/${CID}.meta"
  echo "$CID"
  exit 0
fi

if [[ "${1:-}" == "cp" ]]; then
  SRC="${2%%:*}"
  DST="${3}"
  META="$(cat "${SHIM_DIR}/${SRC}.meta")"
  PLAT="${META%%|*}"
  case "$PLAT" in
    linux/amd64) cp "$AMD64_BIN" "$DST" ;;
    linux/arm64) cp "$ARM64_BIN" "$DST" ;;
    *) echo "unknown platform $PLAT" >&2; exit 1 ;;
  esac
  exit 0
fi

if [[ "${1:-}" == "rm" ]]; then
  exit 0
fi

echo "unexpected docker args: $*" >&2
exit 2
`, shimDir, amd64Bin, arm64Bin)

	if err := os.WriteFile(filepath.Join(shimDir, "docker"), []byte(dockerShim), 0o755); err != nil {
		t.Fatalf("write docker shim: %v", err)
	}

	trivyShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
SHIM_DIR=%q
echo "$*" >> "${SHIM_DIR}/trivy.log"

PLAT=""
OUT=""
ARGS=("$@")
for ((i=0; i<${#ARGS[@]}; i++)); do
  if [[ "${ARGS[$i]}" == "--platform" ]]; then
    PLAT="${ARGS[$((i+1))]}"
  elif [[ "${ARGS[$i]}" == "--output" ]]; then
    OUT="${ARGS[$((i+1))]}"
  fi
done
TARGET="${ARGS[$((${#ARGS[@]}-1))]}"

if [[ -n "${MOCK_TRIVY_FAIL_PLATFORM:-}" && "$PLAT" == "$MOCK_TRIVY_FAIL_PLATFORM" && -z "$OUT" ]]; then
  echo "CRITICAL CVE detected on ${PLAT} (${TARGET})" >&2
  exit 1
fi

if [[ -n "$OUT" ]]; then
  printf '{"spdxVersion":"SPDX-2.3","name":%%q,"platform":%%q}\n' "$TARGET" "$PLAT" > "$OUT"
fi
exit 0
`, shimDir)

	if err := os.WriteFile(filepath.Join(shimDir, "trivy"), []byte(trivyShim), 0o755); err != nil {
		t.Fatalf("write trivy shim: %v", err)
	}

	// Wrap helm so lint/template/package use real helm (if installed) or Go fallback, while 'helm pull' returns MOCK_PULLED_CHART_TGZ.
	realHelm, _ := exec.LookPath("helm")
	helmShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
REAL_HELM=%q

if [[ "${1:-}" == "pull" ]]; then
  DEST="."
  VER=""
  ARGS=("$@")
  for ((i=0; i<${#ARGS[@]}; i++)); do
    if [[ "${ARGS[$i]}" == "--destination" ]]; then
      DEST="${ARGS[$((i+1))]}"
    elif [[ "${ARGS[$i]}" == "--version" ]]; then
      VER="${ARGS[$((i+1))]}"
    fi
  done
  if [[ -z "${MOCK_PULLED_CHART_TGZ:-}" || ! -f "${MOCK_PULLED_CHART_TGZ}" ]]; then
    echo "MOCK_PULLED_CHART_TGZ missing" >&2
    exit 1
  fi
  cp "${MOCK_PULLED_CHART_TGZ}" "${DEST}/bedrock-guard-${VER}.tgz"
  exit 0
fi

if [[ -n "$REAL_HELM" ]]; then
  exec "$REAL_HELM" "$@"
fi

# Pure-Python fallback when helm CLI is absent on a developer workstation so unit tests never skip!
python3 - "$@" <<'PY'
import os, pathlib, re, sys, tarfile

args = sys.argv[1:]
cmd = args[0]

def load_chart_files(target: str):
    p = pathlib.Path(target)
    if p.is_dir():
        return {
            "Chart.yaml": (p / "Chart.yaml").read_text(encoding="utf-8"),
            "values.yaml": (p / "values.yaml").read_text(encoding="utf-8"),
        }
    with tarfile.open(p, "r:gz") as tf:
        return {
            "Chart.yaml": tf.extractfile("bedrock-guard/Chart.yaml").read().decode("utf-8"),
            "values.yaml": tf.extractfile("bedrock-guard/values.yaml").read().decode("utf-8"),
        }

if cmd == "lint":
    load_chart_files(args[1])
    raise SystemExit(0)

if cmd == "template":
    files = load_chart_files(args[2])
    vals = files["values.yaml"]
    m_repo = re.search(r"(?m)^\s+repository:\s+(\S+)\s*$", vals)
    m_tag = re.search(r'(?m)^\s+tag:\s+"([^"]+)"\s*$', vals)
    print(f"apiVersion: apps/v1\nkind: Deployment\nspec:\n  template:\n    spec:\n      containers:\n        - name: bedrock-guard\n          image: \"{m_repo.group(1)}:{m_tag.group(1)}\"")
    raise SystemExit(0)

if cmd == "package":
    src = pathlib.Path(args[1])
    dest = pathlib.Path(args[args.index("-d") + 1]) if "-d" in args else pathlib.Path(".")
    cver = re.search(r"(?m)^version:\s+(\S+)\s*$", (src / "Chart.yaml").read_text(encoding="utf-8")).group(1)
    out_tgz = dest / f"bedrock-guard-{cver}.tgz"
    with tarfile.open(out_tgz, "w:gz") as tf:
        for f in sorted(src.rglob("*")):
            if f.is_file() and not f.name.startswith("."):
                tf.add(f, arcname="bedrock-guard/" + f.relative_to(src).as_posix())
    raise SystemExit(0)

raise SystemExit(f"unsupported fallback helm subcommand: {args}")
PY
`, realHelm)

	if err := os.WriteFile(filepath.Join(shimDir, "helm"), []byte(helmShim), 0o755); err != nil {
		t.Fatalf("write helm shim: %v", err)
	}
}

func runVerifyReleaseScript(t *testing.T, repoDir, shimDir string, extraEnv map[string]string, args ...string) (string, error) {
	t.Helper()
	script := filepath.Join(repoDir, "scripts", "verify-release-artifacts.sh")
	cmd := exec.Command("bash", append([]string{script}, args...)...)
	cmd.Dir = repoDir
	env := make([]string, 0, len(os.Environ())+len(extraEnv)+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PATH=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "PATH="+shimDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	for k, v := range extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestVerifyReleaseArtifactsScriptFalsePositiveAndNegativeGuards(t *testing.T) {
	srcRoot := repoRootDir(t)

	// Prepare an isolated 1.0.1 release tree and build real linux/amd64 + linux/arm64 v1.0.1 binaries once.
	prepared101 := copyTreeForPreparedSuiteCheck(t, srcRoot)
	if out, err := runPrepareScript(t, prepared101, "beaconmind", "1.0.1"); err != nil {
		t.Fatalf("prepare 1.0.1 tree: %v\n%s", err, out)
	}
	amd64Bin101, arm64Bin101 := buildPreparedCrossArchBinaries(t, prepared101, "1.0.1")

	const (
		mockRepo       = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard"
		mockImage101   = mockRepo + ":1.0.1"
		mockChartOCI   = "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard"
		amd64ChildDig  = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64ChildDig  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	manifestJSON := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"amd64","os":"linux"}},{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"arm64","os":"linux"}}]}`, amd64ChildDig, arm64ChildDig)
	manifestSum := sha256.Sum256([]byte(manifestJSON))
	wantIndexDigest := "sha256:" + hex.EncodeToString(manifestSum[:])

	shimDir := t.TempDir()
	writeVerifierToolShims(t, shimDir, amd64Bin101, arm64Bin101, manifestJSON)

	// 1. Exact peer-review reproduction #1: running on an unprepared 1.0.0 checkout with --expected-version 1.0.1
	//    MUST FAIL before packaging a 1.0.0 chart, even when mock registry returns matching 1.0.1 binaries!
	t.Run("rejects_unprepared_1_0_0_checkout_when_expecting_1_0_1", func(t *testing.T) {
		unprepared100 := copyTreeForPreparedSuiteCheck(t, srcRoot)
		if out, err := runPrepareScript(t, unprepared100, "beaconmind", "1.0.0"); err != nil {
			t.Fatalf("seed 1.0.0 checkout: %v\n%s", err, out)
		}
		out, err := runVerifyReleaseScript(
			t, unprepared100, shimDir, nil,
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if err == nil {
			t.Fatalf("expected unprepared 1.0.0 checkout to fail --expected-version 1.0.1, but exited 0:\n%s", out)
		}
		if !strings.Contains(out, "checked-out VERSION is '1.0.0', expected '1.0.1'") {
			t.Fatalf("expected explicit VERSION mismatch diagnostic, got:\n%s", out)
		}
	})

	// 2. Individual file drift checks on an otherwise-prepared 1.0.1 tree + --require-clean-git-commit check.
	t.Run("rejects_any_single_file_version_drift_or_dirty_git_tree", func(t *testing.T) {
		drifts := []struct {
			name   string
			rel    string
			oldStr string
			newStr string
			want   string
		}{
			{
				name:   "chart_version_drift",
				rel:    "deploy/helm/bedrock-guard/Chart.yaml",
				oldStr: "version: 1.0.1",
				newStr: "version: 1.0.0",
				want:   "Chart.yaml version/appVersion",
			},
			{
				name:   "chart_appVersion_drift",
				rel:    "deploy/helm/bedrock-guard/Chart.yaml",
				oldStr: `appVersion: "1.0.1"`,
				newStr: `appVersion: "1.0.0"`,
				want:   "Chart.yaml version/appVersion",
			},
			{
				name:   "values_image_tag_drift",
				rel:    "deploy/helm/bedrock-guard/values.yaml",
				oldStr: `tag: "1.0.1"`,
				newStr: `tag: "1.0.0"`,
				want:   "values.yaml image.tag",
			},
			{
				name:   "fargate_image_tag_drift",
				rel:    "deploy/cloudformation/fargate.yaml",
				oldStr: ":1.0.1\"",
				newStr: ":1.0.0\"",
				want:   "fargate.yaml ContainerImageUri",
			},
			{
				name:   "terraform_image_tag_drift",
				rel:    "deploy/terraform/main.tf",
				oldStr: ":1.0.1\"",
				newStr: ":1.0.0\"",
				want:   "main.tf marketplace_ecr_image_uri",
			},
			{
				name:   "main_go_version_drift",
				rel:    "cmd/bedrock-guard/main.go",
				oldStr: `version       = "1.0.1"`,
				newStr: `version       = "1.0.0"`,
				want:   "cmd/bedrock-guard/main.go version/releaseBanner",
			},
			{
				name:   "readme_default_image_tag_drift",
				rel:    "README.md",
				oldStr: ":1.0.1` (matching [`VERSION`](VERSION))",
				newStr: ":1.0.0` (matching [`VERSION`](VERSION))",
				want:   "README.md documented repository default image",
			},
		}
		for _, tc := range drifts {
			ws := copyTreeForPreparedSuiteCheck(t, prepared101)
			p := filepath.Join(ws, tc.rel)
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			edited := strings.Replace(string(raw), tc.oldStr, tc.newStr, 1)
			if edited == string(raw) {
				t.Fatalf("case %s: failed to mutate %s", tc.name, tc.rel)
			}
			if err := os.WriteFile(p, []byte(edited), 0o644); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			out, err := runVerifyReleaseScript(
				t, ws, shimDir, nil,
				"--manifest-uri", mockImage101,
				"--expected-version", "1.0.1",
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("case %s: expected failure containing %q, got err=%v:\n%s", tc.name, tc.want, err, out)
			}
		}

		// Verify --require-clean-git-commit rejects uncommitted edits and passes once committed.
		gitWS := copyTreeForPreparedSuiteCheck(t, prepared101)
		for _, gitArgs := range [][]string{
			{"init"},
			{"config", "user.email", "ci@example.com"},
			{"config", "user.name", "CI"},
			{"add", "."},
			{"commit", "-m", "chore: release 1.0.1"},
		} {
			c := exec.Command("git", gitArgs...)
			c.Dir = gitWS
			if out, err := c.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v\n%s", gitArgs, err, string(out))
			}
		}
		if err := os.WriteFile(filepath.Join(gitWS, "UNCOMMITTED.txt"), []byte("dirty\n"), 0o644); err != nil {
			t.Fatalf("write dirty file: %v", err)
		}
		dirtyOut, dirtyErr := runVerifyReleaseScript(
			t, gitWS, shimDir, nil,
			"--require-clean-git-commit",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if dirtyErr == nil || !strings.Contains(dirtyOut, "--require-clean-git-commit requires a clean committed release checkout") {
			t.Fatalf("expected dirty git tree to fail --require-clean-git-commit, got err=%v:\n%s", dirtyErr, dirtyOut)
		}
	})

	// 3. Exact peer-review reproduction #2: --check-tag-unused must fail on existing tag, auth, timeout,
	//    network, 5xx, repo-unknown, missing CLI, and ambiguous errors, and pass ONLY on confirmed missing tag.
	t.Run("check_tag_unused_fails_closed_on_auth_timeout_and_ambiguous_errors", func(t *testing.T) {
		mustFailModes := []struct {
			mode string
			want string
		}{
			{"manifest", "already exists in the registry"},
			{"unauthorized_401", "registry lookup error"},
			{"unauthorized_plain", "registry lookup error"},
			{"forbidden_denied", "registry lookup error"},
			{"no_basic_auth", "registry lookup error"},
			{"timeout", "registry lookup error"},
			{"conn_refused", "registry lookup error"},
			{"rate_limit_503", "registry lookup error"},
			{"repo_name_unknown", "registry lookup error"},
			{"empty_err", "empty output"},
			{"ambiguous_err", "unconfirmed/ambiguous registry lookup failure"},
			{"command_missing_127", "failed to execute"},
		}
		for _, tc := range mustFailModes {
			out, err := runVerifyReleaseScript(
				t, prepared101, shimDir,
				map[string]string{"MOCK_INSPECT_MODE": tc.mode},
				"--check-tag-unused", mockImage101,
				"--expected-version", "1.0.1",
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("mode %s: expected failure containing %q, got err=%v:\n%s", tc.mode, tc.want, err, out)
			}
		}

		for _, okMode := range []string{"not_found_buildkit", "not_found_manifest_unknown"} {
			for _, candidateURI := range []string{
				mockImage101,
				"127.0.0.1:5000/beaconmind/bedrock-guard:1.0.1",
				"500401403503.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.1",
			} {
				out, err := runVerifyReleaseScript(
					t, prepared101, shimDir,
					map[string]string{"MOCK_INSPECT_MODE": okMode},
					"--check-tag-unused", candidateURI,
					"--expected-version", "1.0.1",
					"--skip-govulncheck",
					"--skip-trivy",
					"--out-dir", t.TempDir(),
				)
				if err != nil {
					t.Fatalf("confirmed missing-tag mode %s (%s) unexpectedly failed: %v\n%s", okMode, candidateURI, err, out)
				}
				if !strings.Contains(out, "confirmed absent in registry") {
					t.Fatalf("mode %s (%s) missing confirmation message:\n%s", okMode, candidateURI, out)
				}
			}
		}
	})

	// 4. Per-platform child-digest Trivy & SBOM + saved candidate chart archive promotion + OCI digest equality.
	t.Run("per_platform_child_digest_trivy_and_candidate_index_chart_digest_comparison", func(t *testing.T) {
		chartStage := t.TempDir()
		chartDir101 := filepath.Join(prepared101, "deploy", "helm", "bedrock-guard")
		candTgz := filepath.Join(chartStage, "candidate-1", "bedrock-guard-1.0.1.tgz")
		repackagedDifferentMtimeTgz := filepath.Join(chartStage, "candidate-2", "bedrock-guard-1.0.1.tgz")

		candChartSha := makeDeterministicChartTgz(t, chartDir101, candTgz, time.Unix(1700000000, 0))
		repackagedSha := makeDeterministicChartTgz(t, chartDir101, repackagedDifferentMtimeTgz, time.Unix(1700000999, 0))
		if candChartSha == repackagedSha {
			t.Fatalf("expected distinct gzip mtime archives to have different SHA-256 digests")
		}

		// 4a. Arm64 Trivy vulnerability failure must fail the release even if amd64 passes.
		_ = os.Remove(filepath.Join(shimDir, "trivy.log"))
		trivyFailOut, trivyFailErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{
				"MOCK_TRIVY_FAIL_PLATFORM": "linux/arm64",
				"MOCK_PULLED_CHART_TGZ":    candTgz,
			},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", wantIndexDigest,
			"--chart-tgz", candTgz,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--out-dir", t.TempDir(),
		)
		if trivyFailErr == nil || !strings.Contains(trivyFailOut, "CRITICAL CVE detected on linux/arm64") {
			t.Fatalf("expected linux/arm64 Trivy failure to abort release, got err=%v:\n%s", trivyFailErr, trivyFailOut)
		}

		// 4b. Mismatched --expected-index-digest must fail closed.
		badIdxOut, badIdxErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_PULLED_CHART_TGZ": candTgz},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			"--chart-tgz", candTgz,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if badIdxErr == nil || !strings.Contains(badIdxOut, "does not match expected candidate digest") {
			t.Fatalf("expected mismatched index digest to fail, got err=%v:\n%s", badIdxErr, badIdxOut)
		}

		// 4c. Repackaged chart in OCI (identical extracted 1.0.1 files, different archive SHA-256!) MUST FAIL
		//     both when compared against --expected-chart-sha256 and when compared against saved --chart-tgz!
		for _, extraArgs := range [][]string{
			{"--expected-chart-sha256", candChartSha},
			{"--chart-tgz", candTgz},
		} {
			baseArgs := []string{
				"--require-candidate-digests",
				"--manifest-uri", mockImage101,
				"--expected-version", "1.0.1",
				"--expected-index-digest", wantIndexDigest,
				"--chart-oci-uri", mockChartOCI,
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			}
			repackOut, repackErr := runVerifyReleaseScript(
				t, prepared101, shimDir,
				map[string]string{"MOCK_PULLED_CHART_TGZ": repackagedDifferentMtimeTgz},
				append(baseArgs, extraArgs...)...,
			)
			if repackErr == nil {
				t.Fatalf("expected repackaged OCI chart archive (%v) to fail byte-identical digest check, but exited 0:\n%s", extraArgs, repackOut)
			}
		}

		// 4d. Full passing gate on fresh runner (no local --chart-tgz, verifying pulled OCI layer against
		//     --expected-chart-sha256 + checked-out chart tree) AND with local --chart-tgz, verifying per-platform Trivy/SBOMs!
		_ = os.Remove(filepath.Join(shimDir, "trivy.log"))
		outDir := t.TempDir()
		okOut, okErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_PULLED_CHART_TGZ": candTgz},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", wantIndexDigest,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--out-dir", outDir,
		)
		if okErr != nil {
			t.Fatalf("full candidate-digest verification unexpectedly failed: %v\n%s", okErr, okOut)
		}

		// Verify Trivy was called on BOTH resolved child digests (never on the mutable tag!).
		trivyLogBytes, err := os.ReadFile(filepath.Join(shimDir, "trivy.log"))
		if err != nil {
			t.Fatalf("read trivy.log: %v", err)
		}
		trivyLog := string(trivyLogBytes)
		if strings.Contains(trivyLog, mockImage101) {
			t.Fatalf("trivy was invoked on mutable tag %s instead of resolved child digests:\n%s", mockImage101, trivyLog)
		}
		for _, wantLine := range []string{
			"--platform linux/amd64 --severity HIGH,CRITICAL --exit-code 1 " + mockRepo + "@" + amd64ChildDig,
			"--platform linux/amd64 --format spdx-json",
			"--platform linux/arm64 --severity HIGH,CRITICAL --exit-code 1 " + mockRepo + "@" + arm64ChildDig,
			"--platform linux/arm64 --format spdx-json",
		} {
			if !strings.Contains(trivyLog, wantLine) {
				t.Fatalf("trivy.log missing expected per-platform child-digest invocation %q:\n%s", wantLine, trivyLog)
			}
		}

		var report struct {
			ExpectedVersion              string            `json:"expectedVersion"`
			VerificationMode             string            `json:"verificationMode"`
			DeliveredTagVerified         bool              `json:"deliveredTagVerified"`
			ManifestIndexDigest          string            `json:"manifestIndexDigest"`
			ExpectedIndexDigest          string            `json:"expectedIndexDigest"`
			CandidateIndexDigestVerified bool              `json:"candidateIndexDigestVerified"`
			ChildPlatformDigests         map[string]string `json:"childPlatformDigests"`
			SbomSha256ByPlatform         map[string]string `json:"sbomSha256ByPlatform"`
			ChartSha256                  string            `json:"chartSha256"`
			PulledChartSha256            string            `json:"pulledChartSha256"`
			ExpectedChartSha256          string            `json:"expectedChartSha256"`
			CandidateChartDigestVerified bool              `json:"candidateChartDigestVerified"`
			OciChartLayerByteIdentical   bool              `json:"ociChartLayerByteIdentical"`
			Status                       string            `json:"status"`
		}
		repBytes, err := os.ReadFile(filepath.Join(outDir, "release-gate-report.json"))
		if err != nil {
			t.Fatalf("read release-gate-report.json: %v", err)
		}
		if err := json.Unmarshal(repBytes, &report); err != nil {
			t.Fatalf("unmarshal release-gate-report.json: %v", err)
		}
		if report.ExpectedVersion != "1.0.1" ||
			report.VerificationMode != "delivered_tag" ||
			!report.DeliveredTagVerified ||
			report.ManifestIndexDigest != wantIndexDigest ||
			!report.CandidateIndexDigestVerified ||
			report.ChildPlatformDigests["linux/amd64"] != amd64ChildDig ||
			report.ChildPlatformDigests["linux/arm64"] != arm64ChildDig ||
			report.SbomSha256ByPlatform["linux/amd64"] == "" ||
			report.SbomSha256ByPlatform["linux/arm64"] == "" ||
			report.ChartSha256 != candChartSha ||
			report.PulledChartSha256 != candChartSha ||
			!report.CandidateChartDigestVerified ||
			!report.OciChartLayerByteIdentical ||
			report.Status != "PASS" {
			t.Fatalf("unexpected release-gate-report.json:\n%s", string(repBytes))
		}
	})

	// 5. Missing-tag bypass reproduction & digest-only vs delivered-tag mode separation.
	t.Run("missing_tag_and_digest_only_vs_delivered_tag_verification", func(t *testing.T) {
		chartDir101 := filepath.Join(prepared101, "deploy", "helm", "bedrock-guard")
		candTgz := filepath.Join(t.TempDir(), "bedrock-guard-1.0.1.tgz")
		candChartSha := makeDeterministicChartTgz(t, chartDir101, candTgz, time.Unix(1700000000, 0))

		// 5a. Exact peer-review reproduction: --manifest-uri mock/image (missing :1.0.1 tag) MUST FAIL even when digest & chart match!
		untaggedCases := []struct {
			name string
			uri  string
			want string
		}{
			{
				name: "bare_repo_without_tag",
				uri:  "mock/image",
				want: "omits an explicit ':1.0.1' tag",
			},
			{
				name: "host_port_repo_without_tag",
				uri:  "127.0.0.1:5000/beaconmind/bedrock-guard",
				want: "omits an explicit ':1.0.1' tag",
			},
			{
				name: "marketplace_repo_without_tag",
				uri:  mockRepo,
				want: "omits an explicit ':1.0.1' tag",
			},
			{
				name: "wrong_semver_tag",
				uri:  "mock/image:1.0.0",
				want: "manifest URI tag '1.0.0' disagrees with expected release version '1.0.1'",
			},
			{
				name: "implicit_latest_tag",
				uri:  "mock/image:latest",
				want: "manifest URI tag 'latest' disagrees with expected release version '1.0.1'",
			},
			{
				name: "mixed_tag_and_digest_ignored_by_oci_resolvers",
				uri:  "mock/image:1.0.1@" + wantIndexDigest,
				want: "combines ':tag' and '@digest'",
			},
		}
		for _, tc := range untaggedCases {
			out, err := runVerifyReleaseScript(
				t, prepared101, shimDir, nil,
				"--manifest-uri", tc.uri,
				"--expected-version", "1.0.1",
				"--expected-index-digest", wantIndexDigest,
				"--chart-tgz", candTgz,
				"--skip-trivy",
				"--skip-govulncheck",
				"--out-dir", t.TempDir(),
			)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("case %s (%s): expected failure containing %q, got err=%v:\n%s", tc.name, tc.uri, tc.want, err, out)
			}
		}

		// 5b. Digest-only URI (<repo>@sha256:...) MUST FAIL delivered-tag / Marketplace verification modes!
		digestOnlyURI := "mock/image@" + wantIndexDigest
		for _, modeFlags := range [][]string{
			{"--verify-delivered-tag"},
			{"--require-candidate-digests", "--chart-oci-uri", mockChartOCI, "--expected-chart-sha256", candChartSha},
		} {
			base := []string{
				"--manifest-uri", digestOnlyURI,
				"--expected-version", "1.0.1",
				"--expected-index-digest", wantIndexDigest,
				"--chart-tgz", candTgz,
				"--skip-trivy",
				"--skip-govulncheck",
				"--out-dir", t.TempDir(),
			}
			out, err := runVerifyReleaseScript(
				t, prepared101, shimDir,
				map[string]string{"MOCK_PULLED_CHART_TGZ": candTgz},
				append(base, modeFlags...)...,
			)
			if err == nil || !strings.Contains(out, "delivered-tag verification requires an explicit version tag") {
				t.Fatalf("expected digest-only URI with %v to fail delivered-tag check, got err=%v:\n%s", modeFlags, err, out)
			}
		}

		// 5c. Digest-only URI without --verify-delivered-tag / --require-candidate-digests succeeds ONLY as
		//     verificationMode="digest_only_candidate" with deliveredTagVerified=false.
		candOutDir := t.TempDir()
		candOut, candErr := runVerifyReleaseScript(
			t, prepared101, shimDir, nil,
			"--manifest-uri", digestOnlyURI,
			"--expected-version", "1.0.1",
			"--expected-index-digest", wantIndexDigest,
			"--chart-tgz", candTgz,
			"--skip-trivy",
			"--skip-govulncheck",
			"--out-dir", candOutDir,
		)
		if candErr != nil {
			t.Fatalf("digest-only candidate check unexpectedly failed: %v\n%s", candErr, candOut)
		}
		var candReport struct {
			VerificationMode             string `json:"verificationMode"`
			DeliveredTagVerified         bool   `json:"deliveredTagVerified"`
			CandidateIndexDigestVerified bool   `json:"candidateIndexDigestVerified"`
		}
		repBytes, err := os.ReadFile(filepath.Join(candOutDir, "release-gate-report.json"))
		if err != nil {
			t.Fatalf("read digest-only report: %v", err)
		}
		if err := json.Unmarshal(repBytes, &candReport); err != nil {
			t.Fatalf("unmarshal digest-only report: %v", err)
		}
		if candReport.VerificationMode != "digest_only_candidate" || candReport.DeliveredTagVerified || !candReport.CandidateIndexDigestVerified {
			t.Fatalf("expected digest_only_candidate with deliveredTagVerified=false, got:\n%s", string(repBytes))
		}
	})

	// 6. Candidate A vs Destination B regression test:
	//    Tested candidate is A (in staging), while BOTH reads of destination tag return valid 1.0.1 image B (B != A).
	//    Delivered-tag verification against saved Candidate A MUST FAIL CLOSED, and pass once destination serves A.
	t.Run("candidate_A_vs_destination_B_when_both_destination_reads_return_B", func(t *testing.T) {
		const (
			amd64ChildB = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
			arm64ChildB = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		)
		manifestA := manifestJSON
		digestA := wantIndexDigest

		manifestB := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"amd64","os":"linux"}},{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"arm64","os":"linux"}}]}`, amd64ChildB, arm64ChildB)
		sumB := sha256.Sum256([]byte(manifestB))
		digestB := "sha256:" + hex.EncodeToString(sumB[:])
		if digestA == digestB {
			t.Fatalf("expected distinct digests for Candidate A and Destination B")
		}

		stagingCandidateURI := "127.0.0.1:5001/staging/bedrock-guard@" + digestA
		regMapPath := filepath.Join(t.TempDir(), "registry-map.json")
		writeRegMap := func(m map[string]string) {
			b, err := json.Marshal(m)
			if err != nil {
				t.Fatalf("marshal registry map: %v", err)
			}
			if err := os.WriteFile(regMapPath, b, 0o644); err != nil {
				t.Fatalf("write registry map: %v", err)
			}
		}

		// Configure mock registry so staging serves Candidate A while destination tag ALREADY serves wrong 1.0.1 image B on every read.
		writeRegMap(map[string]string{
			stagingCandidateURI: manifestA,
			mockImage101:        manifestB,
		})

		// Confirm BOTH consecutive reads of the destination tag return B (the exact condition that defeated self-referential reads).
		for readNum := 1; readNum <= 2; readNum++ {
			c := exec.Command(filepath.Join(shimDir, "docker"), "buildx", "imagetools", "inspect", "--raw", mockImage101)
			c.Env = append(os.Environ(), "MOCK_REGISTRY_MAP_FILE="+regMapPath)
			rawB, err := c.Output()
			if err != nil {
				t.Fatalf("destination read #%d failed: %v", readNum, err)
			}
			gotSum := sha256.Sum256(rawB)
			gotDig := "sha256:" + hex.EncodeToString(gotSum[:])
			if gotDig != digestB {
				t.Fatalf("destination read #%d returned %s, want %s (B)", readNum, gotDig, digestB)
			}
		}

		chartDir101 := filepath.Join(prepared101, "deploy", "helm", "bedrock-guard")
		candStageDir := t.TempDir()
		candTgz := filepath.Join(candStageDir, "bedrock-guard-1.0.1.tgz")
		candChartSha := makeDeterministicChartTgz(t, chartDir101, candTgz, time.Unix(1700000000, 0))
		candAttestationPath := filepath.Join(candStageDir, "candidate-attestation.json")

		// Step 1: Qualify Candidate A in staging and save candidate-attestation.json.
		stageOut, stageErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_REGISTRY_MAP_FILE": regMapPath},
			"--manifest-uri", stagingCandidateURI,
			"--expected-version", "1.0.1",
			"--expected-index-digest", digestA,
			"--chart-tgz", candTgz,
			"--save-candidate-file", candAttestationPath,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", candStageDir,
		)
		if stageErr != nil {
			t.Fatalf("qualifying Candidate A in staging failed: %v\n%s", stageErr, stageOut)
		}

		// Step 2: Destination tag still serves B on every read — verification against saved Candidate A MUST FAIL CLOSED!
		mismatchOut, mismatchErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{
				"MOCK_REGISTRY_MAP_FILE": regMapPath,
				"MOCK_PULLED_CHART_TGZ":  candTgz,
			},
			"--require-candidate-digests",
			"--verify-delivered-tag",
			"--from-candidate-file", candAttestationPath,
			"--manifest-uri", mockImage101,
			"--chart-oci-uri", mockChartOCI,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if mismatchErr == nil {
			t.Fatalf("expected destination serving B to fail against saved Candidate A (%s vs %s), but exited 0:\n%s", digestB, digestA, mismatchOut)
		}
		wantMismatchMsg := fmt.Sprintf("remote manifest index digest '%s' does not match expected candidate digest '%s'", digestB, digestA)
		if !strings.Contains(mismatchOut, wantMismatchMsg) {
			t.Fatalf("expected mismatch message %q, got:\n%s", wantMismatchMsg, mismatchOut)
		}

		// Step 3: Self-referential candidate attestation (qualifying destination tag against itself) MUST ALSO FAIL CLOSED!
		selfRefAttestation := filepath.Join(t.TempDir(), "self-ref-candidate.json")
		_, selfStageErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_REGISTRY_MAP_FILE": regMapPath},
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--chart-tgz", candTgz,
			"--save-candidate-file", selfRefAttestation,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if selfStageErr != nil {
			t.Fatalf("setup self-ref attestation: %v", selfStageErr)
		}
		selfVerifyOut, selfVerifyErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{
				"MOCK_REGISTRY_MAP_FILE": regMapPath,
				"MOCK_PULLED_CHART_TGZ":  candTgz,
			},
			"--require-candidate-digests",
			"--verify-delivered-tag",
			"--from-candidate-file", selfRefAttestation,
			"--manifest-uri", mockImage101,
			"--chart-oci-uri", mockChartOCI,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if selfVerifyErr == nil || !strings.Contains(selfVerifyOut, "is identical to candidateManifestUri") {
			t.Fatalf("expected self-referential destination attestation to fail closed, got err=%v:\n%s", selfVerifyErr, selfVerifyOut)
		}

		// Step 4: Promote exact Candidate A index to destination tag, then verify delivered tag passes against Candidate A attestation!
		writeRegMap(map[string]string{
			stagingCandidateURI: manifestA,
			mockImage101:        manifestA,
		})
		deliveredOutDir := t.TempDir()
		deliveredOut, deliveredErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{
				"MOCK_REGISTRY_MAP_FILE": regMapPath,
				"MOCK_PULLED_CHART_TGZ":  candTgz,
			},
			"--require-candidate-digests",
			"--verify-delivered-tag",
			"--from-candidate-file", candAttestationPath,
			"--manifest-uri", mockImage101,
			"--chart-oci-uri", mockChartOCI,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", deliveredOutDir,
		)
		if deliveredErr != nil {
			t.Fatalf("delivered tag verification after promoting Candidate A failed: %v\n%s", deliveredErr, deliveredOut)
		}
		var deliveredReport struct {
			VerificationMode             string `json:"verificationMode"`
			DeliveredTagVerified         bool   `json:"deliveredTagVerified"`
			ManifestIndexDigest          string `json:"manifestIndexDigest"`
			ExpectedIndexDigest          string `json:"expectedIndexDigest"`
			CandidateIndexDigestVerified bool   `json:"candidateIndexDigestVerified"`
			PulledChartSha256            string `json:"pulledChartSha256"`
			CandidateChartDigestVerified bool   `json:"candidateChartDigestVerified"`
			OciChartLayerByteIdentical   bool   `json:"ociChartLayerByteIdentical"`
		}
		delivBytes, err := os.ReadFile(filepath.Join(deliveredOutDir, "release-gate-report.json"))
		if err != nil {
			t.Fatalf("read delivered report: %v", err)
		}
		if err := json.Unmarshal(delivBytes, &deliveredReport); err != nil {
			t.Fatalf("unmarshal delivered report: %v", err)
		}
		if deliveredReport.VerificationMode != "delivered_tag" ||
			!deliveredReport.DeliveredTagVerified ||
			deliveredReport.ManifestIndexDigest != digestA ||
			deliveredReport.ExpectedIndexDigest != digestA ||
			!deliveredReport.CandidateIndexDigestVerified ||
			deliveredReport.PulledChartSha256 != candChartSha ||
			!deliveredReport.CandidateChartDigestVerified ||
			!deliveredReport.OciChartLayerByteIdentical {
			t.Fatalf("unexpected delivered report after promoting Candidate A:\n%s", string(delivBytes))
		}
	})

	// 7. Static guard on generated instructions, publish script, deployment runbook, and CI workflow:
	//    None may compute expected index digests by reading the destination tag after push.
	t.Run("promotion_pipelines_never_derive_expected_digest_by_reading_destination_tag", func(t *testing.T) {
		for _, rel := range []string{
			"scripts/prepare-marketplace-release.sh",
			"scripts/publish-marketplace-release.sh",
			"AWS_MARKETPLACE_DEPLOYMENT.md",
			".github/workflows/ci.yml",
		} {
			raw, err := os.ReadFile(filepath.Join(srcRoot, rel))
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			txt := string(raw)
			if strings.Contains(txt, "docker buildx imagetools create") {
				t.Fatalf("%s must use 'crane copy' instead of 'docker buildx imagetools create' (which corrupts immutable ECR tags)", rel)
			}
			if strings.Contains(txt, "imagetools inspect --raw") {
				t.Fatalf("%s must not derive expected candidate digest via 'imagetools inspect --raw' on a pushed tag", rel)
			}
			for _, requiredToken := range []string{
				"--metadata-file",
				"--save-candidate-file",
				"crane copy",
				"--verify-delivered-tag",
				"--from-candidate-file",
			} {
				if !strings.Contains(txt, requiredToken) {
					t.Fatalf("%s missing required two-stage digest promotion token %q", rel, requiredToken)
				}
			}
		}
	})
}

func extractSubshellFromText(t *testing.T, label, text string) string {
	t.Helper()
	start := strings.Index(text, "(\n  set -euo pipefail\n")
	if start < 0 {
		t.Fatalf("%s missing fail-fast subshell header '(\\n  set -euo pipefail\\n':\n%s", label, text)
	}
	rest := text[start:]
	endRel := strings.Index(rest, "\n)\n")
	if endRel < 0 {
		if strings.HasSuffix(strings.TrimRight(rest, "\r\n"), "\n)") {
			return strings.TrimRight(rest, "\r\n")
		}
		t.Fatalf("%s fail-fast subshell missing closing '\\n)':\n%s", label, rest)
	}
	return rest[:endRel+2]
}

func writePublishPipelineToolShims(t *testing.T, shimDir, amd64Bin, arm64Bin, manifestA, digestA, manifestB string) {
	t.Helper()
	symlinkDirectPython3(t, shimDir)

	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("locate git: %v", err)
	}
	realHelm, _ := exec.LookPath("helm")

	if err := os.WriteFile(filepath.Join(shimDir, "manifest-a.json"), []byte(manifestA), 0o644); err != nil {
		t.Fatalf("write manifest-a.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(shimDir, "manifest-b.json"), []byte(manifestB), 0o644); err != nil {
		t.Fatalf("write manifest-b.json: %v", err)
	}

	awsShim := `#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "sts" && "${2:-}" == "get-caller-identity" ]]; then
  echo "111122223333"
  exit 0
fi
if [[ "${1:-}" == "ecr" && "${2:-}" == "get-login-password" ]]; then
  echo "mock-ecr-password"
  exit 0
fi
if [[ "${1:-}" == "ecr" && ( "${2:-}" == "describe-repositories" || "${2:-}" == "create-repository" ) ]]; then
  exit 0
fi
echo "unexpected aws args: $*" >&2
exit 2
`
	if err := os.WriteFile(filepath.Join(shimDir, "aws"), []byte(awsShim), 0o755); err != nil {
		t.Fatalf("write aws shim: %v", err)
	}

	goShim := `#!/usr/bin/env bash
set -euo pipefail
echo "ACTION:go_$1" >> "${MOCK_ACTION_LOG}"
if [[ "${1:-}" == "run" ]]; then
  VER="$(tr -d ' \t\r\n' < VERSION)"
  echo "bedrock-guard v${VER}"
  exit 0
fi
if [[ "${1:-}" == "test" ]]; then
  exit 0
fi
echo "unexpected go args: $*" >&2
exit 2
`
	if err := os.WriteFile(filepath.Join(shimDir, "go"), []byte(goShim), 0o755); err != nil {
		t.Fatalf("write go shim: %v", err)
	}

	govulnShim := `#!/usr/bin/env bash
set -euo pipefail
echo "ACTION:govulncheck" >> "${MOCK_ACTION_LOG}"
exit 0
`
	if err := os.WriteFile(filepath.Join(shimDir, "govulncheck"), []byte(govulnShim), 0o755); err != nil {
		t.Fatalf("write govulncheck shim: %v", err)
	}

	dockerShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
SHIM_DIR=%q
AMD64_BIN=%q
ARM64_BIN=%q
DIGEST_A=%q
REAL_GIT=%q

if [[ "${1:-}" == "login" ]]; then
  cat >/dev/null
  exit 0
fi

if [[ "${1:-}" == "buildx" && ( "${2:-}" == "inspect" || "${2:-}" == "use" || "${2:-}" == "create" ) ]]; then
  if [[ "${2:-}" == "imagetools" ]]; then
    : # handled below
  else
    exit 0
  fi
fi

if [[ "${1:-}" == "buildx" && "${2:-}" == "build" ]]; then
  echo "ACTION:docker_buildx_build_staging" >> "${MOCK_ACTION_LOG}"
  META_FILE=""
  ARGS=("$@")
  for ((i=0; i<${#ARGS[@]}; i++)); do
    if [[ "${ARGS[$i]}" == "--metadata-file" ]]; then
      META_FILE="${ARGS[$((i+1))]}"
    fi
  done
  if [[ -z "$META_FILE" ]]; then
    echo "missing --metadata-file" >&2
    exit 1
  fi
  mkdir -p "$(dirname "$META_FILE")"
  printf '{"containerimage.digest":"%%s"}\n' "$DIGEST_A" > "$META_FILE"
  if [[ "${INJECT_DRIFT_BEFORE_PROMOTE:-0}" == "1" ]]; then
    printf '\n# operator mid-build edit\n' >> deploy/terraform/main.tf
  fi
  if [[ "${INJECT_PENDING_MERGE_BEFORE_PROMOTE:-0}" == "1" ]]; then
    "$REAL_GIT" merge --no-ff --no-commit fixture >/dev/null 2>&1
  fi
  exit 0
fi

if [[ "${1:-}" == "buildx" && "${2:-}" == "imagetools" && "${3:-}" == "create" ]]; then
  echo "ACTION:promote_crane_copy" >> "${MOCK_ACTION_LOG}"
  touch "${MOCK_STATE_DIR}/promoted-image"
  exit 0
fi

if [[ "${1:-}" == "buildx" && "${2:-}" == "imagetools" && "${3:-}" == "inspect" ]]; then
  TARGET="${@: -1}"
  if [[ "$TARGET" == *"bedrock-guard-staging@"* ]]; then
    cat "${SHIM_DIR}/manifest-a.json"
    exit 0
  fi
  # Destination Marketplace tag lookup: before promotion vs after promotion
  if [[ ! -f "${MOCK_STATE_DIR}/promoted-image" ]]; then
    PRE_MODE="${INJECT_PRECHECK_MODE:-unused}"
    case "$PRE_MODE" in
      unused)
        echo "ERROR: ${TARGET}: not found" >&2
        exit 1
        ;;
      unauthorized_401)
        echo "ERROR: unexpected status from HEAD request to https://709825985650.dkr.ecr.us-east-1.amazonaws.com/v2/beaconmind/bedrock-guard/manifests/1.0.1: 401 Unauthorized" >&2
        exit 1
        ;;
      existing_tag)
        cat "${SHIM_DIR}/manifest-b.json"
        exit 0
        ;;
      *)
        echo "unknown INJECT_PRECHECK_MODE=${PRE_MODE}" >&2
        exit 2
        ;;
    esac
  fi
  if [[ "${INJECT_FINAL_VERIFY_WRONG_DIGEST_B:-0}" == "1" ]]; then
    cat "${SHIM_DIR}/manifest-b.json"
    exit 0
  fi
  cat "${SHIM_DIR}/manifest-a.json"
  exit 0
fi

if [[ "${1:-}" == "pull" ]]; then
  exit 0
fi

if [[ "${1:-}" == "create" ]]; then
  PLAT="${3:-}"
  REF="${4:-}"
  CID="cid-$(date +%%s%%N)-$RANDOM"
  echo "${PLAT}|${REF}" > "${MOCK_STATE_DIR}/${CID}.meta"
  echo "$CID"
  exit 0
fi

if [[ "${1:-}" == "cp" ]]; then
  SRC="${2%%:*}"
  DST="${3}"
  META="$(cat "${MOCK_STATE_DIR}/${SRC}.meta")"
  PLAT="${META%%|*}"
  case "$PLAT" in
    linux/amd64) cp "$AMD64_BIN" "$DST" ;;
    linux/arm64) cp "$ARM64_BIN" "$DST" ;;
    *) echo "unknown platform $PLAT" >&2; exit 1 ;;
  esac
  exit 0
fi

if [[ "${1:-}" == "rm" ]]; then
  exit 0
fi

echo "unexpected docker args: $*" >&2
exit 2
`, shimDir, amd64Bin, arm64Bin, digestA, realGit)
	if err := os.WriteFile(filepath.Join(shimDir, "docker"), []byte(dockerShim), 0o755); err != nil {
		t.Fatalf("write docker shim: %v", err)
	}
	craneShim := `#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "copy" ]]; then
  echo "ACTION:promote_crane_copy" >> "${MOCK_ACTION_LOG}"
  touch "${MOCK_STATE_DIR}/promoted-image"
  exit 0
fi
echo "unexpected crane args: $*" >&2
exit 1
`
	if err := os.WriteFile(filepath.Join(shimDir, "crane"), []byte(craneShim), 0o755); err != nil {
		t.Fatalf("write crane shim: %v", err)
	}

	trivyShim := `#!/usr/bin/env bash
set -euo pipefail
PLAT=""
OUT=""
ARGS=("$@")
for ((i=0; i<${#ARGS[@]}; i++)); do
  if [[ "${ARGS[$i]}" == "--platform" ]]; then
    PLAT="${ARGS[$((i+1))]}"
  elif [[ "${ARGS[$i]}" == "--output" ]]; then
    OUT="${ARGS[$((i+1))]}"
  fi
done
TARGET="${ARGS[$((${#ARGS[@]}-1))]}"

if [[ "${INJECT_QUALIFICATION_FAIL_TRIVY:-0}" == "1" && "$TARGET" == *"bedrock-guard-staging@"* && -z "$OUT" ]]; then
  echo "CRITICAL CVE in staging candidate (${PLAT})" >&2
  exit 1
fi
if [[ "${INJECT_FINAL_VERIFY_FAIL_TRIVY:-0}" == "1" && "$TARGET" != *"bedrock-guard-staging@"* && -z "$OUT" ]]; then
  echo "CRITICAL CVE in delivered image (${PLAT})" >&2
  exit 1
fi

if [[ -n "$OUT" ]]; then
  printf '{"spdxVersion":"SPDX-2.3","name":"%s","platform":"%s"}\n' "$TARGET" "$PLAT" > "$OUT"
fi
exit 0
`
	if err := os.WriteFile(filepath.Join(shimDir, "trivy"), []byte(trivyShim), 0o755); err != nil {
		t.Fatalf("write trivy shim: %v", err)
	}

	helmShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
REAL_HELM=%q
REAL_GIT=%q

if [[ "${1:-}" == "registry" && "${2:-}" == "login" ]]; then
  cat >/dev/null
  exit 0
fi

if [[ "${1:-}" == "push" ]]; then
  echo "ACTION:promote_helm_push" >> "${MOCK_ACTION_LOG}"
  cp "${2}" "${MOCK_STATE_DIR}/pushed-chart.tgz"
  exit 0
fi

if [[ "${1:-}" == "pull" ]]; then
  DEST="."
  VER=""
  ARGS=("$@")
  for ((i=0; i<${#ARGS[@]}; i++)); do
    if [[ "${ARGS[$i]}" == "--destination" ]]; then
      DEST="${ARGS[$((i+1))]}"
    elif [[ "${ARGS[$i]}" == "--version" ]]; then
      VER="${ARGS[$((i+1))]}"
    fi
  done
  if [[ "${INJECT_LATE_EDIT_ON_HELM_PULL:-0}" == "1" ]]; then
    printf '1.0.2\n' > VERSION
  fi
  if [[ "${INJECT_PENDING_MERGE_ON_HELM_PULL:-0}" == "1" ]]; then
    "$REAL_GIT" merge --no-ff --no-commit fixture >/dev/null 2>&1
  fi
  cp "${MOCK_STATE_DIR}/pushed-chart.tgz" "${DEST}/bedrock-guard-${VER}.tgz"
  exit 0
fi

if [[ -n "$REAL_HELM" ]]; then
  exec "$REAL_HELM" "$@"
fi

python3 - "$@" <<'PY'
import pathlib, re, sys, tarfile

args = sys.argv[1:]
cmd = args[0]

def load_chart_files(target: str):
    p = pathlib.Path(target)
    if p.is_dir():
        return {
            "Chart.yaml": (p / "Chart.yaml").read_text(encoding="utf-8"),
            "values.yaml": (p / "values.yaml").read_text(encoding="utf-8"),
        }
    with tarfile.open(p, "r:gz") as tf:
        return {
            "Chart.yaml": tf.extractfile("bedrock-guard/Chart.yaml").read().decode("utf-8"),
            "values.yaml": tf.extractfile("bedrock-guard/values.yaml").read().decode("utf-8"),
        }

if cmd == "lint":
    load_chart_files(args[1])
    raise SystemExit(0)
if cmd == "template":
    files = load_chart_files(args[2])
    vals = files["values.yaml"]
    m_repo = re.search(r"(?m)^\s+repository:\s+(\S+)\s*$", vals)
    m_tag = re.search(r'(?m)^\s+tag:\s+"([^"]+)"\s*$', vals)
    print(f"apiVersion: apps/v1\nkind: Deployment\nspec:\n  template:\n    spec:\n      containers:\n        - name: bedrock-guard\n          image: \"{m_repo.group(1)}:{m_tag.group(1)}\"")
    raise SystemExit(0)
if cmd == "package":
    src = pathlib.Path(args[1])
    dest = pathlib.Path(args[args.index("-d") + 1]) if "-d" in args else pathlib.Path(".")
    cver = re.search(r"(?m)^version:\s+(\S+)\s*$", (src / "Chart.yaml").read_text(encoding="utf-8")).group(1)
    out_tgz = dest / f"bedrock-guard-{cver}.tgz"
    with tarfile.open(out_tgz, "w:gz") as tf:
        for f in sorted(src.rglob("*")):
            if f.is_file() and not f.name.startswith("."):
                tf.add(f, arcname="bedrock-guard/" + f.relative_to(src).as_posix())
    raise SystemExit(0)
raise SystemExit(f"unsupported fallback helm subcommand: {args}")
PY
`, realHelm, realGit)
	if err := os.WriteFile(filepath.Join(shimDir, "helm"), []byte(helmShim), 0o755); err != nil {
		t.Fatalf("write helm shim: %v", err)
	}

	gitShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
REAL_GIT=%q
case "${1:-}" in
  add|commit|push)
    echo "ACTION:git_${1}" >> "${MOCK_ACTION_LOG}"
    ;;
esac
if [[ "${1:-}" == "add" && "${INJECT_PENDING_MERGE_AT_GIT_ADD:-0}" == "1" ]]; then
  "$REAL_GIT" merge --no-ff --no-commit fixture >/dev/null 2>&1
  exec "$REAL_GIT" "$@"
fi
if [[ "${1:-}" == "add" && "${INJECT_RACE_AFTER_GIT_ADD:-0}" == "1" ]]; then
  "$REAL_GIT" "$@"
  printf '1.0.2\n' > VERSION
  exit 0
fi
if [[ "${1:-}" == "push" ]]; then
  printf '%%s\n' "$*" > "${MOCK_STATE_DIR}/git-push-args.txt"
  if [[ "${INJECT_CONCURRENT_COMMIT_BEFORE_PUSH:-0}" == "1" ]]; then
    printf 'concurrent-local-only\n' > concurrent.txt
    "$REAL_GIT" add concurrent.txt
    "$REAL_GIT" commit -m "chore: concurrent local commit" >/dev/null
  fi
fi
exec "$REAL_GIT" "$@"
`, realGit)
	if err := os.WriteFile(filepath.Join(shimDir, "git"), []byte(gitShim), 0o755); err != nil {
		t.Fatalf("write git shim: %v", err)
	}
}

func TestVerifyReleaseProcedureFailFastUnderPlainBashAndDocAlignment(t *testing.T) {
	srcRoot := repoRootDir(t)

	// 1. Verify byte-for-byte alignment between generated subshell (prepare-marketplace-release.sh),
	//    documented Step 4 subshell (AWS_MARKETPLACE_DEPLOYMENT.md), and publish-marketplace-release.sh.
	alignWS := copyTreeForPreparedSuiteCheck(t, srcRoot)
	if out, err := runPrepareScript(t, alignWS, "beaconmind", "1.0.0"); err != nil {
		t.Fatalf("seed 1.0.0 workspace: %v\n%s", err, out)
	}
	prepOut, err := runPrepareScript(t, alignWS, "beaconmind", "1.0.1")
	if err != nil {
		t.Fatalf("prepare 1.0.1 workspace: %v\n%s", err, prepOut)
	}
	generatedSubshell := extractSubshellFromText(t, "prepare-marketplace-release.sh output", prepOut)

	runbookBytes, err := os.ReadFile(filepath.Join(srcRoot, "AWS_MARKETPLACE_DEPLOYMENT.md"))
	if err != nil {
		t.Fatalf("read AWS_MARKETPLACE_DEPLOYMENT.md: %v", err)
	}
	runbookText := string(runbookBytes)
	step4Idx := strings.Index(runbookText, "### Step 4")
	step5Idx := strings.Index(runbookText, "### Step 5")
	if step4Idx < 0 || step5Idx <= step4Idx {
		t.Fatalf("failed to locate Step 4 section in AWS_MARKETPLACE_DEPLOYMENT.md")
	}
	docStep4Raw := extractSubshellFromText(t, "AWS_MARKETPLACE_DEPLOYMENT.md Step 4", runbookText[step4Idx:step5Idx])
	docStep4Resolved := strings.NewReplacer("<SELLER_ALIAS>", "beaconmind", "<VERSION>", "1.0.1").Replace(docStep4Raw)
	if generatedSubshell != docStep4Resolved {
		t.Fatalf("AWS_MARKETPLACE_DEPLOYMENT.md Step 4 subshell drifted from prepare-marketplace-release.sh output!\n--- prepare-marketplace-release.sh ---\n%s\n--- AWS_MARKETPLACE_DEPLOYMENT.md ---\n%s", generatedSubshell, docStep4Resolved)
	}

	// Verify Stage 6A buyer verification block in AWS_MARKETPLACE_DEPLOYMENT.md is also wrapped in a fail-fast subshell.
	stage6AIdx := strings.Index(runbookText, "Stage 6A")
	if stage6AIdx < 0 || !strings.Contains(runbookText[stage6AIdx:], "(\n       set -euo pipefail\n") {
		t.Fatalf("AWS_MARKETPLACE_DEPLOYMENT.md Stage 6A buyer verification block must be wrapped in a 'set -euo pipefail' subshell")
	}

	// Verify publish-marketplace-release.sh starts with set -euo pipefail and contains the exact aligned stages.
	pubBytes, err := os.ReadFile(filepath.Join(srcRoot, "scripts", "publish-marketplace-release.sh"))
	if err != nil {
		t.Fatalf("read scripts/publish-marketplace-release.sh: %v", err)
	}
	pubText := string(pubBytes)
	if !strings.HasPrefix(pubText, "#!/usr/bin/env bash\nset -euo pipefail\n") {
		t.Fatalf("scripts/publish-marketplace-release.sh must start with '#!/usr/bin/env bash\\nset -euo pipefail'")
	}

	// 2. Build real cross-arch v1.0.1 binaries once and set up tool shims for full end-to-end fault-injection runs under plain 'bash' (no -e!).
	amd64Bin101, arm64Bin101 := buildPreparedCrossArchBinaries(t, alignWS, "1.0.1")
	const (
		amd64DigA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		arm64DigA = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		amd64DigB = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
		arm64DigB = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	)
	manifestA := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"amd64","os":"linux"}},{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"arm64","os":"linux"}}]}`, amd64DigA, arm64DigA)
	sumA := sha256.Sum256([]byte(manifestA))
	digestA := "sha256:" + hex.EncodeToString(sumA[:])

	manifestB := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"amd64","os":"linux"}},{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"arm64","os":"linux"}}]}`, amd64DigB, arm64DigB)

	shimDir := t.TempDir()
	writePublishPipelineToolShims(t, shimDir, amd64Bin101, arm64Bin101, manifestA, digestA, manifestB)

	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("lookpath git: %v", err)
	}
	runGit := func(dir string, args ...string) string {
		c := exec.Command(realGit, args...)
		c.Dir = dir
		b, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(b))
		}
		return strings.TrimSpace(string(b))
	}

	// Build a reusable template git workspace once (committed at 1.0.0, tracking a bare origin.git on main, then prepared to 1.0.1).
	templateBase := t.TempDir()
	templateOrigin := filepath.Join(templateBase, "origin.git")
	templateWS := copyTreeForPreparedSuiteCheck(t, srcRoot)
	if prep100Out, err := runPrepareScript(t, templateWS, "beaconmind", "1.0.0"); err != nil {
		t.Fatalf("seed 1.0.0: %v\n%s", err, prep100Out)
	}
	runGit(templateBase, "init", "--bare", "--initial-branch=main", templateOrigin)
	runGit(templateWS, "init", "--initial-branch=main")
	runGit(templateWS, "config", "user.email", "release-test@example.com")
	runGit(templateWS, "config", "user.name", "Release Test")
	runGit(templateWS, "remote", "add", "origin", templateOrigin)
	runGit(templateWS, "add", ".")
	runGit(templateWS, "commit", "-m", "chore: baseline 1.0.0")
	runGit(templateWS, "push", "-u", "origin", "main")
	runGit(templateWS, "switch", "-c", "fixture")
	runGit(templateWS, "commit", "--allow-empty", "-m", "chore: empty fixture commit")
	fixtureCommitSHA := runGit(templateWS, "rev-parse", "HEAD")
	runGit(templateWS, "switch", "main")
	if prep101Out, err := runPrepareScript(t, templateWS, "beaconmind", "1.0.1"); err != nil {
		t.Fatalf("prepare 1.0.1 in template git ws: %v\n%s", err, prep101Out)
	}

	type runResult struct {
		out              string
		runErr           error
		actions          []string
		pushArgs         string
		ws               string
		bareOrigin       string
		initialHead      string
		initialIndexTree string
		initialRemote    string
		afterHead        string
		afterIndexTree   string
		afterRemote      string
		headChanged      bool
		remoteChanged    bool
	}

	// Execute an entrypoint under plain `bash` (NO -e flag on the outer bash invocation!) against a fresh isolated copy.
	runEntrypointUnderPlainBash := func(
		t *testing.T,
		entrypointKind string,
		extraPublishArgs []string,
		faultEnv map[string]string,
		setup func(ws, bareOrigin string),
	) runResult {
		t.Helper()
		caseBase := t.TempDir()
		bareOrigin := filepath.Join(caseBase, "origin.git")
		ws := filepath.Join(caseBase, "ws")
		for _, pair := range [][2]string{{templateOrigin, bareOrigin}, {templateWS, ws}} {
			cpCmd := exec.Command("cp", "-a", pair[0], pair[1])
			if b, err := cpCmd.CombinedOutput(); err != nil {
				t.Fatalf("cp -a %s -> %s: %v\n%s", pair[0], pair[1], err, string(b))
			}
		}
		runGit(ws, "remote", "set-url", "origin", bareOrigin)
		if setup != nil {
			setup(ws, bareOrigin)
		}
		execWS := ws
		linkedWT := filepath.Join(caseBase, "linked-wt")
		if info, err := os.Stat(linkedWT); err == nil && info.IsDir() {
			execWS = linkedWT
		}
		initialHead := runGit(execWS, "rev-parse", "HEAD")
		initialIndexTree := runGit(execWS, "write-tree")
		initialRemote := runGit(bareOrigin, "rev-parse", "refs/heads/main")

		stateDir := t.TempDir()
		candDir := t.TempDir()
		actionLog := filepath.Join(stateDir, "actions.log")
		if err := os.WriteFile(actionLog, nil, 0o644); err != nil {
			t.Fatalf("init action log: %v", err)
		}

		var cmd *exec.Cmd
		switch entrypointKind {
		case "generated_subshell":
			scratch := filepath.Join(stateDir, "generated-scratch.sh")
			if err := os.WriteFile(scratch, []byte(generatedSubshell+"\n"), 0o644); err != nil {
				t.Fatalf("write generated scratch: %v", err)
			}
			cmd = exec.Command("bash", scratch)
		case "runbook_subshell":
			scratch := filepath.Join(stateDir, "runbook-scratch.sh")
			if err := os.WriteFile(scratch, []byte(docStep4Resolved+"\n"), 0o644); err != nil {
				t.Fatalf("write runbook scratch: %v", err)
			}
			cmd = exec.Command("bash", scratch)
		case "publish_script":
			pubTarget := "beaconmind"
			if ov, ok := faultEnv["PUBLISH_TARGET_OVERRIDE"]; ok && ov != "" {
				pubTarget = ov
			}
			pubArgs := append([]string{filepath.Join(execWS, "scripts", "publish-marketplace-release.sh"), pubTarget, "1.0.1"}, extraPublishArgs...)
			cmd = exec.Command("bash", pubArgs...)
		default:
			t.Fatalf("unknown entrypointKind %q", entrypointKind)
		}
		cmd.Dir = execWS

		env := make([]string, 0, len(os.Environ())+len(faultEnv)+5)
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "PATH=") {
				continue
			}
			env = append(env, kv)
		}
		pathVal := shimDir + string(os.PathListSeparator) + os.Getenv("PATH")
		if faultEnv["INJECT_MISSING_CRANE"] == "1" {
			noCraneShim := filepath.Join(stateDir, "no-crane-shims")
			if err := os.MkdirAll(noCraneShim, 0o755); err != nil {
				t.Fatalf("mkdir no-crane-shims: %v", err)
			}
			ents, err := os.ReadDir(shimDir)
			if err != nil {
				t.Fatalf("readdir shimDir: %v", err)
			}
			for _, ent := range ents {
				if ent.Name() == "crane" {
					continue
				}
				if err := os.Symlink(filepath.Join(shimDir, ent.Name()), filepath.Join(noCraneShim, ent.Name())); err != nil {
					t.Fatalf("symlink shim %s: %v", ent.Name(), err)
				}
			}
			var cleanDirs []string
			cleanDirs = append(cleanDirs, noCraneShim)
			for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
				if dir == "" {
					continue
				}
				if _, stErr := os.Stat(filepath.Join(dir, "crane")); stErr == nil {
					continue
				}
				cleanDirs = append(cleanDirs, dir)
			}
			pathVal = strings.Join(cleanDirs, string(os.PathListSeparator))
		}
		env = append(env,
			"PATH="+pathVal,
			"MOCK_ACTION_LOG="+actionLog,
			"MOCK_STATE_DIR="+stateDir,
			"BG_CANDIDATE_DIR="+candDir,
		)
		for k, v := range faultEnv {
			env = append(env, k+"="+v)
		}
		cmd.Env = env

		outBytes, runErr := cmd.CombinedOutput()
		logBytes, err := os.ReadFile(actionLog)
		if err != nil {
			t.Fatalf("read action log: %v", err)
		}
		var actions []string
		for _, line := range strings.Split(strings.TrimSpace(string(logBytes)), "\n") {
			if strings.TrimSpace(line) != "" {
				actions = append(actions, strings.TrimSpace(line))
			}
		}
		pushArgsBytes, _ := os.ReadFile(filepath.Join(stateDir, "git-push-args.txt"))

		afterHead := runGit(execWS, "rev-parse", "HEAD")
		afterIndexTree := runGit(execWS, "write-tree")
		afterRemote := runGit(bareOrigin, "rev-parse", "refs/heads/main")
		return runResult{
			out:              string(outBytes),
			runErr:           runErr,
			actions:          actions,
			pushArgs:         strings.TrimSpace(string(pushArgsBytes)),
			ws:               execWS,
			bareOrigin:       bareOrigin,
			initialHead:      initialHead,
			initialIndexTree: initialIndexTree,
			initialRemote:    initialRemote,
			afterHead:        afterHead,
			afterIndexTree:   afterIndexTree,
			afterRemote:      afterRemote,
			headChanged:      afterHead != initialHead,
			remoteChanged:    afterRemote != initialRemote,
		}
	}

	assertPendingMergeIntact := func(t *testing.T, label string, res runResult, wantMergeHead string) {
		t.Helper()
		if res.headChanged || res.remoteChanged {
			t.Fatalf("%s mutated HEAD or origin/main (headChanged=%v remoteChanged=%v)", label, res.headChanged, res.remoteChanged)
		}
		if res.afterIndexTree != res.initialIndexTree {
			t.Fatalf("%s altered Git index tree: got %s, want %s", label, res.afterIndexTree, res.initialIndexTree)
		}
		if cached := runGit(res.ws, "diff", "--cached", "--name-only"); cached != "" {
			t.Fatalf("%s left staged files in index: %q", label, cached)
		}
		mergeHeadPathRaw := runGit(res.ws, "rev-parse", "--git-path", "MERGE_HEAD")
		mergeHeadPath := mergeHeadPathRaw
		if !filepath.IsAbs(mergeHeadPath) {
			mergeHeadPath = filepath.Join(res.ws, mergeHeadPath)
		}
		if _, err := os.Stat(mergeHeadPath); err != nil {
			t.Fatalf("%s lost MERGE_HEAD at %s: %v", label, mergeHeadPath, err)
		}
		if gotMergeHead := runGit(res.ws, "rev-parse", "--verify", "MERGE_HEAD"); gotMergeHead != wantMergeHead {
			t.Fatalf("%s altered MERGE_HEAD: got %s, want %s", label, gotMergeHead, wantMergeHead)
		}
		if gotVer := readExpectedReleaseVersion(t, res.ws); gotVer != "1.0.1" {
			t.Fatalf("%s altered prepared working-tree VERSION: got %q, want '1.0.1'", label, gotVer)
		}
	}

	containsAction := func(actions []string, target string) bool {
		for _, a := range actions {
			if a == target {
				return true
			}
		}
		return false
	}

	entrypoints := []string{"generated_subshell", "runbook_subshell", "publish_script"}

	for _, ep := range entrypoints {
		t.Run(ep, func(t *testing.T) {
			// G1. Exact peer-review Git reproduction #1: `git switch -c review` before starting.
			//     Must abort BEFORE any test/build/promotion/Git write without altering operator's branch or files!
			revRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					runGit(ws, "switch", "-c", "review")
				},
			)
			if revRes.runErr == nil || !strings.Contains(revRes.out, "requires branch 'main' (current: 'review')") {
				t.Fatalf("[%s] expected non-main branch 'review' to fail preflight, got err=%v:\n%s", ep, revRes.runErr, revRes.out)
			}
			if len(revRes.actions) != 0 {
				t.Fatalf("[%s] expected ZERO actions on non-main branch 'review', got %v", ep, revRes.actions)
			}
			if revRes.headChanged || revRes.remoteChanged {
				t.Fatalf("[%s] non-main branch 'review' mutated HEAD or origin/main", ep)
			}
			if gotBranch := runGit(revRes.ws, "symbolic-ref", "--short", "HEAD"); gotBranch != "review" {
				t.Fatalf("[%s] operator branch altered: got %q, want 'review'", ep, gotBranch)
			}
			if gotVer := readExpectedReleaseVersion(t, revRes.ws); gotVer != "1.0.1" {
				t.Fatalf("[%s] operator prepared 1.0.1 files were altered: VERSION=%q", ep, gotVer)
			}

			// G2. Exact peer-review Git reproduction #2: create and stage an unrelated file on main before starting.
			//     Must abort BEFORE any build/promotion/Git write, leaving operator's staged file & index untouched and remote free of unrelated.txt!
			stagedRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					if err := os.WriteFile(filepath.Join(ws, "unrelated.txt"), []byte("operator-wip\n"), 0o644); err != nil {
						t.Fatalf("write unrelated.txt: %v", err)
					}
					runGit(ws, "add", "unrelated.txt")
				},
			)
			if stagedRes.runErr == nil || !strings.Contains(stagedRes.out, "pre-existing staged/index change") {
				t.Fatalf("[%s] expected staged unrelated.txt to fail preflight, got err=%v:\n%s", ep, stagedRes.runErr, stagedRes.out)
			}
			if len(stagedRes.actions) != 0 {
				t.Fatalf("[%s] expected ZERO actions when unrelated.txt is staged, got %v", ep, stagedRes.actions)
			}
			if stagedRes.headChanged || stagedRes.remoteChanged {
				t.Fatalf("[%s] staged unrelated.txt test mutated HEAD or origin/main", ep)
			}
			if cachedNow := runGit(stagedRes.ws, "diff", "--cached", "--name-only"); cachedNow != "unrelated.txt" {
				t.Fatalf("[%s] operator's staged index was altered: got %q, want 'unrelated.txt'", ep, cachedNow)
			}
			if rawUnrel, err := os.ReadFile(filepath.Join(stagedRes.ws, "unrelated.txt")); err != nil || string(rawUnrel) != "operator-wip\n" {
				t.Fatalf("[%s] operator's unrelated.txt content was altered: err=%v content=%q", ep, err, string(rawUnrel))
			}
			if remoteUnrel := runGit(stagedRes.bareOrigin, "ls-tree", "-r", "--name-only", "refs/heads/main", "unrelated.txt"); remoteUnrel != "" {
				t.Fatalf("[%s] unrelated.txt leaked to bare remote origin/main: %q", ep, remoteUnrel)
			}

			// G3. Untracked unrelated file AND unstaged modified non-release file AND origin/main divergence must also abort at Stage 0!
			untrackedRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					if err := os.WriteFile(filepath.Join(ws, "untracked-note.txt"), []byte("note\n"), 0o644); err != nil {
						t.Fatalf("write untracked-note.txt: %v", err)
					}
				},
			)
			if untrackedRes.runErr == nil || !strings.Contains(untrackedRes.out, "untracked file 'untracked-note.txt'") || len(untrackedRes.actions) != 0 {
				t.Fatalf("[%s] expected untracked file preflight abort with 0 actions, got err=%v actions=%v:\n%s", ep, untrackedRes.runErr, untrackedRes.actions, untrackedRes.out)
			}

			unstagedOtherRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					testingDocPath := filepath.Join(ws, "TESTING.md")
					orig, err := os.ReadFile(testingDocPath)
					if err != nil {
						t.Fatalf("read TESTING.md: %v", err)
					}
					if err := os.WriteFile(testingDocPath, append(orig, []byte("\nlocal edit\n")...), 0o644); err != nil {
						t.Fatalf("write TESTING.md: %v", err)
					}
				},
			)
			if unstagedOtherRes.runErr == nil || !strings.Contains(unstagedOtherRes.out, "unrelated working tree change") || len(unstagedOtherRes.actions) != 0 {
				t.Fatalf("[%s] expected unstaged TESTING.md preflight abort with 0 actions, got err=%v actions=%v:\n%s", ep, unstagedOtherRes.runErr, unstagedOtherRes.actions, unstagedOtherRes.out)
			}

			// Unrelated draft edit inside a release file (README.md and values.yaml) BEFORE running prepare-marketplace-release.sh:
			// Must be rejected against the base commit's exact expected substitution with 0 actions while preserving the operator's draft!
			for _, draftCase := range []struct {
				relPath   string
				draftLine string
			}{
				{relPath: "README.md", draftLine: "\n<!-- unrelated operator README draft before prepare -->\n"},
				{relPath: filepath.Join("deploy", "helm", "bedrock-guard", "values.yaml"), draftLine: "\n# unrelated operator values draft before prepare\n"},
			} {
				prePrepDraftRes := runEntrypointUnderPlainBash(
					t, ep, nil, nil,
					func(ws, _ string) {
						runGit(ws, "checkout", "--", ".")
						targetPath := filepath.Join(ws, draftCase.relPath)
						orig, err := os.ReadFile(targetPath)
						if err != nil {
							t.Fatalf("read %s: %v", draftCase.relPath, err)
						}
						if err := os.WriteFile(targetPath, append(orig, []byte(draftCase.draftLine)...), 0o644); err != nil {
							t.Fatalf("write draft %s: %v", draftCase.relPath, err)
						}
						if prepOut, err := runPrepareScript(t, ws, "beaconmind", "1.0.1"); err != nil {
							t.Fatalf("prepare 1.0.1 on draft %s: %v\n%s", draftCase.relPath, err, prepOut)
						}
					},
				)
				if prePrepDraftRes.runErr == nil || !strings.Contains(prePrepDraftRes.out, "contains non-release modifications relative to base commit") || len(prePrepDraftRes.actions) != 0 {
					t.Fatalf("[%s/%s] expected pre-prepare draft abort with 0 actions, got err=%v actions=%v:\n%s",
						ep, draftCase.relPath, prePrepDraftRes.runErr, prePrepDraftRes.actions, prePrepDraftRes.out)
				}
				if prePrepDraftRes.headChanged || prePrepDraftRes.remoteChanged {
					t.Fatalf("[%s/%s] pre-prepare draft mutated HEAD or origin/main", ep, draftCase.relPath)
				}
				preservedBytes, err := os.ReadFile(filepath.Join(prePrepDraftRes.ws, draftCase.relPath))
				if err != nil || !strings.Contains(string(preservedBytes), strings.TrimSpace(draftCase.draftLine)) {
					t.Fatalf("[%s/%s] operator's pre-prepare working copy draft was not preserved (err=%v)", ep, draftCase.relPath, err)
				}
			}

			// Unrelated draft edit to README.md AFTER prepare-marketplace-release.sh (before record):
			// Must also be rejected with 0 actions while preserving the operator's working copy!
			postPrepReadmeRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					readmePath := filepath.Join(ws, "README.md")
					orig, err := os.ReadFile(readmePath)
					if err != nil {
						t.Fatalf("read README.md: %v", err)
					}
					if err := os.WriteFile(readmePath, append(orig, []byte("\n<!-- operator README draft after prepare -->\n")...), 0o644); err != nil {
						t.Fatalf("write README.md: %v", err)
					}
				},
			)
			if postPrepReadmeRes.runErr == nil || !strings.Contains(postPrepReadmeRes.out, "contains non-release modifications relative to base commit") || len(postPrepReadmeRes.actions) != 0 {
				t.Fatalf("[%s] expected post-prepare README draft abort with 0 actions, got err=%v actions=%v:\n%s",
					ep, postPrepReadmeRes.runErr, postPrepReadmeRes.actions, postPrepReadmeRes.out)
			}
			if postPrepReadmeRes.headChanged || postPrepReadmeRes.remoteChanged {
				t.Fatalf("[%s] post-prepare README draft mutated HEAD or origin/main", ep)
			}
			postReadmeBytes, err := os.ReadFile(filepath.Join(postPrepReadmeRes.ws, "README.md"))
			if err != nil || !strings.Contains(string(postReadmeBytes), "<!-- operator README draft after prepare -->") {
				t.Fatalf("[%s] operator's post-prepare README draft was not preserved (err=%v)", ep, err)
			}

			// Remote origin/main moved ahead of local HEAD (stale local base).
			staleBaseRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(_, bareOrigin string) {
					peerClone := filepath.Join(t.TempDir(), "peer")
					runGit(t.TempDir(), "clone", bareOrigin, peerClone)
					runGit(peerClone, "config", "user.email", "peer@example.com")
					runGit(peerClone, "config", "user.name", "Peer")
					if err := os.WriteFile(filepath.Join(peerClone, "PEER.md"), []byte("peer\n"), 0o644); err != nil {
						t.Fatalf("write PEER.md: %v", err)
					}
					runGit(peerClone, "add", "PEER.md")
					runGit(peerClone, "commit", "-m", "chore: peer advance")
					runGit(peerClone, "push", "origin", "main")
				},
			)
			if staleBaseRes.runErr == nil || !strings.Contains(staleBaseRes.out, "is not based on current origin/main") || len(staleBaseRes.actions) != 0 {
				t.Fatalf("[%s] expected stale origin/main preflight abort with 0 actions, got err=%v actions=%v:\n%s", ep, staleBaseRes.runErr, staleBaseRes.actions, staleBaseRes.out)
			}

			// Local main ahead of origin/main with an unpushed non-release commit.
			localAheadRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					if err := os.WriteFile(filepath.Join(ws, "LOCAL_UNPUSHED.md"), []byte("unpushed\n"), 0o644); err != nil {
						t.Fatalf("write LOCAL_UNPUSHED.md: %v", err)
					}
					runGit(ws, "add", "LOCAL_UNPUSHED.md")
					runGit(ws, "commit", "--only", "-m", "chore: unpushed local commit", "--", "LOCAL_UNPUSHED.md")
				},
			)
			if localAheadRes.runErr == nil || !strings.Contains(localAheadRes.out, "is not based on current origin/main") || len(localAheadRes.actions) != 0 {
				t.Fatalf("[%s] expected ahead-of-origin/main preflight abort with 0 actions, got err=%v actions=%v:\n%s", ep, localAheadRes.runErr, localAheadRes.actions, localAheadRes.out)
			}
			if localAheadRes.remoteChanged {
				t.Fatalf("[%s] unpushed local commit leaked to origin/main", ep)
			}

			// Missing crane binary on PATH -> must abort preflight BEFORE tests, staging build, promotion, or Git actions!
			noCraneRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_MISSING_CRANE": "1"},
				nil,
			)
			if noCraneRes.runErr == nil || !strings.Contains(noCraneRes.out, "crane is required on PATH before staging") || len(noCraneRes.actions) != 0 {
				t.Fatalf("[%s] expected missing crane preflight abort with 0 actions, got err=%v actions=%v:\n%s", ep, noCraneRes.runErr, noCraneRes.actions, noCraneRes.out)
			}
			if noCraneRes.headChanged || noCraneRes.remoteChanged {
				t.Fatalf("[%s] git mutated repo when crane was missing", ep)
			}

			// A. Injected failed qualification (Stage 2) -> must exit non-zero under plain bash; ZERO promotion or Git actions!
			qualRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_QUALIFICATION_FAIL_TRIVY": "1"},
				nil,
			)
			if qualRes.runErr == nil || !strings.Contains(qualRes.out, "CRITICAL CVE in staging candidate") {
				t.Fatalf("[%s] expected failed qualification containing 'CRITICAL CVE in staging candidate', got err=%v:\n%s", ep, qualRes.runErr, qualRes.out)
			}
			for _, forbidden := range []string{
				"ACTION:promote_crane_copy",
				"ACTION:promote_helm_push",
				"ACTION:git_add",
				"ACTION:git_commit",
				"ACTION:git_push",
			} {
				if containsAction(qualRes.actions, forbidden) {
					t.Fatalf("[%s] downstream action %s ran after failed qualification! actions=%v\n%s", ep, forbidden, qualRes.actions, qualRes.out)
				}
			}
			if qualRes.headChanged || qualRes.remoteChanged {
				t.Fatalf("[%s] git commit/push mutated repo after failed qualification (headChanged=%v remoteChanged=%v)", ep, qualRes.headChanged, qualRes.remoteChanged)
			}

			// B. Injected failed precheck (Stage 3: 401 Unauthorized AND existing tag) -> must exit non-zero; ZERO promotion or Git actions!
			for _, preMode := range []struct {
				mode string
				want string
			}{
				{"unauthorized_401", "registry lookup error"},
				{"existing_tag", "already exists in the registry"},
			} {
				preRes := runEntrypointUnderPlainBash(
					t, ep, nil,
					map[string]string{"INJECT_PRECHECK_MODE": preMode.mode},
					nil,
				)
				if preRes.runErr == nil || !strings.Contains(preRes.out, preMode.want) {
					t.Fatalf("[%s/%s] expected precheck failure containing %q, got err=%v:\n%s", ep, preMode.mode, preMode.want, preRes.runErr, preRes.out)
				}
				for _, forbidden := range []string{
					"ACTION:promote_crane_copy",
					"ACTION:promote_helm_push",
					"ACTION:git_add",
					"ACTION:git_commit",
					"ACTION:git_push",
				} {
					if containsAction(preRes.actions, forbidden) {
						t.Fatalf("[%s/%s] downstream action %s ran after failed precheck! actions=%v\n%s", ep, preMode.mode, forbidden, preRes.actions, preRes.out)
					}
				}
				if preRes.headChanged || preRes.remoteChanged {
					t.Fatalf("[%s/%s] git commit/push mutated repo after failed precheck", ep, preMode.mode)
				}
			}

			// C. Injected failed final verification (Stage 4: destination serves wrong digest B != A) -> must exit non-zero; ZERO Git actions!
			finRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_FINAL_VERIFY_WRONG_DIGEST_B": "1"},
				nil,
			)
			if finRes.runErr == nil || !strings.Contains(finRes.out, "does not match expected candidate digest") {
				t.Fatalf("[%s] expected final delivery check failure, got err=%v:\n%s", ep, finRes.runErr, finRes.out)
			}
			for _, forbidden := range []string{"ACTION:git_add", "ACTION:git_commit", "ACTION:git_push"} {
				if containsAction(finRes.actions, forbidden) {
					t.Fatalf("[%s] Git action %s ran after failed final delivery verification! actions=%v\n%s", ep, forbidden, finRes.actions, finRes.out)
				}
			}
			if finRes.headChanged || finRes.remoteChanged {
				t.Fatalf("[%s] git commit/push mutated repo after failed final delivery verification (headChanged=%v remoteChanged=%v)", ep, finRes.headChanged, finRes.remoteChanged)
			}

			// D1. Destination coordinates differ from deployment files (e.g. files prepared for otheralias or different registry host):
			//     Must abort BEFORE staging (0 actions) across all 3 entrypoints!
			for _, badPrepTarget := range []string{
				"otheralias",
				"999988887777.dkr.ecr.us-east-1.amazonaws.com/beaconmind",
			} {
				destMismatchRes := runEntrypointUnderPlainBash(
					t, ep, nil, nil,
					func(ws, _ string) {
						if prepOut, err := runPrepareScript(t, ws, badPrepTarget, "1.0.1"); err != nil {
							t.Fatalf("prepare %s 1.0.1: %v\n%s", badPrepTarget, err, prepOut)
						}
					},
				)
				if destMismatchRes.runErr == nil || !strings.Contains(destMismatchRes.out, "does not match destination image URI") {
					t.Fatalf("[%s/%s] expected destination image URI mismatch to fail before staging, got err=%v:\n%s", ep, badPrepTarget, destMismatchRes.runErr, destMismatchRes.out)
				}
				if len(destMismatchRes.actions) != 0 {
					t.Fatalf("[%s/%s] expected ZERO actions on destination image URI mismatch, got %v", ep, badPrepTarget, destMismatchRes.actions)
				}
				if destMismatchRes.headChanged || destMismatchRes.remoteChanged {
					t.Fatalf("[%s/%s] destination image URI mismatch mutated HEAD or origin/main", ep, badPrepTarget)
				}
			}

			// D2. Drift AFTER pre-test snapshot & BEFORE promotion (during build):
			//     Must abort BEFORE promotion (0 imagetools create / helm push / Git actions) and preserve operator's edit!
			prePromDriftRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_DRIFT_BEFORE_PROMOTE": "1"},
				nil,
			)
			if prePromDriftRes.runErr == nil || !strings.Contains(prePromDriftRes.out, "drifted from recorded pre-test snapshot before promotion") {
				t.Fatalf("[%s] expected pre-promotion file drift to abort, got err=%v:\n%s", ep, prePromDriftRes.runErr, prePromDriftRes.out)
			}
			for _, forbidden := range []string{
				"ACTION:promote_crane_copy",
				"ACTION:promote_helm_push",
				"ACTION:git_add",
				"ACTION:git_commit",
				"ACTION:git_push",
			} {
				if containsAction(prePromDriftRes.actions, forbidden) {
					t.Fatalf("[%s] downstream action %s ran after pre-promotion file drift! actions=%v\n%s", ep, forbidden, prePromDriftRes.actions, prePromDriftRes.out)
				}
			}
			tfBytes, err := os.ReadFile(filepath.Join(prePromDriftRes.ws, "deploy", "terraform", "main.tf"))
			if err != nil || !strings.Contains(string(tfBytes), "# operator mid-build edit") {
				t.Fatalf("[%s] operator mid-build edit was not preserved in main.tf (err=%v)", ep, err)
			}

			// D3. Exact peer-review reproduction #2: late edit writes 1.0.2 to VERSION during Stage 4 `helm pull` right before copying 1.0.1 chart.
			//     Must abort BEFORE committing, preserve 1.0.2 in VERSION on disk, leave index empty, and keep remote main:VERSION at 1.0.0!
			lateEditRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_LATE_EDIT_ON_HELM_PULL": "1"},
				nil,
			)
			if lateEditRes.runErr == nil || !strings.Contains(lateEditRes.out, "drifted from recorded pre-test snapshot before git-commit") {
				t.Fatalf("[%s] expected late edit to VERSION during helm pull to stop Git publication, got err=%v:\n%s", ep, lateEditRes.runErr, lateEditRes.out)
			}
			for _, forbidden := range []string{"ACTION:git_add", "ACTION:git_commit", "ACTION:git_push"} {
				if containsAction(lateEditRes.actions, forbidden) {
					t.Fatalf("[%s] Git action %s ran after late edit to VERSION! actions=%v\n%s", ep, forbidden, lateEditRes.actions, lateEditRes.out)
				}
			}
			if lateEditRes.headChanged || lateEditRes.remoteChanged {
				t.Fatalf("[%s] late edit to VERSION mutated HEAD or origin/main", ep)
			}
			if diskVer := readExpectedReleaseVersion(t, lateEditRes.ws); diskVer != "1.0.2" {
				t.Fatalf("[%s] operator's late edit to VERSION was not preserved: got %q, want '1.0.2'", ep, diskVer)
			}
			if cachedAfterLate := runGit(lateEditRes.ws, "diff", "--cached", "--name-only"); cachedAfterLate != "" {
				t.Fatalf("[%s] Git index was left dirty after late edit abort: %q", ep, cachedAfterLate)
			}
			if remoteVer := runGit(lateEditRes.bareOrigin, "show", "refs/heads/main:VERSION"); remoteVer != "1.0.0" {
				t.Fatalf("[%s] bare origin refs/heads/main:VERSION = %q, want '1.0.0'", ep, remoteVer)
			}

			// D4. Post-`git add` race: VERSION edited to 1.0.2 immediately after `git add` stages 1.0.1.
			//     Must unstage cleanly (restoring empty index), preserve 1.0.2 in VERSION on disk, and never run `git commit` or `git push`!
			raceAddRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_RACE_AFTER_GIT_ADD": "1"},
				nil,
			)
			if raceAddRes.runErr == nil || !strings.Contains(raceAddRes.out, "staged or working-tree snapshot for 'VERSION' drifted") {
				t.Fatalf("[%s] expected post-git-add race to abort before commit, got err=%v:\n%s", ep, raceAddRes.runErr, raceAddRes.out)
			}
			for _, forbidden := range []string{"ACTION:git_commit", "ACTION:git_push"} {
				if containsAction(raceAddRes.actions, forbidden) {
					t.Fatalf("[%s] %s ran despite post-git-add snapshot drift! actions=%v", ep, forbidden, raceAddRes.actions)
				}
			}
			if raceAddRes.headChanged || raceAddRes.remoteChanged {
				t.Fatalf("[%s] post-git-add race mutated HEAD or origin/main", ep)
			}
			if diskVer := readExpectedReleaseVersion(t, raceAddRes.ws); diskVer != "1.0.2" {
				t.Fatalf("[%s] operator's post-git-add edit to VERSION was not preserved: got %q, want '1.0.2'", ep, diskVer)
			}
			if cachedAfterRace := runGit(raceAddRes.ws, "diff", "--cached", "--name-only"); cachedAfterRace != "" {
				t.Fatalf("[%s] Git index was not unstaged cleanly after post-git-add drift: %q", ep, cachedAfterRace)
			}

			// D5. Concurrent commit on local main immediately before delegating `git push`:
			//     Pushing `<release_commit_sha>:refs/heads/main` (without force) must push ONLY the verified release commit to origin,
			//     leaving concurrent.txt and the extra commit strictly local!
			concPushRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_CONCURRENT_COMMIT_BEFORE_PUSH": "1"},
				nil,
			)
			if concPushRes.runErr != nil {
				t.Fatalf("[%s] expected SHA-pinned push to succeed despite concurrent local commit, got err=%v:\n%s", ep, concPushRes.runErr, concPushRes.out)
			}
			wantPushArgs := fmt.Sprintf("push origin %s:refs/heads/main", concPushRes.afterRemote)
			if concPushRes.pushArgs != wantPushArgs {
				t.Fatalf("[%s] expected exact non-force SHA push %q, got %q", ep, wantPushArgs, concPushRes.pushArgs)
			}
			if concPushRes.afterHead == concPushRes.afterRemote {
				t.Fatalf("[%s] expected concurrent local HEAD (%s) to differ from remote release tip (%s)", ep, concPushRes.afterHead, concPushRes.afterRemote)
			}
			if localParent := runGit(concPushRes.ws, "rev-parse", "HEAD^"); localParent != concPushRes.afterRemote {
				t.Fatalf("[%s] expected concurrent local commit parent (%s) to be release commit (%s)", ep, localParent, concPushRes.afterRemote)
			}
			if remoteCount := runGit(concPushRes.bareOrigin, "rev-list", "--count", "refs/heads/main"); remoteCount != "2" {
				t.Fatalf("[%s] expected bare origin refs/heads/main to have exactly 2 commits (baseline + release), got %s", ep, remoteCount)
			}
			if remoteConc := runGit(concPushRes.bareOrigin, "ls-tree", "-r", "--name-only", "refs/heads/main", "concurrent.txt"); remoteConc != "" {
				t.Fatalf("[%s] concurrent.txt leaked to bare remote origin/main: %q", ep, remoteConc)
			}
			if err := exec.Command(realGit, "-C", concPushRes.bareOrigin, "cat-file", "-e", concPushRes.afterHead).Run(); err == nil {
				t.Fatalf("[%s] concurrent commit object %s was unexpectedly transferred to bare remote!", ep, concPushRes.afterHead)
			}
			if localConcBytes, err := os.ReadFile(filepath.Join(concPushRes.ws, "concurrent.txt")); err != nil || string(localConcBytes) != "concurrent-local-only\n" {
				t.Fatalf("[%s] concurrent.txt was not preserved locally: err=%v content=%q", ep, err, string(localConcBytes))
			}

			// D6a. Exact peer-review reproduction: from clean main matching origin/main, run `git merge --no-ff --no-commit fixture`
			//      (where `fixture` has an empty commit, leaving MERGE_HEAD present and no extra files in the index), then prepare 1.0.1.
			//      Must reject BEFORE qualification (0 actions, no promotion) and leave pending merge, HEAD, and index intact!
			preMergeRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					runGit(ws, "checkout", "--", ".")
					runGit(ws, "merge", "--no-ff", "--no-commit", "fixture")
					if prepOut, err := runPrepareScript(t, ws, "beaconmind", "1.0.1"); err != nil {
						t.Fatalf("prepare 1.0.1 over pending merge: %v\n%s", err, prepOut)
					}
				},
			)
			if preMergeRes.runErr == nil || !strings.Contains(preMergeRes.out, "pending Git merge detected (MERGE_HEAD present") {
				t.Fatalf("[%s] expected pending merge to fail before qualification, got err=%v:\n%s", ep, preMergeRes.runErr, preMergeRes.out)
			}
			if len(preMergeRes.actions) != 0 {
				t.Fatalf("[%s] expected ZERO build/qualification/promotion/Git actions on pending merge, got %v", ep, preMergeRes.actions)
			}
			assertPendingMergeIntact(t, fmt.Sprintf("[%s/pre-qualification-merge]", ep), preMergeRes, fixtureCommitSHA)

			// D6b. Linked Git worktree (`git worktree add`) pending merge + clean linked-worktree happy path:
			//      Verifies `git rev-parse --git-path MERGE_HEAD` resolves `<common_git_dir>/worktrees/linked-wt/MERGE_HEAD`
			//      where `.git` in the checkout is a pointer file rather than a directory.
			wtMergeRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					runGit(ws, "checkout", "--", ".")
					runGit(ws, "switch", "-c", "parking")
					wtDir := filepath.Join(filepath.Dir(ws), "linked-wt")
					runGit(ws, "worktree", "add", wtDir, "main")
					dotGitInfo, err := os.Stat(filepath.Join(wtDir, ".git"))
					if err != nil || dotGitInfo.IsDir() {
						t.Fatalf("expected linked worktree .git to be a regular file, got err=%v isDir=%v", err, dotGitInfo != nil && dotGitInfo.IsDir())
					}
					runGit(wtDir, "merge", "--no-ff", "--no-commit", "fixture")
					if prepOut, err := runPrepareScript(t, wtDir, "beaconmind", "1.0.1"); err != nil {
						t.Fatalf("prepare 1.0.1 in linked worktree: %v\n%s", err, prepOut)
					}
				},
			)
			if wtMergeRes.runErr == nil || !strings.Contains(wtMergeRes.out, "pending Git merge detected (MERGE_HEAD present") || !strings.Contains(wtMergeRes.out, "worktrees/linked-wt/MERGE_HEAD") {
				t.Fatalf("[%s] expected linked-worktree pending merge failure citing worktrees/linked-wt/MERGE_HEAD, got err=%v:\n%s", ep, wtMergeRes.runErr, wtMergeRes.out)
			}
			if len(wtMergeRes.actions) != 0 {
				t.Fatalf("[%s] expected ZERO actions on linked-worktree pending merge, got %v", ep, wtMergeRes.actions)
			}
			assertPendingMergeIntact(t, fmt.Sprintf("[%s/linked-worktree-merge]", ep), wtMergeRes, fixtureCommitSHA)

			wtCleanRes := runEntrypointUnderPlainBash(
				t, ep, nil, nil,
				func(ws, _ string) {
					runGit(ws, "checkout", "--", ".")
					runGit(ws, "switch", "-c", "parking")
					wtDir := filepath.Join(filepath.Dir(ws), "linked-wt")
					runGit(ws, "worktree", "add", wtDir, "main")
					if prepOut, err := runPrepareScript(t, wtDir, "beaconmind", "1.0.1"); err != nil {
						t.Fatalf("prepare 1.0.1 in clean linked worktree: %v\n%s", err, prepOut)
					}
				},
			)
			if wtCleanRes.runErr != nil || !wtCleanRes.headChanged || !wtCleanRes.remoteChanged || wtCleanRes.afterHead != wtCleanRes.afterRemote {
				t.Fatalf("[%s] expected clean linked worktree release pipeline to succeed, got err=%v:\n%s", ep, wtCleanRes.runErr, wtCleanRes.out)
			}

			// D6c. Pending merge started mid-build (after `record`, before `verify-pre-promote`):
			//      Must reject BEFORE promotion (0 imagetools create / helm push / Git actions) and keep pending merge, HEAD, and index intact!
			prePromMergeRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_PENDING_MERGE_BEFORE_PROMOTE": "1"},
				nil,
			)
			if prePromMergeRes.runErr == nil || !strings.Contains(prePromMergeRes.out, "pending Git merge detected (MERGE_HEAD present") {
				t.Fatalf("[%s] expected verify-pre-promote to reject pending merge, got err=%v:\n%s", ep, prePromMergeRes.runErr, prePromMergeRes.out)
			}
			for _, forbidden := range []string{
				"ACTION:promote_crane_copy",
				"ACTION:promote_helm_push",
				"ACTION:git_add",
				"ACTION:git_commit",
				"ACTION:git_push",
			} {
				if containsAction(prePromMergeRes.actions, forbidden) {
					t.Fatalf("[%s] %s ran despite pending merge before promotion! actions=%v", ep, forbidden, prePromMergeRes.actions)
				}
			}
			assertPendingMergeIntact(t, fmt.Sprintf("[%s/pre-promote-merge]", ep), prePromMergeRes, fixtureCommitSHA)

			// D6d. Pending merge started before committing (both pre-`git add` on helm pull AND race right at `git add` before `git commit`):
			//      Must reject BEFORE `git commit`, leaving pending merge, HEAD, index, and origin/main intact!
			preCommitMergeRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_PENDING_MERGE_ON_HELM_PULL": "1"},
				nil,
			)
			if preCommitMergeRes.runErr == nil || !strings.Contains(preCommitMergeRes.out, "pending Git merge detected (MERGE_HEAD present") {
				t.Fatalf("[%s] expected commit-and-push pre-staging check to reject pending merge, got err=%v:\n%s", ep, preCommitMergeRes.runErr, preCommitMergeRes.out)
			}
			for _, forbidden := range []string{"ACTION:git_add", "ACTION:git_commit", "ACTION:git_push"} {
				if containsAction(preCommitMergeRes.actions, forbidden) {
					t.Fatalf("[%s] %s ran despite pending merge before commit-and-push! actions=%v", ep, forbidden, preCommitMergeRes.actions)
				}
			}
			assertPendingMergeIntact(t, fmt.Sprintf("[%s/pre-commit-merge]", ep), preCommitMergeRes, fixtureCommitSHA)

			raceAddMergeRes := runEntrypointUnderPlainBash(
				t, ep, nil,
				map[string]string{"INJECT_PENDING_MERGE_AT_GIT_ADD": "1"},
				nil,
			)
			if raceAddMergeRes.runErr == nil || !strings.Contains(raceAddMergeRes.out, "pending Git merge detected (MERGE_HEAD present") {
				t.Fatalf("[%s] expected commit-and-push post-add check to reject pending merge before git commit, got err=%v:\n%s", ep, raceAddMergeRes.runErr, raceAddMergeRes.out)
			}
			for _, forbidden := range []string{"ACTION:git_commit", "ACTION:git_push"} {
				if containsAction(raceAddMergeRes.actions, forbidden) {
					t.Fatalf("[%s] %s ran despite pending merge at git add! actions=%v", ep, forbidden, raceAddMergeRes.actions)
				}
			}
			assertPendingMergeIntact(t, fmt.Sprintf("[%s/post-add-pre-commit-merge]", ep), raceAddMergeRes, fixtureCommitSHA)

			// E. Happy path: all gates pass -> promotions AND path-scoped git commit + git push run, and remote tip equals release commit!
			okRes := runEntrypointUnderPlainBash(t, ep, nil, nil, nil)
			if okRes.runErr != nil {
				t.Fatalf("[%s] happy-path release pipeline failed: %v\nactions=%v\n%s", ep, okRes.runErr, okRes.actions, okRes.out)
			}
			wantOrder := []string{
				"ACTION:go_run",
				"ACTION:go_test",
				"ACTION:docker_buildx_build_staging",
				"ACTION:govulncheck",
				"ACTION:promote_crane_copy",
				"ACTION:promote_helm_push",
				"ACTION:govulncheck",
				"ACTION:git_add",
				"ACTION:git_commit",
				"ACTION:git_push",
			}
			if strings.Join(okRes.actions, ",") != strings.Join(wantOrder, ",") {
				t.Fatalf("[%s] unexpected happy-path action sequence:\n got: %v\nwant: %v", ep, okRes.actions, wantOrder)
			}
			if !okRes.headChanged || !okRes.remoteChanged || okRes.afterHead != okRes.afterRemote {
				t.Fatalf("[%s] expected remote tip (%s) to advance and equal release commit (%s)", ep, okRes.afterRemote, okRes.afterHead)
			}
			committedFiles := strings.Split(strings.TrimSpace(runGit(okRes.bareOrigin, "diff-tree", "--no-commit-id", "--name-only", "-r", "refs/heads/main")), "\n")
			wantFiles := []string{
				"README.md",
				"VERSION",
				"cmd/bedrock-guard/main.go",
				"deploy/cloudformation/fargate.yaml",
				"deploy/helm/bedrock-guard/Chart.yaml",
				"deploy/helm/bedrock-guard/values.yaml",
				"deploy/terraform/main.tf",
			}
			if strings.Join(committedFiles, ",") != strings.Join(wantFiles, ",") {
				t.Fatalf("[%s] release commit modified unexpected file set:\n got: %v\nwant: %v", ep, committedFiles, wantFiles)
			}
		})
	}

	// 3. Publisher target coordinate checks:
	//    - Exact peer-review reproduction #1: prepare beaconmind 1.0.1, then pass otheralias 1.0.1 (or mismatched registry host) -> must fail before staging!
	//    - Equivalent alias, seller-prefix, and full-URI forms for beaconmind -> must all succeed!
	t.Run("publish_script_destination_coordinate_mismatch_and_equivalent_forms", func(t *testing.T) {
		mismatchedTargets := []struct {
			target    string
			extraArgs []string
		}{
			{"otheralias", nil},
			{"otheralias", []string{"--no-git-push"}},
			{"709825985650.dkr.ecr.us-east-1.amazonaws.com/otheralias", nil},
			{"709825985650.dkr.ecr.us-east-1.amazonaws.com/otheralias/bedrock-guard", nil},
			{"999988887777.dkr.ecr.us-east-1.amazonaws.com/beaconmind", nil},
			{"999988887777.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard", nil},
		}
		for _, tc := range mismatchedTargets {
			res := runEntrypointUnderPlainBash(
				t, "publish_script", tc.extraArgs,
				map[string]string{"PUBLISH_TARGET_OVERRIDE": tc.target},
				nil,
			)
			if res.runErr == nil || !strings.Contains(res.out, "does not match destination image URI") {
				t.Fatalf("target %q (%v): expected pre-staging destination image URI failure, got err=%v:\n%s", tc.target, tc.extraArgs, res.runErr, res.out)
			}
			if len(res.actions) != 0 {
				t.Fatalf("target %q (%v): expected ZERO build/promotion/Git actions, got %v", tc.target, tc.extraArgs, res.actions)
			}
			if res.headChanged || res.remoteChanged {
				t.Fatalf("target %q (%v): mutated HEAD or origin/main", tc.target, tc.extraArgs)
			}
		}

		// Direct verifier check: verify-release-artifacts.sh itself also rejects mismatched seller or registry host on delivered tags!
		for _, badManifestURI := range []string{
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/otheralias/bedrock-guard:1.0.1",
			"999988887777.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.1",
		} {
			vOut, vErr := runVerifyReleaseScript(
				t, alignWS, shimDir, nil,
				"--verify-delivered-tag",
				"--manifest-uri", badManifestURI,
				"--expected-version", "1.0.1",
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			)
			if vErr == nil || !strings.Contains(vOut, "disagrees with destination image URI") {
				t.Fatalf("expected verify-release-artifacts.sh to reject mismatched destination URI %q, got err=%v:\n%s", badManifestURI, vErr, vOut)
			}
		}

		// Equivalent alias, seller-prefix, and full repository URI forms MUST all normalize identically and succeed!
		for _, equivTarget := range []string{
			"beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind",
			"709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard",
		} {
			okRes := runEntrypointUnderPlainBash(
				t, "publish_script", nil,
				map[string]string{"PUBLISH_TARGET_OVERRIDE": equivTarget},
				nil,
			)
			if okRes.runErr != nil {
				t.Fatalf("equivalent target %q unexpectedly failed: %v\n%s", equivTarget, okRes.runErr, okRes.out)
			}
			if !okRes.headChanged || !okRes.remoteChanged || okRes.afterHead != okRes.afterRemote {
				t.Fatalf("equivalent target %q did not push verified release commit to origin/main", equivTarget)
			}
		}
	})

	// 4. Separate --no-git-push case on publish-marketplace-release.sh:
	//    Even on a non-main branch ('review') with a pre-staged file ('unrelated.txt'), --no-git-push succeeds
	//    through build, qualification, promotion, and delivered-tag verification without touching Git or altering index/HEAD/origin!
	t.Run("publish_script_no_git_push", func(t *testing.T) {
		noGitRes := runEntrypointUnderPlainBash(
			t, "publish_script", []string{"--no-git-push"}, nil,
			func(ws, _ string) {
				runGit(ws, "switch", "-c", "review")
				if err := os.WriteFile(filepath.Join(ws, "unrelated.txt"), []byte("keep-staged\n"), 0o644); err != nil {
					t.Fatalf("write unrelated.txt: %v", err)
				}
				runGit(ws, "add", "unrelated.txt")
			},
		)
		if noGitRes.runErr != nil {
			t.Fatalf("publish-marketplace-release.sh --no-git-push failed: %v\nactions=%v\n%s", noGitRes.runErr, noGitRes.actions, noGitRes.out)
		}
		wantNoGitOrder := []string{
			"ACTION:go_run",
			"ACTION:go_test",
			"ACTION:docker_buildx_build_staging",
			"ACTION:govulncheck",
			"ACTION:promote_crane_copy",
			"ACTION:promote_helm_push",
			"ACTION:govulncheck",
		}
		if strings.Join(noGitRes.actions, ",") != strings.Join(wantNoGitOrder, ",") {
			t.Fatalf("unexpected --no-git-push action sequence:\n got: %v\nwant: %v", noGitRes.actions, wantNoGitOrder)
		}
		if noGitRes.headChanged || noGitRes.remoteChanged {
			t.Fatalf("--no-git-push unexpectedly mutated HEAD or origin/main")
		}
		if gotBranch := runGit(noGitRes.ws, "symbolic-ref", "--short", "HEAD"); gotBranch != "review" {
			t.Fatalf("--no-git-push altered branch: got %q, want 'review'", gotBranch)
		}
		if cachedNow := runGit(noGitRes.ws, "diff", "--cached", "--name-only"); cachedNow != "unrelated.txt" {
			t.Fatalf("--no-git-push altered staged index: got %q, want 'unrelated.txt'", cachedNow)
		}
		if remoteUnrel := runGit(noGitRes.bareOrigin, "ls-tree", "-r", "--name-only", "refs/heads/main", "unrelated.txt"); remoteUnrel != "" {
			t.Fatalf("unrelated.txt leaked to bare remote under --no-git-push: %q", remoteUnrel)
		}
	})
}

func TestReleaseStateGuardRejectsPreAndPostPrepareReleaseFileDrafts(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm not installed")
	}
	root := repoRootDir(t)

	runGit := func(dir string, args ...string) string {
		t.Helper()
		c := exec.Command("git", args...)
		c.Dir = dir
		b, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(b))
		}
		return strings.TrimSpace(string(b))
	}

	makeRepoWithBareOrigin := func(t *testing.T) (ws, bareOrigin, baseHead string) {
		t.Helper()
		base := t.TempDir()
		seed := copyTreeForPreparedSuiteCheck(t, root)
		runGit(seed, "init", "-b", "main")
		runGit(seed, "config", "user.email", "release-test@example.com")
		runGit(seed, "config", "user.name", "Release Test")
		runGit(seed, "add", ".")
		runGit(seed, "commit", "-m", "initial clean main")

		bareOrigin = filepath.Join(base, "origin.git")
		runGit(base, "init", "--bare", bareOrigin)
		runGit(seed, "remote", "add", "origin", bareOrigin)
		runGit(seed, "push", "-u", "origin", "main")
		runGit(bareOrigin, "symbolic-ref", "HEAD", "refs/heads/main")

		ws = filepath.Join(base, "ws")
		runGit(base, "clone", bareOrigin, ws)
		runGit(ws, "config", "user.email", "release-test@example.com")
		runGit(ws, "config", "user.name", "Release Test")
		baseHead = runGit(ws, "rev-parse", "HEAD")
		return ws, bareOrigin, baseHead
	}

	runGuard := func(ws string, args ...string) (string, error) {
		cmd := exec.Command("python3", append([]string{filepath.Join(ws, "scripts", "release-state-guard.py")}, args...)...)
		cmd.Dir = ws
		b, err := cmd.CombinedOutput()
		return string(b), err
	}

	const (
		targetVer = "1.0.4"
		targetURI = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.4"
		targetOCI = "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts"
	)

	// 1. Before-preparation draft on README.md (exact peer-review reproduction):
	//    Append an unstaged draft line to README.md on clean main matching origin/main, run prepare-marketplace-release.sh beaconmind 1.0.4,
	//    and verify record (AND verify-pre-promote / commit-and-push even against a forged snapshot) rejects while preserving the draft!
	t.Run("before_prepare_readme_draft", func(t *testing.T) {
		ws, bareOrigin, baseHead := makeRepoWithBareOrigin(t)
		readmePath := filepath.Join(ws, "README.md")
		origReadme, err := os.ReadFile(readmePath)
		if err != nil {
			t.Fatalf("read README.md: %v", err)
		}
		const draftLine = "\n<!-- operator local draft line before prepare -->\n"
		if err := os.WriteFile(readmePath, append(origReadme, []byte(draftLine)...), 0o644); err != nil {
			t.Fatalf("append draft to README.md: %v", err)
		}

		if prepOut, err := runPrepareScript(t, ws, "beaconmind", targetVer); err != nil {
			t.Fatalf("prepare %s: %v\n%s", targetVer, err, prepOut)
		}
		preparedWithDraftBytes, err := os.ReadFile(readmePath)
		if err != nil {
			t.Fatalf("read prepared README.md: %v", err)
		}

		snapFile := filepath.Join(t.TempDir(), "snapshot.json")
		recOut, recErr := runGuard(ws, "record",
			"--snapshot-file", snapFile,
			"--expected-version", targetVer,
			"--expected-image-uri", targetURI,
			"--expected-chart-oci-prefix", targetOCI,
		)
		if recErr == nil || !strings.Contains(recOut, "prepared release file 'README.md' contains non-release modifications relative to base commit") {
			t.Fatalf("expected record to reject pre-prepare README draft, got err=%v:\n%s", recErr, recOut)
		}

		// Defense-in-depth: even if a snapshot recorded matching SHA-256 hashes of the dirty files, both verify-pre-promote and commit-and-push MUST reject!
		forgedHashes := make(map[string]string)
		for _, rel := range []string{
			"README.md",
			"VERSION",
			"cmd/bedrock-guard/main.go",
			"deploy/cloudformation/fargate.yaml",
			"deploy/helm/bedrock-guard/Chart.yaml",
			"deploy/helm/bedrock-guard/values.yaml",
			"deploy/terraform/main.tf",
		} {
			b, rErr := os.ReadFile(filepath.Join(ws, rel))
			if rErr != nil {
				t.Fatalf("read %s: %v", rel, rErr)
			}
			sum := sha256.Sum256(b)
			forgedHashes[rel] = hex.EncodeToString(sum[:])
		}
		forgedDoc, _ := json.Marshal(map[string]any{
			"expectedVersion":        targetVer,
			"expectedImageUri":       targetURI,
			"expectedChartOciPrefix": targetOCI,
			"gitPushEnabled":         true,
			"baseHeadSha":            baseHead,
			"releaseFileSha256":      forgedHashes,
		})
		if err := os.WriteFile(snapFile, forgedDoc, 0o644); err != nil {
			t.Fatalf("write forged snapshot: %v", err)
		}

		for _, subcmd := range []string{"verify-pre-promote", "commit-and-push"} {
			out, gErr := runGuard(ws, subcmd, "--snapshot-file", snapFile)
			if gErr == nil || !strings.Contains(out, "prepared release file 'README.md' contains non-release modifications relative to base commit") {
				t.Fatalf("expected %s to reject forged snapshot with pre-prepare README draft, got err=%v:\n%s", subcmd, gErr, out)
			}
		}

		afterBytes, err := os.ReadFile(readmePath)
		if err != nil || string(afterBytes) != string(preparedWithDraftBytes) {
			t.Fatalf("operator working copy of README.md was altered")
		}
		if idxDiff := runGit(ws, "diff", "--cached", "--name-only"); idxDiff != "" {
			t.Fatalf("expected clean Git index, got %q", idxDiff)
		}
		if remoteTip := runGit(bareOrigin, "rev-parse", "refs/heads/main"); remoteTip != baseHead {
			t.Fatalf("origin/main moved unexpectedly from %s to %s", baseHead, remoteTip)
		}
	})

	// 2. After-preparation & after-record draft on README.md (and positive control when clean):
	t.Run("after_prepare_readme_draft_and_clean_control", func(t *testing.T) {
		ws, bareOrigin, baseHead := makeRepoWithBareOrigin(t)
		if prepOut, err := runPrepareScript(t, ws, "beaconmind", targetVer); err != nil {
			t.Fatalf("prepare %s: %v\n%s", targetVer, err, prepOut)
		}
		snapFile := filepath.Join(t.TempDir(), "snapshot.json")
		if recOut, recErr := runGuard(ws, "record",
			"--snapshot-file", snapFile,
			"--expected-version", targetVer,
			"--expected-image-uri", targetURI,
			"--expected-chart-oci-prefix", targetOCI,
		); recErr != nil {
			t.Fatalf("clean record failed: %v\n%s", recErr, recOut)
		}

		readmePath := filepath.Join(ws, "README.md")
		cleanPreparedReadme, err := os.ReadFile(readmePath)
		if err != nil {
			t.Fatalf("read prepared README.md: %v", err)
		}
		const lateDraft = "\n<!-- operator local draft line after record -->\n"
		withLateDraft := append(append([]byte(nil), cleanPreparedReadme...), []byte(lateDraft)...)
		if err := os.WriteFile(readmePath, withLateDraft, 0o644); err != nil {
			t.Fatalf("write late draft: %v", err)
		}

		for _, subcmd := range []string{"verify-pre-promote", "commit-and-push"} {
			out, gErr := runGuard(ws, subcmd, "--snapshot-file", snapFile)
			if gErr == nil || !strings.Contains(out, "drifted from recorded pre-test snapshot") {
				t.Fatalf("expected %s to reject post-record README draft, got err=%v:\n%s", subcmd, gErr, out)
			}
		}
		diskAfterReject, err := os.ReadFile(readmePath)
		if err != nil || string(diskAfterReject) != string(withLateDraft) {
			t.Fatalf("operator post-record README draft was not preserved")
		}
		if idxDiff := runGit(ws, "diff", "--cached", "--name-only"); idxDiff != "" {
			t.Fatalf("expected clean Git index after post-record reject, got %q", idxDiff)
		}
		if remoteTip := runGit(bareOrigin, "rev-parse", "refs/heads/main"); remoteTip != baseHead {
			t.Fatalf("origin/main moved unexpectedly on post-record reject")
		}

		// Restore exact clean prepared README and verify verify-pre-promote + commit-and-push succeed cleanly!
		if err := os.WriteFile(readmePath, cleanPreparedReadme, 0o644); err != nil {
			t.Fatalf("restore clean prepared README.md: %v", err)
		}
		if preOut, preErr := runGuard(ws, "verify-pre-promote", "--snapshot-file", snapFile); preErr != nil {
			t.Fatalf("clean verify-pre-promote failed: %v\n%s", preErr, preOut)
		}
		if comOut, comErr := runGuard(ws, "commit-and-push", "--snapshot-file", snapFile); comErr != nil {
			t.Fatalf("clean commit-and-push failed: %v\n%s", comErr, comOut)
		}
		remoteReadme := runGit(bareOrigin, "show", "refs/heads/main:README.md")
		if strings.Contains(remoteReadme, "operator local draft") || !strings.Contains(remoteReadme, targetURI) {
			t.Fatalf("unexpected committed README.md on origin/main")
		}
	})
}
